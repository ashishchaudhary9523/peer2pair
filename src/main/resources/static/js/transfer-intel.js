/**
 * transfer-intel.js - OmniDrop Transfer Intelligence, state helpers & Transfer Proof receipts.
 * All routing/health recommendations derive strictly from measured runtime stats (never fabricated).
 */
(function (global) {
    'use strict';

    const STATES = Object.freeze({
        QUEUED: 'QUEUED',
        CONNECTING: 'CONNECTING',
        TRANSFERRING: 'TRANSFERRING',
        PAUSED: 'PAUSED',
        RECONNECTING: 'RECONNECTING',
        VERIFYING: 'VERIFYING',
        COMPLETED: 'COMPLETED',
        FAILED: 'FAILED',
        CANCELLED: 'CANCELLED'
    });

    function computeBackoffMs(attempt, baseMs, maxMs) {
        const base = baseMs || 1000;
        const cap = maxMs || 15000;
        const exp = Math.min(cap, base * Math.pow(2, Math.max(0, attempt)));
        // Full-ish jitter in [0.65 * exp, exp] to prevent thundering herd
        return Math.round(exp * (0.65 + Math.random() * 0.35));
    }

    function formatEta(remainingBytes, bytesPerSec) {
        if (!bytesPerSec || bytesPerSec <= 0 || !remainingBytes || remainingBytes <= 0) {
            return '—';
        }
        const secs = Math.ceil(remainingBytes / bytesPerSec);
        if (secs < 60) return `${secs}s`;
        const mins = Math.floor(secs / 60);
        const remSecs = secs % 60;
        if (mins < 60) return `${mins}m ${remSecs}s`;
        const hrs = Math.floor(mins / 60);
        return `${hrs}h ${mins % 60}m`;
    }

    async function checkStorageQuota(requiredBytes) {
        if (typeof navigator === 'undefined' || !navigator.storage || typeof navigator.storage.estimate !== 'function') {
            return { available: null, usage: null, quota: null, ok: true, message: 'Storage quota API unavailable in this browser.' };
        }
        try {
            const est = await navigator.storage.estimate();
            const quota = typeof est.quota === 'number' ? est.quota : null;
            const usage = typeof est.usage === 'number' ? est.usage : null;
            const available = (quota !== null && usage !== null) ? Math.max(0, quota - usage) : null;
            // Recommend headroom for both output file and encrypted cache (~2x)
            const needed = requiredBytes ? requiredBytes * 2 : 0;
            const ok = available === null || available >= needed;
            return {
                available,
                usage,
                quota,
                ok,
                message: ok
                    ? 'Sufficient browser storage available.'
                    : `Low browser storage: ~${Math.round(available / (1024 * 1024))} MB free, transfer recommends ~${Math.round(needed / (1024 * 1024))} MB (will fall back to memory if OPFS fills).`
            };
        } catch (_) {
            return { available: null, usage: null, quota: null, ok: true, message: 'Could not query storage quota.' };
        }
    }

    function computePeerHealthScore(peer) {
        if (!peer || !peer.dc || peer.dc.readyState !== 'open') return 0;
        let score = 100;
        if (peer.pathType === 'Relayed') score -= 25;
        if (typeof peer.rttMs === 'number') {
            if (peer.rttMs > 250) score -= 30;
            else if (peer.rttMs > 100) score -= 15;
            else if (peer.rttMs > 40) score -= 5;
        }
        if (typeof peer.packetLossPct === 'number') {
            score -= Math.min(40, Math.round(peer.packetLossPct * 4));
        }
        if (typeof peer.bytesPerSec === 'number' && peer.bytesPerSec > 0) {
            score += Math.min(15, Math.round(Math.log2(1 + peer.bytesPerSec / 65536) * 4));
        }
        if (peer.requestCount > 0) {
            score -= Math.min(35, Math.round((peer.failedRequestCount || 0) / peer.requestCount * 45));
            score -= Math.min(30, Math.round((peer.timeoutCount || 0) / peer.requestCount * 35));
        } else if (peer.failureCount > 0) {
            score -= Math.min(40, peer.failureCount * 15);
        }
        return Math.max(5, Math.min(100, score));
    }

    function recommendConcurrency(openPeers, currentWindow) {
        const cap = Math.max(1, Math.min(16, currentWindow || 16));
        if (!Array.isArray(openPeers) || openPeers.length === 0) return cap;
        const avgHealth = openPeers.reduce((sum, p) => sum + computePeerHealthScore(p), 0) / openPeers.length;
        let healthWindow = avgHealth < 55 ? 4 : avgHealth < 75 ? 8
            : openPeers.every((p) => p.pathType === 'Direct') ? 16 : 12;
        const measuredPeers = openPeers.filter((p) => typeof p.bytesPerSec === 'number' && p.bytesPerSec > 0);
        if (measuredPeers.length > 0) {
            const avgBytesPerSec = measuredPeers.reduce((sum, p) => sum + p.bytesPerSec, 0) / measuredPeers.length;
            const avgRttMs = measuredPeers.reduce((sum, p) => sum + (p.rttMs || 100), 0) / measuredPeers.length;
            const bandwidthWindow = Math.max(1, Math.ceil((avgBytesPerSec * Math.max(50, avgRttMs) / 1000 / 65536) * 2));
            healthWindow = Math.min(healthWindow, bandwidthWindow);
        }
        return Math.max(1, Math.min(cap, healthWindow));
    }

    function selectRarestChunk(peerBitfields, peerIndex, eligibleBits) {
        if (!Array.isArray(peerBitfields) || !peerBitfields[peerIndex]) return -1;
        const localBits = peerBitfields[peerIndex];
        let minRarity = Infinity;
        const candidates = [];
        for (let index = 0; index < localBits.length; index++) {
            if (!localBits[index] || (eligibleBits && !eligibleBits[index])) continue;
            let rarity = 0;
            for (const bits of peerBitfields) {
                if (bits && bits[index]) rarity++;
            }
            if (rarity < minRarity) {
                minRarity = rarity;
                candidates.length = 0;
                candidates.push(index);
            } else if (rarity === minRarity && candidates.length < 32) {
                candidates.push(index);
            }
        }
        return candidates.length ? candidates[Math.floor(Math.random() * candidates.length)] : -1;
    }

    function shouldForwardChunks(role, forwardingEnabled) {
        return role === 'sender' || (role === 'receiver' && forwardingEnabled === true);
    }

    function matchesChunkHash(data, expectedHash) {
        if (!global.Sha256Stream || typeof expectedHash !== 'string' || !/^[a-f0-9]{64}$/i.test(expectedHash)) {
            return false;
        }
        const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
        const hasher = new global.Sha256Stream();
        hasher.update(bytes);
        return hasher.hex() === expectedHash.toLowerCase();
    }

    function evaluateRouteDecision(ctx) {
        const {
            openPeers = [],
            turnConfigured = false,
            stunConfigured = false,
            forwardingEnabled = true,
            chunksFromPeers = 0,
            concurrency = 16,
            storageCheck = null
        } = ctx || {};

        const directCount = openPeers.filter((p) => p.pathType === 'Direct').length;
        const relayedCount = openPeers.filter((p) => p.pathType === 'Relayed').length;
        const reasons = [];

        let routeLabel = 'Establishing WebRTC P2P';
        if (openPeers.length === 0) {
            if (turnConfigured) {
                reasons.push('Direct P2P will be attempted first; TURN relay is configured as fallback.');
            } else if (stunConfigured) {
                reasons.push('STUN is configured for NAT traversal, but no TURN relay is configured — restrictive firewalls may fail.');
            } else {
                reasons.push('No STUN/TURN servers configured — works on same LAN/localhost only.');
            }
        } else if (relayedCount === 0 && directCount > 0) {
            routeLabel = `Direct WebRTC P2P (${directCount} peer${directCount > 1 ? 's' : ''})`;
            reasons.push('All active connections are direct (no relay server carries file bytes).');
        } else if (relayedCount > 0 && directCount > 0) {
            routeLabel = `Hybrid Direct + TURN Relay (${directCount} direct, ${relayedCount} relayed)`;
            reasons.push(`${relayedCount} peer(s) required TURN relay because direct NAT traversal did not succeed.`);
        } else if (relayedCount > 0) {
            routeLabel = `TURN Relayed WebRTC (${relayedCount} peer${relayedCount > 1 ? 's' : ''})`;
            reasons.push('Using configured TURN relay — encrypted ciphertext traverses relay because direct P2P was blocked.');
        } else {
            routeLabel = `WebRTC P2P (${openPeers.length} connected, inspecting path)`;
        }

        if (openPeers.length >= 2) {
            reasons.push(forwardingEnabled
                ? `Swarm mode active (${chunksFromPeers} verified chunk(s) received from fellow peers).`
                : 'Peer forwarding disabled by user (download-only mode).');
        }

        reasons.push(`Dynamic in-flight window: ${concurrency} chunks/peer based on measured peer health.`);

        if (storageCheck && !storageCheck.ok) {
            reasons.push(storageCheck.message);
        }

        return {
            routeLabel,
            directCount,
            relayedCount,
            reasons
        };
    }

    function generateTransferProof(params) {
        const {
            transferId,
            fileName,
            totalSize,
            fileSha256,
            verificationMode,
            senderAlias,
            receiverAlias,
            status,
            chunksFromSender,
            chunksFromPeers,
            totalChunks,
            completedAt
        } = params || {};

        return {
            receiptVersion: '1.0',
            transferId: transferId || ((global.crypto && global.crypto.randomUUID) ? global.crypto.randomUUID() : String(Date.now())),
            fileName: fileName || 'shared-file',
            fileSizeBytes: typeof totalSize === 'number' ? totalSize : 0,
            totalChunks: typeof totalChunks === 'number' ? totalChunks : 0,
            fileSha256: fileSha256 || null,
            verificationMode: verificationMode || 'per-chunk-aes256gcm-sha256',
            verificationResult: status === STATES.COMPLETED ? 'VERIFIED' : 'INCOMPLETE',
            status: status || STATES.COMPLETED,
            senderAlias: senderAlias || 'sender',
            receiverAlias: receiverAlias || 'receiver',
            chunkSources: {
                fromSender: chunksFromSender || 0,
                fromPeers: chunksFromPeers || 0
            },
            completedAtIso: new Date(completedAt || Date.now()).toISOString(),
            privacyNote: 'This receipt contains no IP addresses, encryption keys, or file contents. It proves the received bytes match the sender-declared hash; it does not prove human sender identity.'
        };
    }

    function downloadTransferProof(receipt) {
        const json = JSON.stringify(receipt, null, 2);
        const blob = new Blob([json], { type: 'application/json' });
        const url = URL.createObjectURL(blob);
        const safeBase = (receipt.fileName || 'transfer').replace(/[^a-zA-Z0-9._-]/g, '_');
        const link = document.createElement('a');
        link.href = url;
        link.download = `${safeBase}.omnidrop-proof.json`;
        link.click();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
    }

    global.TransferIntel = {
        STATES,
        computeBackoffMs,
        formatEta,
        checkStorageQuota,
        computePeerHealthScore,
        recommendConcurrency,
        selectRarestChunk,
        shouldForwardChunks,
        matchesChunkHash,
        evaluateRouteDecision,
        generateTransferProof,
        downloadTransferProof
    };
})(typeof window !== 'undefined' ? window : this);
