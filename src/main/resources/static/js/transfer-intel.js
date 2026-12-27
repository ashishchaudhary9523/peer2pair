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
        if (peer.failureCount > 0) {
            score -= Math.min(40, peer.failureCount * 15);
        }
        return Math.max(5, Math.min(100, score));
    }

    function recommendConcurrency(openPeers, currentWindow) {
        if (!Array.isArray(openPeers) || openPeers.length === 0) return currentWindow || 16;
        const avgHealth = openPeers.reduce((sum, p) => sum + computePeerHealthScore(p), 0) / openPeers.length;
        const anyFailures = openPeers.some((p) => (p.failureCount || 0) > 0);
        if (anyFailures || avgHealth < 55) return 4;
        if (avgHealth < 75) return 8;
        const allDirect = openPeers.every((p) => p.pathType === 'Direct');
        return allDirect ? 16 : 12;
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
        evaluateRouteDecision,
        generateTransferProof,
        downloadTransferProof
    };
})(typeof window !== 'undefined' ? window : this);
