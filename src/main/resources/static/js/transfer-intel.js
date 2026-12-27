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
            transport = 'webrtc',
            openPeers = [],
            turnConfigured = false,
            stunConfigured = false,
            forwardingEnabled = true,
            chunksFromPeers = 0,
            concurrency = 16,
            storageCheck = null,
            retryCount,
            reconnectCount = 0,
            fallbackReason,
            measuredThroughputBytesPerSec
        } = ctx || {};

        const directCount = openPeers.filter((p) => p.pathType === 'Direct').length;
        const relayedCount = openPeers.filter((p) => p.pathType === 'Relayed').length;
        const measuredRtts = openPeers
            .map((peer) => peer.rttMs)
            .filter((rtt) => typeof rtt === 'number' && Number.isFinite(rtt) && rtt >= 0);
        const averageRttMs = measuredRtts.length
            ? Math.round(measuredRtts.reduce((sum, rtt) => sum + rtt, 0) / measuredRtts.length)
            : null;
        const measuredThroughput = Number.isFinite(measuredThroughputBytesPerSec)
            ? Math.max(0, measuredThroughputBytesPerSec)
            : openPeers.reduce((sum, peer) => sum + (Number.isFinite(peer.bytesPerSec) ? Math.max(0, peer.bytesPerSec) : 0), 0);
        const totalRetries = Number.isFinite(retryCount)
            ? Math.max(0, retryCount)
            : openPeers.reduce((sum, peer) => sum + (peer.failedRequestCount || 0) + (peer.timeoutCount || 0), 0);
        const totalReconnects = Number.isFinite(reconnectCount) ? Math.max(0, reconnectCount) : 0;
        const routeRetryCount = totalRetries + totalReconnects;
        const reasons = [];

        let routeLabel = 'Establishing WebRTC P2P';
        if (transport === 'lan') {
            routeLabel = 'LAN transfer';
            reasons.push('The receiver is using the local-network transfer endpoint.');
        } else if (openPeers.length === 0) {
            if (turnConfigured) {
                reasons.push('Direct WebRTC will be attempted first; TURN relay is configured if direct connection fails.');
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
            reasons.push(`${relayedCount} peer(s) use TURN because direct NAT traversal did not succeed for them.`);
        } else if (relayedCount > 0) {
            routeLabel = `TURN Relayed WebRTC (${relayedCount} peer${relayedCount > 1 ? 's' : ''})`;
            reasons.push('Using configured TURN relay — encrypted ciphertext traverses relay because direct P2P was blocked.');
        } else {
            routeLabel = `WebRTC P2P (${openPeers.length} connected, inspecting path)`;
        }

        if (transport !== 'lan' && openPeers.length >= 2) {
            reasons.push(forwardingEnabled
                ? `Swarm mode active (${chunksFromPeers} verified chunk(s) received from fellow peers).`
                : 'Peer forwarding disabled by user (download-only mode).');
        }

        if (transport !== 'lan') {
            reasons.push(`Dynamic in-flight window: ${concurrency} chunks/peer based on measured peer health.`);
        }
        reasons.push(averageRttMs === null
            ? 'Average peer RTT has not been measured yet.'
            : `Average peer RTT: ${averageRttMs} ms.`);
        reasons.push(measuredThroughput > 0
            ? `Measured aggregate throughput: ${formatBytes(measuredThroughput)}/s.`
            : 'Transfer throughput has not been measured yet.');
        reasons.push(routeRetryCount > 0
            ? `${routeRetryCount} retry, timeout, or reconnect event(s) observed.`
            : 'No retries, timeouts, or reconnects observed.');
        if (fallbackReason) {
            reasons.push(`Fallback detail: ${fallbackReason}`);
        } else if (transport !== 'lan' && relayedCount > 0 && directCount === 0) {
            reasons.push('Fallback reason: direct WebRTC connectivity was unavailable for the connected peer(s).');
        }

        if (storageCheck && !storageCheck.ok) {
            reasons.push(storageCheck.message);
        }

        const selectedFallbackReason = fallbackReason
            || (relayedCount > 0
                ? 'TURN relay was used because direct connectivity was unavailable for at least one peer.'
                : openPeers.length === 0 && turnConfigured
                    ? 'Direct WebRTC will be tried first, with TURN available if the connection fails.'
                    : null);
        if (selectedFallbackReason && !fallbackReason && !reasons.some((reason) => reason.startsWith('Fallback'))) {
            reasons.push(`Fallback detail: ${selectedFallbackReason}`);
        }

        return {
            routeLabel,
            directCount,
            relayedCount,
            averageRttMs,
            measuredThroughputBytesPerSec: measuredThroughput,
            retryCount: routeRetryCount,
            reconnectCount: totalReconnects,
            fallbackReason: selectedFallbackReason,
            reasons,
            explanation: `${routeLabel}. ${reasons.join(' ')}`
        };
    }

    function formatBytes(bytes) {
        if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
        const units = ['B', 'KB', 'MB', 'GB', 'TB'];
        const exponent = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
        return `${(bytes / Math.pow(1024, exponent)).toFixed(exponent ? 1 : 0)} ${units[exponent]}`;
    }

    function formatRouteExplanation(ctx) {
        return evaluateRouteDecision(ctx).explanation;
    }

    const RECEIPT_DISCLAIMER = 'This receipt proves only that the received file bytes matched the sender-declared SHA-256 manifest. It does NOT prove legal identity, authorship, or who operated the sending device.';

    function generateTransferProof(params) {
        const {
            transferId,
            sessionId,
            fileName,
            totalSize,
            wireSizeBytes,
            fileSha256,
            verificationMode,
            verificationPassed,
            transport,
            files,
            routeSummary,
            chunksFromSender,
            chunksFromPeers,
            totalChunks,
            retryCount,
            reconnectCount,
            resumedChunks,
            completedAt
        } = params || {};
        if (verificationPassed !== true || !/^[a-f0-9]{64}$/i.test(fileSha256 || '')) return null;
        const fileEntries = Array.isArray(files) && files.length
            ? files
            : [{ fileName: fileName || 'shared-file', relativePath: fileName || 'shared-file', sizeBytes: totalSize || 0, sha256: fileSha256 }];
        if (fileEntries.some((entry) => !entry
                || !/^[a-f0-9]{64}$/i.test(entry.sha256 || '')
                || !Number.isSafeInteger(entry.sizeBytes) || entry.sizeBytes < 0)) {
            return null;
        }
        const timestampUtc = new Date(completedAt || Date.now()).toISOString();
        const route = routeSummary || evaluateRouteDecision({ transport: transport || 'webrtc' });
        return {
            schemaVersion: '2.0',
            transferId: transferId || ((global.crypto && global.crypto.randomUUID) ? global.crypto.randomUUID() : String(Date.now())),
            sessionId: sessionId || transferId || null,
            timestampUtc,
            manifest: {
                bundle: {
                    fileName: fileName || `${fileEntries.length} files`,
                    totalSizeBytes: Number.isSafeInteger(totalSize) ? totalSize : fileEntries.reduce((sum, entry) => sum + entry.sizeBytes, 0),
                    wireSizeBytes: Number.isSafeInteger(wireSizeBytes) ? wireSizeBytes : totalSize,
                    sha256: fileSha256.toLowerCase()
                },
                files: fileEntries.map((entry) => ({
                    fileName: entry.fileName || 'shared-file',
                    relativePath: entry.relativePath || entry.fileName || 'shared-file',
                    sizeBytes: entry.sizeBytes,
                    sha256: entry.sha256.toLowerCase()
                }))
            },
            transport: transport || 'webrtc',
            routeSummary: {
                label: route.routeLabel || route.label || 'Route not available',
                explanation: route.explanation || route.summary || 'No route explanation was available.',
                metrics: {
                    averageRttMs: route.averageRttMs ?? null,
                    measuredThroughputBytesPerSec: route.measuredThroughputBytesPerSec ?? null,
                    retryCount: route.retryCount || 0,
                    reconnectCount: route.reconnectCount || 0,
                    directPeers: route.directCount || 0,
                    relayedPeers: route.relayedCount || 0,
                    fallbackReason: route.fallbackReason || null
                }
            },
            verification: {
                status: 'VERIFIED',
                method: verificationMode || 'full-file-sha256',
                declaredBundleSha256: fileSha256.toLowerCase(),
                fileHashesVerified: true
            },
            chunkCounts: {
                total: Number.isSafeInteger(totalChunks) ? totalChunks : 0,
                fromSender: chunksFromSender || 0,
                fromPeers: chunksFromPeers || 0,
                resumed: Number.isSafeInteger(resumedChunks) ? resumedChunks : 0,
                retries: Number.isFinite(retryCount) ? retryCount : (route.retryCount || 0),
                reconnects: Number.isFinite(reconnectCount) ? reconnectCount : 0
            },
            scopeDisclaimer: RECEIPT_DISCLAIMER
        };
    }

    function isVerifiedReceipt(receipt) {
        return !!(receipt && receipt.verification && receipt.verification.status === 'VERIFIED'
            && /^[a-f0-9]{64}$/i.test(receipt.manifest && receipt.manifest.bundle && receipt.manifest.bundle.sha256 || '')
            && Array.isArray(receipt.manifest.files)
            && receipt.manifest.files.every((entry) => entry
                && /^[a-f0-9]{64}$/i.test(entry.sha256 || '')
                && Number.isSafeInteger(entry.sizeBytes) && entry.sizeBytes >= 0)
            && receipt.verification.fileHashesVerified === true
            && receipt.scopeDisclaimer === RECEIPT_DISCLAIMER);
    }

    function formatTransferReceipt(receipt) {
        if (!isVerifiedReceipt(receipt)) return '';
        const lines = [
            'OmniDrop verified delivery receipt',
            `Transfer ID: ${receipt.transferId}`,
            `Session ID: ${receipt.sessionId || 'not available'}`,
            `Timestamp (UTC): ${receipt.timestampUtc}`,
            `Verification: ${receipt.verification.status} (${receipt.verification.method})`,
            `Transport: ${receipt.transport}`,
            `Route: ${receipt.routeSummary.label}`,
            `Route details: ${receipt.routeSummary.explanation}`,
            `Bundle: ${receipt.manifest.bundle.fileName} • ${receipt.manifest.bundle.totalSizeBytes} original bytes / ${receipt.manifest.bundle.wireSizeBytes} transferred bytes • SHA-256 ${receipt.manifest.bundle.sha256}`,
            'Files:'
        ];
        for (const entry of receipt.manifest.files) {
            lines.push(`  - ${entry.fileName} • ${entry.relativePath} • ${entry.sizeBytes} bytes • SHA-256 ${entry.sha256}`);
        }
        lines.push(
            `Chunks: ${receipt.chunkCounts.total} total; ${receipt.chunkCounts.fromSender} from sender; ${receipt.chunkCounts.fromPeers} from peers; ${receipt.chunkCounts.resumed} resumed; ${receipt.chunkCounts.retries} retries; ${receipt.chunkCounts.reconnects} reconnects`,
            '',
            'Scope disclaimer:',
            receipt.scopeDisclaimer
        );
        return lines.join('\n');
    }

    function downloadReceiptFile(receipt, format) {
        if (!isVerifiedReceipt(receipt)) return false;
        const baseName = (receipt.manifest.bundle.fileName || 'transfer')
            .replace(/[^a-zA-Z0-9._-]/g, '_');
        const isJson = format === 'json';
        const content = isJson ? JSON.stringify(receipt, null, 2) : formatTransferReceipt(receipt);
        const blob = new Blob([content], { type: isJson ? 'application/json' : 'text/plain;charset=utf-8' });
        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = url;
        link.download = `${baseName}.omnidrop-receipt.${isJson ? 'json' : 'txt'}`;
        link.click();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
        return true;
    }

    function printTransferReceipt(receipt) {
        if (!isVerifiedReceipt(receipt) || typeof global.open !== 'function') return false;
        const printWindow = global.open('', '_blank');
        if (!printWindow) return false;
        const escaped = formatTransferReceipt(receipt).replace(/[&<>"]/g, (char) => ({
            '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'
        }[char]));
        printWindow.document.write(`<!doctype html><html><head><title>OmniDrop verified receipt</title><style>body{font:14px/1.5 monospace;padding:24px;white-space:pre-wrap;}</style></head><body>${escaped}</body></html>`);
        printWindow.document.close();
        printWindow.focus();
        setTimeout(() => printWindow.print(), 250);
        return true;
    }

    function renderReceiptActions(receipt, container, containerId) {
        if (!isVerifiedReceipt(receipt) || !container) return false;
        const old = containerId && document.getElementById(containerId);
        if (old) old.remove();
        const actions = document.createElement('div');
        if (containerId) actions.id = containerId;
        actions.style.cssText = 'display:flex;flex-wrap:wrap;gap:8px;justify-content:center;margin:12px 0;';
        const addButton = (label, action) => {
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'btn btn-secondary';
            button.textContent = label;
            button.addEventListener('click', action);
            actions.appendChild(button);
        };
        addButton('Download Receipt (JSON)', () => downloadReceiptFile(receipt, 'json'));
        addButton('Download Receipt (Text)', () => downloadReceiptFile(receipt, 'text'));
        addButton('Print Receipt', () => {
            if (!printTransferReceipt(receipt)) {
                downloadReceiptFile(receipt, 'text');
            }
        });
        container.appendChild(actions);
        return true;
    }

    function downloadTransferProof(receipt) {
        return downloadReceiptFile(receipt, 'json');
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
        formatRouteExplanation,
        generateTransferProof,
        downloadTransferProof,
        formatTransferReceipt,
        renderReceiptActions,
        isVerifiedReceipt,
        RECEIPT_DISCLAIMER
    };
})(typeof window !== 'undefined' ? window : this);
