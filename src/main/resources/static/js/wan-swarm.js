/**
 * wan-swarm.js - True WebRTC Peer-to-Peer Encrypted Swarm Engine
 * Zero file bytes ever touch the signaling server.
 * Shares crypto-worker.js and file-store.js with LAN mode.
 */
(function (global) {
    'use strict';

    const CHUNK_SIZE = 65536; // 64 KiB plaintext chunks (matches Java engine)
    const GCM_TAG_BYTES = 16;
    const MSG_CHUNK_DATA = 0x01;
    const MAX_IN_FLIGHT_PER_PEER = 16;
    const MAX_PROCESSING_CHUNKS = 64; // Bound concurrent decrypt/write chunks (~4 MiB)
    const MAX_BUFFERED_AMOUNT = 4 * 1024 * 1024; // 4 MiB backpressure threshold
    const BUFFERED_LOW_THRESHOLD = 1024 * 1024; // 1 MiB resume threshold
    const REQUEST_TIMEOUT_MS = 10000;
    const HARD_REQUEST_TIMEOUT_MS = 30000;
    const MAX_CHUNK_FAILURES = 5;
    const MAX_SENDER_PEERS = 20;
    const MAX_LEECHER_PEERS = 6;
    const MAX_SENDER_CACHE_CHUNKS = 64; // ~4 MiB bounded RAM window on sender
    const UNAMBIGUOUS_CHARS = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';

    let ws = null;
    let myPeerId = null;
    let currentRole = null;
    let activeCode = null;
    let activeSecret = null;
    let activeRoomHash = null;
    let activeFile = null;
    let senderStarting = false;
    let activeManifest = null;
    let iceServers = [];

    let cryptoWorker = null;
    let workerReady = false;
    let workerSeq = 0;
    const workerPending = new Map();

    // Peer map: peerId -> PeerState
    const peers = new Map();

    // Sender bounded encrypted chunk LRU cache + in-flight encryption coalescing
    const senderEncCache = new Map(); // index -> ArrayBuffer
    const senderEncryptInFlight = new Map(); // index -> Promise<ArrayBuffer>

    // Receiver state
    let haveBits = null; // Uint8Array(totalChunks)
    let uniqueHaveCount = 0;
    let isFinalizing = false;
    let isSeeding = false;
    let transferFailed = false;
    let cancelled = false;
    let chunksFromSender = 0;
    let chunksFromPeers = 0;
    let chunksSentCount = 0;
    let chunksForwardedCount = 0;
    let duplicatesIgnored = 0;
    let downloadStartedAt = 0;
    let bytesDownloaded = 0;
    let activeOutputStore = null;
    let activeEncCache = null;
    const auxiliaryOutputStores = new Set();
    let retryTimer = null;
    let statsTimer = null;
    let reconnectTimer = null;
    let reconnectAttempts = 0;
    let totalReconnects = 0;
    let transferRetryCount = 0;
    let resumedChunkCount = 0;
    let pingTimer = null;
    let serverDiagnostics = null;
    const STATES = (global.TransferIntel && global.TransferIntel.STATES) || {
        QUEUED: 'QUEUED', CONNECTING: 'CONNECTING', TRANSFERRING: 'TRANSFERRING',
        PAUSED: 'PAUSED', RECONNECTING: 'RECONNECTING', VERIFYING: 'VERIFYING',
        COMPLETED: 'COMPLETED', FAILED: 'FAILED', CANCELLED: 'CANCELLED'
    };
    let transferState = STATES.QUEUED;
    let pauseRequested = false;
    let activeTransferId = null;
    let journalSaveAt = 0;
    let journalSaveFailed = false;
    let encHaveBits = null;
    let forwardingEnabled = true;

    function getAdvertisedHaveBits() {
        if (!haveBits || !global.TransferIntel
                || global.TransferIntel.shouldForwardChunks(currentRole, forwardingEnabled)) {
            return haveBits;
        }
        return new Uint8Array(haveBits.length);
    }

    function setForwardingEnabled(enabled) {
        forwardingEnabled = enabled === true;
        if (currentRole === 'receiver' && !forwardingEnabled) {
            for (const peer of peers.values()) {
                const queuedChunks = peer.sendQueue.filter((item) => item.kind === 'chunk').length;
                peer.sendQueue = peer.sendQueue.filter((item) => item.kind !== 'chunk');
                chunksForwardedCount = Math.max(0, chunksForwardedCount - queuedChunks);
                if (peer.pendingRequests) peer.pendingRequests.clear();
            }
        }
        if (currentRole === 'receiver' && activeManifest && haveBits) {
            broadcastJson({ type: 'bitfield', bitfield: encodeBitfield(getAdvertisedHaveBits()) });
        }
        renderDiagnosticsPanel();
    }

    function setTransferState(state) {
        transferState = state;
        const container = document.getElementById('wan-progress-container');
        if (container) container.setAttribute('data-transfer-state', state);
        const senderStatus = document.getElementById('wan-sender-status');
        if (senderStatus && currentRole === 'sender') senderStatus.setAttribute('data-transfer-state', state);
        const receiverStatus = document.getElementById('wan-receiver-status');
        if (receiverStatus && currentRole === 'receiver') receiverStatus.setAttribute('data-transfer-state', state);
        const btnPause = document.getElementById('btn-wan-pause');
        if (btnPause) {
            const show = currentRole === 'receiver' && activeManifest
                && (state === STATES.TRANSFERRING || state === STATES.RECONNECTING || state === STATES.PAUSED);
            btnPause.style.display = show ? 'inline-flex' : 'none';
            btnPause.textContent = state === STATES.PAUSED ? 'Resume' : 'Pause';
            btnPause.setAttribute('aria-label', state === STATES.PAUSED ? 'Resume WAN transfer' : 'Pause WAN transfer');
            btnPause.setAttribute('aria-pressed', String(state === STATES.PAUSED));
        }
    }

    async function persistSwarmJournal(force) {
        if (currentRole !== 'receiver') return false;
        if (!activeTransferId || !activeManifest || !global.TransferJournal) {
            journalSaveFailed = true;
            return false;
        }
        const now = Date.now();
        if (!force && now - journalSaveAt < 1200) return !journalSaveFailed;
        try {
            const saved = await global.TransferJournal.saveTransfer({
                transferId: activeTransferId,
                mode: 'swarm',
                fileName: activeManifest.fileName,
                files: activeManifest.files || [{
                    fileName: activeManifest.fileName,
                    relativePath: activeManifest.fileName,
                    originalSize: activeManifest.totalSize,
                    size: activeManifest.totalSize
                }],
                totalSize: activeManifest.totalSize,
                chunkSize: activeManifest.chunkSize,
                totalChunks: activeManifest.totalChunks,
                fileSha256: activeManifest.fileSha256,
                state: transferState,
                completedBitmap: global.TransferJournal.encodeBitmap(haveBits || new Uint8Array(0)),
                completedChunks: uniqueHaveCount,
                cachedBitmap: global.TransferJournal.encodeBitmap(encHaveBits || new Uint8Array(0)),
                opfsName: activeOutputStore && activeOutputStore.opfsName ? activeOutputStore.opfsName : null,
                encCacheName: activeEncCache && activeEncCache.opfsName ? activeEncCache.opfsName : null,
                chunksFromSender,
                chunksFromPeers,
                completedAt: transferState === STATES.COMPLETED ? now : undefined
            });
            if (saved) {
                journalSaveAt = now;
                journalSaveFailed = false;
                return true;
            }
            throw new Error('Browser storage did not save transfer progress.');
        } catch (err) {
            journalSaveFailed = true;
            console.error('[OmniDrop] Transfer progress could not be saved:', err);
            setReceiverStatus(`[${transferState}] Progress could not be saved; this transfer may not resume after reload.`);
            return false;
        }
    }

    function togglePause() {
        if (currentRole !== 'receiver' || !activeManifest) return;
        if (transferState === STATES.PAUSED) {
            pauseRequested = false;
            setTransferState(STATES.TRANSFERRING);
            setReceiverStatus(`[${transferState}] Resuming from ${uniqueHaveCount}/${activeManifest.totalChunks} verified chunks...`);
            scheduleRequests();
        } else if (transferState === STATES.TRANSFERRING || transferState === STATES.RECONNECTING) {
            pauseRequested = true;
            for (const [idx, slot] of inFlight.entries()) {
                if (slot.state === 'requested') inFlight.delete(idx);
            }
            if (!getProcessingCount()) {
                finishPauseIfIdle();
            } else {
                setReceiverStatus(`[${transferState}] Pause requested; finishing ${getProcessingCount()} in-flight chunk(s).`);
            }
        }
    }

    function finishPauseIfIdle() {
        if (!pauseRequested || getProcessingCount() > 0) return false;
        setTransferState(STATES.PAUSED);
        setReceiverStatus(`[${transferState}] Paused at ${uniqueHaveCount}/${activeManifest.totalChunks} verified chunks. Temporary copy kept for resume.`);
        persistSwarmJournal(true);
        return true;
    }
    const diagLog = global.Connectivity ? global.Connectivity.createDiagnosticLog() : null;
    const overallQuality = global.Connectivity ? global.Connectivity.createQualityTracker() : null;

    function logDiag(level, category, message, details) {
        if (diagLog) diagLog.add(level, category, message, details);
    }

    function getSignalingStatusText() {
        const el = document.getElementById(currentRole === 'sender' ? 'wan-sender-status' : 'wan-receiver-status');
        return el ? (el.textContent || el.innerText || '') : '';
    }

    function getDiagnosticsReport() {
        if (!global.Connectivity) return null;
        const openPeers = Array.from(peers.values());
        const connectedPeers = openPeers.filter((p) => p.dc && p.dc.readyState === 'open');
        const iceSample = openPeers.find((p) => p.iceDiag) ? openPeers.find((p) => p.iceDiag).iceDiag.snapshot() : null;
        const route = global.TransferIntel ? global.TransferIntel.evaluateRouteDecision({
            openPeers: connectedPeers,
            turnConfigured: !!(serverDiagnostics && serverDiagnostics.turnConfigured),
            stunConfigured: !!(serverDiagnostics && serverDiagnostics.stunConfigured),
            forwardingEnabled,
            chunksFromPeers,
            concurrency: global.TransferIntel.recommendConcurrency(connectedPeers, MAX_IN_FLIGHT_PER_PEER),
            retryCount: transferRetryCount,
            reconnectCount: totalReconnects,
            fallbackReason: totalReconnects
                ? `Signaling reconnect was attempted ${totalReconnects} time(s) during this transfer.`
                : null,
            measuredThroughputBytesPerSec: overallQuality && overallQuality.snapshot().bytesPerSec > 0
                ? overallQuality.snapshot().bytesPerSec
                : null,
            storageCheck: null
        }) : null;
        return global.Connectivity.compileReport({
            mode: 'signaling',
            serverConfig: serverDiagnostics || {},
            wsState: ws ? (ws.readyState === WebSocket.OPEN ? 'open' : 'closed') : 'closed',
            signalingStatus: getSignalingStatusText(),
            peers: openPeers,
            ice: iceSample,
            quality: overallQuality ? overallQuality.snapshot() : null,
            route,
            log: diagLog ? diagLog.list() : []
        });
    }

    function renderDiagnosticsPanel() {
        const panel = document.getElementById('wan-diagnostics-panel');
        if (!panel || panel.style.display === 'none') return;
        const report = getDiagnosticsReport();
        if (!report) {
            panel.textContent = 'Diagnostics module unavailable.';
            return;
        }
        const lines = [
            `Route: ${report.routeDecision ? report.routeDecision.explanation : '—'}`,
            `Signaling: ${report.signaling.state} • STUN: ${report.serverConfig.stunConfigured ? 'configured' : 'none'} • TURN: ${report.serverConfig.turnEphemeral ? 'ephemeral' : (report.serverConfig.turnConfigured ? 'configured' : 'none')}`,
            `Measured speed: ${report.measuredQuality && report.measuredQuality.bytesPerSec ? global.WanSwarm.formatBytes(report.measuredQuality.bytesPerSec) + '/s' : '—'}`,
            '',
            'Peers (measured RTT / throughput / errors / timeouts):'
        ];
        if (report.peers.length === 0) {
            lines.push('  No peers connected.');
        } else {
            for (const p of report.peers) {
                lines.push(`  ${p.id} • ${p.role} • ${p.pathType} • RTT ${global.Connectivity.formatLatency(p.rttMs)} • ${formatBytes(p.bytesPerSec || 0)}/s • ping loss ${global.Connectivity.formatLoss(p.pingLossPct)} • errors ${p.failedRequestCount || 0} • timeouts ${p.timeoutCount || 0}`);
            }
        }
        if (report.iceGathering) {
            const c = report.iceGathering.candidates;
            lines.push(`ICE: ${report.iceGathering.gatheringState}, ${report.iceGathering.gatheringMs ?? '—'} ms (host ${c.host}, srflx ${c.srflx}, relay ${c.relay})`);
        }
        if (report.problems.length > 0) {
            lines.push('', 'Detected issues:');
            for (const problem of report.problems) lines.push('  • ' + problem);
        }
        if (report.log.length > 0) {
            lines.push('', 'Recent events:');
            for (const entry of report.log.slice(-10)) {
                lines.push(`  [${entry.at.slice(11, 19)}] ${entry.level}: ${entry.message}`);
            }
        }
        panel.textContent = lines.join('\n');
    }

    function exportDiagnostics() {
        const report = getDiagnosticsReport();
        if (!report) return;
        const blob = new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = 'omnidrop-diagnostics.json';
        a.click();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
    }
    const inFlight = new Map(); // chunkIndex -> { peerId, sentAt, lastActivityAt, state: 'requested'|'decrypting'|'writing' }
    const badChunkPeers = new Map(); // chunkIndex -> Set<peerId>
    const chunkFailures = new Map(); // chunkIndex -> consecutive failure count
    const chunkRetryAfter = new Map(); // chunkIndex -> next eligible request time

    // --- Crypto / Encoding Helpers ---

    function generateJoinCode() {
        // Unbiased rejection sampling (32-char alphabet from 256 possible byte values)
        const maxValid = 256 - (256 % UNAMBIGUOUS_CHARS.length);
        const array = new Uint8Array(6);
        let code = '';
        for (let i = 0; i < 6; i++) {
            do {
                crypto.getRandomValues(array.subarray(i, i + 1));
            } while (array[i] >= maxValid);
            if (i === 3) code += '-';
            code += UNAMBIGUOUS_CHARS[array[i] % UNAMBIGUOUS_CHARS.length];
        }
        return code;
    }

    function normalizeCode(code) {
        return (code || '').trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
    }

    function generateBase64UrlSecret() {
        const bytes = new Uint8Array(32);
        crypto.getRandomValues(bytes);
        return uint8ToBase64Url(bytes);
    }

    function uint8ToBase64(bytes) {
        let binary = '';
        for (let i = 0; i < bytes.length; i++) {
            binary += String.fromCharCode(bytes[i]);
        }
        return btoa(binary);
    }

    function uint8ToBase64Url(bytes) {
        return uint8ToBase64(bytes).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
    }

    function base64ToUint8(b64) {
        return Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
    }

    async function sha256Hex(bufferOrString) {
        const bytes = typeof bufferOrString === 'string'
            ? new TextEncoder().encode(bufferOrString)
            : bufferOrString;
        const hashBuffer = await crypto.subtle.digest('SHA-256', bytes);
        return Array.from(new Uint8Array(hashBuffer))
            .map((b) => b.toString(16).padStart(2, '0'))
            .join('');
    }

    /**
     * Zero-knowledge room authorization: derive the signaling room identifier from the
     * 256-bit shared secret, NOT the 6-character human-readable code. The server never
     * sees the secret; guessing a room requires 2^256 work instead of ~2^30.
     */
    async function computeRoomHash(secret) {
        const key = (secret || '').trim();
        if (!/^[A-Za-z0-9_-]{43}$/.test(key)) {
            throw new Error('A valid 256-bit share key is required to join a signaling room.');
        }
        return sha256Hex('OmniDrop:v2:room:' + key);
    }

    function formatBytes(bytes) {
        if (!bytes || bytes <= 0) return '0 B';
        const k = 1024;
        const sizes = ['B', 'KB', 'MB', 'GB'];
        const i = Math.floor(Math.log(bytes) / Math.log(k));
        return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
    }

    function encodeBitfield(bits) {
        const byteLen = Math.ceil(bits.length / 8);
        const packed = new Uint8Array(byteLen);
        for (let i = 0; i < bits.length; i++) {
            if (bits[i]) {
                packed[i >> 3] |= (1 << (i & 7));
            }
        }
        return uint8ToBase64(packed);
    }

    function decodeBitfield(b64, totalChunks) {
        const out = new Uint8Array(totalChunks);
        if (!b64) return out;
        const packed = base64ToUint8(b64);
        for (let i = 0; i < totalChunks; i++) {
            if ((packed[i >> 3] & (1 << (i & 7))) !== 0) {
                out[i] = 1;
            }
        }
        return out;
    }

    function encodeChunkFrame(index, encryptedBuffer) {
        const encBytes = new Uint8Array(encryptedBuffer);
        const frame = new Uint8Array(5 + encBytes.byteLength);
        frame[0] = MSG_CHUNK_DATA;
        const view = new DataView(frame.buffer);
        view.setUint32(1, index, false);
        frame.set(encBytes, 5);
        return frame.buffer;
    }

    function decodeChunkFrame(buffer) {
        if (buffer.byteLength < 5) return null;
        const view = new DataView(buffer);
        const msgType = view.getUint8(0);
        if (msgType !== MSG_CHUNK_DATA) return null;
        const index = view.getUint32(1, false);
        const encrypted = buffer.slice(5);
        return { index, encrypted };
    }

    function showToast(msg) {
        const toast = document.getElementById('toast');
        if (!toast) return;
        toast.innerText = msg;
        toast.classList.add('show');
        setTimeout(() => toast.classList.remove('show'), 2000);
    }

    function setSenderStatus(text, state) {
        const el = document.getElementById('wan-sender-status');
        if (el) {
            if (state && (currentRole === 'sender' || !currentRole)) setTransferState(state);
            const visibleState = state || (currentRole === 'sender' ? transferState : STATES.QUEUED);
            const formatted = text.startsWith(`[${visibleState}]`) ? text : `[${visibleState}] ${text}`;
            el.setAttribute('data-transfer-state', visibleState);
            if (el.textContent !== formatted) el.textContent = formatted;
        } else {
            console.warn('[OmniDrop] Missing #wan-sender-status element for:', text);
        }
    }

    function setSenderQueuedStatus(text, state) {
        if (currentRole === 'sender' && !cancelled) return false;
        setSenderStatus(text, state || STATES.QUEUED);
        return true;
    }

    function setReceiverStatus(text) {
        const el = document.getElementById('wan-receiver-status');
        if (el) {
            const warning = text.includes('resume after reload') ? '' : journalSaveFailed
                ? ' Progress could not be saved; this transfer may not resume after reload.'
                : activeOutputStore && activeOutputStore.mode !== 'opfs'
                    ? ' Temporary storage is in memory; this transfer cannot resume after reload.'
                    : '';
            el.setAttribute('data-transfer-state', transferState);
            const formatted = text + warning;
            if (el.textContent !== formatted) el.textContent = formatted;
        }
    }

    function updateReceiverProgress(percent, statsText) {
        const container = document.getElementById('wan-progress-container');
        const fill = document.getElementById('wan-progress-fill');
        const stats = document.getElementById('wan-receiver-stats');
        if (container) container.style.display = 'block';
        const safePercent = Math.max(0, Math.min(100, percent));
        if (container) {
            container.setAttribute('aria-valuenow', String(safePercent));
            container.setAttribute('aria-valuetext', `${safePercent} percent complete`);
        }
        if (fill) fill.style.width = `${safePercent}%`;
        if (stats && statsText !== undefined) stats.innerText = statsText;
    }

    // --- Worker Management ---

    async function initCryptoWorker(secretBase64, baseIVBytes) {
        terminateCryptoWorker();
        cryptoWorker = new Worker('/js/crypto-worker.js?v=20261227b');
        workerReady = false;

        return new Promise((resolve, reject) => {
            let initResolve = resolve;
            let initReject = reject;

            cryptoWorker.onmessage = (e) => {
                const { type, payload } = e.data || {};
                if (type === 'ready') {
                    workerReady = true;
                    if (initResolve) {
                        const r = initResolve;
                        initResolve = null;
                        initReject = null;
                        r();
                    }
                    return;
                }
                if (type === 'chunk-encrypted' || type === 'chunk-decrypted') {
                    const pending = workerPending.get(payload.requestId);
                    if (pending) {
                        workerPending.delete(payload.requestId);
                        pending.resolve(payload);
                    }
                    return;
                }
                if (type === 'error') {
                    const err = new Error((payload && payload.message) || 'Crypto worker error');
                    if (payload && payload.requestId !== null && payload.requestId !== undefined) {
                        const pending = workerPending.get(payload.requestId);
                        if (pending) {
                            workerPending.delete(payload.requestId);
                            pending.reject(err);
                            return;
                        }
                    }
                    if (initReject) {
                        const r = initReject;
                        initResolve = null;
                        initReject = null;
                        r(err);
                    } else {
                        for (const p of workerPending.values()) p.reject(err);
                        workerPending.clear();
                    }
                }
            };

            cryptoWorker.onerror = (ev) => {
                const err = new Error(ev.message || 'Failed to start crypto worker.');
                if (initReject) {
                    const r = initReject;
                    initResolve = null;
                    initReject = null;
                    r(err);
                }
            };

            cryptoWorker.postMessage({
                type: 'init',
                payload: { secretBase64, baseIV: baseIVBytes }
            });
        });
    }

    function workerEncryptChunk(plaintextBuffer, index) {
        if (!cryptoWorker || !workerReady) {
            return Promise.reject(new Error('Crypto worker is not ready.'));
        }
        const requestId = ++workerSeq;
        return new Promise((resolve, reject) => {
            workerPending.set(requestId, { resolve, reject });
            cryptoWorker.postMessage(
                { type: 'encrypt-chunk', payload: { chunk: plaintextBuffer, index, requestId } },
                [plaintextBuffer]
            );
        });
    }

    function workerDecryptChunk(encryptedBuffer, index, expectedHash) {
        if (!cryptoWorker || !workerReady) {
            return Promise.reject(new Error('Crypto worker is not ready.'));
        }
        const requestId = ++workerSeq;
        return new Promise((resolve, reject) => {
            workerPending.set(requestId, { resolve, reject });
            cryptoWorker.postMessage(
                { type: 'decrypt-chunk', payload: { chunk: encryptedBuffer, index, expectedHash, requestId } },
                [encryptedBuffer]
            );
        });
    }

    function terminateCryptoWorker() {
        for (const p of workerPending.values()) {
            p.reject(new Error('Transfer stopped.'));
        }
        workerPending.clear();
        if (cryptoWorker) {
            cryptoWorker.terminate();
            cryptoWorker = null;
        }
        workerReady = false;
    }

    // --- ICE Config ---

    async function loadIceConfig(roomHash) {
        try {
            const url = roomHash
                ? '/api/ice-config?roomHash=' + encodeURIComponent(roomHash)
                : '/api/ice-config';
            const res = await fetch(url, { cache: 'no-store' });
            if (res.ok) {
                const data = await res.json();
                if (Array.isArray(data.iceServers)) {
                    iceServers = data.iceServers;
                    const hasStun = iceServers.some((s) => Array.isArray(s.urls) ? s.urls.some((u) => u.startsWith('stun:')) : String(s.urls || '').startsWith('stun:'));
                    const hasTurn = iceServers.some((s) => Array.isArray(s.urls) ? s.urls.some((u) => u.startsWith('turn')) : String(s.urls || '').startsWith('turn'));
                    serverDiagnostics = {
                        stunConfigured: hasStun,
                        turnConfigured: hasTurn,
                        turnEphemeral: !!data.turnEphemeral,
                        turnCredentialTtlSeconds: data.turnCredentialTtlSeconds ?? null
                    };
                    logDiag('info', 'ice-config', 'Loaded ICE configuration', {
                        hasStun, hasTurn, ephemeral: !!data.turnEphemeral,
                        serverCount: iceServers.length
                    });
                    if (!hasStun && !hasTurn) {
                        logDiag('warn', 'connectivity', global.Connectivity.explainFailure('NO_ICE_SERVERS'));
                    } else if (!hasTurn) {
                        logDiag('warn', 'connectivity', global.Connectivity.explainFailure('NO_TURN_RELAY'));
                    }
                    const diagRes = await fetch('/api/diagnostics', { cache: 'no-store' });
                    if (diagRes.ok) {
                        const diagData = await diagRes.json();
                        serverDiagnostics = { ...serverDiagnostics, ...diagData };
                    }
                    return;
                }
            }
        } catch (_) {
            // Offline or unreachable config endpoint; local host ICE candidates still work
        }
        iceServers = [];
        serverDiagnostics = { stunConfigured: false, turnConfigured: false, turnEphemeral: false };
        logDiag('warn', 'ice-config', 'ICE config unavailable; falling back to host candidates');
    }

    // --- Cleanup ---

    async function cleanupStores(preserveFiles) {
        if (activeOutputStore) {
            const s = activeOutputStore;
            activeOutputStore = null;
            await (preserveFiles ? s.suspend() : s.cleanup());
        }
        for (const store of auxiliaryOutputStores) {
            await store.cleanup();
        }
        auxiliaryOutputStores.clear();
        if (activeEncCache) {
            const c = activeEncCache;
            activeEncCache = null;
            await (preserveFiles ? c.suspend() : c.cleanup());
        }
        if (window.FileStore) {
            window.FileStore.clearAllObjectUrls();
        }
    }

    async function stopSession(silent, preserveFiles) {
        cancelled = true;
        pauseRequested = false;
        setTransferState(STATES.CANCELLED);
        if (retryTimer) {
            clearInterval(retryTimer);
            retryTimer = null;
        }
        if (statsTimer) {
            clearInterval(statsTimer);
            statsTimer = null;
        }
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = null;
        }
        if (pingTimer) {
            clearInterval(pingTimer);
            pingTimer = null;
        }
        reconnectAttempts = 0;
        totalReconnects = 0;
        transferRetryCount = 0;
        resumedChunkCount = 0;
        for (const peer of peers.values()) {
            closePeer(peer);
        }
        peers.clear();
        inFlight.clear();
        badChunkPeers.clear();
        chunkFailures.clear();
        chunkRetryAfter.clear();
        senderEncCache.clear();
        senderEncryptInFlight.clear();
        if (ws) {
            try { ws.close(); } catch (_) {}
            ws = null;
        }
        terminateCryptoWorker();
        const stoppedTransferId = activeTransferId;
        await cleanupStores(!!preserveFiles);
        if (!preserveFiles && !silent && currentRole === 'receiver' && stoppedTransferId && global.TransferJournal) {
            const deleted = await global.TransferJournal.deleteTransfer(stoppedTransferId);
            if (!deleted) console.warn('[OmniDrop] Could not remove the cancelled transfer journal entry.');
        }

        myPeerId = null;
        activeManifest = null;
        activeTransferId = null;
        activeFile = null;
        encHaveBits = null;
        haveBits = null;
        uniqueHaveCount = 0;
        isFinalizing = false;
        isSeeding = false;
        transferFailed = false;
        chunksFromSender = 0;
        chunksFromPeers = 0;
        chunksSentCount = 0;
        chunksForwardedCount = 0;
        duplicatesIgnored = 0;
        bytesDownloaded = 0;

        renderPeerList();
        const saveActions = document.getElementById('wan-save-actions');
        if (saveActions) saveActions.remove();

        if (!silent) {
            if (currentRole === 'sender') {
                setSenderStatus('Room closed. Select a file to start a new share.', STATES.CANCELLED);
                const details = document.getElementById('wan-sender-details');
                if (details) details.style.display = 'none';
            } else {
                setReceiverStatus('Transfer cancelled.');
            }
        }
    }

    function closePeer(peer) {
        peer.closed = true;
        peer.sendQueue.length = 0;
        if (peer.pendingRequests) peer.pendingRequests.clear();
        if (peer.pendingIceCandidates) peer.pendingIceCandidates.length = 0;
        if (peer.pendingHave) peer.pendingHave.clear();
        if (peer.pingTimer) {
            clearInterval(peer.pingTimer);
            peer.pingTimer = null;
        }
        if (peer.dc) {
            try { peer.dc.close(); } catch (_) {}
            peer.dc = null;
        }
        if (peer.pc) {
            try { peer.pc.close(); } catch (_) {}
            peer.pc = null;
        }
    }

    // --- Sender Flow ---

    async function prepareSenderBundle(files, compressionEnabled) {
        const parts = [];
        const entries = [];
        const compressionNotes = [];
        let offset = 0;
        const originalSize = files.reduce((total, file) => total + file.size, 0);

        for (const file of files) {
            const fileSha256 = await hashBlobSha256(file);
            let payload = file;
            let compression = null;
            if (compressionEnabled && global.TransferQueue.isCompressionEligible(file.name, file.type)) {
                if (typeof CompressionStream === 'function') {
                    try {
                        const compressed = await new Response(
                            file.stream().pipeThrough(new CompressionStream('gzip'))
                        ).blob();
                        if (compressed.size < file.size) {
                            payload = compressed;
                            compression = 'gzip';
                        } else {
                            compressionNotes.push(`${file.name}: gzip was not smaller`);
                        }
                    } catch (err) {
                        console.warn(`[OmniDrop] Compression failed for ${file.name}; sending original bytes.`, err);
                        compressionNotes.push(`${file.name}: gzip failed; original sent`);
                    }
                } else {
                    compressionNotes.push(`${file.name}: gzip unavailable; original sent`);
                }
            }

            const entry = {
                fileName: file.name || 'shared-file',
                relativePath: file.webkitRelativePath || file.name || 'shared-file',
                mimeType: file.type || 'application/octet-stream',
                offset,
                size: payload.size,
                originalSize: file.size,
                fileSha256,
                compression
            };
            entries.push(entry);
            parts.push(payload);
            offset += payload.size;
        }

        return {
            file: new Blob(parts, { type: 'application/octet-stream' }),
            files: entries,
            originalSize,
            compressionNotes
        };
    }

    async function hashBlobSha256(blob) {
        if (!window.Sha256Stream || !blob || typeof blob.stream !== 'function') {
            throw new Error('Streaming SHA-256 is unavailable; file integrity cannot be prepared.');
        }
        const hasher = new window.Sha256Stream();
        const reader = blob.stream().getReader();
        try {
            while (true) {
                const { done, value } = await reader.read();
                if (done) break;
                hasher.update(value);
            }
        } finally {
            reader.releaseLock();
        }
        return hasher.hex();
    }

    async function startSenderFlow(fileSelection, compressionEnabled) {
        if (!window.crypto || !window.crypto.subtle) {
            setSenderStatus('Web Crypto unavailable. Open over localhost or HTTPS.', STATES.FAILED);
            return false;
        }
        if (senderStarting || (currentRole && !cancelled)) {
            setSenderStatus('Stop the active transfer before starting another queued batch.');
            return false;
        }
        const files = Array.from(Array.isArray(fileSelection) ? fileSelection : [fileSelection]).filter(Boolean);
        if (!files.length) {
            setSenderStatus('Choose at least one file to share.', STATES.QUEUED);
            return false;
        }

        senderStarting = true;
        try {
            await stopSession(true);
        } catch (err) {
            senderStarting = false;
            setSenderStatus('Could not prepare the share: ' + ((err && err.message) || err), STATES.FAILED);
            return false;
        }
        cancelled = false;
        currentRole = 'sender';
        activeCode = generateJoinCode();
        activeSecret = generateBase64UrlSecret();
        setSenderStatus('Preparing selected files and verifying their hashes...', STATES.VERIFYING);

        const baseIVBytes = new Uint8Array(12);
        crypto.getRandomValues(baseIVBytes);

        const codeDisplay = document.getElementById('wan-code-display');
        const keyDisplay = document.getElementById('wan-key-display');
        const shareUrlInput = document.getElementById('wan-share-url');
        const senderDetails = document.getElementById('wan-sender-details');
        const senderFileName = document.getElementById('wan-file-name');
        const senderFileSize = document.getElementById('wan-file-size');
        const qrCanvas = document.getElementById('wan-qr-canvas');

        try {
            const roomHash = await computeRoomHash(activeSecret);
            if (cancelled) return false;
            activeRoomHash = roomHash;
            const bundle = await prepareSenderBundle(files, !!compressionEnabled);
            if (cancelled) return false;
            const fileName = bundle.files.length === 1 ? bundle.files[0].fileName : `${bundle.files.length} files`;
            const mimeType = bundle.files.length === 1 ? bundle.files[0].mimeType : 'application/octet-stream';
            const shareUrl = `${window.location.origin}/#code=${encodeURIComponent(activeCode)}&key=${encodeURIComponent(activeSecret)}`;
            if (codeDisplay) codeDisplay.innerText = activeCode;
            if (keyDisplay) keyDisplay.innerText = activeSecret;
            if (shareUrlInput) shareUrlInput.value = shareUrl;
            if (senderFileName) senderFileName.innerText = fileName;
            if (senderFileSize) {
                const compressionText = bundle.file.size < bundle.originalSize
                    ? ` (${formatBytes(bundle.originalSize)} before compression)`
                    : '';
                senderFileSize.innerText = `${formatBytes(bundle.file.size)}${compressionText}`;
            }
            if (senderDetails) senderDetails.style.display = 'block';
            if (qrCanvas && window.QRCodeMini) {
                window.QRCodeMini.drawCanvas(shareUrl, qrCanvas, { scale: 4, margin: 2 });
            }

            activeFile = bundle.file;
            setSenderStatus(bundle.compressionNotes.length
                ? `Preparing ${fileName}. ${bundle.compressionNotes.join('; ')}`
                : `Preparing encrypted chunk index for ${fileName}...`, STATES.VERIFYING);
            await initCryptoWorker(activeSecret, baseIVBytes);
            if (cancelled) return false;

            const totalChunks = bundle.file.size === 0 ? 0 : Math.ceil(bundle.file.size / CHUNK_SIZE);
            const chunkHashes = new Array(totalChunks);

            // Lazily hash slices one at a time without loading the whole file into heap RAM
            for (let i = 0; i < totalChunks; i++) {
                if (cancelled) return false;
                const start = i * CHUNK_SIZE;
                const end = Math.min(start + CHUNK_SIZE, bundle.file.size);
                const sliceBuf = await bundle.file.slice(start, end).arrayBuffer();
                chunkHashes[i] = await sha256Hex(sliceBuf);
                if (i > 0 && i % 64 === 0) {
                    setSenderStatus(`Hashing chunk ${i} of ${totalChunks}...`);
                }
            }

            // True full-file SHA-256 for every size, streamed in bounded slices (O(1) RAM)
            let fileSha256;
            if (window.Sha256Stream) {
                const hasher = new window.Sha256Stream();
                const reader = bundle.file.stream().getReader();
                try {
                    while (true) {
                        const { done, value } = await reader.read();
                        if (done) break;
                        for (let off = 0; off + (1 << 20) <= value.length; off += (1 << 20)) {
                            hasher.update(value.subarray(off, off + (1 << 20)));
                        }
                        const rest = value.length % (1 << 20);
                        if (rest > 0) hasher.update(value.subarray(value.length - rest));
                    }
                } finally {
                    reader.releaseLock();
                }
                fileSha256 = hasher.hex();
            } else {
                throw new Error('Streaming SHA-256 unavailable; file integrity cannot be prepared.');
            }
            if (cancelled) return false;

            console.log('[OmniDrop] Sender manifest ready', {
                fileName,
                totalSize: bundle.file.size,
                chunkSize: CHUNK_SIZE,
                totalChunks,
                fileSha256
            });

            activeManifest = {
                fileName,
                mimeType,
                files: bundle.files,
                originalSize: bundle.originalSize,
                totalSize: bundle.file.size,
                chunkSize: CHUNK_SIZE,
                totalChunks,
                baseIV: uint8ToBase64(baseIVBytes),
                fileSha256,
                chunkHashes
            };

            haveBits = new Uint8Array(totalChunks).fill(1);
            uniqueHaveCount = totalChunks;
            isSeeding = true;

            await loadIceConfig(activeRoomHash);
            if (cancelled) return false;
            connectSignaling(activeRoomHash, 'sender', {
                fileName: activeManifest.fileName,
                fileSize: activeManifest.totalSize,
                fileCount: activeManifest.files.length
            });
            startPeriodicTimers();
            const compressionText = bundle.compressionNotes.length
                ? ` ${bundle.compressionNotes.join('; ')}`
                : '';
            setSenderStatus(`Ready! Sharing ${fileName} (${bundle.files.length} file(s)). Waiting for receivers.${compressionText}`, STATES.CONNECTING);
            return true;
        } catch (err) {
            const message = (err && (err.message || err.name)) || String(err);
            try {
                await stopSession(true);
            } catch (cleanupErr) {
                console.error('[OmniDrop] Could not clean up the failed sender setup:', cleanupErr);
            }
            setSenderStatus('Failed to prepare the share: ' + message, STATES.FAILED);
            return false;
        } finally {
            senderStarting = false;
        }
    }

    // --- Receiver Flow ---

    async function startReceiverFlow(code, manualKey) {
        if (!window.crypto || !window.crypto.subtle) {
            setReceiverStatus('Web Crypto unavailable. Open over localhost or HTTPS.');
            return;
        }

        const cleanCode = normalizeCode(code);
        if (cleanCode.length < 4) {
            setReceiverStatus('Please enter a valid 6-character room code.');
            return;
        }

        const key = (manualKey || activeSecret || '').trim();
        if (!key) {
            const keyGroup = document.getElementById('wan-key-group');
            if (keyGroup) keyGroup.style.display = 'block';
            setReceiverStatus('Please enter the Decryption Key from the sender (or open the full QR/share link).');
            return;
        }

        if (currentRole === 'receiver' && activeManifest && activeTransferId) {
            await persistSwarmJournal(true);
        }
        await stopSession(true, true);
        cancelled = false;
        pauseRequested = false;
        setTransferState(STATES.QUEUED);
        setTransferState(STATES.CONNECTING);
        currentRole = 'receiver';
        activeCode = cleanCode.length === 6 ? `${cleanCode.slice(0, 3)}-${cleanCode.slice(3)}` : code.trim().toUpperCase();
        activeSecret = key;
        try {
            activeRoomHash = await computeRoomHash(activeSecret);
        } catch (err) {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] The decryption key is invalid or could not be checked.`);
            return;
        }
        downloadStartedAt = Date.now();
        bytesDownloaded = 0;

        const btnCancel = document.getElementById('btn-wan-cancel');
        const btnRetry = document.getElementById('btn-wan-retry');
        if (btnCancel) btnCancel.style.display = 'inline-flex';
        if (btnRetry) btnRetry.style.display = 'none';

        updateReceiverProgress(0, 'Connecting to signaling room...');
        setReceiverStatus(`Joining room ${activeCode}...`);

        await loadIceConfig(activeRoomHash);
        connectSignaling(activeRoomHash, 'receiver', {});
        startPeriodicTimers();
    }

    // --- Signaling WebSocket ---

    function connectSignaling(roomHash, role, meta) {
        if (ws) {
            try { ws.close(); } catch (_) {}
        }

        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const socket = new WebSocket(`${protocol}//${window.location.host}/ws/signal`);
        ws = socket;

        socket.onopen = () => {
            if (ws !== socket) return;
            reconnectAttempts = 0;
            logDiag('info', 'signaling', 'Signaling WebSocket connected');
            if (role === 'receiver' && !activeManifest && transferState === STATES.RECONNECTING) {
                setTransferState(STATES.CONNECTING);
                setReceiverStatus(`[${transferState}] Reconnected; waiting for the sender.`);
            }
            sendSignal({
                type: 'join-room',
                roomHash,
                role,
                meta: meta || {}
            });
        };

        socket.onmessage = async (event) => {
            if (cancelled || ws !== socket) return;
            let msg;
            try {
                msg = JSON.parse(event.data);
            } catch (_) {
                return;
            }

            if (msg.type === 'welcome') {
                myPeerId = msg.peerId;
                const existing = Array.isArray(msg.peers) ? msg.peers : [];
                if (role === 'sender') {
                    setSenderStatus(existing.length > 0
                        ? `Connected! Negotiating with ${existing.length} peer(s)...`
                        : 'Room open. Share the code or QR link to start sending.', STATES.CONNECTING);
                } else {
                    setReceiverStatus(existing.length > 0
                        ? `Joined room. Connecting to ${existing.length} peer(s)...`
                        : 'Waiting for sender to join this room...');
                }
                for (const info of existing) {
                    maybeConnectToPeer(info.peerId, info.role, info.meta);
                }
                renderPeerList();
                return;
            }

            if (msg.type === 'peer-joined') {
                maybeConnectToPeer(msg.peerId, msg.role, msg.meta);
                renderPeerList();
                return;
            }

            if (msg.type === 'peer-left') {
                handlePeerLeft(msg.peerId);
                return;
            }

            if (msg.type === 'sdp-offer' || msg.type === 'sdp-answer' || msg.type === 'ice-candidate') {
                await handleWebRtcSignal(msg);
                return;
            }

            if (msg.type === 'error') {
                const errMsg = msg.message || msg.code || 'Signaling error';
                const code = (msg.code || '').toUpperCase();
                const explanation = code.includes('ROOM') || code.includes('AUTH') || code.includes('NOT_IN_ROOM')
                    ? global.Connectivity.explainFailure('ROOM_AUTH')
                    : errMsg;
                logDiag('error', 'signaling', explanation, { code: errMsg });
                if (role === 'sender') {
                    setSenderStatus(`Error: ${explanation}`, STATES.FAILED);
                } else {
                    setReceiverStatus(`Error: ${explanation}`);
                }
            }
        };

        socket.onerror = () => {
            if (ws !== socket) return;
            logDiag('warn', 'signaling', global.Connectivity.explainFailure('SIGNALING_CLOSED'));
            if (role === 'sender') {
                setSenderStatus('Signaling connection error; attempting to reconnect.', STATES.RECONNECTING);
            } else {
                setReceiverStatus('Signaling connection error.');
                const btnRetry = document.getElementById('btn-wan-retry');
                if (btnRetry) btnRetry.style.display = 'inline-flex';
            }
        };

        socket.onclose = (ev) => {
            if (cancelled || ws !== socket) return;
            ws = null;
            logDiag('warn', 'signaling', global.Connectivity.explainFailure('SIGNALING_CLOSED'), { code: ev && ev.code });
            if (role === 'receiver' && !isSeeding) {
                const btnRetry = document.getElementById('btn-wan-retry');
                if (btnRetry) btnRetry.style.display = 'inline-flex';
            }
            scheduleSignalingReconnect(roomHash, role, meta);
        };
    }

    function scheduleSignalingReconnect(roomHash, role, meta) {
        if (cancelled || !roomHash || reconnectTimer || reconnectAttempts >= 8) {
            if (reconnectAttempts >= 8 && role === 'receiver' && !isSeeding && !pauseRequested) {
                transferFailed = true;
                setTransferState(STATES.FAILED);
                const msg = 'Could not reconnect to the transfer room after several attempts. Check your connection and retry.';
                logDiag('error', 'signaling', msg);
                setReceiverStatus(`[${transferState}] ${msg}`);
                persistSwarmJournal(true);
            } else if (reconnectAttempts >= 8 && role === 'sender') {
                setSenderStatus('Signaling could not reconnect after several attempts. Existing peer connections may continue, but new peers cannot join.', STATES.FAILED);
            }
            return;
        }
        const delay = Math.min(15000, 750 * Math.pow(2, reconnectAttempts)) + Math.floor(Math.random() * 400);
        reconnectAttempts++;
        totalReconnects++;
        if (role === 'sender') {
            setSenderStatus(`Signaling disconnected. Reconnecting in ${Math.ceil(delay / 1000)}s...`, STATES.RECONNECTING);
        } else if (!isSeeding) {
            if (!pauseRequested && transferState !== STATES.VERIFYING) {
                setTransferState(STATES.RECONNECTING);
            }
            setReceiverStatus(`[${transferState}] Signaling disconnected. Reconnecting in ${Math.ceil(delay / 1000)}s...`);
        }
        reconnectTimer = setTimeout(() => {
            reconnectTimer = null;
            if (!cancelled && activeRoomHash === roomHash && currentRole === role) {
                connectSignaling(roomHash, role, meta);
            }
        }, delay);
    }

    function sendSignal(obj) {
        if (ws && ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify(obj));
        }
    }

    // --- WebRTC Negotiation (Deterministic Polite/Impolite Glare Handling) ---

    function shortPeerId(peerId) {
        return (peerId || '').slice(0, 6);
    }

    function getPeerRequestedCount(peerId) {
        let count = 0;
        for (const slot of inFlight.values()) {
            if (slot.peerId === peerId && slot.state === 'requested') {
                count++;
            }
        }
        return count;
    }

    function getProcessingCount() {
        let count = 0;
        for (const slot of inFlight.values()) {
            if (slot.state === 'decrypting' || slot.state === 'writing') {
                count++;
            }
        }
        return count;
    }

    function maybeConnectToPeer(remotePeerId, remoteRole, meta) {
        if (!myPeerId || !remotePeerId || remotePeerId === myPeerId) return;
        const existing = peers.get(remotePeerId);
        if (existing) {
            if (remoteRole === 'sender' && existing.role !== 'sender') {
                existing.role = 'sender';
                existing.completed = true;
            }
            return;
        }

        // Avoid sender-to-sender mesh edges; cap active connections per role
        const maxPeers = currentRole === 'sender' ? MAX_SENDER_PEERS : MAX_LEECHER_PEERS;
        if (peers.size >= maxPeers) return;

        const polite = myPeerId < remotePeerId;
        const initiator = !polite;
        console.log(`[OmniDrop] Connecting to peer ${shortPeerId(remotePeerId)} (role=${remoteRole || 'receiver'}, polite=${polite}, initiator=${initiator})`);

        const pc = new RTCPeerConnection({ iceServers });
        const iceDiag = global.Connectivity ? global.Connectivity.createIceDiagnostics((snap) => {
            if (snap.failureReason && snap.iceConnectionState === 'failed') {
                logDiag('error', 'ice', snap.failureReason, { peerId: shortPeerId(remotePeerId) });
            }
            renderDiagnosticsPanel();
        }) : null;
        const peer = {
            peerId: remotePeerId,
            role: remoteRole || 'receiver',
            meta: meta || {},
            pc,
            dc: null,
            polite,
            makingOffer: false,
            ignoreOffer: false,
            remoteBitfield: null,
            pendingBitfield: null,
            pendingHave: new Set(),
            pendingIceCandidates: [],
            signalChain: Promise.resolve(),
            pendingRequests: new Set(),
            lastDataAt: Date.now(),
            completed: remoteRole === 'sender',
            pathType: 'Connecting',
            rttMs: null,
            pingLossPct: null,
            failureCount: 0,
            requestCount: 0,
            failedRequestCount: 0,
            timeoutCount: 0,
            bytesPerSec: 0,
            quality: global.Connectivity ? global.Connectivity.createQualityTracker() : null,
            iceDiag,
            pingTimer: null,
            sendQueue: [],
            closed: false
        };
        if (iceDiag) iceDiag.attach(pc);
        peers.set(remotePeerId, peer);

        pc.onicecandidate = (e) => {
            if (e.candidate && !peer.closed) {
                sendSignal({
                    type: 'ice-candidate',
                    toPeerId: remotePeerId,
                    candidate: e.candidate
                });
            }
        };

        pc.oniceconnectionstatechange = () => {
            if (peer.closed) return;
            console.log(`[OmniDrop] Peer ${shortPeerId(remotePeerId)} iceConnectionState=${pc.iceConnectionState}`);
        };

        pc.onconnectionstatechange = () => {
            if (peer.closed) return;
            console.log(`[OmniDrop] Peer ${shortPeerId(remotePeerId)} connectionState=${pc.connectionState}`);
            if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
                handlePeerLeft(remotePeerId);
            }
            renderPeerList();
        };

        pc.ondatachannel = (e) => {
            console.log(`[OmniDrop] Peer ${shortPeerId(remotePeerId)} received DataChannel '${e.channel.label}'`);
            attachDataChannel(peer, e.channel);
        };

        if (initiator) {
            const dc = pc.createDataChannel('omnidrop-swarm', { ordered: true });
            attachDataChannel(peer, dc);
            negotiateOffer(peer);
        }
    }

    async function flushPendingIceCandidates(peer) {
        if (peer.closed || !peer.pc || !peer.pc.remoteDescription) return;
        while (peer.pendingIceCandidates.length > 0) {
            const candidate = peer.pendingIceCandidates.shift();
            try {
                await peer.pc.addIceCandidate(new RTCIceCandidate(candidate));
            } catch (err) {
                if (!peer.ignoreOffer) {
                    console.warn(`[OmniDrop] Peer ${shortPeerId(peer.peerId)} failed to add buffered ICE candidate:`, err);
                }
            }
        }
    }

    async function negotiateOffer(peer) {
        if (peer.closed || !peer.pc) return;
        try {
            peer.makingOffer = true;
            const offer = await peer.pc.createOffer();
            if (peer.closed) return;
            await peer.pc.setLocalDescription(offer);
            sendSignal({
                type: 'sdp-offer',
                toPeerId: peer.peerId,
                sdp: peer.pc.localDescription
            });
        } catch (err) {
            console.warn(`[OmniDrop] Peer ${shortPeerId(peer.peerId)} offer negotiation failed:`, err);
        } finally {
            peer.makingOffer = false;
        }
    }

    function handleWebRtcSignal(msg) {
        const fromPeerId = msg.fromPeerId;
        if (!fromPeerId) return Promise.resolve();

        let peer = peers.get(fromPeerId);
        if (!peer) {
            maybeConnectToPeer(fromPeerId, msg.role || 'receiver', msg.meta);
            peer = peers.get(fromPeerId);
            if (!peer) return Promise.resolve();
        } else if (msg.role === 'sender' && peer.role !== 'sender') {
            peer.role = 'sender';
            peer.completed = true;
        }

        // Serialize signal handling per peer so SDP and ICE candidates never race
        peer.signalChain = peer.signalChain.then(async () => {
            const pc = peer.pc;
            if (!pc || peer.closed) return;

            try {
                if (msg.type === 'sdp-offer') {
                    const offerCollision = peer.makingOffer || pc.signalingState !== 'stable';
                    peer.ignoreOffer = !peer.polite && offerCollision;
                    if (peer.ignoreOffer) {
                        console.log(`[OmniDrop] Peer ${shortPeerId(fromPeerId)} ignoring colliding offer (impolite)`);
                        return;
                    }

                    if (offerCollision) {
                        await pc.setLocalDescription({ type: 'rollback' });
                    }
                    await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
                    await flushPendingIceCandidates(peer);
                    const answer = await pc.createAnswer();
                    if (peer.closed) return;
                    await pc.setLocalDescription(answer);
                    sendSignal({
                        type: 'sdp-answer',
                        toPeerId: fromPeerId,
                        sdp: pc.localDescription
                    });
                } else if (msg.type === 'sdp-answer') {
                    if (pc.signalingState === 'have-local-offer') {
                        await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
                        await flushPendingIceCandidates(peer);
                    }
                } else if (msg.type === 'ice-candidate') {
                    if (!msg.candidate) return;
                    if (!pc.remoteDescription || !pc.remoteDescription.type) {
                        peer.pendingIceCandidates.push(msg.candidate);
                        return;
                    }
                    try {
                        await pc.addIceCandidate(new RTCIceCandidate(msg.candidate));
                    } catch (err) {
                        if (!peer.ignoreOffer) {
                            console.warn(`[OmniDrop] Peer ${shortPeerId(fromPeerId)} failed to add ICE candidate:`, err);
                        }
                    }
                }
            } catch (err) {
                console.warn(`[OmniDrop] Peer ${shortPeerId(fromPeerId)} signaling error (${msg.type}):`, err);
            }
        });

        return peer.signalChain;
    }

    function attachDataChannel(peer, dc) {
        peer.dc = dc;
        dc.binaryType = 'arraybuffer';
        dc.bufferedAmountLowThreshold = BUFFERED_LOW_THRESHOLD;

        dc.onopen = () => {
            if (peer.closed) return;
            peer.lastDataAt = Date.now();
            console.log(`[OmniDrop] Peer ${shortPeerId(peer.peerId)} DataChannel OPEN (role=${peer.role})`);
            if (currentRole === 'receiver' && activeManifest && !pauseRequested
                    && (transferState === STATES.CONNECTING || transferState === STATES.RECONNECTING)) {
                setTransferState(STATES.TRANSFERRING);
            }
            if (activeManifest) {
                sendJson(peer, { type: 'manifest', manifest: activeManifest });
            }
            if (haveBits) {
                sendJson(peer, { type: 'bitfield', bitfield: encodeBitfield(getAdvertisedHaveBits()) });
            }
            if (!peer.pingTimer) {
                const sendPing = () => {
                    if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') return;
                    const id = peer.quality ? peer.quality.nextPingId() : 0;
                    if (peer.quality) peer.quality.observePingSent(id, Date.now());
                    sendJson(peer, { type: 'diag-ping', id, t: Date.now() });
                };
                sendPing();
                peer.pingTimer = setInterval(sendPing, 3000);
            }
            updatePeerStats(peer);
            renderPeerList();
            renderDiagnosticsPanel();
            scheduleRequests();
        };

        dc.onbufferedamountlow = () => {
            drainSendQueue(peer);
        };

        dc.onmessage = (e) => {
            if (peer.closed) return;
            if (typeof e.data === 'string') {
                handleControlMessage(peer, e.data);
            } else if (e.data instanceof ArrayBuffer) {
                handleChunkBinaryMessage(peer, e.data);
            }
        };

        dc.onerror = (ev) => {
            console.warn(`[OmniDrop] Peer ${shortPeerId(peer.peerId)} DataChannel ERROR:`, (ev && ev.error) || ev);
        };

        dc.onclose = () => {
            console.log(`[OmniDrop] Peer ${shortPeerId(peer.peerId)} DataChannel CLOSED`);
            handlePeerLeft(peer.peerId);
        };
    }

    function sendJson(peer, obj) {
        if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') return;
        peer.sendQueue.push({ kind: 'json', data: JSON.stringify(obj) });
        drainSendQueue(peer);
    }

    function sendBinary(peer, arrayBuffer, chunkIndex) {
        if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') {
            if (chunkIndex !== undefined && peer.pendingRequests) {
                peer.pendingRequests.delete(chunkIndex);
            }
            return;
        }
        peer.sendQueue.push({ kind: 'chunk', data: arrayBuffer, index: chunkIndex });
        drainSendQueue(peer);
    }

    function drainSendQueue(peer) {
        if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') return;
        while (peer.sendQueue.length > 0 && peer.dc.bufferedAmount <= MAX_BUFFERED_AMOUNT) {
            const next = peer.sendQueue.shift();
            try {
                peer.dc.send(next.data);
                if (next.kind === 'chunk' && next.index !== undefined && peer.pendingRequests) {
                    peer.pendingRequests.delete(next.index);
                }
            } catch (err) {
                if (next.kind === 'chunk' && next.index !== undefined && peer.pendingRequests) {
                    peer.pendingRequests.delete(next.index);
                }
                console.warn(`[OmniDrop] Peer ${shortPeerId(peer.peerId)} DataChannel send error:`, err);
                break;
            }
        }
    }

    function broadcastJson(obj) {
        for (const peer of peers.values()) {
            sendJson(peer, obj);
        }
    }

    function handlePeerLeft(peerId) {
        const peer = peers.get(peerId);
        if (!peer) return;
        peers.delete(peerId);
        closePeer(peer);

        // Release only 'requested' in-flight chunks assigned to the lost peer
        // (keep 'decrypting'/'writing' chunks held until their local pipeline finishes)
        for (const [idx, slot] of inFlight.entries()) {
            if (slot.peerId === peerId && slot.state === 'requested') {
                inFlight.delete(idx);
            }
        }
        const hasOpenPeer = Array.from(peers.values()).some(
            (p) => p.dc && p.dc.readyState === 'open'
        );
        if (currentRole === 'receiver' && activeManifest && !hasOpenPeer
                && !pauseRequested && !isSeeding && !isFinalizing) {
            setTransferState(STATES.RECONNECTING);
            setReceiverStatus(`[${transferState}] Waiting for a peer to reconnect. Verified chunks are preserved.`);
        }
        renderPeerList();
        scheduleRequests();
    }

    // --- Swarm Control & Data Handling ---

    async function handleControlMessage(peer, text) {
        let msg;
        try {
            msg = JSON.parse(text);
        } catch (_) {
            return;
        }

        if (msg.type === 'diag-ping') {
            sendJson(peer, { type: 'diag-pong', id: msg.id, t: msg.t });
            return;
        }

        if (msg.type === 'diag-pong') {
            if (peer.quality && typeof msg.id === 'number') {
                const rtt = peer.quality.observePong(msg.id, Date.now());
                if (rtt !== null) peer.rttMs = rtt;
                const snap = peer.quality.snapshot();
                peer.pingLossPct = snap.pingLossPct;
                renderDiagnosticsPanel();
            }
            return;
        }

        if (msg.type === 'manifest') {
            if (currentRole === 'receiver' && !activeManifest && msg.manifest) {
                await onReceiverManifest(msg.manifest);
            }
            return;
        }

        if (msg.type === 'bitfield') {
            if (msg.bitfield) {
                if (activeManifest) {
                    peer.remoteBitfield = decodeBitfield(msg.bitfield, activeManifest.totalChunks);
                    scheduleRequests();
                } else {
                    peer.pendingBitfield = msg.bitfield;
                }
            }
            return;
        }

        if (msg.type === 'have') {
            if (Number.isInteger(msg.index) && msg.index >= 0) {
                if (activeManifest) {
                    if (msg.index < activeManifest.totalChunks) {
                        if (!peer.remoteBitfield) {
                            peer.remoteBitfield = new Uint8Array(activeManifest.totalChunks);
                        }
                        peer.remoteBitfield[msg.index] = 1;
                        scheduleRequests();
                    }
                } else {
                    peer.pendingHave.add(msg.index);
                }
            }
            return;
        }

        if (msg.type === 'complete') {
            peer.completed = true;
            renderPeerList();
            updateSenderStatus();
            return;
        }

        if (msg.type === 'request') {
            if (Number.isInteger(msg.index)) {
                await serveChunkRequest(peer, msg.index);
            }
            return;
        }

        if (msg.type === 'not-found') {
            const idx = msg.index;
            const slot = inFlight.get(idx);
            if (slot && slot.peerId === peer.peerId && slot.state === 'requested') {
                inFlight.delete(idx);
                if (peer.remoteBitfield) peer.remoteBitfield[idx] = 0;
                scheduleRequests();
            }
        }
    }

    async function onReceiverManifest(manifest) {
        if (!manifest || typeof manifest !== 'object') {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] The sender provided an invalid file manifest. No data was accepted.`);
            return;
        }
        if (currentRole === 'receiver' && activeManifest && activeOutputStore
                && activeManifest.fileSha256 === manifest.fileSha256
                && activeManifest.totalSize === manifest.totalSize
                && activeManifest.totalChunks === manifest.totalChunks) {
            broadcastJson({ type: 'bitfield', bitfield: encodeBitfield(getAdvertisedHaveBits()) });
            scheduleRequests();
            return;
        }
        const validSize = Number.isSafeInteger(manifest.totalSize) && manifest.totalSize >= 0;
        const validChunks = Number.isSafeInteger(manifest.chunkSize) && manifest.chunkSize > 0
            && Number.isSafeInteger(manifest.totalChunks) && manifest.totalChunks >= 0
            && manifest.totalChunks === (manifest.totalSize === 0 ? 0 : Math.ceil(manifest.totalSize / manifest.chunkSize))
            && Array.isArray(manifest.chunkHashes) && manifest.chunkHashes.length === manifest.totalChunks
            && manifest.chunkHashes.every((hash) => typeof hash === 'string' && /^[a-f0-9]{64}$/i.test(hash));
        if (!validSize || !validChunks || !/^[a-f0-9]{64}$/i.test(manifest.fileSha256 || '')) {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] The sender provided an invalid file manifest. No data was accepted.`);
            return;
        }

        let uncompressedSize = manifest.totalSize;
        if (Array.isArray(manifest.files)) {
            let expectedOffset = 0;
            uncompressedSize = 0;
            const validFiles = manifest.files.length > 0 && manifest.files.every((entry) => {
                const valid = entry
                    && typeof entry.fileName === 'string' && entry.fileName.length > 0
                    && typeof entry.relativePath === 'string' && entry.relativePath.length > 0
                    && Number.isSafeInteger(entry.offset) && entry.offset === expectedOffset
                    && Number.isSafeInteger(entry.size) && entry.size >= 0
                    && Number.isSafeInteger(entry.originalSize) && entry.originalSize >= 0
                    && /^[a-f0-9]{64}$/i.test(entry.fileSha256 || '')
                    && (entry.compression === null || entry.compression === 'gzip')
                    && (entry.compression !== null || entry.size === entry.originalSize);
                if (!valid) return false;
                expectedOffset += entry.size;
                uncompressedSize += entry.originalSize;
                return Number.isSafeInteger(expectedOffset) && Number.isSafeInteger(uncompressedSize);
            });
            if (!validFiles || expectedOffset !== manifest.totalSize) {
                setTransferState(STATES.FAILED);
                setReceiverStatus(`[${transferState}] The sender's file list is incomplete or inconsistent. No data was accepted.`);
                return;
            }
        }
        const requiredStorage = Math.max(manifest.totalSize || 0, uncompressedSize);
        const storageCheck = await global.TransferIntel.checkStorageQuota(requiredStorage);
        if (cancelled || currentRole !== 'receiver') return;
        if (storageCheck.available !== null && storageCheck.available < requiredStorage) {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] Not enough browser storage for this transfer. Free space and retry. ${storageCheck.message}`);
            const btnRetry = document.getElementById('btn-wan-retry');
            if (btnRetry) btnRetry.style.display = 'inline-flex';
            return;
        }
        if (requiredStorage > 128 * 1024 * 1024 && !window.FileStore.isOpfsAvailable()) {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] This large transfer needs OPFS storage. Open OmniDrop over HTTPS or localhost and retry.`);
            return;
        }
        if (!storageCheck.ok && !window.confirm(`${storageCheck.message} Continue with this transfer?`)) {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] Transfer was not accepted because browser storage may be insufficient.`);
            return;
        }
        if (cancelled || currentRole !== 'receiver') return;
        activeManifest = manifest;
        isFinalizing = false;
        isSeeding = false;
        transferFailed = false;
        transferRetryCount = 0;
        duplicatesIgnored = 0;
        chunkFailures.clear();
        chunkRetryAfter.clear();

        const tag = String(manifest.fileSha256 || activeCode || '').slice(0, 24);
        activeTransferId = global.TransferJournal
            ? global.TransferJournal.makeTransferId('swarm', tag, manifest.fileName, manifest.totalSize, manifest.totalChunks)
            : null;
        const prior = activeTransferId && global.TransferJournal
            ? await global.TransferJournal.getTransfer(activeTransferId)
            : null;
        const canResume = !!(prior && prior.fileSha256 === manifest.fileSha256
            && prior.totalChunks === manifest.totalChunks && prior.chunkSize === manifest.chunkSize
            && prior.opfsName && global.FileStore.isOpfsAvailable());

        haveBits = canResume
            ? global.TransferJournal.decodeBitmap(prior.completedBitmap, manifest.totalChunks)
            : new Uint8Array(manifest.totalChunks);
        uniqueHaveCount = canResume ? global.TransferJournal.countBitmap(haveBits) : 0;
        encHaveBits = canResume && prior.cachedBitmap
            ? global.TransferJournal.decodeBitmap(prior.cachedBitmap, manifest.totalChunks)
            : new Uint8Array(manifest.totalChunks);

        try {
            const baseIVBytes = base64ToUint8(manifest.baseIV);
            await initCryptoWorker(activeSecret, baseIVBytes);

            await cleanupStores();
            activeOutputStore = await window.FileStore.createOutputStore({
                fileName: manifest.fileName,
                mimeType: manifest.mimeType,
                chunkSize: manifest.chunkSize,
                totalSize: manifest.totalSize,
                prefix: 'swarm',
                resumeName: canResume ? prior.opfsName : null,
                preserveExisting: canResume
            });
            activeEncCache = await window.FileStore.createEncryptedSlotCache({
                slotSize: manifest.chunkSize + GCM_TAG_BYTES,
                prefix: 'swarm-enc',
                resumeName: canResume && prior.encCacheName ? prior.encCacheName : null,
                preserveExisting: canResume && !!prior.encCacheName,
                cachedBitmap: canResume ? prior.cachedBitmap : null,
                totalChunks: manifest.totalChunks,
                totalSize: manifest.totalSize
            });
            if (canResume && activeOutputStore.mode === 'opfs') {
                haveBits = await activeOutputStore.verifyChunks(haveBits, manifest.chunkHashes);
                uniqueHaveCount = global.TransferJournal.countBitmap(haveBits);
            } else {
                haveBits = new Uint8Array(manifest.totalChunks);
                uniqueHaveCount = 0;
                encHaveBits = new Uint8Array(manifest.totalChunks);
            }
            resumedChunkCount = uniqueHaveCount;
            setTransferState(uniqueHaveCount >= manifest.totalChunks ? STATES.VERIFYING : STATES.TRANSFERRING);
            await persistSwarmJournal(true);

            // Apply any bitfield/have messages buffered from fellow receivers before manifest arrived
            for (const p of peers.values()) {
                if (p.pendingBitfield) {
                    p.remoteBitfield = decodeBitfield(p.pendingBitfield, manifest.totalChunks);
                    p.pendingBitfield = null;
                }
                if (p.pendingHave && p.pendingHave.size > 0) {
                    if (!p.remoteBitfield) {
                        p.remoteBitfield = new Uint8Array(manifest.totalChunks);
                    }
                    for (const idx of p.pendingHave) {
                        if (idx >= 0 && idx < manifest.totalChunks) {
                            p.remoteBitfield[idx] = 1;
                        }
                    }
                    p.pendingHave.clear();
                }
            }

            const storageLabel = activeOutputStore.mode === 'opfs' ? 'OPFS' : 'in-memory Blob';
            setReceiverStatus(`[${transferState}] Downloading ${manifest.fileName} (${formatBytes(manifest.totalSize)}) via ${storageLabel}${uniqueHaveCount ? `, resuming ${uniqueHaveCount} verified chunks` : ''}...`);

            // Advertise verified chunks (empty if fresh) so peers know what we have
            broadcastJson({ type: 'bitfield', bitfield: encodeBitfield(getAdvertisedHaveBits()) });

            if (uniqueHaveCount >= manifest.totalChunks) {
                await finalizeReceiverDownload();
            } else if (!pauseRequested) {
                scheduleRequests();
            }
        } catch (err) {
            setTransferState(STATES.FAILED);
            setReceiverStatus(`[${transferState}] Could not start the transfer. Check browser storage and reconnect: ` + (err.message || err));
            await persistSwarmJournal(true);
            const btnRetry = document.getElementById('btn-wan-retry');
            if (btnRetry) btnRetry.style.display = 'inline-flex';
        }
    }

    async function getOrEncryptSenderChunk(index) {
        const cached = senderEncCache.get(index);
        if (cached) return cached;

        let pending = senderEncryptInFlight.get(index);
        if (pending) return pending;

        pending = (async () => {
            const start = index * activeManifest.chunkSize;
            const end = Math.min(start + activeManifest.chunkSize, activeFile.size);
            const plainSlice = await activeFile.slice(start, end).arrayBuffer();
            const res = await workerEncryptChunk(plainSlice, index);
            const encrypted = res.encrypted;

            senderEncCache.set(index, encrypted);
            if (senderEncCache.size > MAX_SENDER_CACHE_CHUNKS) {
                const oldestKey = senderEncCache.keys().next().value;
                senderEncCache.delete(oldestKey);
            }
            return encrypted;
        })();

        senderEncryptInFlight.set(index, pending);
        try {
            return await pending;
        } finally {
            senderEncryptInFlight.delete(index);
        }
    }

    async function serveChunkRequest(peer, index) {
        if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') return;
        if (!activeManifest || index < 0 || index >= activeManifest.totalChunks) {
            sendJson(peer, { type: 'not-found', index });
            return;
        }

        // Deduplicate per-peer send queue so repeated requests for a queued/sending chunk are ignored
        if (peer.pendingRequests.has(index)) {
            duplicatesIgnored++;
            if (duplicatesIgnored <= 5 || duplicatesIgnored % 50 === 0) {
                console.log(`[OmniDrop] Ignored duplicate request from ${shortPeerId(peer.peerId)} for chunk ${index} (total ignored: ${duplicatesIgnored})`);
            }
            return;
        }
        peer.pendingRequests.add(index);

        try {
            if (currentRole === 'sender' && activeFile) {
                const encrypted = await getOrEncryptSenderChunk(index);
                if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') {
                    peer.pendingRequests.delete(index);
                    return;
                }
                sendBinary(peer, encodeChunkFrame(index, encrypted), index);
                chunksSentCount++;
                renderPeerList();
                return;
            }

            // Receiver seeding a verified encrypted chunk from OPFS / bounded cache
            if (haveBits && haveBits[index] && activeEncCache) {
                if (!global.TransferIntel.shouldForwardChunks(currentRole, forwardingEnabled)) {
                    peer.pendingRequests.delete(index);
                    sendJson(peer, { type: 'not-found', index });
                    return;
                }
                const encrypted = await activeEncCache.get(index);
                if (encrypted) {
                    if (peer.closed || !peer.dc || peer.dc.readyState !== 'open') {
                        peer.pendingRequests.delete(index);
                        return;
                    }
                    sendBinary(peer, encodeChunkFrame(index, encrypted), index);
                    chunksForwardedCount++;
                    renderPeerList();
                    return;
                }
            }

            peer.pendingRequests.delete(index);
            sendJson(peer, { type: 'not-found', index });
        } catch (err) {
            peer.pendingRequests.delete(index);
            console.error(`[OmniDrop] Failed to serve chunk ${index} to ${shortPeerId(peer.peerId)}:`, err);
            sendJson(peer, { type: 'not-found', index });
        }
    }

    async function handleChunkBinaryMessage(peer, arrayBuffer) {
        if (cancelled || transferFailed || currentRole !== 'receiver' || !activeManifest || !haveBits) return;
        peer.lastDataAt = Date.now();

        const decoded = decodeChunkFrame(arrayBuffer);
        if (!decoded) return;

        const { index, encrypted } = decoded;
        if (!Number.isInteger(index) || index < 0 || index >= activeManifest.totalChunks) {
            console.warn(`[OmniDrop] Dropping out-of-range chunk index ${index} from ${shortPeerId(peer.peerId)}`);
            return;
        }

        // Strict arrival deduplication: drop immediately if already verified OR currently decrypting/writing
        if (haveBits[index]) {
            duplicatesIgnored++;
            const existing = inFlight.get(index);
            if (existing && existing.state === 'requested') {
                inFlight.delete(index);
            }
            return;
        }

        const existingSlot = inFlight.get(index);
        if (existingSlot && (existingSlot.state === 'decrypting' || existingSlot.state === 'writing')) {
            duplicatesIgnored++;
            return;
        }

        // Hold inFlight across the entire async decrypt + verify + write pipeline
        const now = Date.now();
        const slot = existingSlot || {
            peerId: peer.peerId,
            sentAt: now,
            lastActivityAt: now,
            state: 'decrypting'
        };
        slot.peerId = peer.peerId;
        slot.state = 'decrypting';
        slot.lastActivityAt = now;
        inFlight.set(index, slot);

        const expectedHash = activeManifest.chunkHashes[index];
        // Keep a separate copy of verified ciphertext for OPFS forwarding
        const rawEncryptedCopy = encrypted.slice(0);

        try {
            if (typeof expectedHash !== 'string' || !/^[a-f0-9]{64}$/i.test(expectedHash)) {
                throw new Error(`Manifest is missing a valid SHA-256 for chunk ${index}.`);
            }
            const result = await workerDecryptChunk(encrypted, index, expectedHash);
            if (!global.TransferIntel.matchesChunkHash(result.decrypted, expectedHash)) {
                throw new Error(`Chunk ${index} failed its manifest SHA-256 check.`);
            }
            if (cancelled || transferFailed || !haveBits) return;
            if (haveBits[index]) {
                if (inFlight.get(index) === slot) inFlight.delete(index);
                return;
            }

            slot.state = 'writing';
            slot.lastActivityAt = Date.now();
            const plainByteLength = result.decrypted.byteLength;

            // Zero swarm poisoning: only store & advertise AFTER AES-GCM + SHA-256 verification succeeds
            if (activeEncCache) {
                await activeEncCache.put(index, rawEncryptedCopy);
                if (encHaveBits && encHaveBits.length > index) encHaveBits[index] = 1;
            }
            if (activeOutputStore) {
                await activeOutputStore.writeChunk(index, result.decrypted);
            }

            if (cancelled || transferFailed || !haveBits) return;
            if (haveBits[index]) {
                if (inFlight.get(index) === slot) inFlight.delete(index);
                return;
            }

            // Synchronous commit of unique verified chunk
            haveBits[index] = 1;
            uniqueHaveCount++;
            if (inFlight.get(index) === slot) {
                inFlight.delete(index);
            }
            chunkFailures.delete(index);
            chunkRetryAfter.delete(index);
            bytesDownloaded += plainByteLength;
            if (overallQuality) overallQuality.observeBytes(plainByteLength);

            if (peer.role === 'sender') {
                chunksFromSender++;
            } else {
                chunksFromPeers++;
            }
            if (peer.quality) {
                peer.bytesPerSec = peer.quality.observeBytes(plainByteLength);
            }

            // Advertise verified chunk immediately so other swarm peers can pull it from us
            if (global.TransferIntel.shouldForwardChunks(currentRole, forwardingEnabled)) {
                broadcastJson({ type: 'have', index });
            }

            await persistSwarmJournal(false);
            updateReceiverUiStats();

            if (uniqueHaveCount >= activeManifest.totalChunks) {
                await finalizeReceiverDownload();
            } else if (pauseRequested) {
                finishPauseIfIdle();
            } else {
                scheduleRequests();
            }
        } catch (err) {
            if (inFlight.get(index) === slot) {
                inFlight.delete(index);
            }
            if (pauseRequested) {
                finishPauseIfIdle();
                return;
            }
            const reason = (err && (err.message || err.name)) || String(err);
            const attempt = (chunkFailures.get(index) || 0) + 1;
            chunkFailures.set(index, attempt);
            peer.failureCount = (peer.failureCount || 0) + 1;
            peer.failedRequestCount = (peer.failedRequestCount || 0) + 1;
            logDiag('warn', 'chunk', `Chunk ${index} failed (attempt ${attempt}/${MAX_CHUNK_FAILURES})`, {
                peerId: shortPeerId(peer.peerId), attempt, reason
            });
            console.error(`[OmniDrop] Chunk ${index} failed verification/write (attempt ${attempt}/${MAX_CHUNK_FAILURES}, peer=${shortPeerId(peer.peerId)}): ${reason}`);

            if (!badChunkPeers.has(index)) badChunkPeers.set(index, new Set());
            badChunkPeers.get(index).add(peer.peerId);

            if (attempt >= MAX_CHUNK_FAILURES) {
                transferFailed = true;
                setTransferState(STATES.FAILED);
                setReceiverStatus(`[${transferState}] Could not receive chunk ${index} after ${attempt} tries. The data failed its integrity check or could not be stored. Retry to continue from verified chunks.`);
                await persistSwarmJournal(true);
                const btnRetry = document.getElementById('btn-wan-retry');
                if (btnRetry) btnRetry.style.display = 'inline-flex';
                return;
            }
            transferRetryCount++;
            const delay = global.TransferIntel
                ? global.TransferIntel.computeBackoffMs(attempt - 1, 250, 8000)
                : Math.min(8000, 250 * Math.pow(2, attempt - 1));
            chunkRetryAfter.set(index, Date.now() + delay);
            scheduleRequests();
        }
    }

    // --- Rarest-First Scheduler ---

    function scheduleRequests() {
        if (cancelled || transferFailed || isFinalizing || isSeeding || currentRole !== 'receiver' || !activeManifest || !haveBits) return;
        const totalChunks = activeManifest.totalChunks;
        if (uniqueHaveCount >= totalChunks) return;
        if (getProcessingCount() >= MAX_PROCESSING_CHUNKS) return;

        const openPeers = Array.from(peers.values()).filter(
            (p) => !p.closed && p.dc && p.dc.readyState === 'open' && p.remoteBitfield
        );
        if (openPeers.length === 0) return;
        openPeers.sort((a, b) => global.TransferIntel.computePeerHealthScore(b)
            - global.TransferIntel.computePeerHealthScore(a));

        const now = Date.now();
        for (const peer of openPeers) {
            const peerWindow = global.TransferIntel.recommendConcurrency([peer], MAX_IN_FLIGHT_PER_PEER);
            let requestedForPeer = getPeerRequestedCount(peer.peerId);
            while (requestedForPeer < peerWindow) {
                const chosen = pickRarestChunkForPeer(peer, openPeers, totalChunks);
                if (chosen === -1) break;
                inFlight.set(chosen, {
                    peerId: peer.peerId,
                    sentAt: now,
                    lastActivityAt: now,
                    state: 'requested'
                });
                requestedForPeer++;
                peer.requestCount = (peer.requestCount || 0) + 1;
                sendJson(peer, { type: 'request', index: chosen });
            }
        }
    }

    function pickRarestChunkForPeer(peer, openPeers, totalChunks) {
        const eligibleBits = new Uint8Array(totalChunks);
        for (let i = 0; i < totalChunks; i++) {
            if (haveBits[i] === 1 || inFlight.has(i)) continue;
            if ((chunkRetryAfter.get(i) || 0) > Date.now()) continue;
            if (!peer.remoteBitfield || !peer.remoteBitfield[i]) continue;
            const badPeers = badChunkPeers.get(i);
            if (badPeers && badPeers.has(peer.peerId)) {
                const hasAlternative = openPeers.some((other) => other.peerId !== peer.peerId
                    && other.remoteBitfield && other.remoteBitfield[i] && !badPeers.has(other.peerId));
                if (hasAlternative) continue;
            }
            eligibleBits[i] = 1;
        }
        const peerBitfields = openPeers.map((openPeer) => openPeer.remoteBitfield);
        return global.TransferIntel.selectRarestChunk(peerBitfields, openPeers.indexOf(peer), eligibleBits);
    }

    async function finalizeReceiverDownload() {
        if (isFinalizing || isSeeding || !activeManifest || !activeOutputStore) return;
        isFinalizing = true;
        setTransferState(STATES.VERIFYING);
        setReceiverStatus(`[${transferState}] Checking the complete file before enabling Save...`);

        try {
            const finalFile = await activeOutputStore.finalize();
            console.log('[OmniDrop] Finalized output file for verification', {
                fileName: activeManifest.fileName,
                expectedSize: activeManifest.totalSize,
                actualSize: finalFile.size,
                expectedSha256: activeManifest.fileSha256,
                mode: activeOutputStore.mode,
                backend: activeOutputStore.backend
            });
            const verifiedBundleSha256 = await activeOutputStore.verifyFullSha256(finalFile, activeManifest.fileSha256);
            const receivedFiles = await buildReceivedFiles(finalFile, activeManifest);
            const diagnostics = getDiagnosticsReport();
            const routeSummary = diagnostics && diagnostics.routeDecision;
            const receipt = global.TransferIntel.generateTransferProof({
                transferId: activeTransferId,
                sessionId: activeCode,
                fileName: activeManifest.fileName,
                totalSize: receivedFiles.reduce((sum, entry) => sum + entry.file.size, 0),
                wireSizeBytes: activeManifest.totalSize,
                fileSha256: verifiedBundleSha256,
                verificationMode: 'bundle-and-file-sha256',
                verificationPassed: true,
                transport: 'webrtc-swarm',
                files: receivedFiles.map((entry) => ({
                    fileName: entry.fileName,
                    relativePath: entry.label,
                    sizeBytes: entry.file.size,
                    sha256: entry.sha256
                })),
                routeSummary,
                chunksFromSender,
                chunksFromPeers,
                totalChunks: activeManifest.totalChunks,
                retryCount: transferRetryCount,
                reconnectCount: totalReconnects,
                resumedChunks: resumedChunkCount,
                completedAt: Date.now()
            });
            if (!receipt) throw new Error('A verified delivery receipt could not be generated from the transfer manifest.');

            isSeeding = true;
            isFinalizing = false;
            setTransferState(STATES.COMPLETED);
            await persistSwarmJournal(true);
            broadcastJson({ type: 'complete' });
            const btnCancel = document.getElementById('btn-wan-cancel');
            if (btnCancel) btnCancel.style.display = 'none';

            const elapsedSec = Math.max(0.1, (Date.now() - downloadStartedAt) / 1000);
            const speed = formatBytes(activeManifest.totalSize / elapsedSec) + '/s';
            const storageLabel = activeOutputStore.mode === 'opfs' ? 'OPFS' : 'Blob';
            const fileCount = receivedFiles.length;

            updateReceiverProgress(
                100,
                `Done (${speed}) • ${chunksFromSender} chunks from sender, ${chunksFromPeers} from peers • Seeding`
            );
            setReceiverStatus(`Verified (${storageLabel}): ${fileCount} file(s). Save each file separately; folder paths are listed but browsers do not restore folders automatically. Keep this tab open to seed peers.`);

            const slot = document.getElementById('wan-save-slot') || document.getElementById('card-receive');
            window.FileStore.renderSaveActions({
                container: slot,
                containerId: 'wan-save-actions',
                files: receivedFiles,
                fileName: activeManifest.fileName,
                mimeType: activeManifest.mimeType,
                autoClick: fileCount === 1,
                onClear: async () => {
                    const transferId = activeTransferId;
                    await stopSession(true);
                    if (transferId && global.TransferJournal
                            && !(await global.TransferJournal.deleteTransfer(transferId))) {
                        console.warn('[OmniDrop] Could not remove the cleared transfer journal entry.');
                    }
                    setReceiverStatus('Temporary copy cleared and seeding stopped.');
                }
            });
            global.TransferIntel.renderReceiptActions(receipt, slot, 'wan-receipt-actions');
            renderPeerList();
        } catch (err) {
            isFinalizing = false;
            isSeeding = false;
            transferFailed = true;
            console.error('[OmniDrop] Finalization/verification failed:', err);
            setTransferState(STATES.FAILED);
            const reason = (err && (err.message || err.name)) || 'The complete file could not be verified.';
            setReceiverStatus(`[${transferState}] ${reason} No Save action was enabled.`);
            await persistSwarmJournal(true);
            const btnRetry = document.getElementById('btn-wan-retry');
            if (btnRetry) btnRetry.style.display = 'inline-flex';
        }
    }

    async function buildReceivedFiles(finalFile, manifest) {
        const entries = Array.isArray(manifest.files) && manifest.files.length
            ? manifest.files
            : [{
                fileName: manifest.fileName,
                relativePath: manifest.fileName,
                mimeType: manifest.mimeType,
                offset: 0,
                size: manifest.totalSize,
                originalSize: manifest.totalSize,
                fileSha256: manifest.fileSha256,
                compression: null
            }];
        const received = [];
        for (const entry of entries) {
            let blob = finalFile.slice(entry.offset, entry.offset + entry.size);
            let actualSha256;
            if (entry.compression === 'gzip') {
                if (typeof DecompressionStream !== 'function') {
                    throw new Error(`This browser cannot decompress ${entry.fileName}; no files were made available to save.`);
                }
                const outputStore = await window.FileStore.createOutputStore({
                    fileName: entry.fileName,
                    mimeType: entry.mimeType || 'application/octet-stream',
                    chunkSize: 1024 * 1024,
                    totalSize: entry.originalSize,
                    prefix: 'swarm-file'
                });
                auxiliaryOutputStores.add(outputStore);
                try {
                    await outputStore.writeStream(blob.stream().pipeThrough(new DecompressionStream('gzip')));
                    blob = await outputStore.finalize();
                    actualSha256 = await outputStore.verifyFullSha256(blob, entry.fileSha256);
                } catch (err) {
                    auxiliaryOutputStores.delete(outputStore);
                    await outputStore.cleanup();
                    throw err;
                }
            }
            if (blob.size !== entry.originalSize) {
                throw new Error(`The reconstructed ${entry.fileName} has the wrong size; no files were made available to save.`);
            }
            actualSha256 = actualSha256 || await hashBlobSha256(blob);
            if (!/^[a-f0-9]{64}$/i.test(entry.fileSha256 || '')
                    || actualSha256 !== entry.fileSha256.toLowerCase()) {
                throw new Error(`The reconstructed ${entry.fileName} failed its SHA-256 check; no files were made available to save.`);
            }
            received.push({
                file: new File([blob], entry.fileName, { type: entry.mimeType || 'application/octet-stream' }),
                fileName: entry.fileName,
                mimeType: entry.mimeType || 'application/octet-stream',
                label: entry.relativePath || entry.fileName,
                sha256: actualSha256
            });
        }
        return received;
    }

    // --- UI Telemetry & Timers ---

    function updateReceiverUiStats() {
        if (!activeManifest) return;
        const total = activeManifest.totalChunks || 1;
        const percent = Math.max(0, Math.min(100, Math.round((uniqueHaveCount / total) * 100)));
        const elapsedSec = Math.max(0.1, (Date.now() - downloadStartedAt) / 1000);
        const speed = formatBytes(bytesDownloaded / elapsedSec) + '/s';
        const peerCount = Array.from(peers.values()).filter((p) => p.dc && p.dc.readyState === 'open').length;

        updateReceiverProgress(
            percent,
            `${percent}% • ${speed} • ${peerCount} peer(s) • ${chunksFromSender} chunks from sender, ${chunksFromPeers} from peers`
        );
    }

    function updateSenderStatus() {
        if (currentRole !== 'sender' || cancelled
                || transferState === STATES.FAILED || transferState === STATES.CANCELLED) return;
        if (transferState === STATES.VERIFYING) return;
        if (transferState === STATES.RECONNECTING) {
            setSenderStatus('Signaling is reconnecting; existing peer connections may continue.', STATES.RECONNECTING);
            return;
        }
        const allPeers = Array.from(peers.values());
        if (allPeers.length === 0) {
            setSenderStatus(activeManifest
                ? 'Room open. Share the code or QR link to start sending.'
                : 'Preparing and verifying the selected files...', activeManifest ? STATES.CONNECTING : STATES.VERIFYING);
            return;
        }
        const openPeers = allPeers.filter((p) => p.dc && p.dc.readyState === 'open');
        const activeReceivers = openPeers.filter((p) => !p.completed);
        if (openPeers.length === 0) {
            setSenderStatus(`Negotiating with ${allPeers.length} peer(s)...`, transferState === STATES.RECONNECTING ? STATES.RECONNECTING : STATES.CONNECTING);
        } else if (activeReceivers.length > 0) {
            setSenderStatus(`Transferring to ${activeReceivers.length} active receiver(s) (${openPeers.length}/${allPeers.length} connected)...`, STATES.TRANSFERRING);
        } else {
            setSenderStatus(`All current receivers completed. Room remains open for additional peers (${openPeers.length} connected).`, STATES.COMPLETED);
        }
    }

    async function updatePeerStats(peer) {
        if (!peer || !peer.pc || peer.closed || !peer.pc.getStats) return;
        try {
            const stats = await peer.pc.getStats();
            let selectedPair = null;
            stats.forEach((report) => {
                if (report.type === 'candidate-pair' && report.state === 'succeeded' && report.nominated) {
                    selectedPair = report;
                }
            });
            if (!selectedPair) return;
            const local = stats.get(selectedPair.localCandidateId);
            const remote = stats.get(selectedPair.remoteCandidateId);
            const isRelay = (local && local.candidateType === 'relay') || (remote && remote.candidateType === 'relay');
            peer.pathType = isRelay ? 'Relayed' : 'Direct';
            if (peer.quality) peer.quality.setPathType(peer.pathType);
            if (typeof selectedPair.currentRoundTripTime === 'number' && selectedPair.currentRoundTripTime >= 0) {
                const measured = Math.round(selectedPair.currentRoundTripTime * 1000);
                if (peer.rttMs === null) peer.rttMs = measured;
            }
        } catch (_) {
            // Browser may not expose candidate-pair stats
        }
    }

    function renderPeerList() {
        const listEl = document.getElementById('wan-peer-list');
        const countersEl = document.getElementById('wan-sender-counters');
        if (countersEl && currentRole === 'sender') {
            const dupSuffix = duplicatesIgnored > 0 ? ` • Duplicates ignored: ${duplicatesIgnored}` : '';
            countersEl.innerText = `Connected peers: ${peers.size} • Encrypted chunks sent: ${chunksSentCount}${dupSuffix}`;
        }
        if (currentRole === 'sender') {
            updateSenderStatus();
        }
        if (!listEl) return;

        listEl.replaceChildren();
        if (peers.size === 0) {
            const empty = document.createElement('li');
            empty.style.color = '#777';
            empty.textContent = 'No connected peers yet';
            listEl.appendChild(empty);
            return;
        }
        for (const peer of peers.values()) {
            const li = document.createElement('li');
            const shortId = peer.peerId.slice(0, 6);
            const state = peer.role === 'sender' || peer.completed ? 'Seeding' : 'Downloading';
            const path = peer.dc && peer.dc.readyState === 'open' ? peer.pathType : 'Negotiating';
            li.textContent = `${shortId} • ${state} • ${path}`;
            listEl.appendChild(li);
        }
    }

    function startPeriodicTimers() {
        if (retryTimer) clearInterval(retryTimer);
        retryTimer = setInterval(() => {
            if (cancelled || transferFailed || isFinalizing || isSeeding) return;
            const now = Date.now();
            let shouldSchedule = false;
            for (const [idx, slot] of inFlight.entries()) {
                // Never time out chunks already decrypting or writing locally
                if (slot.state !== 'requested') continue;
                const p = peers.get(slot.peerId);
                const elapsed = now - slot.sentAt;
                const peerIdleMs = p ? (now - (p.lastDataAt || slot.sentAt)) : elapsed;
                if (elapsed > HARD_REQUEST_TIMEOUT_MS || (elapsed > REQUEST_TIMEOUT_MS && peerIdleMs > REQUEST_TIMEOUT_MS)) {
                    console.warn(`[OmniDrop] Chunk ${idx} request timed out (elapsed=${elapsed}ms, peerIdle=${peerIdleMs}ms, peer=${shortPeerId(slot.peerId)}) — re-requesting`);
                    inFlight.delete(idx);
                    if (p) p.timeoutCount = (p.timeoutCount || 0) + 1;
                    const attempt = (chunkFailures.get(idx) || 0) + 1;
                    chunkFailures.set(idx, attempt);
                    transferRetryCount++;
                    if (attempt >= MAX_CHUNK_FAILURES) {
                        transferFailed = true;
                        setTransferState(STATES.FAILED);
                        setReceiverStatus(`[${transferState}] Available peers did not send chunk ${idx} after ${attempt} tries. Reconnect and retry to continue from verified chunks.`);
                        persistSwarmJournal(true);
                        const btnRetry = document.getElementById('btn-wan-retry');
                        if (btnRetry) btnRetry.style.display = 'inline-flex';
                        return;
                    }
                    const delay = global.TransferIntel
                        ? global.TransferIntel.computeBackoffMs(attempt - 1, 250, 8000)
                        : Math.min(8000, 250 * Math.pow(2, attempt - 1));
                    chunkRetryAfter.set(idx, now + delay);
                    shouldSchedule = true;
                }
            }
            if (shouldSchedule || (currentRole === 'receiver' && activeManifest && uniqueHaveCount < activeManifest.totalChunks)) {
                scheduleRequests();
            }
        }, 1000);

        if (statsTimer) clearInterval(statsTimer);
        statsTimer = setInterval(() => {
            if (cancelled) return;
            for (const peer of peers.values()) {
                updatePeerStats(peer);
            }
            renderPeerList();
        }, 2500);
    }

    function parseHashParams() {
        const raw = (window.location.hash || '').replace(/^#/, '');
        if (!raw) return { code: null, key: null };
        const params = new URLSearchParams(raw);
        const code = params.get('code');
        const key = params.get('key');
        return {
            code: code ? code.trim().toUpperCase() : null,
            key: key ? key.trim() : null
        };
    }

    function checkHashForReceiverCode() {
        return parseHashParams().code;
    }

    function getActiveSecret() {
        return activeSecret;
    }

    function getActiveCode() {
        return activeCode;
    }

    function isSenderActive() {
        return senderStarting || (currentRole === 'sender' && !cancelled);
    }

    window.addEventListener('online', () => {
        logDiag('info', 'network', 'Browser reports online; resuming connectivity checks');
        if (currentRole && !cancelled && !ws) scheduleSignalingReconnect(activeRoomHash, currentRole, {});
        renderDiagnosticsPanel();
    });
    window.addEventListener('offline', () => {
        logDiag('warn', 'network', global.Connectivity ? global.Connectivity.explainFailure('OFFLINE') : 'Network offline');
        if (currentRole === 'receiver' && !cancelled && !isSeeding && !pauseRequested) {
            setTransferState(STATES.RECONNECTING);
            setReceiverStatus(`[${transferState}] Network is offline. Verified chunks are kept; reconnecting when online.`);
        }
        renderDiagnosticsPanel();
    });
    window.addEventListener('beforeunload', () => {
        if (ws) {
            try { ws.close(); } catch (_) {}
        }
        terminateCryptoWorker();
    });

    global.WanSwarm = {
        generateJoinCode,
        computeRoomHash,
        parseHashParams,
        checkHashForReceiverCode,
        startSenderFlow,
        startReceiverFlow,
        setForwardingEnabled,
        isSenderActive,
        setSenderQueuedStatus,
        stopSession,
        getActiveSecret,
        getActiveCode,
        formatBytes,
        showToast,
        getDiagnosticsReport,
        renderDiagnosticsPanel,
        exportDiagnostics
    };
})(typeof window !== 'undefined' ? window : this);
