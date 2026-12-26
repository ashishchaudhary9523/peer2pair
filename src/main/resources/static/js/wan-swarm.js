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
    let retryTimer = null;
    let statsTimer = null;
    const inFlight = new Map(); // chunkIndex -> { peerId, sentAt, lastActivityAt, state: 'requested'|'decrypting'|'writing' }
    const badChunkPeers = new Map(); // chunkIndex -> Set<peerId>
    const chunkFailures = new Map(); // chunkIndex -> consecutive failure count

    // --- Crypto / Encoding Helpers ---

    function generateJoinCode() {
        const array = new Uint8Array(6);
        crypto.getRandomValues(array);
        let code = '';
        for (let i = 0; i < 6; i++) {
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

    async function computeRoomHash(code) {
        return sha256Hex(normalizeCode(code));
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

    function setSenderStatus(text) {
        const el = document.getElementById('wan-sender-status');
        if (el) {
            el.textContent = text;
        } else {
            console.warn('[OmniDrop] Missing #wan-sender-status element for:', text);
        }
    }

    function setReceiverStatus(text) {
        const el = document.getElementById('wan-receiver-status');
        if (el) el.innerText = text;
    }

    function updateReceiverProgress(percent, statsText) {
        const container = document.getElementById('wan-progress-container');
        const fill = document.getElementById('wan-progress-fill');
        const stats = document.getElementById('wan-receiver-stats');
        if (container) container.style.display = 'block';
        if (fill) fill.style.width = `${Math.max(0, Math.min(100, percent))}%`;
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

    async function loadIceConfig() {
        try {
            const res = await fetch('/api/ice-config', { cache: 'no-store' });
            if (res.ok) {
                const data = await res.json();
                if (Array.isArray(data.iceServers)) {
                    iceServers = data.iceServers;
                    return;
                }
            }
        } catch (_) {
            // Offline or unreachable config endpoint; local host ICE candidates still work
        }
        iceServers = [];
    }

    // --- Cleanup ---

    async function cleanupStores() {
        if (activeOutputStore) {
            const s = activeOutputStore;
            activeOutputStore = null;
            await s.cleanup();
        }
        if (activeEncCache) {
            const c = activeEncCache;
            activeEncCache = null;
            await c.cleanup();
        }
        if (window.FileStore) {
            window.FileStore.clearAllObjectUrls();
        }
    }

    async function stopSession(silent) {
        cancelled = true;
        if (retryTimer) {
            clearInterval(retryTimer);
            retryTimer = null;
        }
        if (statsTimer) {
            clearInterval(statsTimer);
            statsTimer = null;
        }
        for (const peer of peers.values()) {
            closePeer(peer);
        }
        peers.clear();
        inFlight.clear();
        badChunkPeers.clear();
        chunkFailures.clear();
        senderEncCache.clear();
        senderEncryptInFlight.clear();
        if (ws) {
            try { ws.close(); } catch (_) {}
            ws = null;
        }
        terminateCryptoWorker();
        await cleanupStores();

        myPeerId = null;
        activeManifest = null;
        activeFile = null;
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
                setSenderStatus('Room closed. Select a file to start a new share.');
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

    async function startSenderFlow(file) {
        if (!window.crypto || !window.crypto.subtle) {
            setSenderStatus('Web Crypto unavailable. Open over localhost or HTTPS.');
            return;
        }

        await stopSession(true);
        cancelled = false;
        currentRole = 'sender';
        activeFile = file;
        activeCode = generateJoinCode();
        activeSecret = generateBase64UrlSecret();
        activeRoomHash = await computeRoomHash(activeCode);

        const baseIVBytes = new Uint8Array(12);
        crypto.getRandomValues(baseIVBytes);

        const codeDisplay = document.getElementById('wan-code-display');
        const keyDisplay = document.getElementById('wan-key-display');
        const shareUrlInput = document.getElementById('wan-share-url');
        const senderDetails = document.getElementById('wan-sender-details');
        const senderFileName = document.getElementById('wan-file-name');
        const senderFileSize = document.getElementById('wan-file-size');
        const qrCanvas = document.getElementById('wan-qr-canvas');

        const shareUrl = `${window.location.origin}/#code=${encodeURIComponent(activeCode)}&key=${encodeURIComponent(activeSecret)}`;
        if (codeDisplay) codeDisplay.innerText = activeCode;
        if (keyDisplay) keyDisplay.innerText = activeSecret;
        if (shareUrlInput) shareUrlInput.value = shareUrl;
        if (senderFileName) senderFileName.innerText = file.name;
        if (senderFileSize) senderFileSize.innerText = formatBytes(file.size);
        if (senderDetails) senderDetails.style.display = 'block';

        if (qrCanvas && window.QRCodeMini) {
            window.QRCodeMini.drawCanvas(shareUrl, qrCanvas, { scale: 4, margin: 2 });
        }

        setSenderStatus('Preparing encrypted chunk index (zero bytes leave your browser)...');

        try {
            await initCryptoWorker(activeSecret, baseIVBytes);

            const totalChunks = file.size === 0 ? 0 : Math.ceil(file.size / CHUNK_SIZE);
            const chunkHashes = new Array(totalChunks);

            // Lazily hash slices one at a time without loading the whole file into heap RAM
            for (let i = 0; i < totalChunks; i++) {
                if (cancelled) return;
                const start = i * CHUNK_SIZE;
                const end = Math.min(start + CHUNK_SIZE, file.size);
                const sliceBuf = await file.slice(start, end).arrayBuffer();
                chunkHashes[i] = await sha256Hex(sliceBuf);
                if (i > 0 && i % 64 === 0) {
                    setSenderStatus(`Hashing chunk ${i} of ${totalChunks}...`);
                }
            }

            let fileSha256 = null;
            if (file.size <= window.FileStore.FULL_HASH_MAX_BYTES) {
                fileSha256 = await sha256Hex(await file.arrayBuffer());
            }

            console.log('[OmniDrop] Sender manifest ready', {
                fileName: file.name || 'shared-file',
                totalSize: file.size,
                chunkSize: CHUNK_SIZE,
                totalChunks,
                fileSha256
            });

            activeManifest = {
                fileName: file.name || 'shared-file',
                mimeType: file.type || 'application/octet-stream',
                totalSize: file.size,
                chunkSize: CHUNK_SIZE,
                totalChunks,
                baseIV: uint8ToBase64(baseIVBytes),
                fileSha256,
                chunkHashes
            };

            haveBits = new Uint8Array(totalChunks).fill(1);
            uniqueHaveCount = totalChunks;
            isSeeding = true;

            await loadIceConfig();
            connectSignaling(activeRoomHash, 'sender', {
                fileName: activeManifest.fileName,
                fileSize: activeManifest.totalSize
            });
            startPeriodicTimers();
            setSenderStatus('Ready! Waiting for receivers to connect...');
        } catch (err) {
            setSenderStatus('Failed to prepare file: ' + (err.message || err));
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

        await stopSession(true);
        cancelled = false;
        currentRole = 'receiver';
        activeCode = cleanCode.length === 6 ? `${cleanCode.slice(0, 3)}-${cleanCode.slice(3)}` : code.trim().toUpperCase();
        activeSecret = key;
        activeRoomHash = await computeRoomHash(cleanCode);
        downloadStartedAt = Date.now();
        bytesDownloaded = 0;

        const btnCancel = document.getElementById('btn-wan-cancel');
        const btnRetry = document.getElementById('btn-wan-retry');
        if (btnCancel) btnCancel.style.display = 'inline-flex';
        if (btnRetry) btnRetry.style.display = 'none';

        updateReceiverProgress(0, 'Connecting to signaling room...');
        setReceiverStatus(`Joining room ${activeCode}...`);

        await loadIceConfig();
        connectSignaling(activeRoomHash, 'receiver', {});
        startPeriodicTimers();
    }

    // --- Signaling WebSocket ---

    function connectSignaling(roomHash, role, meta) {
        if (ws) {
            try { ws.close(); } catch (_) {}
        }

        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        ws = new WebSocket(`${protocol}//${window.location.host}/ws/signal`);

        ws.onopen = () => {
            sendSignal({
                type: 'join-room',
                roomHash,
                role,
                meta: meta || {}
            });
        };

        ws.onmessage = async (event) => {
            if (cancelled) return;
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
                        : 'Room open. Share the code or QR link to start sending.');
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
                if (role === 'sender') {
                    setSenderStatus(`Error: ${errMsg}`);
                } else {
                    setReceiverStatus(`Error: ${errMsg}`);
                }
            }
        };

        ws.onerror = () => {
            if (role === 'sender') {
                setSenderStatus('Signaling connection error.');
            } else {
                setReceiverStatus('Signaling connection error.');
                const btnRetry = document.getElementById('btn-wan-retry');
                if (btnRetry) btnRetry.style.display = 'inline-flex';
            }
        };

        ws.onclose = () => {
            if (cancelled) return;
            if (role === 'receiver' && !isSeeding) {
                const btnRetry = document.getElementById('btn-wan-retry');
                if (btnRetry) btnRetry.style.display = 'inline-flex';
                if (peers.size === 0) {
                    setReceiverStatus('Disconnected from signaling server.');
                }
            }
        };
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
            sendQueue: [],
            closed: false
        };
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
            if (activeManifest) {
                sendJson(peer, { type: 'manifest', manifest: activeManifest });
            }
            if (haveBits) {
                sendJson(peer, { type: 'bitfield', bitfield: encodeBitfield(haveBits) });
            }
            updatePeerStats(peer);
            renderPeerList();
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
        activeManifest = manifest;
        haveBits = new Uint8Array(manifest.totalChunks);
        uniqueHaveCount = 0;
        isFinalizing = false;
        isSeeding = false;
        transferFailed = false;
        duplicatesIgnored = 0;
        chunkFailures.clear();

        try {
            const baseIVBytes = base64ToUint8(manifest.baseIV);
            await initCryptoWorker(activeSecret, baseIVBytes);

            await cleanupStores();
            activeOutputStore = await window.FileStore.createOutputStore({
                fileName: manifest.fileName,
                mimeType: manifest.mimeType,
                chunkSize: manifest.chunkSize,
                totalSize: manifest.totalSize,
                prefix: 'swarm'
            });
            activeEncCache = await window.FileStore.createEncryptedSlotCache({
                slotSize: manifest.chunkSize + GCM_TAG_BYTES,
                prefix: 'swarm-enc'
            });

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
            setReceiverStatus(`Downloading ${manifest.fileName} (${formatBytes(manifest.totalSize)}) via ${storageLabel}...`);

            // Send our empty bitfield so peers know we are ready
            broadcastJson({ type: 'bitfield', bitfield: encodeBitfield(haveBits) });

            if (manifest.totalChunks === 0) {
                await finalizeReceiverDownload();
            } else {
                scheduleRequests();
            }
        } catch (err) {
            setReceiverStatus('Initialization failed: ' + (err.message || err));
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
            const result = await workerDecryptChunk(encrypted, index, expectedHash);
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
            bytesDownloaded += plainByteLength;

            if (peer.role === 'sender') {
                chunksFromSender++;
            } else {
                chunksFromPeers++;
            }

            // Advertise verified chunk immediately so other swarm peers can pull it from us
            broadcastJson({ type: 'have', index });

            updateReceiverUiStats();

            if (uniqueHaveCount >= activeManifest.totalChunks) {
                await finalizeReceiverDownload();
            } else {
                scheduleRequests();
            }
        } catch (err) {
            if (inFlight.get(index) === slot) {
                inFlight.delete(index);
            }
            const reason = (err && (err.message || err.name)) || String(err);
            const attempt = (chunkFailures.get(index) || 0) + 1;
            chunkFailures.set(index, attempt);
            console.error(`[OmniDrop] Chunk ${index} failed verification/write (attempt ${attempt}/${MAX_CHUNK_FAILURES}, peer=${shortPeerId(peer.peerId)}): ${reason}`);

            if (!badChunkPeers.has(index)) badChunkPeers.set(index, new Set());
            badChunkPeers.get(index).add(peer.peerId);

            if (attempt >= MAX_CHUNK_FAILURES) {
                transferFailed = true;
                setReceiverStatus(`Transfer failed on chunk ${index} after ${attempt} attempts: ${reason}`);
                const btnRetry = document.getElementById('btn-wan-retry');
                if (btnRetry) btnRetry.style.display = 'inline-flex';
                return;
            }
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

        const now = Date.now();
        for (const peer of openPeers) {
            let requestedForPeer = getPeerRequestedCount(peer.peerId);
            while (requestedForPeer < MAX_IN_FLIGHT_PER_PEER) {
                const chosen = pickRarestChunkForPeer(peer, openPeers, totalChunks);
                if (chosen === -1) break;
                inFlight.set(chosen, {
                    peerId: peer.peerId,
                    sentAt: now,
                    lastActivityAt: now,
                    state: 'requested'
                });
                requestedForPeer++;
                sendJson(peer, { type: 'request', index: chosen });
            }
        }
    }

    function pickRarestChunkForPeer(peer, openPeers, totalChunks) {
        let minRarity = Infinity;
        let candidates = [];
        const blacklist = (idx) => badChunkPeers.get(idx);

        for (let i = 0; i < totalChunks; i++) {
            if (haveBits[i] === 1 || inFlight.has(i)) continue;
            if (!peer.remoteBitfield || !peer.remoteBitfield[i]) continue;
            const bad = blacklist(i);
            if (bad && bad.has(peer.peerId) && openPeers.length > bad.size) continue;

            let rarity = 0;
            for (const other of openPeers) {
                if (other.remoteBitfield && other.remoteBitfield[i]) rarity++;
            }
            if (rarity < minRarity) {
                minRarity = rarity;
                candidates = [i];
            } else if (rarity === minRarity && candidates.length < 32) {
                candidates.push(i);
            }
        }

        if (candidates.length === 0) return -1;
        return candidates[Math.floor(Math.random() * candidates.length)];
    }

    async function finalizeReceiverDownload() {
        if (isFinalizing || isSeeding || !activeManifest || !activeOutputStore) return;
        isFinalizing = true;
        setReceiverStatus('Finalizing & verifying file integrity...');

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
            await activeOutputStore.verifyFullSha256(finalFile, activeManifest.fileSha256);

            isSeeding = true;
            isFinalizing = false;
            broadcastJson({ type: 'complete' });
            const btnCancel = document.getElementById('btn-wan-cancel');
            if (btnCancel) btnCancel.style.display = 'none';

            const elapsedSec = Math.max(0.1, (Date.now() - downloadStartedAt) / 1000);
            const speed = formatBytes(activeManifest.totalSize / elapsedSec) + '/s';
            const storageLabel = activeOutputStore.mode === 'opfs' ? 'OPFS' : 'Blob';

            updateReceiverProgress(
                100,
                `Done (${speed}) • ${chunksFromSender} chunks from sender, ${chunksFromPeers} from peers • Seeding`
            );
            setReceiverStatus(`Verified (${storageLabel}): ${activeManifest.fileName}. Keep this tab open to keep seeding peers.`);

            const slot = document.getElementById('wan-save-slot') || document.getElementById('card-receive');
            window.FileStore.renderSaveActions({
                container: slot,
                containerId: 'wan-save-actions',
                file: finalFile,
                fileName: activeManifest.fileName,
                mimeType: activeManifest.mimeType,
                autoClick: true,
                onClear: async () => {
                    await stopSession(true);
                    setReceiverStatus('Temporary copy cleared and seeding stopped.');
                }
            });
            renderPeerList();
        } catch (err) {
            isFinalizing = false;
            isSeeding = false;
            transferFailed = true;
            console.error('[OmniDrop] Finalization/verification failed:', err);
            setReceiverStatus('Verification failed: ' + (err.message || err));
            const btnRetry = document.getElementById('btn-wan-retry');
            if (btnRetry) btnRetry.style.display = 'inline-flex';
        }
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
        if (currentRole !== 'sender' || cancelled) return;
        const allPeers = Array.from(peers.values());
        if (allPeers.length === 0) {
            setSenderStatus(activeManifest
                ? 'Room open. Share the code or QR link to start sending.'
                : 'Preparing encrypted chunk index (zero bytes leave your browser)...');
            return;
        }
        const openPeers = allPeers.filter((p) => p.dc && p.dc.readyState === 'open');
        const activeReceivers = openPeers.filter((p) => !p.completed);
        if (openPeers.length === 0) {
            setSenderStatus(`Negotiating with ${allPeers.length} peer(s)...`);
        } else if (activeReceivers.length > 0) {
            setSenderStatus(`Transferring to ${activeReceivers.length} active receiver(s) (${openPeers.length}/${allPeers.length} connected)...`);
        } else {
            setSenderStatus(`Seeding • ${openPeers.length} peer(s) connected and up to date.`);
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
        stopSession,
        getActiveSecret,
        getActiveCode,
        formatBytes,
        showToast
    };
})(typeof window !== 'undefined' ? window : this);
