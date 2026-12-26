/**
 * lan-downloader.js - LAN Mode Receiver with OPFS low-memory streaming & Blob fallback
 */
(function (global) {
    'use strict';

    const CONCURRENCY = 3;
    const MAX_RETRIES = 2;

    let seatToken = null;
    let sessionSecret = readSecretFromHash();
    let joinedSessionId = null;
    let dropboxModeRefresh = null;
    let activeOutputStore = null;

    function readSecretFromHash() {
        const raw = (window.location.hash || '').replace(/^#/, '').trim();
        if (!raw) return '';
        if (raw.startsWith('key=')) {
            return decodeURIComponent(raw.slice(4));
        }
        return raw;
    }

    function setStatus(text) {
        const statusEl = document.getElementById('lan-status');
        if (statusEl) statusEl.innerText = text;
    }

    function updateDropboxForm(enabled) {
        const form = document.getElementById('lan-dropbox-form');
        if (form) form.style.display = enabled ? 'block' : 'none';
    }

    async function refreshDropboxMode() {
        try {
            const response = await fetch('/api/mode', { cache: 'no-store' });
            if (!response.ok) return;
            const mode = await response.json();
            updateDropboxForm(!!mode.hasActiveSession && !!mode.dropboxEnabled
                && mode.sessionId === joinedSessionId);
        } catch (_) {
            // The receiver may be offline while the room owner changes settings.
        }
    }

    function startDropboxModeRefresh() {
        if (dropboxModeRefresh) return;
        refreshDropboxMode();
        dropboxModeRefresh = setInterval(refreshDropboxMode, 2000);
    }

    async function submitDropboxFile() {
        const fileInput = document.getElementById('lan-dropbox-file');
        const status = document.getElementById('lan-dropbox-status');
        const button = document.getElementById('btn-lan-dropbox-submit');
        const file = fileInput && fileInput.files && fileInput.files[0];
        if (!status || !button) return;
        if (!file) {
            status.innerText = 'Choose a file to send.';
            return;
        }

        button.disabled = true;
        status.innerText = 'Sending to the host Dropbox...';
        try {
            const response = await fetch('/api/dropbox', {
                method: 'POST',
                headers: {
                    'Authorization': `Bearer ${seatToken}`,
                    'Content-Type': 'application/octet-stream',
                    'X-File-Name': encodeURIComponent(file.name)
                },
                body: file
            });
            if (response.ok) {
                const result = await response.json();
                status.innerText = `Sent ${result.fileName} to the host.`;
                fileInput.value = '';
            } else if (response.status === 403) {
                status.innerText = 'Dropbox is OFF or this room session has changed.';
            } else if (response.status === 413) {
                status.innerText = 'That file is larger than the in-memory Dropbox limit.';
            } else if (response.status === 429) {
                status.innerText = 'The host Dropbox inbox is full or rate-limited.';
            } else {
                status.innerText = `Dropbox upload failed (HTTP ${response.status}).`;
            }
        } catch (error) {
            status.innerText = 'Dropbox upload error: ' + (error.message || error);
        } finally {
            button.disabled = false;
            refreshDropboxMode();
        }
    }

    const dropboxSubmitButton = document.getElementById('btn-lan-dropbox-submit');
    if (dropboxSubmitButton) dropboxSubmitButton.addEventListener('click', submitDropboxFile);

    function updateProgress(current, total, label) {
        const safeTotal = total || 1;
        const percent = Math.round((current / safeTotal) * 100);
        const fill = document.getElementById('progress-fill');
        if (fill) fill.style.width = percent + '%';
        setStatus(label || `Receiving & decrypting chunk ${current} of ${total} (${percent}%)...`);
    }

    async function fetchChunkWithRetry(index) {
        let lastErr;
        for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            try {
                const res = await fetch(`/api/chunk/${index}`, {
                    headers: { 'Authorization': `Bearer ${seatToken}` }
                });
                if (!res.ok) {
                    throw new Error(`Chunk ${index} HTTP ${res.status}`);
                }
                return await res.arrayBuffer();
            } catch (err) {
                lastErr = err;
                if (attempt < MAX_RETRIES) {
                    await new Promise((r) => setTimeout(r, 250 * (attempt + 1)));
                }
            }
        }
        throw lastErr;
    }

    function base64ToUint8Array(b64) {
        return Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
    }

    async function clearActiveStore() {
        if (activeOutputStore) {
            const store = activeOutputStore;
            activeOutputStore = null;
            await store.cleanup();
        }
        if (window.FileStore) {
            window.FileStore.clearAllObjectUrls();
        }
    }

    async function joinRoom() {
        const pinInput = document.getElementById('lan-pin-input');
        if (!pinInput) return;

        if (!sessionSecret) {
            sessionSecret = readSecretFromHash();
        }
        if (!sessionSecret) {
            setStatus('Missing decryption key (#secret) in URL. Please re-scan the QR code.');
            return;
        }
        if (!window.crypto || !window.crypto.subtle) {
            setStatus('Web Crypto unavailable. Open this link over HTTPS.');
            return;
        }

        const pin = pinInput.value.trim();
        if (!pin) {
            setStatus('Please enter a 4-digit PIN.');
            return;
        }

        setStatus('Verifying PIN and claiming seat...');

        try {
            const res = await fetch('/api/join', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ pin })
            });

            if (res.ok) {
                const data = await res.json();
                seatToken = data.seatToken;
                joinedSessionId = data.sessionId;
                updateDropboxForm(!!data.dropboxEnabled);
                startDropboxModeRefresh();
                await startDownload(data);
            } else if (res.status === 403) {
                setStatus('Join failed: Invalid PIN, room locked, or IP banned.');
            } else if (res.status === 404) {
                setStatus('Join failed: No active broadcast session.');
            } else if (res.status === 429) {
                setStatus('Join failed: Room is full or rate-limited.');
            } else {
                setStatus('Join failed with status ' + res.status);
            }
        } catch (e) {
            setStatus('Join error: ' + (e.message || e));
        }
    }

    async function startDownload(joinData) {
        const setupEl = document.getElementById('lan-setup-form');
        const progressContainer = document.getElementById('progress-container');
        if (setupEl) setupEl.style.display = 'none';
        if (progressContainer) progressContainer.style.display = 'block';

        await clearActiveStore();

        let worker = null;
        try {
            setStatus('Fetching manifest...');
            const manifestRes = await fetch('/api/manifest', {
                headers: { 'Authorization': `Bearer ${seatToken}` }
            });
            if (!manifestRes.ok) {
                throw new Error(`Manifest request failed (HTTP ${manifestRes.status})`);
            }
            const manifest = await manifestRes.json();
            const totalChunks = manifest.totalChunks;
            const chunkSize = manifest.chunkSize || joinData.chunkSize || 65536;
            const totalSize = typeof manifest.totalSize === 'number' ? manifest.totalSize : (joinData.totalSize || 0);
            const fileName = manifest.fileName || joinData.fileName || 'shared-file';
            const mimeType = manifest.mimeType || joinData.mimeType || 'application/octet-stream';
            const baseIVBytes = base64ToUint8Array(manifest.baseIV || joinData.baseIV);
            const chunkHashes = Array.isArray(manifest.chunkHashes) ? manifest.chunkHashes : [];

            activeOutputStore = await window.FileStore.createOutputStore({
                fileName,
                mimeType,
                chunkSize,
                totalSize,
                prefix: 'lan'
            });

            const storageLabel = activeOutputStore.mode === 'opfs' ? 'OPFS disk buffer' : 'in-memory Blob';

            worker = new Worker('/js/crypto-worker.js');
            const pending = new Map();
            let rejectAllInit = null;

            const rejectAll = (err) => {
                if (rejectAllInit) {
                    const fn = rejectAllInit;
                    rejectAllInit = null;
                    fn(err);
                }
                for (const entry of pending.values()) {
                    entry.reject(err);
                }
                pending.clear();
            };

            const readyPromise = new Promise((resolve, reject) => {
                rejectAllInit = reject;
                worker.onmessage = (e) => {
                    const { type, payload } = e.data || {};
                    if (type === 'ready') {
                        rejectAllInit = null;
                        resolve();
                    } else if (type === 'chunk-decrypted') {
                        const entry = pending.get(payload.index);
                        if (entry) {
                            pending.delete(payload.index);
                            entry.resolve(payload.decrypted);
                        }
                    } else if (type === 'error') {
                        const err = new Error(payload && payload.message ? payload.message : 'Decryption failed');
                        if (payload && payload.index !== null && payload.index !== undefined && pending.has(payload.index)) {
                            const entry = pending.get(payload.index);
                            pending.delete(payload.index);
                            entry.reject(err);
                        } else {
                            rejectAll(err);
                        }
                    }
                };
                worker.onerror = (ev) => {
                    rejectAll(new Error(ev.message || 'Crypto worker failed to load.'));
                };
            });

            worker.postMessage({
                type: 'init',
                payload: { secretBase64: sessionSecret, baseIV: baseIVBytes }
            });
            await readyPromise;

            let nextIndex = 0;
            let completedCount = 0;

            setStatus(`Receiving ${fileName} (${totalChunks} chunks via ${storageLabel})...`);

            const runWorkerLane = async () => {
                while (nextIndex < totalChunks) {
                    const idx = nextIndex++;
                    const encrypted = await fetchChunkWithRetry(idx);
                    const decrypted = await new Promise((resolve, reject) => {
                        pending.set(idx, { resolve, reject });
                        worker.postMessage(
                            {
                                type: 'decrypt-chunk',
                                payload: {
                                    chunk: encrypted,
                                    index: idx,
                                    expectedHash: chunkHashes[idx] || null
                                }
                            },
                            [encrypted]
                        );
                    });
                    await activeOutputStore.writeChunk(idx, decrypted);
                    completedCount++;
                    updateProgress(completedCount, totalChunks);
                }
            };

            const lanes = Array.from({ length: Math.min(CONCURRENCY, Math.max(totalChunks, 1)) }, runWorkerLane);
            await Promise.all(lanes);

            worker.terminate();
            worker = null;

            setStatus('Finalizing file & verifying checksum...');
            const finalFile = await activeOutputStore.finalize();
            const verifiedSha256 = await activeOutputStore.verifyFullSha256(finalFile, manifest.fileSha256);

            const verifyRes = await fetch('/api/verify', {
                method: 'POST',
                headers: {
                    'Authorization': `Bearer ${seatToken}`,
                    'Content-Type': 'application/json'
                },
                body: JSON.stringify({ completed: true, sha256: verifiedSha256 })
            });

            const container =
                document.getElementById('lan-save-slot') ||
                (document.getElementById('lan-status') && document.getElementById('lan-status').parentElement) ||
                document.body;

            window.FileStore.renderSaveActions({
                container,
                containerId: 'lan-save-actions',
                file: finalFile,
                fileName,
                mimeType,
                autoClick: true,
                onClear: async () => {
                    await clearActiveStore();
                    setStatus('Temporary copy cleared.');
                }
            });

            if (verifyRes.ok) {
                setStatus(`Verified (${storageLabel}): ${fileName}. If download did not start, tap "Save" below.`);
            } else {
                setStatus(`File decrypted (${fileName}), but host verification returned HTTP ${verifyRes.status}. Tap "Save" below.`);
            }
        } catch (err) {
            if (worker) worker.terminate();
            await clearActiveStore();
            setStatus('Transfer failed: ' + ((err && (err.message || err.name)) || String(err)));
        }
    }

    global.LanDownloader = {
        joinRoom,
        startDownload
    };
})(typeof window !== 'undefined' ? window : this);
