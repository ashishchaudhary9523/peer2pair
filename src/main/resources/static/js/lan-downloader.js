/**
 * lan-downloader.js - LAN Mode Receiver with OPFS low-memory streaming,
 * persistent chunk journal, and explicit resumable transfer states.
 */
(function (global) {
    'use strict';

    const CONCURRENCY = 3;
    const MAX_RETRIES = 3;
    const STATES = (global.TransferIntel && global.TransferIntel.STATES) || {
        QUEUED: 'QUEUED', CONNECTING: 'CONNECTING', TRANSFERRING: 'TRANSFERRING',
        PAUSED: 'PAUSED', RECONNECTING: 'RECONNECTING', VERIFYING: 'VERIFYING',
        COMPLETED: 'COMPLETED', FAILED: 'FAILED', CANCELLED: 'CANCELLED'
    };

    let seatToken = null;
    let sessionSecret = readSecretFromHash();
    let joinedSessionId = null;
    let dropboxModeRefresh = null;
    let activeOutputStore = null;

    let transferState = STATES.QUEUED;
    let pauseRequested = false;
    let activeTransferId = null;
    let lastJoinData = null;
    let haveBits = null;
    let uniqueHaveCount = 0;
    let requestedOnThisSeat = new Set();
    let currentManifest = null;
    let journalSaveAt = 0;
    let journalSaveFailed = false;
    let chunkRetryCount = 0;

    function readSecretFromHash() {
        const raw = (window.location.hash || '').replace(/^#/, '').trim();
        if (!raw) return '';
        if (raw.startsWith('key=')) {
            return decodeURIComponent(raw.slice(4));
        }
        return raw;
    }

    function setState(state) {
        transferState = state;
        const container = document.getElementById('progress-container');
        if (container) container.setAttribute('data-transfer-state', state);
        const statusEl = document.getElementById('lan-status');
        if (statusEl) statusEl.setAttribute('data-transfer-state', state);
    }

    function setStatus(text, state) {
        if (state) setState(state);
        const statusEl = document.getElementById('lan-status');
        if (statusEl) {
            const warning = text.includes('resume after reload') ? '' : journalSaveFailed
                ? ' Progress could not be saved; this transfer may not resume after reload.'
                : activeOutputStore && activeOutputStore.mode !== 'opfs'
                    ? ' Temporary storage is in memory; this transfer cannot resume after reload.'
                    : '';
            statusEl.setAttribute('data-transfer-state', transferState);
            const formatted = `[${transferState}] ${text}${warning}`;
            if (statusEl.textContent !== formatted) statusEl.textContent = formatted;
        }
    }

    function updatePauseUi() {
        const pauseBtn = document.getElementById('btn-lan-pause');
        const retryBtn = document.getElementById('btn-lan-retry');
        const setupEl = document.getElementById('lan-setup-form');
        if (pauseBtn) {
            const canPause = transferState === STATES.TRANSFERRING || transferState === STATES.RECONNECTING;
            pauseBtn.style.display = canPause || transferState === STATES.PAUSED ? 'inline-flex' : 'none';
            pauseBtn.textContent = transferState === STATES.PAUSED ? 'Resume' : 'Pause';
            pauseBtn.setAttribute('aria-label', transferState === STATES.PAUSED ? 'Resume LAN transfer' : 'Pause LAN transfer');
            pauseBtn.setAttribute('aria-pressed', String(transferState === STATES.PAUSED));
            pauseBtn.disabled = false;
        }
        if (retryBtn) {
            retryBtn.style.display = transferState === STATES.FAILED ? 'inline-flex' : 'none';
        }
        if (setupEl) {
            setupEl.style.display = (transferState === STATES.FAILED || transferState === STATES.QUEUED) ? 'block' : 'none';
        }
    }

    async function persistJournal(record) {
        if (!global.TransferJournal || !activeTransferId || !currentManifest) {
            journalSaveFailed = true;
            return false;
        }
        try {
            const saved = await global.TransferJournal.saveTransfer({
                ...record,
                transferId: activeTransferId,
                mode: 'lan',
                sessionId: joinedSessionId,
                fileName: currentManifest.fileName,
                totalSize: currentManifest.totalSize,
                chunkSize: currentManifest.chunkSize,
                totalChunks: currentManifest.totalChunks,
                fileSha256: currentManifest.fileSha256,
                state: transferState,
                completedBitmap: global.TransferJournal.encodeBitmap(haveBits || new Uint8Array(0)),
                completedChunks: uniqueHaveCount,
                opfsName: activeOutputStore && activeOutputStore.opfsName ? activeOutputStore.opfsName : null
            });
            if (!saved) throw new Error('Browser storage did not save transfer progress.');
            journalSaveFailed = false;
            return true;
        } catch (err) {
            journalSaveFailed = true;
            console.error('[OmniDrop] Transfer progress could not be saved:', err);
            setStatus('Progress could not be saved; this transfer may not resume after reload.');
            return false;
        }
    }

    async function scheduledJournalSave(force) {
        const now = Date.now();
        if (!force && now - journalSaveAt < 1200) return;
        journalSaveAt = now;
        await persistJournal({});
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
        const e2eeCheckbox = document.getElementById('lan-dropbox-e2ee');
        const useE2ee = !!(e2eeCheckbox && e2eeCheckbox.checked);
        status.innerText = useE2ee ? 'Encrypting and sending to the host Dropbox...' : 'Sending to the host Dropbox...';
        try {
            let body = file;
            let uploadName = file.name;
            const headers = {
                'Authorization': `Bearer ${seatToken}`,
                'Content-Type': 'application/octet-stream'
            };
            if (useE2ee) {
                if (!sessionSecret) {
                    status.innerText = 'E2EE unavailable: missing room secret in URL.';
                    return;
                }
                if (file.size > 1024 * 1024 - 28) {
                    status.innerText = 'E2EE upload exceeds the 1 MiB Dropbox limit.';
                    return;
                }
                const iv = new Uint8Array(12);
                crypto.getRandomValues(iv);
                const rawSecret = Uint8Array.from(atob(sessionSecret.replace(/-/g, '+').replace(/_/g, '/')
                    + '='.repeat((4 - (sessionSecret.length % 4)) % 4)), (c) => c.charCodeAt(0));
                const hkdfKey = await crypto.subtle.importKey('raw', rawSecret, 'HKDF', false, ['deriveKey']);
                const aesKey = await crypto.subtle.deriveKey(
                    { name: 'HKDF', salt: new TextEncoder().encode('omnidrop-v1-dropbox-salt'),
                      info: new TextEncoder().encode('omnidrop-v1-dropbox-e2ee'), hash: 'SHA-256' },
                    hkdfKey,
                    { name: 'AES-GCM', length: 256 },
                    false,
                    ['encrypt']
                );
                const ciphertext = new Uint8Array(await crypto.subtle.encrypt(
                    { name: 'AES-GCM', iv, tagLength: 128 }, aesKey, await file.arrayBuffer()
                ));
                const payload = new Uint8Array(12 + ciphertext.length);
                payload.set(iv, 0);
                payload.set(ciphertext, 12);
                body = payload;
                uploadName = file.name + '.omnidrop.enc';
                headers['X-Dropbox-E2EE'] = '1';
            }
            headers['X-File-Name'] = encodeURIComponent(uploadName);
            const response = await fetch('/api/dropbox', {
                method: 'POST',
                headers,
                body
            });
            if (response.ok) {
                const result = await response.json();
                status.innerText = useE2ee
                    ? `Sent encrypted ${result.fileName} (host sees only ciphertext).`
                    : `Sent ${result.fileName} (plaintext in host RAM).`;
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

    const pauseButton = document.getElementById('btn-lan-pause');
    if (pauseButton) {
        pauseButton.addEventListener('click', () => {
            if (transferState === STATES.PAUSED) {
                pauseRequested = false;
                setState(STATES.TRANSFERRING);
                setStatus('Resuming from completed chunks...');
                lastJoinData = lastJoinData || {};
                startDownload(lastJoinData);
            } else if (transferState === STATES.TRANSFERRING || transferState === STATES.RECONNECTING) {
                pauseRequested = true;
                setStatus('Pause requested; finishing in-flight chunks before pausing.', transferState);
            }
        });
    }
    const retryButton = document.getElementById('btn-lan-retry');
    if (retryButton) {
        retryButton.addEventListener('click', () => {
            setStatus('Ready to retry from verified chunks.', STATES.QUEUED);
            updatePauseUi();
        });
    }

    function updateProgress(current, total, label) {
        const safeTotal = total || 1;
        const percent = Math.round((current / safeTotal) * 100);
        const fill = document.getElementById('progress-fill');
        const container = document.getElementById('progress-container');
        if (fill) fill.style.width = percent + '%';
        if (container) {
            container.setAttribute('aria-valuenow', String(Math.max(0, Math.min(100, percent))));
            container.setAttribute('aria-valuetext', `${Math.max(0, Math.min(100, percent))} percent complete`);
        }
        const elapsedSec = Math.max(0.1, (Date.now() - (activeDownloadStartedAt || Date.now())) / 1000);
        const remaining = Math.max(0, (total - current) * (currentManifest ? currentManifest.chunkSize : 65536));
        const speedBps = (current * (currentManifest ? currentManifest.chunkSize : 65536)) / elapsedSec;
        const eta = global.TransferIntel ? global.TransferIntel.formatEta(remaining, speedBps) : '—';
        setStatus(label || `Receiving & decrypting chunk ${current} of ${total} (${percent}%, ETA ${eta})...`);
    }

    let activeDownloadStartedAt = 0;

    async function fetchChunkWithRetry(index) {
        let lastErr;
        for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            if (pauseRequested) throw new Error('PAUSED');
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
                    chunkRetryCount++;
                    const delay = global.TransferIntel
                        ? global.TransferIntel.computeBackoffMs(attempt, 250, 2000)
                        : 250 * (attempt + 1);
                    setState(STATES.RECONNECTING);
                    await new Promise((r) => setTimeout(r, delay));
                    if (!pauseRequested) setState(STATES.TRANSFERRING);
                }
            }
        }
        throw lastErr;
    }

    function base64ToUint8Array(b64) {
        return Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
    }

    async function clearActiveStore(deleteJournal, preserveFile) {
        if (activeOutputStore) {
            const store = activeOutputStore;
            activeOutputStore = null;
            await (preserveFile ? store.suspend() : store.cleanup());
        }
        if (deleteJournal && activeTransferId && global.TransferJournal) {
            await global.TransferJournal.deleteTransfer(activeTransferId);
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
            setStatus('Missing decryption key (#secret) in URL. Please re-scan the QR code.', STATES.FAILED);
            updatePauseUi();
            return;
        }
        if (!window.crypto || !window.crypto.subtle) {
            setStatus('Web Crypto unavailable. Open this link over HTTPS.', STATES.FAILED);
            updatePauseUi();
            return;
        }

        const pin = pinInput.value.trim();
        if (!pin) {
            setStatus('Please enter a 4-digit PIN.', STATES.QUEUED);
            return;
        }

        setStatus('Verifying PIN and claiming seat...', STATES.CONNECTING);
        updatePauseUi();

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
                requestedOnThisSeat = new Set();
                updateDropboxForm(!!data.dropboxEnabled);
                startDropboxModeRefresh();
                lastJoinData = data;
                await startDownload(data);
            } else if (res.status === 403) {
                setStatus('Join failed: Invalid PIN, room locked, or IP banned.', STATES.FAILED);
            } else if (res.status === 404) {
                setStatus('Join failed: No active broadcast session.', STATES.FAILED);
            } else if (res.status === 429) {
                setStatus('Join failed: Room is full or rate-limited.', STATES.FAILED);
            } else {
                setStatus('Join failed with status ' + res.status, STATES.FAILED);
            }
        } catch (e) {
            setStatus('Join error: ' + (e.message || e), STATES.FAILED);
        }
        updatePauseUi();
    }

    async function startDownload(joinData) {
        const setupEl = document.getElementById('lan-setup-form');
        const progressContainer = document.getElementById('progress-container');
        if (setupEl) setupEl.style.display = 'none';
        if (progressContainer) progressContainer.style.display = 'block';
        const progressFill = document.getElementById('progress-fill');
        if (progressFill) progressFill.style.width = '0%';
        if (progressContainer) {
            progressContainer.setAttribute('aria-valuenow', '0');
            progressContainer.setAttribute('aria-valuetext', '0 percent complete');
        }

        pauseRequested = false;
        chunkRetryCount = 0;
        setState(STATES.CONNECTING);
        if (activeOutputStore && activeTransferId && currentManifest) {
            await scheduledJournalSave(true);
        }
        await clearActiveStore(false, true);
        activeDownloadStartedAt = Date.now();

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
            currentManifest = manifest;
            const totalChunks = manifest.totalChunks;
            const chunkSize = manifest.chunkSize || joinData.chunkSize || 65536;
            const totalSize = typeof manifest.totalSize === 'number' ? manifest.totalSize : (joinData.totalSize || 0);
            const fileName = manifest.fileName || joinData.fileName || 'shared-file';
            const mimeType = manifest.mimeType || joinData.mimeType || 'application/octet-stream';
            const baseIVBytes = base64ToUint8Array(manifest.baseIV || joinData.baseIV);
            const chunkHashes = Array.isArray(manifest.chunkHashes) ? manifest.chunkHashes : [];

            activeTransferId = global.TransferJournal
                ? global.TransferJournal.makeTransferId('lan', joinedSessionId, fileName, totalSize, totalChunks)
                : null;
            const prior = activeTransferId && global.TransferJournal
                ? await global.TransferJournal.getTransfer(activeTransferId)
                : null;
            const canResume = !!(prior && prior.fileSha256 === manifest.fileSha256
                && prior.totalChunks === totalChunks && prior.chunkSize === chunkSize && prior.opfsName
                && global.FileStore.isOpfsAvailable());

            haveBits = canResume
                ? global.TransferJournal.decodeBitmap(prior.completedBitmap, totalChunks)
                : new Uint8Array(totalChunks);
            uniqueHaveCount = canResume
                ? global.TransferJournal.countBitmap(haveBits)
                : 0;

            activeOutputStore = await window.FileStore.createOutputStore({
                fileName,
                mimeType,
                chunkSize,
                totalSize,
                prefix: 'lan',
                resumeName: canResume ? prior.opfsName : null,
                preserveExisting: canResume
            });
            const storageLabel = activeOutputStore.mode === 'opfs' ? 'OPFS disk buffer' : 'in-memory Blob';
            if (canResume && activeOutputStore.mode === 'opfs') {
                haveBits = await activeOutputStore.verifyChunks(haveBits, chunkHashes);
                uniqueHaveCount = global.TransferJournal.countBitmap(haveBits);
            } else {
                haveBits = new Uint8Array(totalChunks);
                uniqueHaveCount = 0;
            }
            const resumedFrom = uniqueHaveCount;
            await persistJournal({});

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
            setState(STATES.TRANSFERRING);
            setStatus(`Receiving ${fileName} (${totalChunks} chunks via ${storageLabel}${resumedFrom ? `, resuming ${resumedFrom} verified chunks` : ''})...`);
            updatePauseUi();
            updateProgress(resumedFrom, totalChunks, `Receiving ${fileName}; ${resumedFrom} of ${totalChunks} chunks already verified.`);

            const runWorkerLane = async () => {
                while (nextIndex < totalChunks) {
                    if (pauseRequested) return;
                    const idx = nextIndex++;
                    if (haveBits[idx]) continue;
                    const encrypted = await fetchChunkWithRetry(idx);
                    if (pauseRequested) return;
                    requestedOnThisSeat.add(idx);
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
                    haveBits[idx] = 1;
                    uniqueHaveCount++;
                    updateProgress(uniqueHaveCount, totalChunks);
                    await scheduledJournalSave(false);
                }
            };

            const lanes = Array.from({ length: Math.min(CONCURRENCY, Math.max(totalChunks, 1)) }, runWorkerLane);
            await Promise.all(lanes);

            if (pauseRequested) {
                await persistJournal({});
                setStatus(`Paused at ${uniqueHaveCount}/${totalChunks} verified chunks. Temporary copy kept for resume.`, STATES.PAUSED);
                updatePauseUi();
                return;
            }

            worker.terminate();
            worker = null;

            setState(STATES.VERIFYING);
            setStatus('Finalizing file & verifying checksum...');
            const finalFile = await activeOutputStore.finalize();
            const verifiedSha256 = await activeOutputStore.verifyFullSha256(finalFile, manifest.fileSha256);
            const elapsedSec = Math.max(0.1, (Date.now() - activeDownloadStartedAt) / 1000);
            const routeSummary = global.TransferIntel.evaluateRouteDecision({
                transport: 'lan',
                retryCount: chunkRetryCount,
                measuredThroughputBytesPerSec: totalSize / elapsedSec
            });
            const receipt = global.TransferIntel.generateTransferProof({
                transferId: activeTransferId,
                sessionId: joinedSessionId,
                fileName,
                totalSize,
                wireSizeBytes: totalSize,
                fileSha256: verifiedSha256,
                verificationMode: 'full-file-sha256',
                verificationPassed: true,
                transport: 'lan',
                files: [{
                    fileName,
                    relativePath: fileName,
                    sizeBytes: totalSize,
                    sha256: verifiedSha256
                }],
                routeSummary,
                chunksFromSender: requestedOnThisSeat.size,
                chunksFromPeers: 0,
                totalChunks,
                retryCount: chunkRetryCount,
                resumedChunks: resumedFrom,
                completedAt: Date.now()
            });
            if (!receipt) throw new Error('A verified delivery receipt could not be generated from the transfer manifest.');

            let hostVerifyMessage = 'Host dashboard confirmation skipped';
            if (requestedOnThisSeat.size === totalChunks) {
                const verifyRes = await fetch('/api/verify', {
                    method: 'POST',
                    headers: {
                        'Authorization': `Bearer ${seatToken}`,
                        'Content-Type': 'application/json'
                    },
                    body: JSON.stringify({ completed: true, sha256: verifiedSha256 })
                });
                hostVerifyMessage = verifyRes.ok
                    ? 'Host verified'
                    : `Host verification returned HTTP ${verifyRes.status}`;
            } else {
                hostVerifyMessage = 'Verified locally (resumed across seat tokens; host cannot attribute earlier chunks to this seat)';
            }

            setState(STATES.COMPLETED);
            await persistJournal({ completedAt: Date.now() });
            if (global.TransferJournal && activeOutputStore.opfsName) {
                await global.TransferJournal.cleanupExpiredArtifacts(Date.now(), [activeOutputStore.opfsName]);
            }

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
                    await clearActiveStore(true);
                    setStatus('Temporary copy cleared.', STATES.CANCELLED);
                    updatePauseUi();
                }
            });
            global.TransferIntel.renderReceiptActions(receipt, container, 'lan-receipt-actions');

            const resumeWarning = journalSaveFailed ? ' Progress may not resume after reload.' : '';
            setStatus(`${hostVerifyMessage} (${storageLabel}): ${fileName}. ${routeSummary.explanation} If download did not start, tap "Save" below.${resumeWarning}`);
            updatePauseUi();
        } catch (err) {
            if (worker) worker.terminate();
            const reason = (err && (err.message || err.name)) || String(err);
            if (reason === 'PAUSED') {
                await persistJournal({});
                setStatus(`Paused at ${uniqueHaveCount}/${totalChunks} verified chunks. Temporary copy kept for resume.`, STATES.PAUSED);
            } else {
                setState(STATES.FAILED);
                await persistJournal({});
                setStatus(`Transfer failed: ${reason}. Re-enter PIN and press Join Room to resume from completed chunks.`, STATES.FAILED);
            }
            updatePauseUi();
        }
    }

    global.LanDownloader = {
        joinRoom,
        startDownload,
        getState: () => transferState
    };
})(typeof window !== 'undefined' ? window : this);
