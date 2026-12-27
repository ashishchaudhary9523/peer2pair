/**
 * app.js - Main client-side router & event handler for index.html
 * Handles LAN receiver/host routing, Signaling Send/Receive tabs, and hash detection.
 */
document.addEventListener('DOMContentLoaded', async () => {
    const toast = document.getElementById('toast');
    function showToast(msg) {
        if (!toast) return;
        toast.innerText = msg;
        toast.classList.add('show');
        setTimeout(() => toast.classList.remove('show'), 2000);
    }

    if (window.TransferJournal) {
        try {
            const cleanup = await window.TransferJournal.cleanupExpiredArtifacts();
            if (cleanup.removedFiles.length > 0) {
                console.info(`[OmniDrop] Removed ${cleanup.removedFiles.length} expired temporary file(s).`);
            }
        } catch (err) {
            console.warn('[OmniDrop] Expired temporary files could not be fully cleaned:', err);
        }
    }

    // Check protocol warning for Web Crypto
    if (window.location.protocol === 'http:' &&
        window.location.hostname !== 'localhost' &&
        window.location.hostname !== '127.0.0.1' &&
        window.location.hostname !== '[::1]') {
        const warningEl = document.getElementById('https-warning');
        if (warningEl) warningEl.style.display = 'block';
    }

    // Tab switching for Signaling mode
    const tabSend = document.getElementById('tab-send');
    const tabReceive = document.getElementById('tab-receive');
    const cardSend = document.getElementById('card-send');
    const cardReceive = document.getElementById('card-receive');

    function switchTab(tab) {
        const sending = tab === 'send';
        if (tabSend) {
            tabSend.classList.toggle('active', sending);
            tabSend.setAttribute('aria-selected', String(sending));
            tabSend.tabIndex = sending ? 0 : -1;
        }
        if (tabReceive) {
            tabReceive.classList.toggle('active', !sending);
            tabReceive.setAttribute('aria-selected', String(!sending));
            tabReceive.tabIndex = sending ? -1 : 0;
        }
        if (cardSend) {
            cardSend.style.display = sending ? 'block' : 'none';
            cardSend.setAttribute('aria-hidden', String(!sending));
        }
        if (cardReceive) {
            cardReceive.style.display = sending ? 'none' : 'block';
            cardReceive.setAttribute('aria-hidden', String(sending));
        }
    }

    if (tabSend) tabSend.addEventListener('click', () => switchTab('send'));
    if (tabReceive) tabReceive.addEventListener('click', () => switchTab('receive'));
    [tabSend, tabReceive].filter(Boolean).forEach((tab) => {
        tab.addEventListener('keydown', (event) => {
            if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return;
            event.preventDefault();
            const nextTab = event.key === 'Home'
                ? tabSend
                : event.key === 'End'
                    ? tabReceive
                    : tab === tabSend ? tabReceive : tabSend;
            if (!nextTab) return;
            switchTab(nextTab === tabSend ? 'send' : 'receive');
            nextTab.focus();
        });
    });

    // Signaling Sender file picker
    const wanDropzone = document.getElementById('wan-dropzone');
    const wanFileInput = document.getElementById('wan-file-input');
    const wanFolderInput = document.getElementById('wan-folder-input');
    const wanFileQueue = [];
    let wanQueuePaused = false;
    const queueList = document.getElementById('wan-transfer-queue');
    const queueStatus = document.getElementById('wan-queue-status');
    const startQueueButton = document.getElementById('btn-wan-start-queue');
    const pauseQueueButton = document.getElementById('btn-wan-pause-queue');
    const duplicatePolicy = document.getElementById('wan-duplicate-policy');
    const compressionToggle = document.getElementById('wan-compression-toggle');

    function renderFileQueue() {
        if (!queueList) return;
        queueList.replaceChildren();
        wanFileQueue.forEach((item, index) => {
            const row = document.createElement('li');
            row.style.cssText = 'display:flex;align-items:center;gap:6px;flex-wrap:wrap;margin:8px 0;';
            const names = item.files.map((file) => file.webkitRelativePath || file.name);
            const summary = document.createElement('span');
            summary.style.cssText = 'flex:1;min-width:120px;';
            summary.textContent = `${item.paused ? 'Paused' : 'Queued'} • ${names.length} file(s) • ${names.slice(0, 2).join(', ')}${names.length > 2 ? ', …' : ''}`;
            row.appendChild(summary);
            const addAction = (label, action, disabled) => {
                const button = document.createElement('button');
                button.type = 'button';
                button.textContent = label;
                button.disabled = !!disabled;
                button.addEventListener('click', action);
                if (label === '↑') button.setAttribute('aria-label', `Move batch ${index + 1} up`);
                else if (label === '↓') button.setAttribute('aria-label', `Move batch ${index + 1} down`);
                else if (label === 'Remove') button.setAttribute('aria-label', `Remove batch ${index + 1}`);
                else button.setAttribute('aria-label', `${label} batch ${index + 1}`);
                row.appendChild(button);
            };
            addAction('↑', () => {
                const moved = window.TransferQueue.moveItem(wanFileQueue, item.id, -1);
                wanFileQueue.splice(0, wanFileQueue.length, ...moved);
                renderFileQueue();
            }, index === 0);
            addAction('↓', () => {
                const moved = window.TransferQueue.moveItem(wanFileQueue, item.id, 1);
                wanFileQueue.splice(0, wanFileQueue.length, ...moved);
                renderFileQueue();
            }, index === wanFileQueue.length - 1);
            addAction(item.paused ? 'Resume' : 'Pause', () => {
                item.paused = !item.paused;
                renderFileQueue();
            });
            addAction('Remove', () => {
                wanFileQueue.splice(index, 1);
                renderFileQueue();
            });
            queueList.appendChild(row);
        });
        const pausedBatches = wanFileQueue.filter((item) => item.paused).length;
        if (queueStatus) {
            queueStatus.textContent = wanQueuePaused
                ? `Queue paused with ${wanFileQueue.length} batch(es) waiting.`
                : wanFileQueue.length
                    ? `${wanFileQueue.length} batch(es) queued${pausedBatches ? `; ${pausedBatches} paused` : ''}.`
                    : 'No files queued.';
        }
        if (window.WanSwarm && window.WanSwarm.setSenderQueuedStatus) {
            const queueState = wanQueuePaused || (wanFileQueue.length > 0 && pausedBatches === wanFileQueue.length)
                ? 'PAUSED'
                : 'QUEUED';
            const senderQueueText = wanQueuePaused
                ? `Queue paused with ${wanFileQueue.length} batch(es) waiting.`
                : wanFileQueue.length
                    ? `${wanFileQueue.length} batch(es) queued${pausedBatches ? `; ${pausedBatches} paused` : ''}.`
                    : 'No files queued. Select files to create a share.';
            window.WanSwarm.setSenderQueuedStatus(senderQueueText, queueState);
        }
        if (startQueueButton) startQueueButton.disabled = wanFileQueue.length === 0;
        if (pauseQueueButton) pauseQueueButton.textContent = wanQueuePaused ? 'Resume Queue' : 'Pause Queue';
    }

    function addFilesToQueue(fileList) {
        const files = Array.from(fileList || []);
        if (!files.length) return;
        const result = window.TransferQueue.addBatch(
            wanFileQueue,
            files,
            duplicatePolicy ? duplicatePolicy.value : 'warn'
        );
        wanFileQueue.splice(0, wanFileQueue.length, ...result.queue);
        renderFileQueue();
        if (queueStatus && result.duplicates.length) {
            const exact = result.duplicates.filter((duplicate) => duplicate.certainty === 'exact').length;
            queueStatus.textContent = `Duplicate ${exact ? 'match' : 'name/size match'} detected. Policy: ${duplicatePolicy ? duplicatePolicy.value : 'warn'}; ${result.skipped.length} skipped.`;
        }
    }

    if (wanDropzone && wanFileInput) {
        wanDropzone.addEventListener('click', () => wanFileInput.click());
        wanDropzone.addEventListener('keydown', (event) => {
            if (event.key === 'Enter' || event.key === ' ') {
                event.preventDefault();
                wanFileInput.click();
            }
        });
        wanDropzone.addEventListener('dragover', (e) => { e.preventDefault(); wanDropzone.classList.add('dragover'); });
        wanDropzone.addEventListener('dragleave', () => wanDropzone.classList.remove('dragover'));
        wanDropzone.addEventListener('drop', (e) => {
            e.preventDefault();
            wanDropzone.classList.remove('dragover');
            addFilesToQueue(e.dataTransfer.files);
        });
        wanFileInput.addEventListener('change', () => {
            addFilesToQueue(wanFileInput.files);
            wanFileInput.value = '';
        });
    }
    const chooseFilesButton = document.getElementById('btn-wan-choose-files');
    if (chooseFilesButton && wanFileInput) chooseFilesButton.addEventListener('click', () => wanFileInput.click());
    const chooseFolderButton = document.getElementById('btn-wan-choose-folder');
    if (chooseFolderButton && wanFolderInput) {
        chooseFolderButton.addEventListener('click', () => wanFolderInput.click());
        wanFolderInput.addEventListener('change', () => {
            addFilesToQueue(wanFolderInput.files);
            wanFolderInput.value = '';
        });
    }
    if (pauseQueueButton) {
        pauseQueueButton.addEventListener('click', () => {
            wanQueuePaused = !wanQueuePaused;
            renderFileQueue();
        });
    }
    if (startQueueButton) {
        startQueueButton.addEventListener('click', async () => {
            const runnable = window.TransferQueue.getRunnableItems(
                wanFileQueue,
                window.WanSwarm.isSenderActive() ? 1 : 0,
                window.TransferQueue.MAX_ACTIVE_TRANSFERS,
                wanQueuePaused
            );
            if (!runnable.length) {
                if (queueStatus) queueStatus.textContent = wanQueuePaused
                    ? 'Queue is paused.'
                    : 'Stop the active share or resume a queued batch before starting another.';
                return;
            }
            const batch = runnable[0];
            if (queueStatus) queueStatus.textContent = 'Preparing queued batch...';
            const started = await window.WanSwarm.startSenderFlow(
                batch.files,
                !!(compressionToggle && compressionToggle.checked)
            );
            if (started) {
                const index = wanFileQueue.findIndex((item) => item.id === batch.id);
                if (index >= 0) wanFileQueue.splice(index, 1);
                renderFileQueue();
            } else if (queueStatus) {
                queueStatus.textContent = 'Batch could not start; it remains queued.';
            }
        });
    }
    renderFileQueue();

    // Sender Copy & Stop buttons
    const btnCopyCode = document.getElementById('btn-copy-code');
    if (btnCopyCode) {
        btnCopyCode.addEventListener('click', () => {
            const code = document.getElementById('wan-code-display').innerText;
            if (code && code !== '---') {
                navigator.clipboard.writeText(code);
                showToast('Copied Code: ' + code);
            }
        });
    }

    const btnCopyKey = document.getElementById('btn-copy-key');
    if (btnCopyKey) {
        btnCopyKey.addEventListener('click', () => {
            const key = window.WanSwarm.getActiveSecret();
            if (key) {
                navigator.clipboard.writeText(key);
                showToast('Copied Decryption Key!');
            }
        });
    }

    const btnCopyShareLink = document.getElementById('btn-copy-share-link');
    if (btnCopyShareLink) {
        btnCopyShareLink.addEventListener('click', () => {
            const shareUrl = document.getElementById('wan-share-url').value;
            if (shareUrl) {
                navigator.clipboard.writeText(shareUrl);
                showToast('Copied Share Link!');
            }
        });
    }

    const btnWanStop = document.getElementById('btn-wan-stop');
    if (btnWanStop) {
        btnWanStop.addEventListener('click', () => {
            window.WanSwarm.stopSession(false);
            if (wanFileInput) wanFileInput.value = '';
        });
    }

    // Signaling Receiver controls
    const btnWanConnect = document.getElementById('btn-wan-connect');
    const btnWanCancel = document.getElementById('btn-wan-cancel');
    const btnWanRetry = document.getElementById('btn-wan-retry');
    const wanCodeInput = document.getElementById('wan-code-input');
    const wanKeyInput = document.getElementById('wan-key-input');
    const wanKeyGroup = document.getElementById('wan-key-group');
    const wanForwardingToggle = document.getElementById('wan-forwarding-toggle');
    if (wanForwardingToggle) {
        wanForwardingToggle.addEventListener('change', () => {
            window.WanSwarm.setForwardingEnabled(wanForwardingToggle.checked);
        });
    }

    function triggerReceiverConnect() {
        const code = wanCodeInput ? wanCodeInput.value.trim() : '';
        const key = wanKeyInput ? wanKeyInput.value.trim() : '';
        if (code) {
            window.WanSwarm.startReceiverFlow(code, key);
        }
    }

    if (btnWanConnect && wanCodeInput) {
        btnWanConnect.addEventListener('click', triggerReceiverConnect);
        wanCodeInput.addEventListener('keydown', (e) => {
            if (e.key === 'Enter') triggerReceiverConnect();
        });
    }
    if (wanKeyInput) {
        wanKeyInput.addEventListener('keydown', (e) => {
            if (e.key === 'Enter') triggerReceiverConnect();
        });
    }
    if (btnWanCancel) {
        btnWanCancel.addEventListener('click', () => {
            window.WanSwarm.stopSession(false);
            btnWanCancel.style.display = 'none';
            if (btnWanRetry) btnWanRetry.style.display = 'inline-flex';
        });
    }
    if (btnWanRetry) {
        btnWanRetry.addEventListener('click', triggerReceiverConnect);
    }

    // LAN Receiver join
    const btnLanJoin = document.getElementById('btn-lan-join');
    const lanPinInput = document.getElementById('lan-pin-input');
    if (btnLanJoin && lanPinInput) {
        btnLanJoin.addEventListener('click', () => {
            if (window.LanDownloader && window.LanDownloader.joinRoom) {
                window.LanDownloader.joinRoom();
            }
        });
        lanPinInput.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' && window.LanDownloader && window.LanDownloader.joinRoom) {
                window.LanDownloader.joinRoom();
            }
        });
    }

    // Diagnostics toggle & privacy-preserving report export
    const btnToggleDiagnostics = document.getElementById('btn-toggle-diagnostics');
    const btnExportDiagnostics = document.getElementById('btn-export-diagnostics');
    const diagnosticsPanel = document.getElementById('wan-diagnostics-panel');
    if (btnToggleDiagnostics && diagnosticsPanel) {
        btnToggleDiagnostics.addEventListener('click', () => {
            const visible = diagnosticsPanel.style.display === 'block';
            diagnosticsPanel.style.display = visible ? 'none' : 'block';
            btnToggleDiagnostics.textContent = visible ? 'Diagnostics' : 'Hide Diagnostics';
            if (btnExportDiagnostics) btnExportDiagnostics.style.display = visible ? 'none' : 'inline-flex';
            if (!visible && window.WanSwarm && window.WanSwarm.renderDiagnosticsPanel) {
                window.WanSwarm.renderDiagnosticsPanel();
            }
        });
    }
    if (btnExportDiagnostics) {
        btnExportDiagnostics.addEventListener('click', () => {
            if (window.WanSwarm && window.WanSwarm.exportDiagnostics) window.WanSwarm.exportDiagnostics();
        });
    }

    // Detect mode from /api/mode
    let mode = 'signaling';
    let isLoopback = false;
    let modeData = null;
    try {
        const res = await fetch('/api/mode', { cache: 'no-store' });
        if (res.ok) {
            const data = await res.json();
            mode = data.mode || 'lan';
            isLoopback = !!data.isLoopback;
            modeData = data;
        } else {
            mode = 'signaling';
        }
    } catch (e) {
        mode = 'signaling';
    }

    const isHostLoopback = (window.location.hostname === 'localhost' ||
                            window.location.hostname === '127.0.0.1' ||
                            window.location.hostname === '[::1]' ||
                            isLoopback);

    if (mode === 'lan') {
        const hasSecretHash = window.location.hash && window.location.hash.length > 1;

        if (isHostLoopback && !hasSecretHash) {
            const hostBanner = document.getElementById('lan-host-banner');
            if (hostBanner) hostBanner.style.display = 'block';
        }

        const lanSection = document.getElementById('lan-section');
        if (lanSection) lanSection.style.display = 'block';
        const wanSection = document.getElementById('wan-section');
        if (wanSection) wanSection.style.display = 'none';
        const manualHint = document.getElementById('lan-manual-hint');
        if (manualHint && modeData && modeData.activeIp) {
            const candidates = Array.isArray(modeData.candidateIps) ? modeData.candidateIps : [modeData.activeIp];
            manualHint.style.display = 'block';
            const lanPort = modeData.port || 8443;
            manualHint.textContent = 'Host unreachable? Open the join URL directly in this browser: '
                + candidates.map((ip) => `https://${ip}:${lanPort}/`).join('  or  ')
                + ' (works offline; accept the self-signed TLS warning).';
        }
    } else {
        const lanSection = document.getElementById('lan-section');
        if (lanSection) lanSection.style.display = 'none';
        const wanSection = document.getElementById('wan-section');
        if (wanSection) wanSection.style.display = 'block';

        // Check if receiver URL with #code=...&key=...
        const { code, key } = window.WanSwarm.parseHashParams();
        if (code) {
            switchTab('receive');
            if (wanCodeInput) wanCodeInput.value = code;
            if (wanKeyInput && key) wanKeyInput.value = key;
            if (wanKeyGroup) wanKeyGroup.style.display = key ? 'none' : 'block';
            const statusEl = document.getElementById('wan-receiver-status');
            if (statusEl) {
                statusEl.innerText = key
                    ? `Detected Code: ${code} with embedded key. Connecting...`
                    : `Detected Code: ${code}. Enter the Decryption Key to connect.`;
            }
            if (key) {
                window.WanSwarm.startReceiverFlow(code, key);
            }
        } else {
            switchTab('send');
            if (wanKeyGroup) wanKeyGroup.style.display = 'block';
        }
    }
});
