package com.implementomnidrop.codebase.ui;

import com.implementomnidrop.codebase.engine.ChunkCryptoEngine;
import com.implementomnidrop.codebase.engine.DropboxInboxService;
import com.implementomnidrop.codebase.engine.NetworkInterfaceProbe;
import com.implementomnidrop.codebase.engine.RoomPinService;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.CacheControl;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Controller
@Profile("lan")
public class HostDashboardController {

    @Autowired
    private ChunkCryptoEngine cryptoEngine;

    @Autowired
    private RoomPinService pinService;

    @Autowired
    private DropboxInboxService dropboxInbox;

    @Autowired
    private NetworkInterfaceProbe probe;

    @Value("${server.port:8443}")
    private int port;

    @Value("${omnidrop.max-upload-bytes:262144000}")
    private long maxUploadBytes;

    @PostConstruct
    public void connectSessionCleanup() {
        cryptoEngine.setSessionWipeListener(dropboxInbox::clearSession);
    }

    @GetMapping("/host")
    @ResponseBody
    public String getDashboard() {
        return """
                <!DOCTYPE html>
                <html lang="en">
                <head>
                    <meta charset="UTF-8">
                    <meta name="viewport" content="width=device-width, initial-scale=1.0">
                    <title>OmniDrop Host Dashboard</title>
                    <style>
                        body { font-family: system-ui, -apple-system, sans-serif; background: #121212; color: #e0e0e0; padding: 24px; margin: 0; line-height: 1.5; }
                        .container { max-width: 900px; margin: 0 auto; }
                        .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px; border-bottom: 1px solid #2a2a2a; padding-bottom: 16px; }
                        h1 { color: #bb86fc; margin: 0; font-size: 28px; }
                        .badge { background: #03dac6; color: #000; font-weight: bold; font-size: 12px; padding: 4px 8px; border-radius: 4px; }
                        .card { background: #1e1e1e; padding: 24px; border-radius: 12px; margin-bottom: 24px; box-shadow: 0 4px 12px rgba(0,0,0,0.3); }
                        .card h2 { margin-top: 0; color: #fff; font-size: 20px; border-bottom: 1px solid #333; padding-bottom: 8px; }
                        .dropzone { border: 2px dashed #444; border-radius: 8px; padding: 36px 20px; text-align: center; cursor: pointer; transition: all 0.2s; background: #181818; }
                        .dropzone.dragover { border-color: #bb86fc; background: #241d2c; }
                        .dropzone p { margin: 8px 0; color: #aaa; }
                        .dropzone .primary-text { font-size: 18px; color: #fff; font-weight: 500; }
                        .btn { display: inline-flex; align-items: center; justify-content: center; padding: 10px 18px; border-radius: 6px; border: none; font-weight: 600; cursor: pointer; font-size: 14px; transition: background 0.2s; text-decoration: none; }
                        .btn-primary { background: #bb86fc; color: #000; }
                        .btn-primary:hover { background: #a370db; }
                        .btn-secondary { background: #2c2c2c; color: #fff; border: 1px solid #444; }
                        .btn-secondary:hover { background: #3a3a3a; }
                        .btn-danger { background: #cf6679; color: #000; }
                        .btn-danger:hover { background: #b85365; }
                        .btn-active { background: #03dac6; color: #000; border-color: #03dac6; }
                        .btn-group { display: flex; gap: 12px; flex-wrap: wrap; margin-top: 16px; }
                        .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 24px; }
                        @media (max-width: 768px) { .grid-2 { grid-template-columns: 1fr; } }
                        .pin-box { text-align: center; background: #141414; padding: 16px; border-radius: 8px; border: 1px solid #2a2a2a; }
                        .pin { font-size: 52px; font-weight: 800; letter-spacing: 8px; color: #03dac6; font-family: monospace; margin: 8px 0; }
                        .countdown-container { width: 100%; height: 6px; background: #333; border-radius: 3px; overflow: hidden; margin-top: 8px; }
                        .countdown-bar { height: 100%; background: #03dac6; width: 100%; transition: width 1s linear; }
                        .qr-box { text-align: center; background: #141414; padding: 16px; border-radius: 8px; border: 1px solid #2a2a2a; display: flex; flex-direction: column; align-items: center; justify-content: center; min-height: 240px; }
                        .qr-img { background: white; padding: 12px; border-radius: 8px; display: inline-block; width: 200px; height: 200px; }
                        .qr-placeholder { color: #888; font-size: 14px; padding: 40px 20px; border: 1px dashed #444; border-radius: 8px; }
                        .file-info { background: #141414; padding: 14px; border-radius: 6px; margin-top: 16px; border: 1px solid #2a2a2a; font-size: 14px; }
                        .file-info span { color: #bb86fc; font-weight: 600; }
                        .progress-bar-container { width: 100%; height: 10px; background: #2a2a2a; border-radius: 5px; overflow: hidden; margin-top: 14px; display: none; }
                        .progress-bar-fill { height: 100%; background: #bb86fc; width: 0%; transition: width 0.2s; }
                        .progress-text { font-size: 13px; color: #aaa; margin-top: 6px; display: none; }
                        table { width: 100%; border-collapse: collapse; margin-top: 12px; }
                        th, td { text-align: left; padding: 12px; border-bottom: 1px solid #2a2a2a; font-size: 14px; }
                        th { color: #aaa; font-weight: 600; }
                        .status-verified { color: #03dac6; }
                        .status-streaming { color: #ffb74d; }
                        .toast { position: fixed; bottom: 20px; right: 20px; background: #03dac6; color: #000; padding: 12px 20px; border-radius: 6px; font-weight: bold; opacity: 0; transition: opacity 0.3s; pointer-events: none; z-index: 1000; }
                        .toast.show { opacity: 1; }
                    </style>
                </head>
                <body>
                    <div class="container">
                        <div class="header">
                            <div>
                                <h1>OmniDrop Host Dashboard</h1>
                                <p style="margin: 4px 0 0 0; color: #888; font-size: 14px;">Ephemeral in-memory TLS LAN broadcast</p>
                            </div>
                            <span class="badge" id="lan-ip-badge">LAN IP: ...</span>
                        </div>

                        <div class="card">
                            <h2>1. Broadcast a File</h2>
                            <div class="dropzone" id="dropzone">
                                <p class="primary-text">Drag & Drop file here, or click to browse</p>
                                <p>Files are sealed in 64 KB encrypted chunks directly to in-memory scratch storage</p>
                                <input type="file" id="file-input" style="display:none;">
                            </div>
                            <div class="progress-bar-container" id="upload-progress-container">
                                <div class="progress-bar-fill" id="upload-progress-fill"></div>
                            </div>
                            <div class="progress-text" id="upload-progress-text">Sealing file...</div>

                            <div class="file-info" id="session-info" style="display:none;">
                                <div>Active File: <span id="info-file-name">-</span> (<span id="info-file-size">-</span>, <span id="info-file-chunks">-</span> chunks)</div>
                                <div style="margin-top: 4px;">Session ID: <span id="info-session-id" style="font-family:monospace; font-size:12px;">-</span></div>
                            </div>
                        </div>

                        <div class="card">
                            <h2>2. Room Access & Pairing</h2>
                            <div class="grid-2">
                                <div>
                                    <div class="pin-box">
                                        <div style="font-size: 13px; color: #aaa; text-transform: uppercase; letter-spacing: 1px;">Current 4-Digit PIN</div>
                                        <div class="pin" id="pin">----</div>
                                        <div style="font-size: 12px; color: #888;">Rotates every 15 seconds</div>
                                        <div class="countdown-container">
                                            <div class="countdown-bar" id="countdown-bar"></div>
                                        </div>
                                    </div>
                                    <div class="btn-group">
                                        <button class="btn btn-primary" id="btn-copy-join">Copy LAN Join Link</button>
                                        <button class="btn btn-secondary" id="btn-open-local">Open Local Test Tab</button>
                                    </div>
                                </div>
                                <div>
                                    <div class="qr-box">
                                        <div id="qr-container">
                                            <div class="qr-placeholder" id="qr-placeholder">Upload a file to generate QR code</div>
                                            <img id="qr-image" class="qr-img" style="display:none;" alt="Room QR Code">
                                        </div>
                                    </div>
                                </div>
                            </div>
                            <div class="btn-group" style="margin-top: 20px; border-top: 1px solid #2a2a2a; padding-top: 16px;">
                                <button class="btn btn-secondary" id="btn-lock">Lock Room</button>
                                <button class="btn btn-secondary" id="btn-dropbox" aria-pressed="false">Dropbox Mode: OFF</button>
                                <button class="btn btn-danger" id="btn-wipe">Wipe Session</button>
                            </div>
                        </div>

                        <div class="card" id="dropbox-inbox-card">
                            <h2>Dropbox Inbox (RAM only — NOT E2E encrypted)</h2>
                            <p id="dropbox-inbox-status" style="color:#aaa;">Dropbox Mode is OFF.</p>
                            <p style="color:#ffb74d; font-size:12px; margin-top:4px;">Privacy notice: Dropbox uploads are sent over TLS and stored as plaintext bytes in this host's RAM until the session is wiped. Use only on a trusted LAN.</p>
                            <ul id="dropbox-inbox-list" style="padding-left:20px;"></ul>
                        </div>

                        <div class="card">
                            <h2>3. Active Receiver Seats</h2>
                            <table>
                                <thead>
                                    <tr>
                                        <th>Client IP</th>
                                        <th>Transferred</th>
                                        <th>Status</th>
                                        <th>Action</th>
                                    </tr>
                                </thead>
                                <tbody id="seats-table">
                                    <tr><td colspan="4" style="color:#666; text-align:center;">No connected receivers yet</td></tr>
                                </tbody>
                            </table>
                        </div>

                        <div class="card">
                            <h2>4. LAN Diagnostics &amp; IP Fallback</h2>
                            <p style="color:#aaa; font-size:13px;" id="diag-reason">Probing network interfaces...</p>
                            <p style="color:#888; font-size:12px;" id="diag-candidates"></p>
                            <div class="btn-group" id="diag-ip-buttons"></div>
                            <ul id="diag-notes" style="color:#aaa; font-size:12px; padding-left:20px;"></ul>
                            <p style="color:#888; font-size:12px;">Works fully offline — no internet, STUN, TURN, or DNS required. Seat tokens expire after 5 minutes.</p>
                        </div>
                    </div>
                    <div class="toast" id="toast">Copied to clipboard!</div>
                    <script src="/host/app.js"></script>
                </body>
                </html>
                """;
    }

    @GetMapping(value = "/host/app.js", produces = "application/javascript")
    @ResponseBody
    public ResponseEntity<String> getAppJs() {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body("""
                let currentSecret = null;
                let activeJoinUrl = null;
                let activeLocalTestUrl = null;
                let pinRotationSec = 15;
                let isLocked = false;
                let dropboxEnabled = false;
                let selectedIp = null;
                let activePort = 8443;

                const dropzone = document.getElementById('dropzone');
                const fileInput = document.getElementById('file-input');
                const uploadProgressContainer = document.getElementById('upload-progress-container');
                const uploadProgressFill = document.getElementById('upload-progress-fill');
                const uploadProgressText = document.getElementById('upload-progress-text');
                const sessionInfo = document.getElementById('session-info');
                const infoFileName = document.getElementById('info-file-name');
                const infoFileSize = document.getElementById('info-file-size');
                const infoFileChunks = document.getElementById('info-file-chunks');
                const infoSessionId = document.getElementById('info-session-id');
                const pinEl = document.getElementById('pin');
                const countdownBar = document.getElementById('countdown-bar');
                const qrImage = document.getElementById('qr-image');
                const qrPlaceholder = document.getElementById('qr-placeholder');
                const lanIpBadge = document.getElementById('lan-ip-badge');
                const btnCopyJoin = document.getElementById('btn-copy-join');
                const btnOpenLocal = document.getElementById('btn-open-local');
                const btnLock = document.getElementById('btn-lock');
                const btnDropbox = document.getElementById('btn-dropbox');
                const btnWipe = document.getElementById('btn-wipe');
                const seatsTable = document.getElementById('seats-table');
                const toast = document.getElementById('toast');
                const dropboxInboxStatus = document.getElementById('dropbox-inbox-status');
                const dropboxInboxList = document.getElementById('dropbox-inbox-list');

                function updateDropboxState(enabled) {
                    dropboxEnabled = !!enabled;
                    btnDropbox.innerText = `Dropbox Mode: ${dropboxEnabled ? 'ON' : 'OFF'}`;
                    btnDropbox.classList.toggle('btn-active', dropboxEnabled);
                    btnDropbox.setAttribute('aria-pressed', String(dropboxEnabled));
                    dropboxInboxStatus.innerText = dropboxEnabled
                        ? 'Dropbox ON — plaintext submissions are held in host RAM (not E2EE) until session wipe; E2EE-marked entries are opaque ciphertext.'
                        : 'Dropbox Mode is OFF.';
                    if (!dropboxEnabled) dropboxInboxList.innerHTML = '';
                }

                function renderDropboxInbox(entries) {
                    dropboxInboxList.replaceChildren();
                    if (!dropboxEnabled) return;
                    if (!Array.isArray(entries) || entries.length === 0) {
                        const empty = document.createElement('li');
                        empty.textContent = 'No submissions yet.';
                        dropboxInboxList.appendChild(empty);
                        return;
                    }
                    entries.forEach((entry) => {
                        const item = document.createElement('li');
                        const link = document.createElement('a');
                        link.href = `/host/dropbox/inbox/${encodeURIComponent(entry.id)}`;
                        link.textContent = `${entry.fileName} (${formatBytes(entry.size)})`;
                        link.style.color = '#bb86fc';
                        item.appendChild(link);
                        const detail = document.createElement('span');
                        detail.textContent = ` — from ${entry.uploader}${entry.e2ee ? ' [E2EE ciphertext]' : ' [plaintext in host RAM]'}`;
                        item.appendChild(detail);
                        dropboxInboxList.appendChild(item);
                    });
                }

                function showToast(msg) {
                    toast.innerText = msg;
                    toast.classList.add('show');
                    setTimeout(() => toast.classList.remove('show'), 2000);
                }

                function formatBytes(bytes) {
                    if (bytes === 0) return '0 B';
                    const k = 1024;
                    const sizes = ['B', 'KB', 'MB', 'GB'];
                    const i = Math.floor(Math.log(bytes) / Math.log(k));
                    return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
                }

                dropzone.addEventListener('click', () => fileInput.click());
                dropzone.addEventListener('dragover', (e) => { e.preventDefault(); dropzone.classList.add('dragover'); });
                dropzone.addEventListener('dragleave', () => dropzone.classList.remove('dragover'));
                dropzone.addEventListener('drop', (e) => {
                    e.preventDefault();
                    dropzone.classList.remove('dragover');
                    if (e.dataTransfer.files.length > 0) {
                        uploadFile(e.dataTransfer.files[0]);
                    }
                });

                fileInput.addEventListener('change', () => {
                    if (fileInput.files.length > 0) {
                        uploadFile(fileInput.files[0]);
                    }
                });

                async function uploadFile(file) {
                    uploadProgressContainer.style.display = 'block';
                    uploadProgressText.style.display = 'block';
                    uploadProgressFill.style.width = '0%';
                    uploadProgressFill.style.background = '#bb86fc';
                    uploadProgressText.innerText = `Uploading ${file.name}...`;

                    try {
                        const request = await new Promise((resolve, reject) => {
                            const xhr = new XMLHttpRequest();
                            xhr.open('POST', '/host/upload');
                            xhr.setRequestHeader('Content-Type', 'application/octet-stream');
                            xhr.setRequestHeader('X-File-Name', encodeURIComponent(file.name));
                            xhr.setRequestHeader('X-File-Type', file.type || 'application/octet-stream');
                            xhr.upload.addEventListener('progress', (event) => {
                                if (event.lengthComputable) {
                                    uploadProgressFill.style.width = Math.round((event.loaded / event.total) * 100) + '%';
                                }
                            });
                            xhr.upload.addEventListener('load', () => {
                                uploadProgressText.innerText = 'Upload sent; sealing file...';
                            });
                            xhr.onload = () => resolve(xhr);
                            xhr.onerror = () => reject(new Error('Network error while uploading file'));
                            xhr.send(file);
                        });

                        if (request.status >= 200 && request.status < 300) {
                            const data = JSON.parse(request.responseText);
                            uploadProgressText.innerText = 'Upload complete; sealing file...';
                            uploadProgressFill.style.width = '100%';
                            uploadProgressText.innerText = 'File sealed successfully!';
                            setTimeout(() => {
                                uploadProgressContainer.style.display = 'none';
                                uploadProgressText.style.display = 'none';
                            }, 1500);

                            currentSecret = data.secret;
                            activeJoinUrl = selectedIp
                                ? `https://${selectedIp}:${activePort}/#${currentSecret}`
                                : data.joinUrl;
                            activeLocalTestUrl = data.localTestUrl;
                            pinEl.innerText = data.pin;

                            sessionInfo.style.display = 'block';
                            infoFileName.innerText = data.fileName;
                            infoFileSize.innerText = formatBytes(data.totalSize);
                            infoFileChunks.innerText = data.totalChunks;
                            infoSessionId.innerText = data.sessionId;

                            qrPlaceholder.style.display = 'none';
                            qrImage.style.display = 'inline-block';
                            qrImage.src = `/host/qr?t=${Date.now()}`;

                            showToast('File sealed & QR ready!');
                        } else if (request.status === 413) {
                            uploadProgressText.innerText = 'Upload failed: File exceeds maximum allowed size (413 Payload Too Large).';
                            uploadProgressFill.style.background = '#cf6679';
                        } else {
                            uploadProgressText.innerText = 'Upload failed with status ' + request.status;
                            uploadProgressFill.style.background = '#cf6679';
                        }
                    } catch (err) {
                        uploadProgressText.innerText = 'Upload error: ' + err.message;
                        uploadProgressFill.style.background = '#cf6679';
                    }
                }

                btnCopyJoin.addEventListener('click', () => {
                    if (activeJoinUrl) {
                        navigator.clipboard.writeText(activeJoinUrl);
                        showToast('Copied LAN Join Link!');
                    } else {
                        showToast('Please upload a file first.');
                    }
                });

                btnOpenLocal.addEventListener('click', () => {
                    if (activeLocalTestUrl) {
                        window.open(activeLocalTestUrl, '_blank');
                    } else {
                        showToast('Please upload a file first.');
                    }
                });

                btnLock.addEventListener('click', async () => {
                    const res = await fetch('/host/lock', { method: 'POST' });
                    if (res.ok) {
                        const data = await res.json();
                        isLocked = data.locked;
                        btnLock.innerText = isLocked ? 'Unlock Room' : 'Lock Room';
                        showToast(isLocked ? 'Room Locked' : 'Room Unlocked');
                    }
                });

                btnDropbox.addEventListener('click', async () => {
                    btnDropbox.disabled = true;
                    try {
                        const res = await fetch('/host/dropbox', { method: 'POST' });
                        if (!res.ok) throw new Error(`HTTP ${res.status}`);
                        const data = await res.json();
                        updateDropboxState(data.dropboxEnabled);
                        renderDropboxInbox(data.inbox);
                        showToast(`Dropbox Mode: ${dropboxEnabled ? 'ON' : 'OFF'}`);
                    } catch (err) {
                        showToast('Dropbox toggle failed: ' + err.message);
                    } finally {
                        btnDropbox.disabled = false;
                    }
                });

                btnWipe.addEventListener('click', async () => {
                    if (confirm('Wipe active session and scratch files?')) {
                        await fetch('/host/wipe', { method: 'POST' });
                        sessionInfo.style.display = 'none';
                        qrImage.style.display = 'none';
                        qrPlaceholder.style.display = 'block';
                        currentSecret = null;
                        activeJoinUrl = null;
                        activeLocalTestUrl = null;
                        seatsTable.innerHTML = '<tr><td colspan="4" style="color:#666; text-align:center;">No connected receivers yet</td></tr>';
                        showToast('Session wiped.');
                    }
                });

                function updateCountdown() {
                    const now = Math.floor(Date.now() / 1000);
                    const remaining = pinRotationSec - (now % pinRotationSec);
                    const percent = (remaining / pinRotationSec) * 100;
                    countdownBar.style.width = percent + '%';
                }
                setInterval(updateCountdown, 1000);
                updateCountdown();

                const eventSource = new EventSource('/host/events');
                eventSource.onmessage = (e) => {
                    try {
                        const data = JSON.parse(e.data);
                        pinEl.innerText = data.pin;
                        lanIpBadge.innerText = `LAN IP: ${data.ip}:${data.port}`;

                        activePort = data.port || activePort;
                        if (data.hasSession) {
                            currentSecret = data.secret || currentSecret;
                            activeJoinUrl = selectedIp && currentSecret
                                ? `https://${selectedIp}:${activePort}/#${currentSecret}`
                                : data.joinUrl;
                            activeLocalTestUrl = data.localTestUrl;
                            if (qrImage.style.display === 'none') {
                                qrPlaceholder.style.display = 'none';
                                qrImage.style.display = 'inline-block';
                                qrImage.src = `/host/qr?t=${Date.now()}`;
                            }
                            sessionInfo.style.display = 'block';
                            infoFileName.innerText = data.fileName;
                            infoFileSize.innerText = formatBytes(data.totalSize);
                            infoFileChunks.innerText = data.totalChunks;
                            infoSessionId.innerText = data.sessionId;
                        } else {
                            activeJoinUrl = null;
                            activeLocalTestUrl = null;
                            sessionInfo.style.display = 'none';
                            qrImage.style.display = 'none';
                            qrPlaceholder.style.display = 'block';
                        }

                        isLocked = data.locked;
                        btnLock.innerText = isLocked ? 'Unlock Room' : 'Lock Room';
                        updateDropboxState(data.dropboxEnabled);
                        renderDropboxInbox(data.dropboxInbox);

                        seatsTable.replaceChildren();
                        if (data.seats && data.seats.length > 0) {
                            data.seats.forEach((s) => {
                                const tr = document.createElement('tr');
                                const tdIp = document.createElement('td');
                                tdIp.textContent = s.clientIp;
                                const tdBytes = document.createElement('td');
                                tdBytes.textContent = formatBytes(s.bytesTransferred || 0);
                                const tdStatus = document.createElement('td');
                                const badge = document.createElement('span');
                                badge.className = s.completed ? 'status-verified' : 'status-streaming';
                                badge.textContent = s.completed ? '✅ Verified' : '⏳ Streaming';
                                tdStatus.appendChild(badge);
                                const tdAction = document.createElement('td');
                                if (s.seatId) {
                                    const revokeBtn = document.createElement('button');
                                    revokeBtn.className = 'btn btn-danger';
                                    revokeBtn.style.cssText = 'padding:4px 10px;font-size:12px;';
                                    revokeBtn.textContent = 'Revoke';
                                    revokeBtn.addEventListener('click', async () => {
                                        await fetch(`/host/seats/${encodeURIComponent(s.seatId)}/revoke`, { method: 'POST' });
                                        showToast('Receiver seat revoked.');
                                    });
                                    tdAction.appendChild(revokeBtn);
                                }
                                tr.appendChild(tdIp);
                                tr.appendChild(tdBytes);
                                tr.appendChild(tdStatus);
                                tr.appendChild(tdAction);
                                seatsTable.appendChild(tr);
                            });
                        } else {
                            const tr = document.createElement('tr');
                            const td = document.createElement('td');
                            td.colSpan = 4;
                            td.style.cssText = 'color:#666; text-align:center;';
                            td.textContent = 'No connected receivers yet';
                            tr.appendChild(td);
                            seatsTable.appendChild(tr);
                        }
                    } catch (err) {}
                };

                async function loadDiagnostics() {
                    try {
                        const res = await fetch('/host/diagnostics', { cache: 'no-store' });
                        if (!res.ok) return;
                        const diag = await res.json();
                        activePort = diag.port || activePort;
                        document.getElementById('diag-reason').textContent = diag.selectionReason || '';
                        const candidates = Array.isArray(diag.candidateIps) ? diag.candidateIps : [];
                        document.getElementById('diag-candidates').textContent =
                            candidates.length > 1 ? `Detected ${candidates.length} candidate LAN IPs:` : 'Detected LAN IP:';
                        const buttons = document.getElementById('diag-ip-buttons');
                        buttons.replaceChildren();
                        candidates.forEach((ip) => {
                            const b = document.createElement('button');
                            b.className = 'btn ' + (ip === (selectedIp || diag.activeIp) ? 'btn-active' : 'btn-secondary');
                            b.textContent = ip === diag.activeIp ? `${ip} (auto)` : ip;
                            b.addEventListener('click', () => {
                                selectedIp = ip;
                                if (currentSecret) {
                                    activeJoinUrl = `https://${selectedIp}:${activePort}/#${currentSecret}`;
                                }
                                qrImage.src = `/host/qr?ip=${encodeURIComponent(ip)}&t=${Date.now()}`;
                                showToast(`Join link & QR now use ${ip}`);
                                loadDiagnostics();
                            });
                            buttons.appendChild(b);
                        });
                        const notes = document.getElementById('diag-notes');
                        notes.replaceChildren();
                        (diag.notes || []).forEach((note) => {
                            const li = document.createElement('li');
                            li.textContent = note;
                            notes.appendChild(li);
                        });
                    } catch (_) {}
                }
                loadDiagnostics();
                """);
    }

    @PostMapping(value = "/host/upload", consumes = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> uploadFile(ServerHttpRequest request) {
        long contentLength = request.getHeaders().getContentLength();
        if (contentLength > maxUploadBytes) {
            return Mono.error(new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE,
                    "Upload exceeds max limit of " + maxUploadBytes + " bytes"));
        }

        String fileName = decodeFileName(request.getHeaders().getFirst("X-File-Name"));
        String mimeType = request.getHeaders().getFirst("X-File-Type");
        if (mimeType == null || mimeType.isBlank()) {
            mimeType = MediaType.APPLICATION_OCTET_STREAM_VALUE;
        }
        pinService.reset();
        return cryptoEngine.sealStream(fileName, mimeType, request.getBody())
                .map(session -> {
                    String joinUrl = "https://" + probe.getActiveIp() + ":" + port + "/#" + session.secretBase64;
                    String localTestUrl = "https://127.0.0.1:" + port + "/#" + session.secretBase64;
                    Map<String, Object> res = new HashMap<>();
                    res.put("sessionId", session.sessionId);
                    res.put("fileName", session.fileName);
                    res.put("mimeType", session.mimeType);
                    res.put("totalSize", session.totalSize);
                    res.put("totalChunks", session.totalChunks);
                    res.put("secret", session.secretBase64);
                    res.put("pin", pinService.generateCurrentPin());
                    res.put("joinUrl", joinUrl);
                    res.put("localTestUrl", localTestUrl);
                    return res;
                });
    }

    private String decodeFileName(String encodedFileName) {
        if (encodedFileName == null || encodedFileName.isBlank()) {
            return "shared-file";
        }
        try {
            String decodedFileName = URLDecoder.decode(encodedFileName, StandardCharsets.UTF_8);
            return decodedFileName.isBlank() ? "shared-file" : decodedFileName;
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid URL-encoded X-File-Name", e);
        }
    }

    @GetMapping(value = "/host/qr", produces = MediaType.IMAGE_PNG_VALUE)
    @ResponseBody
    public ResponseEntity<byte[]> getQrCode(
            @org.springframework.web.bind.annotation.RequestParam(value = "ip", required = false) String requestedIp) {
        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        String secret = session != null ? session.secretBase64 : "";
        String hostIp = probe.getActiveIp();
        if (requestedIp != null && !requestedIp.isBlank()) {
            Map<String, Object> diag = probe.getDiagnostics();
            Object candidates = diag.get("candidateIps");
            if (candidates instanceof List<?> list && list.contains(requestedIp.trim())) {
                hostIp = requestedIp.trim();
            }
        }
        String url = secret.isEmpty()
                ? "https://" + hostIp + ":" + port + "/"
                : "https://" + hostIp + ":" + port + "/#" + secret;
        byte[] qr = probe.generateQrCode(url);
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore().mustRevalidate())
                .header("Pragma", "no-cache")
                .header("Expires", "0")
                .body(qr);
    }

    @GetMapping("/host/dropbox/inbox")
    @ResponseBody
    public List<Map<String, Object>> getDropboxInbox() {
        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        return session == null ? List.of() : dropboxInbox.listForSession(session.sessionId);
    }

    @GetMapping(value = "/host/dropbox/inbox/{id}", produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    @ResponseBody
    public ResponseEntity<byte[]> downloadDropboxEntry(@PathVariable String id) {
        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        if (session == null) {
            return ResponseEntity.notFound().build();
        }
        DropboxInboxService.Entry entry = dropboxInbox.get(session.sessionId, id);
        if (entry == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename(entry.fileName, StandardCharsets.UTF_8).build().toString())
                .body(entry.getContent());
    }

    @GetMapping(value = "/host/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @ResponseBody
    public Flux<ServerSentEvent<Map<String, Object>>> getEvents() {
        return Flux.merge(
                        Flux.interval(Duration.ofSeconds(1)).map(tick -> (Object) tick),
                        cryptoEngine.dropboxStateChanges().map(enabled -> (Object) enabled),
                        pinService.seatStateChanges().map(seq -> (Object) seq))
                .map(i -> {
                    ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
                    Map<String, Object> data = new HashMap<>();
                    data.put("pin", pinService.generateCurrentPin());
                    data.put("ip", probe.getActiveIp());
                    data.put("port", port);
                    data.put("locked", pinService.isLocked());
                    data.put("hasSession", session != null);
                    data.put("dropboxEnabled", cryptoEngine.isDropboxEnabled());
                    data.put("dropboxInbox", session == null
                            ? List.of()
                            : dropboxInbox.listForSession(session.sessionId));
                    if (session != null) {
                        data.put("sessionId", session.sessionId);
                        data.put("fileName", session.fileName);
                        data.put("totalSize", session.totalSize);
                        data.put("totalChunks", session.totalChunks);
                        data.put("secret", session.secretBase64);
                        data.put("joinUrl", "https://" + probe.getActiveIp() + ":" + port + "/#" + session.secretBase64);
                        data.put("localTestUrl", "https://127.0.0.1:" + port + "/#" + session.secretBase64);
                    }
                    data.put("seats", pinService.getAllSeats().values().stream()
                            .map(s -> Map.of(
                                    "seatId", s.seatId != null ? s.seatId : "",
                                    "clientIp", s.clientIp != null ? s.clientIp : "unknown",
                                    "completed", s.completed,
                                    "bytesTransferred", s.bytesTransferred.get(),
                                    "chunksCompleted", s.chunksCompleted.get()
                            ))
                            .collect(Collectors.toList()));
                    return ServerSentEvent.<Map<String, Object>>builder().data(data).build();
                });
    }

    @PostMapping("/host/lock")
    @ResponseBody
    public Map<String, Object> toggleLock() {
        boolean newLock = !pinService.isLocked();
        pinService.setLocked(newLock);
        return Map.of("locked", newLock);
    }

    @PostMapping("/host/dropbox")
    @ResponseBody
    public Map<String, Object> toggleDropbox() {
        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        Map<String, Object> response = new HashMap<>();
        response.put("dropboxEnabled", cryptoEngine.toggleDropbox());
        response.put("inbox", session == null ? List.of() : dropboxInbox.listForSession(session.sessionId));
        return response;
    }

    @GetMapping("/host/diagnostics")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getDiagnostics() {
        Map<String, Object> diag = new HashMap<>(probe.getDiagnostics());
        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        diag.put("hasActiveSession", session != null);
        diag.put("activeSeats", pinService.getActiveSeats());
        diag.put("locked", pinService.isLocked());
        diag.put("dropboxEnabled", cryptoEngine.isDropboxEnabled());
        diag.put("dropboxPrivacy", "plaintext-in-host-ram");
        diag.put("maxUploadBytes", maxUploadBytes);
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(diag);
    }

    @PostMapping("/host/seats/{seatId}/revoke")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> revokeSeat(@PathVariable String seatId) {
        boolean revoked = pinService.revokeSeatById(seatId);
        if (!revoked) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(Map.of("revoked", true, "seatId", seatId));
    }

    @PostMapping("/host/wipe")
    @ResponseBody
    public String wipe() {
        cryptoEngine.wipeNow();
        pinService.reset();
        return "OK";
    }
}
