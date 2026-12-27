# OmniDrop Tutorial

This guide documents OmniDrop's implemented, local-first flows. **LAN Mode** shares through the host's encrypted scratch file over HTTPS; **Signaling Peer-to-Peer Swarm Mode** shares directly between browsers over WebRTC. Both use the same AES-256-GCM chunk contract and verify chunk and full-file SHA-256 hashes. Receivers prefer OPFS for temporary storage; the in-memory output fallback is capped at 128 MiB when OPFS is unavailable.

---

## 1. Project Overview & Repository Map

OmniDrop is a zero-cloud file-sharing application built on Java 21, Spring Boot 4.2.1, and Reactor Netty WebFlux with `.properties` configuration only (no YAML).

- **LAN Mode (`--mode=lan`, default):** Streams a single raw binary upload from the loopback-only host dashboard (`/host`), encrypts 64 KiB chunks into an ephemeral scratch file, and serves encrypted chunks over HTTPS on port `8443`. Small encrypted scratch files may use a read-only `MappedByteBuffer`; larger files use bounded positional `FileChannel` reads, including offsets beyond 2 GiB. Receivers pair with a QR/link secret and rotating 4-digit PIN. Reverse Dropbox is a separate bounded host-RAM inbox (`1 MiB`/entry, `50` entries max).
- **Signaling P2P Swarm Mode (`--mode=signaling`):** Uses the server for WebSocket matchmaking (`/ws/signal`) and ICE configuration (`/api/ice-config`) on port `8080`; file contents are sent peer-to-peer, not through the signaling server. Senders can queue multi-file batches or folders. Relative paths are retained in the manifest, but receivers save files individually. Optional gzip is used only for eligible files when it reduces size. Peers exchange encrypted chunks over WebRTC with rarest-first scheduling, chunk verification, health-aware concurrency, and opt-in receiver forwarding.

### Exact dependencies (`pom.xml`)

| Runtime / Dependency | Version | Purpose |
| --- | --- | --- |
| Java | 21 (`java.version`) | Runtime and compiler level. |
| Spring Boot parent | 4.2.1 | Dependency management and Maven plugin. |
| `spring-boot-starter-webflux` | Managed by Boot 4.2.1 | Reactor Netty WebFlux HTTP, SSE, and WebSockets. |
| `spring-boot-starter-json` | Managed by Boot 4.2.1 | JSON serialization via Jackson 3 (`tools.jackson`). |
| `org.bouncycastle:bcprov-jdk18on` | 1.87 | Ephemeral TLS and crypto provider support. |
| `org.bouncycastle:bcpkix-jdk18on` | 1.87 | In-memory X.509 certificate generation. |
| `com.google.zxing:core` | 3.6.0 | QR matrix generation for LAN Mode. |
| `com.google.zxing:javase` | 3.6.0 | PNG encoding for `/host/qr`. |
| `org.jmdns:jmdns` | 3.5.8 | Optional `roomdrop.local` mDNS advertisement (`omnidrop.mdns-enabled`). |
| `com.bucket4j:bucket4j_jdk17-core` | 8.22.0 | Per-IP rate limiting on `/api/join`, `/api/dropbox`, and `/ws/signal`. |
| `spring-boot-starter-test` | Managed by Boot 4.2.1 | JUnit 5 and Spring Boot testing support (test scope). |
| `spring-boot-starter-webflux-test` | Managed by Boot 4.2.1 | WebFlux test utilities (test scope). |
| `io.projectreactor:reactor-test` | Managed by Boot 4.2.1 | `StepVerifier` reactive assertions (test scope). |

### Final repository tree

```text
.
├── pom.xml
├── mvnw / mvnw.cmd
├── README.md
├── TUTORIAL.md
└── src/
    ├── main/
    │   ├── java/com/implementomnidrop/codebase/
    │   │   ├── CodeBaseApplication.java                  # Selects `lan` default or `--mode=<profile>`.
    │   │   ├── config/
    │   │   │   ├── EphemeralTlsConfig.java               # In-memory Bouncy Castle X.509 cert on Netty (LAN mode).
    │   │   │   └── SecurityWebFilter.java                # Host check, loopback /host lock, Bucket4j, CSP & headers.
    │   │   ├── engine/
    │   │   │   ├── ChunkCryptoEngine.java                # Streaming AES-256-GCM sealer, mapped/positional chunk reads, wipe & Dropbox flag.
    │   │   │   ├── DropboxInboxService.java              # Bounded RAM inbox (1 MiB/entry, 50 entries max).
    │   │   │   ├── NetworkInterfaceProbe.java            # IPv4 detection, optional mDNS, ZXing QR PNG generator.
    │   │   │   └── RoomPinService.java                   # 15s HMAC PIN, lock, 3-strike IP ban, 20-seat cap, AtomicLong counters & SSE sink.
    │   │   ├── transport/
    │   │   │   ├── lan/LanBroadcastController.java       # /api/mode, /api/join, /api/manifest, /api/chunk/{i}, /api/verify, /api/dropbox.
    │   │   │   └── wan/
    │   │   │       ├── SignalingController.java          # /api/mode and /api/ice-config (no-store).
    │   │   │       └── SignalingWebSocketHandler.java    # Targeted /ws/signal relay, room cap, 64 KiB cap, TTL sweep.
    │   │   └── ui/
    │   │       └── HostDashboardController.java          # Loopback-only /host dashboard, /host/app.js, upload, QR, SSE, Dropbox inbox.
    │   └── resources/
    │       ├── application.properties                    # Shared configuration defaults.
    │       ├── application-lan.properties                # LAN port 8443, server.ssl.enabled=false, mdns-enabled=false.
    │       ├── application-signaling.properties          # Signaling port 8080, room TTL, STUN/TURN placeholders.
    │       └── static/
    │           ├── index.html                            # Combined LAN Receiver & Signaling Swarm UI (no inline handlers).
    │           └── js/
    │               ├── app.js                            # Mode detection, tab router, queue controls and status updates.
    │               ├── connectivity.js                  # Network diagnostics and measured connection quality.
    │               ├── crypto-worker.js                  # Shared HKDF-SHA256 / AES-256-GCM encrypt & decrypt worker.
    │               ├── file-store.js                     # OPFS output/cache, bounded memory fallback and Save/Share/Clear UI.
    │               ├── lan-downloader.js                 # LAN download, journaled resume, integrity checks and receipts.
    │               ├── qr-mini.js                        # CSP-safe client-side QR code generator.
    │               ├── sha256-stream.js                  # Incremental full-file SHA-256.
    │               ├── transfer-intel.js                 # Transfer states, route/health helpers and verified receipts.
    │               ├── transfer-journal.js               # IndexedDB resume journal and temporary-file cleanup.
    │               ├── transfer-queue.js                 # Batch queue, duplicate policy and expiry planning.
    │               └── wan-swarm.js                      # WebRTC swarm, health-aware scheduling, forwarding and integrity checks.
    ├── test/
    │   ├── java/com/implementomnidrop/codebase/
    │   │   ├── CodeBaseApplicationTests.java             # Default context smoke test.
    │   │   ├── HostUploadAndStreamingTest.java           # HTTPS upload, decrypt, 413, Dropbox lifecycle, immediate verify SSE.
    │   │   ├── LanModeTlsTest.java                       # Verifies /host is served over HTTPS.
    │   │   ├── Phase2HardeningTest.java                  # Security and hardening regressions.
    │   │   ├── Phase3LanDiagnosticsTest.java             # LAN diagnostics and discovery behavior.
    │   │   ├── SecurityWebFilterTest.java                # Loopback lock, CSP, traversal checks.
    │   │   ├── engine/
    │   │   │   ├── ChunkCryptoEngineStreamingTest.java   # Streaming seal, buffer release, cancel, limit tests.
    │   │   │   ├── ChunkCryptoEngineTest.java            # Round-trip, wipe and >2 GiB offset test.
    │   │   │   ├── NetworkInterfaceProbeTest.java        # Confirms mDNS is disabled by default in LAN profile.
    │   │   │   └── RoomPinServiceTest.java               # PIN, seat cap, concurrent AtomicLong byte counter tests.
    │   │   └── transport/wan/
    │   │       ├── SignalingEphemeralTurnTest.java       # Short-lived TURN credential behavior.
    │   │       └── SignalingModeTest.java                # /api/mode, /api/ice-config, targeted WS relay, room cap, oversize, cleanup.
    │   └── js/omni-js-tests.js                           # Pure-JS integrity, connectivity, queue and transfer-intelligence tests.
```

---

## 2. How Everything Works Step by Step

### LAN Mode end-to-end flow

1. `CodeBaseApplication` activates `lan` when no `--mode` flag is given.
2. `NetworkInterfaceProbe` selects an active non-loopback IPv4 interface (falling back to `127.0.0.1`). mDNS (`roomdrop.local`) is disabled by default (`omnidrop.mdns-enabled=false`) to avoid noisy multicast exceptions on macOS when pairing by IP/QR; when set to `true`, registration runs asynchronously and logs a single concise `WARN` line if multicast fails.
3. `EphemeralTlsConfig` generates an in-memory 2048-bit RSA key pair and a 1-day self-signed X.509 certificate with SANs for `localhost`, `roomdrop.local`, `127.0.0.1`, and the detected LAN IP, and installs it directly on Reactor Netty (`server.ssl.enabled=false`).
4. From `https://127.0.0.1:8443/host`, choose or drop one file. The browser streams a raw `application/octet-stream` `POST /host/upload`; plaintext is hashed and encrypted a chunk at a time before ciphertext plus the 16-byte GCM tag is appended to a temporary `.enc` scratch file.
5. The server may map a scratch file no larger than the `MappedByteBuffer` limit; larger scratch files are served with bounded positional `FileChannel` reads. `GET /api/chunk/{index}` does not load the full encrypted file onto the Java heap, and long chunk offsets support files beyond 2 GiB.
6. `RoomPinService` maintains a rotating 4-digit HMAC PIN (every 15 seconds), 3-strike per-IP ban, 20-seat cap, room lock toggle, and thread-safe `AtomicLong` / `AtomicInteger` byte and chunk counters.
7. A receiver opens `https://<LAN-IP>:8443/#<secret>`, enters the PIN (`POST /api/join`), fetches `/api/manifest`, and downloads chunks across 3 concurrent lanes (with up to 2 retries per chunk).
8. `crypto-worker.js` decrypts each chunk and verifies its SHA-256 hash. `file-store.js` writes decrypted chunks into **OPFS** (`navigator.storage.getDirectory()`) when available in a secure context. Without OPFS, the in-memory output fallback is limited to 128 MiB; larger transfers require OPFS. Storage quota information is shown when the browser exposes quota estimates.
9. After all chunks verify (plus a true streaming full-file SHA-256 check for all file sizes via `sha256-stream.js`), the receiver posts to `POST /api/verify` with the computed SHA-256. The server rejects missing, malformed, or mismatched hashes (`400`/`422`) and rejects completion unless every chunk was requested (`409`). `RoomPinService` immediately triggers `/host/events` SSE so `/host` flips from `⏳ Streaming` to `✅ Verified` right away (backed by a 1-second recovery tick).
10. The receiver sees persistent **`Save <filename>`**, **`Share / Save to Photos`** (when supported), and **`Clear Temporary Copy`** buttons. The host session wipes itself after 300 seconds (5 minutes) or immediately on **`Wipe Session`** (zero-filling and deleting the `.enc` file, resetting seats, and clearing that session's Dropbox inbox). The engine-wide Dropbox toggle persists across file replacements and wipes.

### Signaling Peer-to-Peer Swarm Mode end-to-end flow

1. **Strong key separation:** When the Sender starts a queued batch, `wan-swarm.js` generates:
   - A 6-character unambiguous human-readable room code formatted `ABC-234` (display only; **not** used for room authorization).
   - `roomHash = SHA-256("OmniDrop:v2:room:" + secret)` derived from the 256-bit key and sent over `/ws/signal` strictly for matchmaking; the secret itself never leaves the browser. This raises room-join guessing from ~2^30 (code) to 2^256.
   - A 32-byte random Base64URL secret kept strictly in the URL fragment: `#code=ABC-234&key=<secret>` (never sent to the server; required to derive `roomHash`).
   - The 6-char code uses unbiased rejection sampling over the 32-character unambiguous alphabet.
   - A random 12-byte `baseIV` included in the peer-to-peer manifest.
   - The sender copies the full **Share Link** (or QR), which includes the 256-bit key needed both to decrypt and to authorize the signaling room.
2. **Queue, batches and file selection:** Use **Add Files** or **Add Folder** to queue batches, then reorder, pause/resume, or remove queued batches. One batch can be active at a time; pausing the queue prevents another batch from starting but does not pause the active transfer. Duplicate handling is **Warn and keep both**, **Skip duplicates**, or **Replace queued duplicate**. Matching uses filename and size, with hashes when available. Folder-relative paths are retained in the manifest, but receivers save files individually and browsers do not recreate the source folders.
3. **Optional compression and hashing:** The **Gzip compress eligible files when smaller** option skips known compressed image/audio/video/archive formats. If gzip is unavailable, fails, or produces a larger result, OmniDrop sends the original. Sender hashing uses file streams and bounded slices, computes per-file hashes and a streaming full-bundle SHA-256, and keeps a bounded 64-chunk (~4 MiB) encrypted LRU cache.
4. **ICE & targeted WebSocket matchmaking:** Both sides request ICE configuration from `GET /api/ice-config` and connect to `/ws/signal`. The server assigns peer IDs and routes offer/answer/ICE messages to their specified peer. File bytes do not pass through the signaling server. If signaling or ICE configuration is unavailable, direct host-candidate connectivity may still work on permissive local networks; restricted networks may require TURN.
5. **WebRTC mesh and scheduling:** Peers negotiate ordered binary data channels. Receivers select chunks using **rarest-first** scheduling with random tie-breaking and adapt request concurrency using measured peer health, including path, RTT, throughput and failures/timeouts where available. Backpressure bounds queued sends.
6. **Compact binary frames:** Control messages travel as JSON text; encrypted chunks use compact binary frames containing a type byte, 4-byte chunk index, ciphertext, and 16-byte GCM tag. Bounded in-flight requests and channel backpressure limit queued data.
7. **Zero swarm poisoning & OPFS forwarding:** When a receiver gets chunk `i` from *any* peer (sender or another receiver), `crypto-worker.js` decrypts and checks `chunkHashes[i]` **first**. Only after verification succeeds does the receiver:
   - Cache the verified **encrypted** chunk in `file-store.js`'s OPFS-backed slot cache (~4 MiB hot RAM LRU) so it can forward chunks to other peers at minimal RAM cost.
   - Write the **decrypted** chunk into the OPFS output file (or fallback `Blob`).
   - Broadcast `have(i)` to all open peers.
   - If verification fails, the chunk is discarded and re-requested from a different peer.
8. **Fault tolerance & seeding:** Disconnected peers and timed-out requests release pending slots for retry; signaling reconnects with bounded backoff. If the original sender disconnects, connected receivers can continue exchanging chunks they already hold; completion depends on the connected swarm having every needed chunk. Once complete, each file is individually saveable; the browser does not recreate source folders. Receivers can keep seeding verified chunks while their tabs remain open.
9. **Transfer status and receipts:** Accessible live status reports `QUEUED → CONNECTING → TRANSFERRING → PAUSED → RECONNECTING → VERIFYING → COMPLETED`, with `FAILED` and `CANCELLED` outcomes. A transfer need not visit every state in that sequence. Only after full-bundle and per-file integrity checks pass does OmniDrop offer JSON/text delivery receipts and a print action.

### Unified Cross-Language Crypto Contract (`ChunkCryptoEngine.java` ↔ `crypto-worker.js`)

| Parameter | Exact Value / Rule |
| --- | --- |
| Plaintext chunk size | `65,536` bytes (`omnidrop.chunk-size-bytes`; final chunk may be shorter). |
| Cipher | `AES-256-GCM`, 128-bit (16-byte) authentication tag. |
| Key derivation | `HKDF-SHA256` from the 32-byte random secret (unpadded Base64URL in `#<secret>` / `#code=...&key=...`). |
| HKDF salt | UTF-8 bytes of `omnidrop-v1-salt`. |
| HKDF info | UTF-8 bytes of `omnidrop-v1-aes256gcm`. |
| Derived key length | 32 bytes (256-bit AES key). |
| Base IV | 12 random bytes (Base64-encoded in manifest / join response). |
| Per-chunk IV | Copy `baseIV[0..11]`; XOR `uint64_be(chunkIndex)` into `chunkIV[4..11]`. |
| AAD | 4-byte big-endian signed `chunkIndex`. |
| Digests | Lowercase hex `SHA-256` per plaintext chunk and for the full file; browser computes the full-file digest via `sha256-stream.js` in O(1) RAM for all sizes. |
| Encrypted chunk layout | Raw ciphertext bytes followed immediately by the 16-byte GCM tag. |

---

## 3. Prerequisites & Running Locally

### Prerequisites
- **JDK 21** installed and selected as your shell `JAVA_HOME` / IntelliJ Project SDK.
- Use the checked-in Maven Wrapper (`./mvnw` on macOS/Linux, `mvnw.cmd` on Windows).
- Configuration is in `src/main/resources/application*.properties`; profiles are selected with `--mode=lan` or `--mode=signaling`. The shared configuration enables graceful shutdown with a 20-second timeout per lifecycle phase.

### Running LAN Mode (default)

**Terminal:**
```bash
./mvnw spring-boot:run
```
Or build and run the JAR:
```bash
./mvnw clean package -DskipTests
java -jar target/codeBase-0.0.1-SNAPSHOT.jar --mode=lan
```

**IntelliJ IDEA:**
- Run `CodeBaseApplication` with default arguments (no arguments needed; defaults to `lan`).

**Testing laptop → phone on LAN:**
1. Open `https://127.0.0.1:8443/host` on your laptop.
2. Confirm the URL is the expected local address, then use the browser's temporary **Advanced / Proceed** option if offered. `EphemeralTlsConfig` creates a new self-signed certificate on every start; repeat the warning acceptance after each restart. Do not disable certificate validation or install this short-lived certificate as a permanent trusted root.
3. Drag or choose a file to seal and generate the QR code + 4-digit PIN.
4. On your phone (same Wi-Fi), scan the QR code or open the copied LAN Join Link (`https://<LAN-IP>:8443/#<secret>`), confirm the host address, use the temporary certificate-warning exception, enter the 4-digit PIN, and tap **`Join Room`**.
5. If the phone cannot reach the host, confirm both devices are on the same Wi-Fi/subnet, the host address is current, and incoming TCP **8443** is permitted for Java on the host's private network. On macOS review **System Settings → Network → Firewall → Options**; on Windows allow Java through **Windows Defender Firewall** on the **Private** profile or add an inbound TCP 8443 rule. Do not expose the port on public networks.
6. Guest, campus/corporate, and some mesh Wi-Fi networks enable **AP/client isolation**, which blocks device-to-device connections. Test on a trusted mobile hotspot with both devices connected, then restart OmniDrop to refresh the detected host IP.

### Running Signaling P2P Swarm Mode

**Terminal:**
```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="--mode=signaling"
```
Or run the JAR:
```bash
java -jar target/codeBase-0.0.1-SNAPSHOT.jar --mode=signaling
```

**IntelliJ IDEA:**
- Edit Run Configuration for `CodeBaseApplication` → **Program arguments:** `--mode=signaling`.

**3-Tab Local Swarm Test (verifying true peer-to-peer chunk sharing):**
1. Open **Tab 1** at `http://localhost:8080/`. In **`Send a File`**, use **Add Files** or **Add Folder**, review the queue and optional compression/duplicate policy, then click **Start Next Batch**. Wait for the code, key, QR, and share URL.
2. Click **`Copy Share Link`** in Tab 1.
3. Open **Tab 2** and paste the share link (`http://localhost:8080/#code=XXX-YYY&key=...`). Tab 2 auto-switches to **`Receive a File`**, fills both fields, connects, downloads, and stays open in **Seeding** mode.
4. Open **Tab 3** and paste the **same** share link (or open Tab 2 and Tab 3 simultaneously right as Tab 1 starts!). Watch the stats line under the progress bar report **`X chunks from sender, Y from peers`**, confirming peer-to-peer swarming.
5. In Tab 1, check the live peer list (`<shortId> • Seeding/Downloading • Direct`). To queue another batch, stop the active share before starting it.

### Switching cleanly between modes
Stop the running server (`Ctrl+C` or IntelliJ Stop), then start it again with `--mode=lan` (port `8443`, HTTPS) or `--mode=signaling` (port `8080`, HTTP). Shutdown is graceful and bounded by `spring.lifecycle.timeout-per-shutdown-phase=20s`; an open connection must not hold a lifecycle phase indefinitely. Because `GET /api/mode` sends `Cache-Control: no-store`, refreshing the browser switches modes without stale mode data.

> **Future cross-network note:** `application-signaling.properties` preserves `STUN_URLS`, `TURN_URL`, `TURN_USER`, and `TURN_CREDENTIAL` environment variable hooks parsed by `GET /api/ice-config`. Local `localhost` testing works automatically even with blank STUN/TURN because WebRTC host candidates connect directly.

---

## 4. LAN Mode vs. Signaling P2P Swarm

| Feature | LAN Mode (`--mode=lan`) | Signaling P2P Swarm (`--mode=signaling`) |
| --- | --- | --- |
| Port / Protocol | `8443` / HTTPS (in-memory Bouncy Castle cert) | `8080` / HTTP locally (`ws:`/`wss:` signaling) |
| Server sees file bytes? | Encrypted `.enc` chunks only (never plaintext) | **Zero bytes** (matchmaking JSON only) |
| Transport | HTTPS, 3-lane encrypted chunk download; mapped for smaller files and positional `FileChannel` reads for larger files | WebRTC `RTCDataChannel` binary mesh (rarest-first) |
| Pairing | QR (`#<secret>`) + rotating 15s 4-digit PIN | 6-char code (`ABC-234`) + 256-bit key in `#code=...&key=...` |
| Receiver storage | OPFS or in-memory output fallback capped at 128 MiB | OPFS output/cache where available; memory output fallback capped at 128 MiB |
| Reverse upload | Fixed engine-wide Dropbox RAM inbox (1 MiB/entry) | Not applicable |
| Multi-receiver scaling | All pull from host server | Receivers can forward verified chunks; a receiver toggle opts out |
| Best for | Fast single-room laptop → phone sharing with PIN control | Browser-to-browser swarm distribution with zero server bytes |

**Which mode should I choose?**
- Choose **LAN Mode** when you are on the same Wi-Fi/hotspot and want a quick laptop → phone transfer with a rotating PIN, host seat dashboard, or reverse Dropbox inbox.
- Choose **Signaling P2P Swarm Mode** when you want zero file bytes on the server, browser-to-browser sending without a host upload step, or multi-receiver peer-assisted downloading.

---

## 5. Complete Button-by-Button & UI Guide

### Host Dashboard (`/host`, LAN Mode, loopback only)
- **Dropzone (`Drag & Drop file here, or click to browse`):** Streams the chosen file raw to `POST /host/upload`, sealing 64 KiB chunks directly into encrypted scratch storage.
- **`Copy LAN Join Link`:** Copies `https://<LAN-IP>:8443/#<secret>`.
- **`Open Local Test Tab`:** Opens `https://127.0.0.1:8443/#<secret>` in a new tab for quick local verification.
- **`Lock Room` / `Unlock Room`:** Toggles room admission (`POST /host/lock`); locked rooms reject new `/api/join` requests with `403`.
- **`Dropbox Mode: OFF` / `Dropbox Mode: ON`:** Toggles the engine-wide reverse Dropbox inbox (`POST /host/dropbox`). Broadcasts state immediately via `/host/events`.
- **`Wipe Session`:** Confirms and calls `POST /host/wipe` to zero/delete the `.enc` scratch file, reset seats, and clear the session's Dropbox inbox.
- **Dropbox Inbox links:** Lists each submitted filename and size; clicking downloads directly from RAM (`/host/dropbox/inbox/{id}`).
- **Active Receiver Seats table:** Shows `Client IP`, `Transferred` bytes (`AtomicLong`), and `⏳ Streaming` / `✅ Verified` status updated immediately on `POST /api/verify`.

### LAN Receiver (`/` in `lan` mode)
- **`Send a File (Open Host Dashboard)`:** Shown only on loopback when no `#<secret>` hash is present; opens `/host`.
- **`4-Digit PIN` input + `Join Room`:** Claims a seat via `POST /api/join`, downloads/decrypts chunks into OPFS (or `Blob`), verifies hashes, and calls `POST /api/verify`.
- **`Save <filename>`:** Persistent download link (also auto-clicked once without prematurely revoking the object URL).
- **`Share / Save to Photos`:** Shown when `navigator.canShare({ files: [file] })` is supported (useful on iOS Safari / Android Chrome).
- **`Clear Temporary Copy`:** Deletes the temporary OPFS copy and revokes the object URL.
- **Dropbox form (shown only when host toggles Dropbox ON):** File picker + **`Send to Host Dropbox`** (`POST /api/dropbox`).

### Signaling P2P Swarm (`/` in `signaling` mode)
- **Tabs:** **`Send a File`** and **`Receive a File`**.
- **Send a File:**
  - **Add Files / Add Folder:** Add one or more files as a batch, including folder selections where the browser supports them. Source-relative paths are kept in the manifest; downloads are offered as individual files.
  - **Transfer queue:** Reorder batches with the up/down controls, pause/resume or remove queued batches, and use **Pause Queue** to stop the next batch from starting. Only one batch is active; stop its share before starting another.
  - **Duplicate policy:** Choose **Warn and keep both**, **Skip duplicates**, or **Replace queued duplicate**. A name/size match is a possible duplicate; matching hashes can confirm an exact duplicate.
  - **Gzip compress eligible files when smaller:** Optional; known compressed formats are skipped and the original is sent if compression is unavailable, fails, or is larger.
  - Displays **Join Code**, **Decryption Key**, client-side **QR code**, and read-only **Share URL**.
  - **`Copy Code`:** Copies the `ABC-234` room code.
  - **`Copy Key`:** Copies the Base64URL 256-bit decryption key (for manual joining without the QR/link).
  - **`Copy Share Link`:** Copies the full `#code=...&key=...` URL.
  - **`Stop Sharing / Close Room`:** Closes WebSocket + all peer connections and clears sender cache.
  - Live peer list showing `<shortId> • Seeding/Downloading • Direct/Relayed` and `Connected peers: X • Encrypted chunks sent: Y`.
- **Receive a File:**
  - **`6-character Room Code`** input (auto-filled when `#code=` is present).
  - **`Decryption Key (auto-filled from QR / share link)`** input (hidden automatically when `#key=` is present in the URL; shown for manual joins).
  - **`Connect & Download`:** Joins `/ws/signal`, connects to the swarm, and starts rarest-first downloading. Storage estimates warn when reported free quota is below recommended headroom; if reported free space is less than the required size, the transfer is rejected. If OPFS is unavailable, in-memory output is limited to 128 MiB.
  - **`Cancel`:** Stops active transfer and cleans up temporary storage.
  - **`Pause` / `Resume`:** Finishes pending chunk work as needed, retains verified chunks, and continues later.
  - **`Retry`:** Reconnects and retries the transfer after disconnect or failure.
  - **Forwarding checkbox:** Disable **Allow this device to forward verified chunks to other peers** to opt out of receiver forwarding.
  - Progress bar + live stats: `<pct>% • <speed> • <peers> peer(s) • <X> chunks from sender, <Y> from peers`.
  - **`Save <filename>`**, **`Share / Save to Photos`** (when supported), and **`Clear Temporary Copy`**. Files are saved separately; folder paths remain metadata only.
  - After successful integrity checks, **Download Receipt (JSON)**, **Download Receipt (Text)**, and **Print Receipt** are available. Receipts include measured route details and file hashes; they do not prove identity or authorship.

### Transfer states, resume and receipts

Both transfer UIs expose the states `QUEUED`, `CONNECTING`, `TRANSFERRING`, `PAUSED`, `RECONNECTING`, `VERIFYING`, `COMPLETED`, `FAILED`, and `CANCELLED`. A normal path may move through `QUEUED → CONNECTING → TRANSFERRING → VERIFYING → COMPLETED`; pauses and connection loss can add `PAUSED` and `RECONNECTING`. Not every state is visited by every transfer.

The IndexedDB journal stores resume metadata, completed-chunk bitmaps, and temporary OPFS names, not file contents, room keys, or seat tokens. On resume, saved chunks are rechecked before reuse. Canceled records and expired artifacts are removed during startup cleanup; journal entries expire after 24 hours and are capped at 40 records. Temporary files not associated with an active transfer are eligible for expiry cleanup.

Peer-health scoring and route explanations use observed connection path, RTT, throughput, retries/failures, and loss when the browser exposes those measurements; they are not predictions or guarantees. A delivery receipt is generated only after integrity checks pass and records that received bytes matched the sender-declared SHA-256 manifest. It includes this scope disclaimer: **“This receipt proves only that the received file bytes matched the sender-declared SHA-256 manifest. It does NOT prove legal identity, authorship, or who operated the sending device.”**

### Accessibility and platform limitations

Controls are keyboard-operable where applicable; tab navigation supports keyboard keys, progress bars expose accessible values, and queue/transfer messages use live status regions. Browser APIs vary: folder pickers, OPFS `SyncAccessHandle`, storage quota estimates, WebRTC, and file sharing are runtime-dependent. See the compatibility table in [README.md](README.md); it describes current practical expectations, not guaranteed minimum versions. OmniDrop has no installable/offline PWA shell. Phones and tablets can join as browser peers but cannot host the Spring Boot server; mobile background suspension can interrupt transfers, so keep the page open.

---

## 6. Endpoints, `.properties` Keys, & Security Guardrails

### HTTP endpoints

| Method | Path | Profile | Guard / Headers | Purpose |
| --- | --- | --- | --- | --- |
| GET | `/api/mode` | `lan` | `Cache-Control: no-store` | Returns `mode`, `hasActiveSession`, `sessionId`, `locked`, `dropboxEnabled`, `isLoopback`. |
| POST | `/api/join` | `lan` | Bucket4j (10/min/IP), PIN, lock, seat cap | Validates PIN, creates seat token, returns metadata + `baseIV` + `dropboxEnabled`. |
| GET | `/api/manifest` | `lan` | Bearer seat token + session match | Returns file metadata, `fileSha256`, `baseIV`, `chunkHashes`. |
| GET | `/api/chunk/{index}` | `lan` | Bearer seat token + session match | Reads one encrypted chunk from the mapped scratch file or positional `FileChannel`; increments `AtomicLong`. |
| POST | `/api/verify` | `lan` | Bearer seat token + session match | Verifies final SHA-256 (`422` on mismatch); triggers immediate `/host/events` SSE push. |
| POST | `/api/dropbox` | `lan` | Bearer token, Dropbox ON, Bucket4j (10/min/IP) | Raw `application/octet-stream` inbox upload (`1 MiB` max/entry, `50` max entries). |
| GET | `/host` | `lan` | Loopback + Host header check | Host Dashboard HTML. |
| GET | `/host/app.js` | `lan` | Loopback, `Cache-Control: no-store` | Host Dashboard script. |
| POST | `/host/upload` | `lan` | Loopback, raw `application/octet-stream` | Streaming upload into encrypted scratch storage (`413` above `max-upload-bytes`). |
| GET | `/host/qr` | `lan` | Loopback, `Cache-Control: no-store` | ZXing PNG QR code for `https://<LAN-IP>:8443/#<secret>`. |
| GET | `/host/events` | `lan` | Loopback, `text/event-stream` | Real-time SSE (1s tick + immediate Dropbox & verify updates). |
| POST | `/host/lock` | `lan` | Loopback | Toggles room lock state. |
| POST | `/host/dropbox` | `lan` | Loopback | Toggles engine-wide Dropbox flag. |
| GET | `/host/dropbox/inbox` | `lan` | Loopback | Lists current session's RAM inbox entries. |
| GET | `/host/dropbox/inbox/{id}` | `lan` | Loopback | Downloads one Dropbox RAM inbox entry. |
| POST | `/host/wipe` | `lan` | Loopback | Zeroes/deletes scratch file, resets seats, clears session Dropbox inbox. |
| GET | `/api/mode` | `signaling` | `Cache-Control: no-store` | Returns `{"mode":"signaling"}`. |
| GET | `/api/ice-config` | `signaling` | `Cache-Control: no-store` | Parses STUN/TURN properties into `{ "iceServers": [...] }`. |

### WebSocket signaling protocol (`/ws/signal`, `signaling` profile)

Rate-limited via Bucket4j (`60` handshakes/min/IP). Max message payload: **64 KiB**. `roomHash` must match `^[0-9a-f]{64}$`.

| Direction | `type` | Fields | Notes |
| --- | --- | --- | --- |
| Client → Server | `join-room` | `roomHash`, `role`, optional `meta` | Admits up to `omnidrop.max-seats` peers per room. |
| Server → Client | `welcome` | `peerId`, `role`, `peers` | Assigns unique server-generated `peerId` and lists existing peers. |
| Server → Client | `peer-joined` | `peerId`, `role`, optional `meta` | Notifies existing peers of a new arrival. |
| Server → Client | `peer-left` | `peerId` | Notifies remaining peers on disconnect. |
| Client → Server → Target | `sdp-offer`, `sdp-answer`, `ice-candidate` | `toPeerId` (+ SDP/ICE fields) | Routed strictly to `toPeerId`; server stamps `fromPeerId`. |
| Server → Client | `error` | `code`, `message` | Sent for `invalid-room`, `room-full`, `payload-too-large`, `unknown-type`, `peer-not-found`, `room-expired`, etc. |

### Configuration properties (`.properties` only)

| File | Key | Default | Purpose |
| --- | --- | --- | --- |
| `application.properties` | `spring.application.name` | `omnidrop` | App name. |
| `application.properties` | `server.address` | `0.0.0.0` | Bind address. |
| `application.properties` | `server.shutdown` | `graceful` | Stop accepting new work and allow graceful server shutdown. |
| `application.properties` | `spring.lifecycle.timeout-per-shutdown-phase` | `20s` | Bounds each graceful lifecycle shutdown phase. |
| `application.properties` | `omnidrop.chunk-size-bytes` | `65536` | Plaintext chunk size (64 KiB). |
| `application.properties` | `omnidrop.max-seats` | `20` | Max LAN seats / signaling peers per room. |
| `application.properties` | `omnidrop.session-ttl-seconds` | `300` | Auto-wipe timer for LAN sessions (5 min). |
| `application.properties` | `omnidrop.pin-rotation-seconds` | `15` | LAN HMAC PIN rotation interval. |
| `application.properties` | `omnidrop.max-pin-failures` | `3` | Failed PIN attempts before IP ban. |
| `application.properties` | `omnidrop.mdns-service-name` | `roomdrop` | mDNS service name (`<name>.local`). |
| `application.properties` | `omnidrop.max-upload-bytes` | `262144000` | Max LAN host upload size (250 MiB). |
| `application.properties` | `spring.codec.max-in-memory-size` | `10MB` | WebFlux codec buffer limit. |
| `application-lan.properties` | `server.port` | `8443` | LAN HTTPS port. |
| `application-lan.properties` | `server.ssl.enabled` | `false` | TLS configured directly by `EphemeralTlsConfig`. |
| `application-lan.properties` | `omnidrop.mdns-enabled` | `false` | Disables mDNS by default to avoid macOS multicast spam. |
| `application-signaling.properties` | `server.port` | `${PORT:8080}` | Signaling HTTP/WS port. |
| `application-signaling.properties` | `server.ssl.enabled` | `false` | HTTP locally (TLS terminated externally in future). |
| `application-signaling.properties` | `omnidrop.signaling-room-ttl-seconds` | `1800` | Idle room cleanup sweep TTL (30 min). |
| `application-signaling.properties` | `omnidrop.ice-servers.stun-urls` | `${STUN_URLS:stun:stun.l.google.com:19302}` | Comma-separated STUN URLs (blanks ignored). |
| `application-signaling.properties` | `omnidrop.ice-servers.turn-url` | `${TURN_URL:}` | Optional TURN URL (omitted when blank). |
| `application-signaling.properties` | `omnidrop.ice-servers.turn-user` | `${TURN_USER:}` | Optional TURN username. |
| `application-signaling.properties` | `omnidrop.ice-servers.turn-credential` | `${TURN_CREDENTIAL:}` | Static TURN credential (ignored unless `allow-static-turn-credentials=true`). |
| `application-signaling.properties` | `omnidrop.ice-servers.turn-shared-secret` | `${TURN_SHARED_SECRET:}` | Coturn REST API secret for short-lived HMAC credentials. |
| `application-signaling.properties` | `omnidrop.turn-credential-ttl-seconds` | `600` | Ephemeral TURN credential TTL (clamped to 60–3600 s). |
| `application-signaling.properties` | `omnidrop.signaling.allow-static-turn-credentials` | `false` | Disables long-lived static TURN credentials by default. |
| `application.properties` | `omnidrop.seat-ttl-seconds` | `300` | LAN seat token lifetime. |

### Security guardrails & browser limits
- **CSP:** `default-src 'self'; script-src 'self'; worker-src 'self'; connect-src 'self' ws://<host> wss://<host>; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; base-uri 'none'; form-action 'self'; object-src 'none'; frame-ancestors 'none'` (zero inline `onclick` handlers; WebSocket connections locked to the current host).
- **Response headers:** `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `X-Frame-Options: DENY`.
- **DNS rebinding protection (LAN mode):** Only accepts `Host` matching active LAN IP, `127.0.0.1`, `localhost`, `[::1]`, or `roomdrop.local`.
- **Path traversal rejection:** Requests containing `..` return `403`.
- **OPFS fallback and quota:** Some private-browsing contexts or browser versions restrict OPFS. `file-store.js` tries the worker `SyncAccessHandle`, then a writable-stream backend. If OPFS is unavailable, output can fall back to memory only up to 128 MiB; larger transfers require OPFS. When the browser reports quota, OmniDrop displays low-space warnings and blocks transfers when available storage is below the required size. Browser quota estimates are not guarantees.
- **Full-file SHA-256 for all sizes:** `sha256-stream.js` computes an incremental FIPS 180-4 SHA-256 over `File.stream()` slices (1 MiB at a time), so integrity is never silently skipped for large files.
- **Resume and cleanup:** IndexedDB journals verified chunk bitmaps and OPFS temporary names for resume; they do not contain transfer keys or file contents. Startup cleanup removes canceled/expired journal artifacts and old unreferenced temporary files. Records are retained for up to 24 hours, with a 40-entry cap.
- **TURN credentials:** Configure `omnidrop.ice-servers.turn-shared-secret` (coturn `--use-auth-secret`) to issue short-lived HMAC-SHA1 credentials scoped to a room hash via `/api/ice-config?roomHash=...`. Static TURN credentials are disabled by default (`omnidrop.signaling.allow-static-turn-credentials=false`); set it to `true` only for a private test relay.
- **LAN seat expiry:** Seat tokens expire after `omnidrop.seat-ttl-seconds` (default `300`), are pruned on `/api/join`, `/api/chunk`, `/api/verify`, `/api/dropbox`, `/api/manifest`, and dashboard events.
- **Dropbox privacy:** Plaintext submissions live in host RAM until session wipe; enable the receiver's **E2EE** checkbox to upload AES-256-GCM ciphertext (IV prefixed to payload) that the host cannot read without the room secret.

---

## 7. Verification Checklist & Troubleshooting

### Automated tests
```bash
./mvnw -B test
./scripts/test-js.sh
git diff --check
```
The backend suite currently contains 37 tests. The Maven command verifies server, streaming, crypto, and signaling behavior; the JavaScript script runs the pure-JS checks and syntax-checks browser scripts. `git diff --check` checks patch whitespace. These automated checks do not constitute the real-device checks below.

### Quick `curl` smoke checks

**LAN Mode (`--mode=lan`):**
```bash
curl -k -i https://127.0.0.1:8443/api/mode
curl -k -i https://127.0.0.1:8443/host/app.js
```

**Signaling Mode (`--mode=signaling`):**
```bash
curl -i http://127.0.0.1:8080/api/mode
curl -i http://127.0.0.1:8080/api/ice-config
```

### Real-device checklist
- [ ] **LAN:** Use a real second device on the same Wi-Fi; accept the ephemeral certificate warning after checking the host address, upload on `/host`, enter the rotating PIN, download, and compare the saved file's SHA-256.
- [ ] **Large files:** Complete end-to-end transfers above 85 MB and above 2 GiB where storage permits; verify output size and SHA-256. Record browser, OS, and storage backend.
- [ ] **Swarm:** Use real devices for a multi-file/folder batch; confirm relative paths in the receipt/manifest, files save individually, JSON/text/print receipts appear only after verification, and the receipt disclaimer is present.
- [ ] **TURN and LAN isolation:** Verify a direct route and a relayed route on networks that require TURN. Test LAN on a network with client isolation or a guest network, then verify the same transfer on a trusted hotspot; confirm host-firewall rules are limited to the private network.
- [ ] **Disconnect and corruption drills:** Interrupt LAN and swarm transfers, reconnect/retry/resume, and confirm final hashes. With a controlled proxy/test build, inject a corrupt chunk and verify it is rejected and never advertised as verified. Disconnect the sender and verify receivers continue only when the connected swarm has all needed chunks.
- [ ] **Dropbox:** Toggle `Dropbox Mode: ON`, send a small file from phone, confirm it appears in the host RAM inbox and downloads intact, then toggle OFF and verify further uploads return `403`.
- [ ] **Shutdown:** Stop the server while a client connection is open and confirm shutdown completes within the configured 20-second lifecycle phase timeout; restart and confirm the port is available.
- [ ] **Dependencies/deployment:** Run a current dependency vulnerability scan, review resulting advisories and mitigations, and assess production network exposure, TLS termination and firewall policy. This guide does not claim that a scan has been run or that deployment has been approved.

### Troubleshooting

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| Browser shows "Your connection is not private" | New ephemeral self-signed TLS certificate (LAN mode) | Check that the URL is the expected host, use the browser's temporary exception if offered, and repeat after restart. Do not disable certificate checks or permanently trust this short-lived certificate. |
| Phone cannot reach `https://<LAN-IP>:8443` | Wrong subnet/IP, host firewall, or router AP/client isolation | Allow incoming TCP 8443 on the host's private network; check same Wi-Fi/subnet and current host IP. Guest/campus networks may isolate clients; try a trusted hotspot and restart OmniDrop. |
| "Web Crypto unavailable" | Accessed over `http://<lan-ip>` instead of HTTPS or `localhost` | Use `https://` in LAN mode, or `http://localhost:8080` in Signaling mode. |
| Download did not auto-save on mobile | Mobile browser blocked programmatic click | Tap the persistent **`Save <filename>`** or **`Share / Save to Photos`** button. |
| Status says `in-memory Blob` instead of `OPFS` | Private browsing or restricted storage API | The fallback is capped at 128 MiB. Use a regular supported browser context with OPFS for larger transfers. |
| Low browser storage warning or transfer refused | Reported quota is low, or OPFS is unavailable for a transfer above the memory limit | Free browser storage, clear old OmniDrop temporary copies, and retry in a supported browser context. Quota estimates are browser-reported and can change. |
| `403 Forbidden` on `/host` | Accessed from non-loopback IP or bad `Host` header | Open `/host` only from the host machine (`https://127.0.0.1:8443/host`). |
| `403 Forbidden` on `/api/join` | Wrong/expired PIN, locked room, or 3-strike IP ban | Check the latest 15s PIN, unlock room, or re-upload / restart to clear ban. |
| `404 Not Found` on `/api/manifest` or `/api/join` | No active session or 5-min TTL expired | Re-upload the file on `/host`. |
| `413 Payload Too Large` | File exceeds `omnidrop.max-upload-bytes` (250 MiB) or Dropbox `1 MiB` | Choose a smaller file or raise `omnidrop.max-upload-bytes`. |
| `422` on `/api/verify` | Final SHA-256 mismatch | Retry the download and check network stability. |
| `429 Too Many Requests` | Bucket4j limit hit or room full (`20` seats) | Wait a minute for rate-limit tokens or wipe/reopen room. |
| Signaling asks for "Decryption Key" | Opened `#code=...` without `#key=` or typed code manually | Click **`Copy Key`** on the Sender tab and paste it, or use the full share link/QR. |
| `409` on `/api/verify` | Reported completion without requesting all chunks | Re-download missing chunks before marking the seat complete. |
| Signaling room join fails after restart/copy error | Room hash is derived from the 256-bit key, not the 6-char code | Re-copy the full Share Link/QR or paste the exact Decryption Key. |
| Canceled/old transfer files remain temporarily | Browser storage cleanup runs on startup and expires old records/artifacts | Reload OmniDrop to run cleanup; expired/canceled journal entries and old orphaned OPFS files are eligible for removal. |