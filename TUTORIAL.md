# OmniDrop Tutorial

This guide documents the complete, local-first OmniDrop implementation. Both **LAN Mode** and **Signaling Peer-to-Peer Swarm Mode** work end to end, share a single cross-language AES-256-GCM chunk crypto contract and browser crypto worker, and use Origin Private File System (OPFS) temporary storage with an automatic in-memory `Blob` fallback.

---

## 1. Project Overview & Repository Map

OmniDrop is a zero-cloud file-sharing application built on Java 21, Spring Boot 4.2.1, and Reactor Netty WebFlux with `.properties` configuration only (no YAML).

- **LAN Mode (`--mode=lan`, default):** Streams raw binary uploads from a loopback-only host dashboard (`/host`), encrypts each 64 KiB chunk into an ephemeral scratch file before writing anything to disk, serves encrypted slices via bounded positional `FileChannel` reads (safe beyond 2 GiB, ≤ 64 KiB + 16 bytes per request) over HTTPS (port `8443`), and pairs devices with a QR code (`#<secret>`) plus a rotating 4-digit PIN. Also includes a fixed engine-wide reverse Dropbox RAM inbox (`1 MiB`/entry, `50` entries max).
- **Signaling P2P Swarm Mode (`--mode=signaling`):** Uses the server strictly for WebSocket matchmaking (`/ws/signal`) and ICE configuration (`/api/ice-config`). Zero file bytes ever touch the server. Peers exchange encrypted 64 KiB chunks directly over WebRTC `RTCDataChannel` using targeted signaling, rarest-first scheduling, zero-poisoning per-chunk verification, and OPFS-backed forwarding.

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
    │   │   │   ├── ChunkCryptoEngine.java                # Streaming AES-256-GCM sealer, MappedByteBuffer, wipe & Dropbox flag.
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
    │               ├── app.js                            # Mode detection, tab router, hash parsing, button listeners.
    │               ├── crypto-worker.js                  # Shared HKDF-SHA256 / AES-256-GCM encrypt & decrypt Web Worker.
    │               ├── file-store.js                     # Reusable OPFS temporary storage + safe Blob fallback + Save/Share/Clear UI.
    │               ├── lan-downloader.js                 # LAN 3-lane downloader, OPFS output, SHA-256 verify, Dropbox form.
    │               ├── qr-mini.js                        # Offline, CSP-safe client-side QR code generator.
    │               └── wan-swarm.js                      # Real WebRTC P2P Swarm engine (rarest-first, backpressure, OPFS cache).
    └── test/
        └── java/com/implementomnidrop/codebase/
            ├── CodeBaseApplicationTests.java             # Default context smoke test.
            ├── HostUploadAndStreamingTest.java           # HTTPS upload, decrypt, 413, Dropbox lifecycle, immediate verify SSE.
            ├── LanModeTlsTest.java                       # Verifies /host is served over HTTPS.
            ├── SecurityWebFilterTest.java                # Loopback lock, CSP, traversal checks.
            ├── engine/
            │   ├── ChunkCryptoEngineStreamingTest.java   # Streaming seal, buffer release, cancel, limit tests.
            │   ├── ChunkCryptoEngineTest.java            # Round-trip encrypt & wipe test.
            │   ├── NetworkInterfaceProbeTest.java        # Confirms mDNS is disabled by default in LAN profile.
            │   └── RoomPinServiceTest.java               # PIN, seat cap, concurrent AtomicLong byte counter tests.
            └── transport/wan/
                └── SignalingModeTest.java                # /api/mode, /api/ice-config, targeted WS relay, room cap, oversize, cleanup.
```

---

## 2. How Everything Works Step by Step

### LAN Mode end-to-end flow

1. `CodeBaseApplication` activates `lan` when no `--mode` flag is given.
2. `NetworkInterfaceProbe` selects an active non-loopback IPv4 interface (falling back to `127.0.0.1`). mDNS (`roomdrop.local`) is disabled by default (`omnidrop.mdns-enabled=false`) to avoid noisy multicast exceptions on macOS when pairing by IP/QR; when set to `true`, registration runs asynchronously and logs a single concise `WARN` line if multicast fails.
3. `EphemeralTlsConfig` generates an in-memory 2048-bit RSA key pair and a 1-day self-signed X.509 certificate with SANs for `localhost`, `roomdrop.local`, `127.0.0.1`, and the detected LAN IP, and installs it directly on Reactor Netty (`server.ssl.enabled=false`).
4. From `https://127.0.0.1:8443/host`, dragging/choosing a file sends a raw binary `application/octet-stream` `POST /host/upload` with URL-encoded `X-File-Name` and `X-File-Type`. Plaintext never hits disk: `ChunkCryptoEngine` hashes and encrypts each 65,536-byte chunk in memory before appending the ciphertext + 16-byte GCM tag to a temporary `.enc` scratch file.
5. After sealing, the `.enc` file is mapped read-only via `MappedByteBuffer`. Concurrent `GET /api/chunk/{index}` requests slice lightweight `DataBuffer` views without copying the full file onto the Java heap.
6. `RoomPinService` maintains a rotating 4-digit HMAC PIN (every 15 seconds), 3-strike per-IP ban, 20-seat cap, room lock toggle, and thread-safe `AtomicLong` / `AtomicInteger` byte and chunk counters.
7. A receiver opens `https://<LAN-IP>:8443/#<secret>`, enters the PIN (`POST /api/join`), fetches `/api/manifest`, and downloads chunks across 3 concurrent lanes (with up to 2 retries per chunk).
8. `crypto-worker.js` decrypts each chunk and verifies its SHA-256 hash. `file-store.js` streams decrypted chunks into **OPFS** (`navigator.storage.getDirectory()`) when available in a secure context, or falls back safely to an in-memory `Blob`.
9. After all chunks verify (plus a true streaming full-file SHA-256 check for all file sizes via `sha256-stream.js`), the receiver posts to `POST /api/verify` with the computed SHA-256. The server rejects missing, malformed, or mismatched hashes (`400`/`422`) and rejects completion unless every chunk was requested (`409`). `RoomPinService` immediately triggers `/host/events` SSE so `/host` flips from `⏳ Streaming` to `✅ Verified` right away (backed by a 1-second recovery tick).
10. The receiver sees persistent **`Save <filename>`**, **`Share / Save to Photos`** (when supported), and **`Clear Temporary Copy`** buttons. The host session wipes itself after 300 seconds (5 minutes) or immediately on **`Wipe Session`** (zero-filling and deleting the `.enc` file, resetting seats, and clearing that session's Dropbox inbox). The engine-wide Dropbox toggle persists across file replacements and wipes.

### Signaling Peer-to-Peer Swarm Mode end-to-end flow

1. **Strong key separation:** When the Sender picks a file, `wan-swarm.js` generates:
   - A 6-character unambiguous human-readable room code formatted `ABC-234` (display only; **not** used for room authorization).
   - `roomHash = SHA-256("OmniDrop:v2:room:" + secret)` derived from the 256-bit key and sent over `/ws/signal` strictly for matchmaking; the secret itself never leaves the browser. This raises room-join guessing from ~2^30 (code) to 2^256.
   - A 32-byte random Base64URL secret kept strictly in the URL fragment: `#code=ABC-234&key=<secret>` (never sent to the server; required to derive `roomHash`).
   - The 6-char code uses unbiased rejection sampling over the 32-character unambiguous alphabet.
   - A random 12-byte `baseIV` included in the peer-to-peer manifest.
   - The sender copies the full **Share Link** (or QR), which includes the 256-bit key needed both to decrypt and to authorize the signaling room.
2. **Low-memory Sender preparation:** The Sender never reads the entire file into heap RAM at once. It slices the `File` lazily in 65,536-byte chunks (`file.slice(...)`), computes per-chunk SHA-256 hashes plus a true streaming full-file SHA-256 for every size (O(1) RAM), renders a client-side QR code via `qr-mini.js`, and keeps only a bounded 64-chunk (~4 MiB) LRU cache of encrypted chunks.
3. **ICE & targeted WebSocket matchmaking:** Both Sender and Receivers fetch `iceServers` from `GET /api/ice-config` (gracefully defaulting to `[]` if unreachable so `localhost` host candidates still connect). They connect to `/ws/signal`, receive a server-generated `peerId` in `welcome`, and exchange `sdp-offer`, `sdp-answer`, and `ice-candidate` messages routed **strictly by `toPeerId`** with `fromPeerId` stamped server-side. Oversized messages (> 64 KiB), unknown types, invalid room hashes, and excess joins beyond `omnidrop.max-seats` are rejected.
4. **WebRTC DataChannel mesh & glare handling:** Peers negotiate `RTCPeerConnection` + ordered binary `RTCDataChannel` (`omnidrop-swarm`) using deterministic polite/impolite glare handling based on `peerId` comparison. Senders accept up to 20 peers; receivers keep up to 6 active mesh connections.
5. **Compact binary framing & rarest-first scheduler:** Control messages (`manifest`, Base64 bitfield `bitfield`, `have`, `request`, `complete`, `not-found`) travel as JSON text frames. Encrypted chunks travel as raw binary frames: `[0x01][4-byte BE chunkIndex][ciphertext + 16-byte GCM tag]` (zero Base64 bloat). Each receiver runs a **rarest-first** picker with random tie-breaking across peers, up to 16 in-flight requests per peer (up to 64 decrypting/writing chunks), and backpressure (`bufferedAmountLowThreshold = 1 MiB`, `MAX_BUFFERED_AMOUNT = 4 MiB`).
6. **Zero swarm poisoning & OPFS forwarding:** When a receiver gets chunk `i` from *any* peer (sender or another receiver), `crypto-worker.js` decrypts and checks `chunkHashes[i]` **first**. Only after verification succeeds does the receiver:
   - Cache the verified **encrypted** chunk in `file-store.js`'s OPFS-backed slot cache (~4 MiB hot RAM LRU) so it can forward chunks to other peers at minimal RAM cost.
   - Write the **decrypted** chunk into the OPFS output file (or fallback `Blob`).
   - Broadcast `have(i)` to all open peers.
   - If verification fails, the chunk is discarded and re-requested from a different peer.
7. **Fault tolerance & seeding:** Disconnected peers or requests timing out after 10 seconds (30-second hard cap) immediately release their pending slots for retry from another peer; signaling reconnects automatically with bounded exponential backoff. Once complete, the receiver verifies a true streaming full-file SHA-256 for all file sizes, displays **`Save <filename>`**, **`Share / Save to Photos`** (if supported), and **`Clear Temporary Copy`**, and continues seeding encrypted chunks while the tab remains open.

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
2. Accept the browser's self-signed certificate warning (one-time per server run, because `EphemeralTlsConfig` generates a fresh certificate on each boot).
3. Drag or choose a file to seal and generate the QR code + 4-digit PIN.
4. On your phone (same Wi-Fi), scan the QR code or open the copied LAN Join Link (`https://<LAN-IP>:8443/#<secret>`), accept the self-signed certificate warning, enter the 4-digit PIN, and tap **`Join Room`**.
5. **Campus / corporate Wi-Fi tip:** If your phone cannot reach `https://<LAN-IP>:8443/`, the router likely has **AP Isolation** enabled. Turn on a **Mobile Hotspot**, connect your laptop to it, and restart OmniDrop so it detects the hotspot IPv4 address.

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
1. Open **Tab 1** at `http://localhost:8080/`. Stay on **`Send a File`**, pick a file (e.g., 5–20 MB so you can watch chunks trade across peers), and wait for the code, key, QR, and share URL.
2. Click **`Copy Share Link`** in Tab 1.
3. Open **Tab 2** and paste the share link (`http://localhost:8080/#code=XXX-YYY&key=...`). Tab 2 auto-switches to **`Receive a File`**, fills both fields, connects, downloads, and stays open in **Seeding** mode.
4. Open **Tab 3** and paste the **same** share link (or open Tab 2 and Tab 3 simultaneously right as Tab 1 starts!). Watch the stats line under the progress bar report **`X chunks from sender, Y from peers`**, confirming peer-to-peer swarming.
5. In Tab 1, check the live peer list (`<shortId> • Seeding/Downloading • Direct`).

### Switching cleanly between modes
Stop the running server (`Ctrl+C` or IntelliJ Stop), then start it again with `--mode=lan` (port `8443`, HTTPS) or `--mode=signaling` (port `8080`, HTTP). Because `GET /api/mode` sends `Cache-Control: no-store`, refreshing the browser immediately switches UI modes without stale cache issues.

> **Future cross-network note:** `application-signaling.properties` preserves `STUN_URLS`, `TURN_URL`, `TURN_USER`, and `TURN_CREDENTIAL` environment variable hooks parsed by `GET /api/ice-config`. Local `localhost` testing works automatically even with blank STUN/TURN because WebRTC host candidates connect directly.

---

## 4. LAN Mode vs. Signaling P2P Swarm

| Feature | LAN Mode (`--mode=lan`) | Signaling P2P Swarm (`--mode=signaling`) |
| --- | --- | --- |
| Port / Protocol | `8443` / HTTPS (in-memory Bouncy Castle cert) | `8080` / HTTP locally (`ws:`/`wss:` signaling) |
| Server sees file bytes? | Encrypted `.enc` chunks only (never plaintext) | **Zero bytes** (matchmaking JSON only) |
| Transport | HTTP/1.1 or HTTP/2 `MappedByteBuffer` 3-lane download | WebRTC `RTCDataChannel` binary mesh (rarest-first) |
| Pairing | QR (`#<secret>`) + rotating 15s 4-digit PIN | 6-char code (`ABC-234`) + 256-bit key in `#code=...&key=...` |
| Receiver memory | OPFS disk buffer (or `Blob` fallback) | OPFS output + OPFS encrypted slot cache (~4 MiB hot RAM) |
| Reverse upload | Fixed engine-wide Dropbox RAM inbox (1 MiB/entry) | Not applicable |
| Multi-receiver scaling | All pull from host server | Receivers forward verified chunks to each other |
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
  - **Dropzone (`Choose or Drop a File`):** Slices and hashes locally; never uploads file bytes.
  - Displays **Join Code**, **Decryption Key**, client-side **QR code**, and read-only **Share URL**.
  - **`Copy Code`:** Copies the `ABC-234` room code.
  - **`Copy Key`:** Copies the Base64URL 256-bit decryption key (for manual joining without the QR/link).
  - **`Copy Share Link`:** Copies the full `#code=...&key=...` URL.
  - **`Stop Sharing / Close Room`:** Closes WebSocket + all peer connections and clears sender cache.
  - Live peer list showing `<shortId> • Seeding/Downloading • Direct/Relayed` and `Connected peers: X • Encrypted chunks sent: Y`.
- **Receive a File:**
  - **`6-character Room Code`** input (auto-filled when `#code=` is present).
  - **`Decryption Key (auto-filled from QR / share link)`** input (hidden automatically when `#key=` is present in the URL; shown for manual joins).
  - **`Connect & Download`:** Joins `/ws/signal`, connects to the swarm, and starts rarest-first downloading.
  - **`Cancel`:** Stops active transfer and cleans up temporary storage.
  - **`Retry`:** Reconnects and retries the transfer after disconnect or failure.
  - Progress bar + live stats: `<pct>% • <speed> • <peers> peer(s) • <X> chunks from sender, <Y> from peers`.
  - **`Save <filename>`**, **`Share / Save to Photos`** (when supported), and **`Clear Temporary Copy`**.

---

## 6. Endpoints, `.properties` Keys, & Security Guardrails

### HTTP endpoints

| Method | Path | Profile | Guard / Headers | Purpose |
| --- | --- | --- | --- | --- |
| GET | `/api/mode` | `lan` | `Cache-Control: no-store` | Returns `mode`, `hasActiveSession`, `sessionId`, `locked`, `dropboxEnabled`, `isLoopback`. |
| POST | `/api/join` | `lan` | Bucket4j (10/min/IP), PIN, lock, seat cap | Validates PIN, creates seat token, returns metadata + `baseIV` + `dropboxEnabled`. |
| GET | `/api/manifest` | `lan` | Bearer seat token + session match | Returns file metadata, `fileSha256`, `baseIV`, `chunkHashes`. |
| GET | `/api/chunk/{index}` | `lan` | Bearer seat token + session match | Streams encrypted chunk slice from `MappedByteBuffer`; increments `AtomicLong`. |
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
- **OPFS fallback:** Some private-browsing contexts (e.g., older/private Safari sessions) restrict OPFS `createWritable()`. `file-store.js` detects failure automatically and falls back to an in-memory `Blob`.
- **Full-file SHA-256 for all sizes:** `sha256-stream.js` computes an incremental FIPS 180-4 SHA-256 over `File.stream()` slices (1 MiB at a time), so integrity is never silently skipped for large files.
- **TURN credentials:** Configure `omnidrop.ice-servers.turn-shared-secret` (coturn `--use-auth-secret`) to issue short-lived HMAC-SHA1 credentials scoped to a room hash via `/api/ice-config?roomHash=...`. Static TURN credentials are disabled by default (`omnidrop.signaling.allow-static-turn-credentials=false`); set it to `true` only for a private test relay.
- **LAN seat expiry:** Seat tokens expire after `omnidrop.seat-ttl-seconds` (default `300`), are pruned on `/api/join`, `/api/chunk`, `/api/verify`, `/api/dropbox`, `/api/manifest`, and dashboard events.
- **Dropbox privacy:** Plaintext submissions live in host RAM until session wipe; enable the receiver's **E2EE** checkbox to upload AES-256-GCM ciphertext (IV prefixed to payload) that the host cannot read without the room secret.

---

## 7. Verification Checklist & Troubleshooting

### Automated tests
```bash
./mvnw clean test
```
Verifies LAN TLS, raw streaming upload, `413` limits, Dropbox toggle/inbox/SSE, immediate `/api/verify` SSE push, `AtomicLong` concurrency, mDNS default OFF, `SignalingController` ICE parsing, and targeted `/ws/signal` relay/cap/oversize/cleanup.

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
- [ ] **LAN:** Upload a file on `/host`, scan QR on phone, enter rotating PIN, verify instant `✅ Verified` flip on `/host`, tap `Save <filename>` (and `Share / Save to Photos` if shown), then test `Clear Temporary Copy`.
- [ ] **Dropbox:** Toggle `Dropbox Mode: ON`, send a small file from phone, confirm it appears in the host RAM inbox and downloads intact, then toggle OFF and verify further uploads return `403`.
- [ ] **3-Tab Swarm:** Run `--mode=signaling`, pick a multi-MB file in Tab 1, open the `#code=...&key=...` share link in Tabs 2 & 3, and verify `"chunks from sender, ... from peers"` increases.

### Troubleshooting

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| Browser shows "Your connection is not private" | Ephemeral self-signed TLS cert (LAN mode) | Expected on each startup; proceed/trust for the local session. |
| Phone cannot reach `https://<LAN-IP>:8443` | Router AP Isolation / client isolation | Switch laptop & phone to a Mobile Hotspot and restart OmniDrop. |
| "Web Crypto unavailable" | Accessed over `http://<lan-ip>` instead of HTTPS or `localhost` | Use `https://` in LAN mode, or `http://localhost:8080` in Signaling mode. |
| Download did not auto-save on mobile | Mobile browser blocked programmatic click | Tap the persistent **`Save <filename>`** or **`Share / Save to Photos`** button. |
| Status says `in-memory Blob` instead of `OPFS` | Private browsing or restricted storage API | Normal automatic fallback; keep large transfers in a regular tab for OPFS. |
| `403 Forbidden` on `/host` | Accessed from non-loopback IP or bad `Host` header | Open `/host` only from the host machine (`https://127.0.0.1:8443/host`). |
| `403 Forbidden` on `/api/join` | Wrong/expired PIN, locked room, or 3-strike IP ban | Check the latest 15s PIN, unlock room, or re-upload / restart to clear ban. |
| `404 Not Found` on `/api/manifest` or `/api/join` | No active session or 5-min TTL expired | Re-upload the file on `/host`. |
| `413 Payload Too Large` | File exceeds `omnidrop.max-upload-bytes` (250 MiB) or Dropbox `1 MiB` | Choose a smaller file or raise `omnidrop.max-upload-bytes`. |
| `422` on `/api/verify` | Final SHA-256 mismatch | Retry the download and check network stability. |
| `429 Too Many Requests` | Bucket4j limit hit or room full (`20` seats) | Wait a minute for rate-limit tokens or wipe/reopen room. |
| Signaling asks for "Decryption Key" | Opened `#code=...` without `#key=` or typed code manually | Click **`Copy Key`** on the Sender tab and paste it, or use the full share link/QR. |
| `409` on `/api/verify` | Reported completion without requesting all chunks | Re-download missing chunks before marking the seat complete. |
| Signaling room join fails after restart/copy error | Room hash is derived from the 256-bit key, not the 6-char code | Re-copy the full Share Link/QR or paste the exact Decryption Key. |