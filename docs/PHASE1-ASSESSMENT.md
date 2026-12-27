# Phase 1 — Technical Assessment & Baseline

Date: 2026-12-27
Baseline commit: `c9f99e9` + 8 modified Java files and 1 untracked JS file (`transfer-intel.js`) present in the working tree. **All uncommitted work was preserved and audited as part of the baseline.**

## Baseline test run

```
./mvnw test -B
Tests run: 24, Failures: 0, Errors: 0, Skipped: 0 — BUILD SUCCESS
```

Automated coverage: 9 test classes (context load, LAN TLS, host upload/streaming/Dropbox/SSE, SecurityWebFilter, crypto engine streaming & round-trip, network probe, room PIN, signaling mode/WebSocket relay). There are **no** browser, WebRTC, real-device, performance, or security-adversarial tests.

## 1. Existing working functionality (verified in code + tests)

- **Java 21 / Spring Boot 4.2.1 WebFlux**, two profiles: `lan` (default, HTTPS 8443) and `signaling` (HTTP 8080).
- **LAN mode**: streaming raw upload to `/host/upload`, per-64 KiB AES-256-GCM sealing into a temp `.enc` file (plaintext never written to disk), HKDF-SHA256 key derivation shared exactly with `crypto-worker.js`, rotating 4-digit HMAC PIN (15 s, ±1 window, constant-time compare, 3-strike temporary IP ban), seat tokens, `/api/manifest`, `/api/chunk/{i}`, `/api/verify`, SSE seat updates, ZXing QR PNG, optional JmDNS, ephemeral self-signed TLS with SANs, loopback-only `/host/**`, DNS rebinding host check, Bucket4j rate limits, CSP/response headers.
- **LAN receiver**: 3-lane chunk downloader, crypto Web Worker per-chunk AES-GCM + SHA-256 verification, OPFS `FileSystemSyncAccessHandle` worker with `FileSystemWritableFileStream` and in-memory `Blob` fallbacks, Save / Share / Clear actions.
- **Reverse Dropbox**: plaintext-in-host-RAM inbox, 1 MiB/entry, 50 entries, seat-bound, currently **disclosed** to the host operator in the dashboard and `/api/mode` (`dropboxPrivacy: plaintext-in-host-ram`); the *receiver* UI has no privacy notice yet.
- **Signaling mode**: `/api/mode`, `/api/ice-config` (STUN + static TURN parsing), `/ws/signal` targeted JSON relay (SDP/ICE only), 64 KiB frame cap, 180 msgs/10 s per-peer relay limit, room seat cap & idle TTL sweep, `no-store` headers, WebSocket Origin check in `SecurityWebFilter`.
- **WebRTC swarm (`wan-swarm.js`)**: real `RTCPeerConnection` + `RTCDataChannel` mesh, deterministic polite/impolite glare handling, compact 5-byte binary frame + ciphertext, AES-GCM + SHA-256 verification *before* storing/advertising chunks, bounded sender encrypted LRU cache (64 chunks), OPFS encrypted slot cache for verified forwarding, rarest-first scheduling with random tie-break, duplicate suppression, backpressure (`bufferedAmount` high/low thresholds), request timeouts, peer-departure reassignment, reseeding after completion, measured `candidate-pair` path classification (Direct vs Relayed).
- **`transfer-intel.js`** (untracked): measured-condition route decision, peer health score, dynamic concurrency, backoff/jitter, ETA, storage quota check, privacy-preserving Transfer Proof receipt generator — **written but NOT loaded in `index.html` and NOT called anywhere**.

## 2. Broken or incomplete functionality (verified)

| # | Issue | Evidence |
|---|---|---|
| B1 | **Signaling room authorization is brute-forceable.** `computeRoomHash(code) = SHA256(normalizeCode(6-char code))` — only ~30 bits of entropy (32^6). Anyone can brute-force offline and join any room; static TURN creds then allow relay abuse. | `wan-swarm.js:117-119`, `SignalingWebSocketHandler.java:208` |
| B2 | **Static TURN credentials handed to any caller forever.** `/api/ice-config` returns long-lived `username`/`credential` with no authorization or expiry. | `SignalingController.java:75-85` |
| B3 | **Full-file SHA-256 skipped for >100 MiB.** `verifyFullSha256` *silently returns the expected hash* as if verified when `actualSize > FULL_HASH_MAX_BYTES`; sender also sets `fileSha256 = null` above 100 MiB. Misleading integrity claim. | `file-store.js:308-311`, `wan-swarm.js:480-483` |
| B4 | **LAN `/api/chunk/{i}` overflows above 2 GiB.** Uses `MappedByteBuffer` (max 2 GiB, `int` position/limit casts). Also `MappedByteBuffer` is never explicitly unmapped. | `LanBroadcastController.java:243-255`, `ChunkCryptoEngine.java:254-259` |
| B5 | **`/api/verify` can mark a seat "✅ Verified" without any hash** (`sha256` optional; `completed: true` alone succeeds and forces `chunksCompleted = totalChunks`). | `LanBroadcastController.java:293-311` |
| B6 | **LAN seat tokens never expire** and are not bound to the session TTL; revoked seats stop traffic only if the token map entry is removed (valid, but no timer). | `RoomPinService.java:107-140` |
| B7 | **Transfer Intelligence & Transfer Proof are dead code** — `index.html` does not include `transfer-intel.js`; no diagnostics screen, no route explanation, no receipt export button. | `index.html:159-163`, grep of `TransferIntel` |
| B8 | **No pause/resume across refresh or network drops.** `file-store.js` `beforeunload` deletes OPFS temp files; `lan-downloader.js` and `wan-swarm.js` restart from chunk 0; no persistent transfer metadata or chunk-completion journal. | `file-store.js:659-665`, `lan-downloader.js:202`, `wan-swarm.js:1057` |
| B9 | **No folder / multi-file transfer, transfer queue, history, or optional compression.** Single `File` only; host drops one file via XHR. | `index.html:68`, `app.js:57,62`, `HostDashboardController.java:296-308` |
| B10 | **No user control over swarm forwarding** and no receiver-side Dropbox privacy notice. | `wan-swarm.js`, `index.html:143-148` |
| B11 | **No reconnect of WebSocket signaling** after temporary disconnect (retry requires manual click) and no transport switching. | `wan-swarm.js:647-656` |
| B12 | **Documentation drift.** `TUTORIAL.md` states 4 in-flight chunks / 8 s timeout / 256 KiB–1 MiB bufferedAmount / `MappedByteBuffer` "in-memory scratch", but code has 16 in-flight / 10 s–30 s / 1 MiB–4 MiB / disk temp file; has broken Markdown delimiters at lines 325 & 371. | `TUTORIAL.md:11,113,119,325,371` |

## 3. Security risks

| # | Risk | Severity | Evidence |
|---|---|---|---|
| S1 | Weak signaling room|||| authorization (B1) enabling unauthorized room joins, ICE probing, and signaling/relay abuse. | **Critical** | `wan-swarm.js:117` |
| S2 | Long-lived static TURN credentials exposed publicly (B2) → open relay abuse / cost / bandwidth amplification. | **High** | `SignalingController.java:75` |
| S3 | Unbounded outbound `Sinks.many().unicast().onBackpressureBuffer()` per WebSocket peer → memory DoS by slow consumer; unbounded number of rooms. | **High** | `SignalingWebSocketHandler.java:140,232` |
| S4 | `/api/verify` false completion without integrity proof (B5). | **High** | `LanBroadcastController.java:293` |
| S5 | CSP `connect-src 'self' ws: wss:` permits connections to arbitrary WebSocket hosts; `style-src 'unsafe-inline'` and no `form-action`/`base-uri`/`frame-ancestors`. | **Medium** | `SecurityWebFilter.java:89-90` |
| S6 | `createSession(Path, String)` bypasses `maxUploadBytes` and does not sanitize `fileName`; used by `sealFilesAsZip`. | **Medium** | `ChunkCryptoEngine.java:277-282` |
| S7 | Dropbox reverse upload stores plaintext on host RAM (disclosed to host, not to receiver). | **Medium** (privacy) | `DropboxInboxService.java`, `index.html` |
| S8 | `/api/chunk/{i}` metrics increment on every repeat request, inflating dashboard counters; no rate limit on chunk endpoint. | **Low/Medium** | `LanBroadcastController.java:258-259` |
| S9 | QR/share URL puts the 256-bit secret in the URL fragment (good: never sent in HTTP requests), but `Copy Code` only copies the weak 6-char code. Full secret should be required for authorization (B1 fix). | **Medium** | `wan-swarm.js:448` |
| S10 | `NetworkInterfaceProbe.getDiagnostics()` embeds the active IP in notes; exposed via loopback-only `/host/diagnostics` (acceptable) but must never be exposed on public endpoints. | **Low** | `HostDashboardController.java:665` |
| S11 | `RoomPinService` 4-digit PIN at 10/min/IP with ±1 window = 30 guesses/min/IP (3-strike ban helps), but PIN is not the sole authority — strong `#secret` + seat token remain required. No sensitive data in logs observed. | **Low** | `RoomPinService.java:73` |
| S12 | Dependency check: Maven dependency tree resolved; no automated CVE scanner configured (`dependency-check` requires NVD feed). Bouncy Castle 1.87, ZXing 3.6.0, JmDNS 3.5.8, Bucket4j 8.22.0 — pin versions and add a CI CVE check. | **Process** | `pom.xml` |

## 4. Performance bottlenecks

- **MappedByteBuffer 2 GiB ceiling** (B4) and no unmapping (OS page-cache pressure on long-running hosts).
- **Full-file SHA-256 in browser RAM** capped at 100 MiB → missing integrity assurance above 100 MiB (B3).
- **`file-store.js` memory fallback** buffers all chunks in `memoryChunks[]` then `new File(memoryChunks)` — no quota check before starting in non-OPFS browsers (Safari private mode, older iOS) → OOM on large transfers.
- **`pickRarestChunkForPeer` is O(totalChunks × openPeers)** on every scheduling pass; for very large files (e.g., 100k chunks × 6 peers) this hurts main-thread responsiveness.
- **WebSocket relay rate limiter + JSON `ObjectMapper`** are fine for signaling, but `SecurityWebFilter` `map.clear()` at 2048 tracked IPs resets all rate-limit buckets (rate-limit bypass under distributed source IPs).
- **Crypto worker per chunk** (`crypto.subtle.digest` + AES-GCM) with 16 in-flight per peer and 64 processing chunks (~4 MiB) is bounded; tested only at 2 MiB in CI.

## 5. Missing production capabilities

Adaptive connectivity engine (interface/peer reachability, STUN/TURN selection, network-change detection, plain-language failure reasons), diagnostics screen (quality, speed, latency, packet loss, failure log), self-healing/resumable transfers with persistent chunk journal, configurable swarm forwarding & peer contribution stats/health scoring integration, folder & multi-file transfer, transfer queues/history/expiration/storage visibility, Transfer Intelligence UI + Transfer Proof export, E2EE Dropbox option, PWA assets & browser compatibility matrix, structured observability/metrics, benchmark suite, and real-device test matrix.

## 6. Recommended implementation order

1. **Phase 2 — Critical bugs & security fixes:** roomHash key separation, short-lived TURN credentials, bounded WS sinks + room caps, `/api/verify` strict hash check, seat TTL, streaming `readChunk` (>2 GiB safe), CSP hardening, `createSession` limits/sanitization, honest receiver Dropbox disclosure + E2EE Dropbox path.
2. **Phase 3 — Reliable LAN:** diagnostics endpoint/UI, chunk metric dedup, reachability notes, manual IP/QR fallback, no-internet verification tests.
3. **Phase 4 — Connectivity & TURN:** ICE diagnostics in browser, measured latency/loss/path, plain-language failures, automatic WS reconnect, configurable relay infrastructure docs.
4. **Phase 5 — Self-healing transfers:** persistent IndexedDB metadata + OPFS chunk journal, skip completed chunks on refresh, exponential backoff/jitter, transfer states, cleanup/expiry.
5. **Phase 6 — Intelligent swarm:** wire `TransferIntel` health/concurrency/route decision, user-configurable forwarding toggle, peer contribution view, O(chunks) scheduler optimization.
6. **Phase 7 — Advanced file handling:** streaming full-file SHA-256 for all sizes, multiple files & folders (ZIP with CRC32), queue/history/storage warnings.
7. **Phase 8 — Transfer Intelligence UI + Transfer Proof export:** diagnostics screen, route explanation, receipt download.
8. **Phase 9 — UI/UX & compatibility:** responsive themes, PWA manifest, browser matrix documentation.
9. **Phase 10 — Validation:** adversarial security tests, large-file/memory benchmarks, production deployment & security docs, real-device manual test checklist.

## Preservation commitment

Java 21, Spring Boot 4.2.1, `.properties`-only config, existing endpoints, AES-256-GCM/HKDF chunk contract, OPFS storage, LAN HTTPS ephemeral TLS, and WebRTC swarm protocol framing are preserved. No destructive migrations. Protocol changes (roomHash derivation, TURN credentials) are additive/versioned and documented.
