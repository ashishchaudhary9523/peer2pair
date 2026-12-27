# Phase 2 — Critical Bugs & Security Fixes

Date: 2026-12-27
Preserved: all prior uncommitted security-hardening work and existing endpoints/protocol framing.

## Changes

### Signaling room authorization & credentials
- `wan-swarm.js`: `computeRoomHash()` now derives `SHA-256("OmniDrop:v2:room:" + 256-bit secret)` instead of hashing the 6-character display code. Guessing a room now requires 2^256 work rather than ~2^30. Sender/receiver require a valid 43-char Base64URL key; the code remains human-readable only. `generateJoinCode()` uses unbiased rejection sampling. `/api/ice-config?roomHash=...` scopes ephemeral credentials to the room.
- `SignalingController.java`: supports coturn REST API `turn-shared-secret` → short-lived (60–3600 s, default 600 s) HMAC-SHA1 credentials with `roomHash` token suffix; `no-store` headers and `roomHash` format validation; static TURN credentials disabled by default via `omnidrop.signaling.allow-static-turn-credentials=false`.
- `application-signaling.properties`: added `TURN_SHARED_SECRET`, TTL, and static-credential disable flags.
- `SignalingWebSocketHandler.java`: bounded per-peer outbound sink (`ArrayBlockingQueue(256)`), slow-consumer disconnect on overflow, `MAX_ACTIVE_ROOMS=512`, sender-membership check before relay, `not-in-room` error.
- `SecurityWebFilter.java`: CSP WebSocket `connect-src` locked to current host (plus `base-uri`, `form-action`, `object-src`, `frame-ancestors`), strict WS Origin scheme+port validation, `/api/ice-config` rate limit (30/min/IP), bounded rate-limit map eviction instead of clearing all buckets on overflow.

### Integrity & >2 GiB correctness
- `ChunkCryptoEngine.java`: `readChunk(state, index)` reads positional `FileChannel` slices (bounded to `chunkSize + 16`), `mappedBuffer` only mapped when scratch file ≤ 2 GiB, `createSession(Path, String)` enforces `maxUploadBytes` and sanitizes filename.
- `LanBroadcastController.java`: `/api/chunk/{index}` uses `readChunk` on bounded elastic scheduler, deduplicates seat chunk metrics via `seat.requestedChunks`; `/api/verify` requires a valid 64-hex SHA-256 matching the session hash and requires all chunks to have been requested before `completed: true` (`400`/`422`/`409`).
- `RoomPinService.java`: seat tokens expire after `omnidrop.seat-ttl-seconds` (default 300 s) with `getSeat`/`getAllSeats` pruning and SSE-driven updates.
- `file-store.js` + new `sha256-stream.js` + `crypto-worker.js`: true incremental FIPS 180-4 SHA-256 over `File.stream()` slices (O(1) RAM) for all file sizes — removed the misleading `>100 MiB → return expectedSha256` shortcut; sender also computes full-file SHA-256 for every size; memory fallback rejects files >128 MiB when OPFS unavailable; `estimateStorage()` exposed.
- `wan-swarm.js`: automatic signaling reconnect with bounded exponential backoff + jitter (max 8 attempts), socket identity guards on handlers.

### Honest privacy & E2EE Dropbox option
- `DropboxInboxService.java`: `Entry.encrypted` flag, `e2ee` in inbox listing, backwards-compatible `add()` overload.
- `LanBroadcastController.java`, `HostDashboardController.java`, `index.html`, `lan-downloader.js`: receiver-side plaintext-in-host-RAM disclosure, optional **E2EE checkbox** (HKDF-derived AES-256-GCM, 12-byte IV prefix, `.omnidrop.enc`, `X-Dropbox-E2EE: 1`), host dashboard marks entries as `[E2EE ciphertext]` vs `[plaintext in host RAM]`.

### Documentation, JS wiring & tests
- `index.html`: loads `sha256-stream.js` and `transfer-intel.js`; cache-bust `v=20261227c`.
- `TUTORIAL.md`: corrected drifted chunk/backpressure/timeouts, roomHash v2, TURN config, streaming SHA-256, CSP, Dropbox privacy, broken Markdown delimiters.
- New tests: `Phase2HardeningTest.java` (6 LAN tests) and `transport/wan/SignalingEphemeralTurnTest.java` (2 signaling tests).

## Architectural decisions
- **Protocol versioning:** room hash derivation is explicitly `v2` domain-separated; legacy code-only rooms will not interoperate, preventing downgrade to weak authorization.
- **Zero-knowledge signaling:** the server sees only `roomHash`, never the share secret; room authorization is a capability derived from the 256-bit key.
- **Bounded memory everywhere:** positional chunk reads (server), `Sha256Stream` (client), bounded WS sinks and room caps (signaling), memory-fallback guard (OPFS-less browsers).
- **Honest verification:** no path returns an expected hash without computing it; `/api/verify` cannot mark a seat Verified without real hash + all chunks requested.
- **Privacy by disclosure plus opt-in E2EE:** plaintext Dropbox remains for compatibility but is visibly labelled on both sender and host; E2EE path is real AES-GCM, not a label.

## Verification
```
./mvnw test -B
Tests run: 32, Failures: 0, Errors: 0, Skipped: 0 — BUILD SUCCESS
```
Additional JS checks: all 9 static JS files pass `JavaScriptCore` syntax parsing; `sha256-stream.js` verified against 13 Python `hashlib` SHA-256 vectors (0 to 1.5 MB) with irregular chunk slice sizes — all pass.

## Modified files
`src/main/java/com/implementomnidrop/codebase/config/SecurityWebFilter.java`,
`src/main/java/com/implementomnidrop/codebase/engine/ChunkCryptoEngine.java`,
`src/main/java/com/implementomnidrop/codebase/engine/DropboxInboxService.java`,
`src/main/java/com/implementomnidrop/codebase/engine/RoomPinService.java`,
`src/main/java/com/implementomnidrop/codebase/transport/lan/LanBroadcastController.java`,
`src/main/java/com/implementomnidrop/codebase/transport/wan/SignalingController.java`,
`src/main/java/com/implementomnidrop/codebase/transport/wan/SignalingWebSocketHandler.java`,
`src/main/java/com/implementomnidrop/codebase/ui/HostDashboardController.java`,
`src/main/resources/application-signaling.properties`,
`src/main/resources/static/index.html`,
`src/main/resources/static/js/app.js` (unchanged this phase),
`src/main/resources/static/js/crypto-worker.js`,
`src/main/resources/static/js/file-store.js`,
`src/main/resources/static/js/lan-downloader.js`,
`src/main/resources/static/js/wan-swarm.js`,
`src/main/resources/static/js/sha256-stream.js` (new),
`src/test/java/com/implementomnidrop/codebase/Phase2HardeningTest.java` (new),
`src/test/java/com/implementomnidrop/codebase/transport/wan/SignalingEphemeralTurnTest.java` (new),
`TUTORIAL.md`, `docs/PHASE1-ASSESSMENT.md`, `docs/PHASE2-REPORT.md`.

## Run commands
```bash
# LAN mode (default)
./mvnw spring-boot:run -Dspring-boot.run.profiles=lan
# Signaling mode
./mvnw spring-boot:run -Dspring-boot.run.profiles=signaling
# Tests
./mvnw test -B
```

## Remaining limitations
- No real TURN server is bundled; production relay needs external coturn with `TURN_SHARED_SECRET`.
- `HostDashboardController` still uses a zero-overwrite wipe claim; on SSDs/NVMe, overwrites cannot guarantee cryptographic erasure (documented honestly in Phase 10).
- `transfer-intel.js` is now loaded but not yet wired into transfer logic/UI (Phase 6/8).
- No pause/resume across refresh, no transfer queue/folders, no diagnostics/proof UI yet (Phases 3, 5, 7, 8).
- LAN TLS remains ephemeral self-signed per restart; browsers require one-time certificate acceptance.
