# Phase 4 — Adaptive Connectivity & TURN Diagnostics

Date: 2026-12-27

## Changes
- **New `src/main/resources/static/js/connectivity.js`**: measured WebRTC/WebSocket diagnostics — ICE candidate classification (`host`/`srflx`/`relay`), gathering time, connection state transitions, control-ping RTT (EWMA), ping-loss estimate, measured throughput, bounded sanitized event log, plain-language failure explanations (`NO_TURN_RELAY`, `ROOM_AUTH`, `ICE_FAILED`, `TURN_EXPIRED`, etc.), and `compileReport()` that strips keys/tokens/SDP/IPs.
- **`wan-swarm.js`**: attaches per-peer ICE diagnostics to each `RTCPeerConnection`, sends `diag-ping`/`diag-pong` control messages every 3 s to measure RTT/loss, reads `candidate-pair.currentRoundTripTime` and `candidateType` from `getStats()` for `Direct`/`Relayed` path classification, increments `peer.failureCount` on chunk failures, logs signaling/ICE/offline transitions, listens for browser `online`/`offline`, renders the Diagnostics panel, and exports `omnidrop-diagnostics.json`.
- **`SignalingController.java`**: new `/api/diagnostics` endpoint (non-secret booleans, TTL, relay guidance, `no-store`, rate-limited via `iceBuckets`).
- **`SecurityWebFilter.java`**: applies `/api/ice-config` rate limit to `/api/diagnostics`; fixes IPv6 `Host` header parsing in DNS-rebinding protection.
- **`index.html` + `app.js`**: Diagnostics toggle + Export Report buttons and `<pre id="wan-diagnostics-panel">`; loads `connectivity.js` (cache-bust `20261227d`).
- **`transfer-intel.js`**: defensive `global.crypto.randomUUID` check.
- **New `scripts/test-js.sh` + `src/test/js/omni-js-tests.js`**: runnable JS unit tests (SHA-256 vectors, connectivity classifications/RTT/loss/redaction/report, Transfer Intelligence decisions/backoff/ETA/proof) plus syntax checks of all static JS files.
- **New `docs/COTURN-SETUP.md`**: production coturn REST API setup, firewall ports, ephemeral HMAC credential details, and verification checklist.

## Architectural decisions
- **Measured only:** no simulated RTT, loss, or route labels; if WebRTC stats are unavailable, path stays `Inspecting` and RTT stays `—`.
- **Privacy in diagnostics:** event logs and exported reports are sanitized (no file names, secrets, tokens, SDP, or raw ICE candidates; peer IDs truncated to 6 chars).
- **Adaptive concurrency input:** `peer.rttMs`, `peer.pingLossPct`, `peer.failureCount`, and `peer.pathType` are now populated so Phase 6 can feed `TransferIntel.recommendConcurrency()` without fabricating metrics.

## Verification
```
./mvnw test -B
Tests run: 36, Failures: 0, Errors: 0, Skipped: 0 — BUILD SUCCESS

./scripts/test-js.sh
ALL JS DIAGNOSTICS & INTELLIGENCE TESTS PASS
JS syntax checks passed.
```
New backend test: `SignalingEphemeralTurnTest.diagnosticsExposeNonSecretConfigurationOnly` asserts `turnEphemeral`, TTL, and absence of shared secret / static password / TURN URL.

## Modified files
`src/main/resources/static/js/connectivity.js` (new),
`src/main/resources/static/js/wan-swarm.js`,
`src/main/resources/static/js/transfer-intel.js`,
`src/main/resources/static/index.html`,
`src/main/resources/static/js/app.js`,
`src/main/java/com/implementomnidrop/codebase/transport/wan/SignalingController.java`,
`src/main/java/com/implementomnidrop/codebase/config/SecurityWebFilter.java`,
`src/test/java/com/implementomnidrop/codebase/transport/wan/SignalingEphemeralTurnTest.java`,
`src/test/js/omni-js-tests.js` (new), `scripts/test-js.sh` (new),
`docs/COTURN-SETUP.md` (new), `docs/PHASE4-REPORT.md` (new).

## Run commands
```bash
./mvnw test -B
./scripts/test-js.sh
# Signaling mode with ephemeral relay credentials:
TURN_URL='turn:your-relay.example:3478' TURN_SHARED_SECRET='<secret>' \
  ./mvnw spring-boot:run -Dspring-boot.run.profiles=signaling
# Open Diagnostics in the UI to inspect measured paths and export a redacted report.
```

## Remaining limitations
- Ping-loss is measured on 3 s control pings, not on every DataChannel file packet (DataChannels are SCTP over DTLS and do not expose per-packet loss counters in browsers).
- No live TURN server is run in CI; relay behavior must be validated against external coturn (see `docs/COTURN-SETUP.md`).
- Browser WebRTC stats field availability varies (Safari/Firefox); `currentRoundTripTime` is used when present, otherwise control-ping RTT.
