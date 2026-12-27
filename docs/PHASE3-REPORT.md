# Phase 3 — Reliable Offline LAN Mode & Diagnostics

Date: 2026-12-27

## Changes
- `NetworkInterfaceProbe.java`: ranked IPv4 interface selection (prefers physical Wi-Fi/Ethernet and RFC1918 LAN ranges, penalizes virtual/docker/tunnel/loopback), records `selectionReason`, adds optional `omnidrop.lan-bind-ip` override validated against local interfaces, exposes `candidateIps` and scored `interfaces` in diagnostics.
- `HostDashboardController.java`: added **4. LAN Diagnostics & IP Fallback** card with selection reason, candidate IP buttons, notes, and offline guidance. `/host/qr?ip=<candidate>` regenerates the QR for any detected candidate IP (rejects unknown IPs). `/host/diagnostics` now returns `no-store` headers.
- `LanBroadcastController.java`: `/api/mode` exposes `activeIp`, `port`, and `candidateIps` for manual receiver URL fallback.
- `index.html` + `app.js`: receiver shows manual join URL hint (`https://<candidate>:<port>/`) when the host is unreachable; host dashboard can switch active IP/QR/Join Link without restart.
- `Phase3LanDiagnosticsTest.java` (new, 3 tests) and updated `SignalingModeTest.java` to explicitly opt into legacy static TURN credentials.

## Architectural decisions
- **Offline-first:** LAN mode has no STUN/TURN/DNS dependency; all candidate IPs come from local `NetworkInterface` enumeration.
- **No hidden network changes:** manual IP selection only affects QR and displayed Join Link; TLS SANs are generated at startup for all detected local IPs (see `EphemeralTlsConfig`), so switching among detected candidates works without restarting.
- **Loopback-only diagnostics:** `/host/diagnostics` stays behind the existing loopback check; `/api/mode` exposes only non-secret IP/port hints.

## Verification
```
./mvnw test -B
Tests run: 35, Failures: 0, Errors: 0, Skipped: 0 — BUILD SUCCESS
```
Includes no-internet verification: `/api/mode` contains no STUN/TURN fields, `/host/diagnostics` notes confirm offline operation, and unknown QR IP overrides are ignored.

## Modified files
`src/main/java/com/implementomnidrop/codebase/engine/NetworkInterfaceProbe.java`,
`src/main/java/com/implementomnidrop/codebase/transport/lan/LanBroadcastController.java`,
`src/main/java/com/implementomnidrop/codebase/ui/HostDashboardController.java`,
`src/main/resources/static/index.html`,
`src/main/resources/static/js/app.js`,
`src/test/java/com/implementomnidrop/codebase/Phase3LanDiagnosticsTest.java` (new),
`src/test/java/com/implementomnidrop/codebase/transport/wan/SignalingModeTest.java`,
`docs/PHASE3-REPORT.md`.

## Run commands
```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=lan
# Open https://127.0.0.1:8443/host, inspect "4. LAN Diagnostics & IP Fallback"
# Optional forced IP: -Domnidrop.lan-bind-ip=192.168.x.y
./mvnw test -B
```

## Remaining limitations
- If an interface appears *after* startup (e.g., joining a new Wi-Fi network), restart LAN mode to regenerate TLS SANs and refresh candidates.
- Ephemeral self-signed TLS still requires one-time browser warning acceptance on each restart.
- AP/client isolation on some routers still blocks LAN peer reachability; the diagnostics card explains the hotspot workaround.
