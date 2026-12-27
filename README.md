# OmniDrop

Step-by-step setup, architecture, and troubleshooting: [TUTORIAL.md](TUTORIAL.md).

OmniDrop is a high-speed, secure local and internet file sharing tool built with Spring Boot 4.2.1 and Java 21.

## Features
- **LAN Mode:** QR/PIN sharing over Wi-Fi using ephemeral TLS; mDNS is optional and disabled by default.
- **Signaling Mode:** WebRTC peer-to-peer swarm sharing with multi-file/folder batches, transfer queue, optional gzip, rarest-first scheduling, peer-health-aware concurrency, and receiver forwarding controls.
- **Integrity and recovery:** Streaming SHA-256 verification, OPFS-backed chunk storage and journaled resume, explicit transfer states, and JSON/text/print receipts after verification.
- **Security:** AES-256-GCM chunk-based encryption, DNS rebinding protection, rate limiting.

## Build
```bash
./mvnw clean package
```

## Run
### LAN Mode
```bash
./mvnw spring-boot:run
```
Open `https://127.0.0.1:8443/host`, accept the ephemeral certificate warning for the current server run, and upload a file from the host dashboard. The host dashboard is loopback-only.

### Signaling Mode
```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="--mode=signaling"
```
Open `http://localhost:8080/`. Runtime configuration is in `src/main/resources/application*.properties`; `--mode=lan` (the default) and `--mode=signaling` select their profiles.

To run a packaged JAR:
```bash
./mvnw -B package
java -jar target/codeBase-0.0.1-SNAPSHOT.jar --mode=signaling
```

## Automated checks
```bash
./mvnw -B test
./scripts/test-js.sh
git diff --check
```
The backend suite currently contains 37 tests. These checks do not replace the manual release validation listed below and in [TUTORIAL.md](TUTORIAL.md).

## Signaling Server (Optional Coturn)
For WAN mode in restricted networks, a Coturn server is recommended.
```bash
docker run -d --network=host coturn/coturn
```
See [docs/COTURN-SETUP.md](docs/COTURN-SETUP.md) for production-oriented relay configuration and manual verification.

## Browser and device compatibility

These are practical expectations for current browser releases, not minimum-version guarantees. Secure-context rules, private-browsing restrictions, device file pickers, and storage quotas can change the result at runtime. OmniDrop detects storage support and falls back from the OPFS fast path when possible.

| Browser/device | OPFS | OPFS `SyncAccessHandle` fast path | WebRTC | Folder selection |
|---|---|---|---|---|
| Chrome desktop | Commonly available on HTTPS/localhost | Worker fast path available | Available | Supported by the folder picker |
| Edge desktop | Commonly available on HTTPS/localhost | Worker fast path available | Available | Supported by the folder picker |
| Firefox desktop | Available in current releases; quota/private mode may limit it | Version/runtime dependent; writable-stream fallback | Available | Picker/version dependent; multi-file selection is the fallback |
| Safari macOS | Available in recent releases; private mode may restrict storage | Not assumed; writable-stream or memory fallback | Available | Version/picker dependent |
| Safari on iOS | Available in recent releases; quota and backgrounding are restrictive | Not assumed; fallback is used when unavailable | Available while the page is active | Limited by the Files picker; try multi-file selection |
| Chrome on Android | Commonly available on HTTPS | Worker fast path available on supported devices | Available while the page is active | Device-picker dependent; multi-file selection is the fallback |

`SyncAccessHandle` is an optimization, not a requirement: OmniDrop tries it in a worker, then uses an OPFS writable stream, then an in-memory output fallback capped at 128 MiB. Larger transfers require OPFS. Large transfers need HTTPS/localhost and usable browser storage. Signaling-mode WebRTC may also need a reachable TURN relay on restrictive networks.

**Mobile and PWA limits:** The browser client does not currently ship an installable/offline PWA shell. A phone or tablet can join a transfer, but it cannot host the Spring Boot server from its browser; run the server on a computer or other host. Mobile operating systems may pause background tabs and may require a user tap to save/share files, so keep OmniDrop open during transfers. LAN mode uses an ephemeral self-signed certificate; accept its warning for each server restart.

## LAN trust and connectivity

LAN mode creates a new self-signed certificate at every server start. On the host and each receiver, open the exact `https://<LAN-IP>:8443` address shown by OmniDrop, inspect the browser warning and confirm the address is the expected host, then use the browser's temporary **Advanced / Proceed** option if offered. Repeat after every restart. This is not a persistent certificate identity: do not disable certificate validation, and do not install the short-lived certificate as a permanent trusted root. Persistent device trust requires a separately managed certificate/CA, which OmniDrop does not currently provide.

If a receiver cannot connect, confirm both devices are on the same Wi-Fi/subnet and that the host's LAN address has not changed. Permit incoming TCP port **8443** for Java/OmniDrop on the private network: on macOS review **System Settings → Network → Firewall → Options**; on Windows allow Java through **Windows Defender Firewall** on the **Private** profile or add an inbound TCP 8443 rule. Do not expose the port on public networks. Guest Wi-Fi, campus/corporate networks, and some mesh routers enable **AP/client isolation**, which blocks device-to-device traffic even when both devices have internet access; try a trusted mobile hotspot with both devices connected, then restart OmniDrop.

## Manual release verification

- [ ] Start LAN mode on a clean host; open the host dashboard and join from a real second device on the same Wi-Fi. Accept the certificate warning as described above, transfer a file larger than 85 MB, save it, and compare SHA-256 on both devices.
- [ ] Repeat with a file larger than 2 GiB where storage permits; confirm completion, saved size, and SHA-256. Record browser, OS, storage backend, and available disk space.
- [ ] Repeat in signaling mode with two real devices. Test direct connectivity and, on a network that blocks direct peer connections, confirm the configured TURN relay is used.
- [ ] During a LAN transfer, temporarily disconnect Wi-Fi or stop the server; confirm the transfer fails or pauses visibly without offering a falsely verified file. Reconnect and retry/resume, then confirm the final file hash.
- [ ] During a swarm transfer, disconnect one receiver/peer and restore it; verify retries/reassignment and final SHA-256. Exercise a bad/corrupt chunk through a controlled test proxy or test build and confirm it is rejected and never advertised as verified.
- [ ] Stop the server while a client connection is open; confirm shutdown completes within the configured 20-second lifecycle phase timeout and a restart can bind the port.
- [ ] Run a current dependency vulnerability scan and review production network/TLS deployment policy; no automated dependency scan is run by the commands above.

The automated backend and JavaScript suites do not replace these real-device, network-isolation, TURN, large-file, or fault-injection checks. A dependency vulnerability scan and review of the production deployment/network policy are also still required before a production-readiness claim.
