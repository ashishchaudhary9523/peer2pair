# OmniDrop

Step-by-step setup, architecture, and troubleshooting: [TUTORIAL.md](TUTORIAL.md).

OmniDrop is a high-speed, secure local and internet file sharing tool built with Spring Boot 4.2.1 and Java 21.

## Features
- **LAN Mode:** Zero-config sharing over Wi-Fi with ephemeral TLS and mDNS.
- **Signaling Mode:** WebRTC-based internet sharing.
- **Security:** AES-256-GCM chunk-based encryption, DNS rebinding protection, rate limiting.

## Build
```bash
./mvnw clean package
```

## Run
### LAN Mode
```bash
java -jar target/codeBase-0.0.1-SNAPSHOT.jar --mode=lan --file=/path/to/file
```

### Signaling Mode
```bash
java -jar target/codeBase-0.0.1-SNAPSHOT.jar --mode=signaling
```

## Signaling Server (Optional Coturn)
For WAN mode in restricted networks, a Coturn server is recommended.
```bash
docker run -d --network=host coturn/coturn
```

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

`SyncAccessHandle` is an optimization, not a requirement: OmniDrop tries it in a worker, then uses an OPFS writable stream, then a bounded in-memory fallback. Large transfers need HTTPS/localhost and usable OPFS storage. Signaling-mode WebRTC may also need a reachable TURN relay on restrictive networks.

**Mobile and PWA limits:** The browser client does not currently ship an installable/offline PWA shell. A phone or tablet can join a transfer, but it cannot host the Spring Boot server from its browser; run the server on a computer or other host. Mobile operating systems may pause background tabs and may require a user tap to save/share files, so keep OmniDrop open during transfers. LAN mode uses an ephemeral self-signed certificate; accept its warning for each server restart.
