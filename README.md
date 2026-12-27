<div align="center">

<a href="https://github.com/DenverCoder1/readme-typing-svg"><img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=600&size=22&duration=3200&pause=900&color=38BDF8&center=true&vCenter=true&width=900&lines=peer2pair%3A+Resilient+LAN+%2B+P2P+Swarm+File+Transfer+%E2%80%A2+Java+21+%E2%80%A2+Spring+Boot+%E2%80%A2+WebRTC+%E2%80%A2+OPFS" alt="peer2pair: Resilient LAN + P2P Swarm File Transfer • Java 21 • Spring Boot • WebRTC • OPFS" /></a>

<br />

![Java 21](https://img.shields.io/badge/Java-21-blue?style=flat-square&logo=openjdk&logoColor=white)
![Spring Boot 4.2.1](https://img.shields.io/badge/Spring%20Boot-4.2.1-6DB33F?style=flat-square&logo=springboot&logoColor=white)
![WebRTC](https://img.shields.io/badge/Transport-WebRTC-333333?style=flat-square)
![OPFS](https://img.shields.io/badge/Storage-OPFS-4C8EDA?style=flat-square)
![Tests: 37 passing](https://img.shields.io/badge/Backend%20tests-37%20passing-brightgreen?style=flat-square)
![License not specified](https://img.shields.io/badge/License-not%20specified-lightgrey?style=flat-square)

**Private, resilient file delivery over your LAN or a browser-to-browser swarm—with no cloud file relay.**

[Features](#features) · [Architecture](#architecture) · [Quick Start](#quick-start) · [Compatibility](#browser-and-device-compatibility) · [Manual Checks](#pre-production-manual-validation-checklist)

</div>

## What is peer2pair?

peer2pair is a local-first file-sharing application built with Java 21 and Spring Boot 4.2.1. Use **LAN Mode** for sharing over the same Wi-Fi, or **Signaling P2P Swarm Mode** to coordinate browser peers that transfer data over WebRTC.

> **Project status:** Automated checks cover backend and JavaScript logic, but real-device networking, large-file behavior, and production security still need the manual validation listed below. No license is currently specified in the project metadata.

## Features

| Capability | What it does |
|---|---|
| **Resumable transfers** | OPFS-backed chunk storage and a journal preserve completed chunks for retry/resume when supported. |
| **Rarest-first swarm** | WebRTC peers exchange chunks using rarest-first scheduling and peer-health-aware concurrency. |
| **Forwarding opt-out** | Receivers can disable forwarding and participate as download-only peers. |
| **Chunk integrity** | Chunk hashes are checked before accepted data is stored or forwarded; corrupt chunks are rejected. |
| **Batch queue** | Queue multiple files or a folder, reorder batches, and pause/resume queue processing. Folder paths are retained in the manifest, but receivers save files individually rather than recreating folders. |
| **Optional gzip** | Eligible files can be compressed when smaller; unavailable, failed, or larger compression falls back to the original. |
| **Delivery receipts** | JSON/text receipts and a print action are offered after verification. SHA-256 covers client-computed transfer/file content hashes; receipts do **not** prove sender identity, authorship, or authenticity of the source. |
| **Encrypted chunks** | Transfers use AES-256-GCM chunk encryption. LAN mode also uses ephemeral TLS; mDNS is optional and disabled by default. |

## Architecture

```mermaid
flowchart LR
  subgraph LAN["LAN Mode"]
    LH["Host browser"] <-->|"HTTPS • port 8443\nEphemeral TLS"| LS["peer2pair server"]
    LR["Receiver browser"] <-->|"HTTPS • port 8443\nEphemeral TLS"| LS
  end

  subgraph P2P["Signaling P2P Swarm Mode"]
    S["Sender browser"] <-->|"WebSocket signaling • port 8080\nmatchmaking only"| SIG["peer2pair signaling server"]
    R["Receiver / swarm peers"] <-->|"WebSocket signaling • port 8080\nmatchmaking only"| SIG
    S <-->|"WebRTC data • direct or TURN-relayed\nrarest-first chunks"| R
    R --> OPFS["Receiver OPFS\njournal + chunk storage"]
  end
```

In signaling mode, the signaling server coordinates the WebRTC peers; file data is sent peer-to-peer (directly or through a configured TURN relay), not through the signaling server. OPFS availability and browser storage limits affect large transfers.

### Transfer lifecycle

```mermaid
stateDiagram-v2
  [*] --> QUEUED
  QUEUED --> CONNECTING
  CONNECTING --> TRANSFERRING
  TRANSFERRING --> PAUSED
  PAUSED --> RECONNECTING
  RECONNECTING --> TRANSFERRING
  TRANSFERRING --> VERIFYING
  VERIFYING --> COMPLETED
  CONNECTING --> FAILED
  TRANSFERRING --> FAILED
  RECONNECTING --> FAILED
  VERIFYING --> FAILED
  QUEUED --> CANCELLED
  CONNECTING --> CANCELLED
  TRANSFERRING --> CANCELLED
  PAUSED --> CANCELLED
```

These are possible states, not a required sequence: a transfer need not enter every state.

## Quick Start

**Requirements:** Java 21. Configuration is in `src/main/resources/application*.properties`.

### Build

```bash
./mvnw clean package
```

### LAN Mode (default)

```bash
./mvnw spring-boot:run
```

Open `https://127.0.0.1:8443/host`. The host dashboard is loopback-only. For another device, use the LAN join address shown by the app; the self-signed certificate is regenerated each server run.

### Signaling P2P Swarm Mode

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="--mode=signaling"
```

Open `http://localhost:8080/`. On restrictive networks, configure a reachable TURN relay; see [Optional Coturn](#optional-coturn).

To run a packaged JAR:

```bash
./mvnw -B package
java -jar target/codeBase-0.0.1-SNAPSHOT.jar --mode=signaling
```

Use `--mode=lan` (the default) or `--mode=signaling` to select the mode.

### Optional Coturn

For WAN use on restricted networks, a Coturn server may be needed. This example uses host networking (availability and behavior depend on the host OS):

```bash
docker run -d --network=host coturn/coturn
```

See [docs/COTURN-SETUP.md](docs/COTURN-SETUP.md) for production-oriented relay configuration and manual verification.

## Browser and device compatibility

<details>
<summary>Expand compatibility matrix and browser storage notes</summary>

These are practical expectations for current browser releases, not minimum-version guarantees. Secure-context rules, private-browsing restrictions, device file pickers, and storage quotas can change runtime behavior. peer2pair detects storage support and falls back from the OPFS fast path when possible.

| Browser/device | OPFS | OPFS `SyncAccessHandle` fast path | WebRTC | Folder selection |
|---|---|---|---|---|
| Chrome desktop | Commonly available on HTTPS/localhost | Worker fast path available | Available | Supported by the folder picker |
| Edge desktop | Commonly available on HTTPS/localhost | Worker fast path available | Available | Supported by the folder picker |
| Firefox desktop | Available in current releases; quota/private mode may limit it | Version/runtime dependent; writable-stream fallback | Available | Picker/version dependent; multi-file selection is the fallback |
| Safari macOS | Available in recent releases; private mode may restrict storage | Not assumed; writable-stream or memory fallback | Available | Version/picker dependent |
| Safari on iOS | Available in recent releases; quota and backgrounding are restrictive | Not assumed; fallback is used when unavailable | Available while the page is active | Limited by the Files picker; try multi-file selection |
| Chrome on Android | Commonly available on HTTPS | Worker fast path available on supported devices | Available while the page is active | Device-picker dependent; multi-file selection is the fallback |

`SyncAccessHandle` is an optimization, not a requirement: peer2pair tries it in a worker, then uses an OPFS writable stream, then an in-memory output fallback capped at **128 MiB**. Larger transfers require OPFS. Large transfers need HTTPS/localhost and usable browser storage. Signaling-mode WebRTC may also need a reachable TURN relay on restrictive networks.

**Mobile and PWA limits:** The browser client does not currently ship an installable/offline PWA shell. A phone or tablet can join a transfer, but it cannot host the Spring Boot server from its browser; run the server on a computer or other host. Mobile operating systems may pause background tabs and may require a user tap to save/share files, so keep peer2pair open during transfers.

</details>

## Troubleshooting

<details>
<summary>LAN certificate trust</summary>

LAN mode creates a new self-signed certificate at every server start. On the host and each receiver, open the exact `https://<LAN-IP>:8443` address shown by peer2pair, inspect the browser warning, and confirm the address is the expected host. Use the browser's temporary **Advanced / Proceed** option if offered, and repeat after every restart.

This is not a persistent certificate identity: do not disable certificate validation or install the short-lived certificate as a permanent trusted root. Persistent device trust requires a separately managed certificate/CA, which peer2pair does not currently provide.

</details>

<details>
<summary>Firewall, Wi-Fi, and AP/client isolation</summary>

If a receiver cannot connect, confirm both devices are on the same Wi-Fi/subnet and that the host's LAN address has not changed. Permit incoming TCP port **8443** for Java/peer2pair on the private network: on macOS review **System Settings → Network → Firewall → Options**; on Windows allow Java through **Windows Defender Firewall** on the **Private** profile or add an inbound TCP 8443 rule. Do not expose the port on public networks.

Guest Wi-Fi, campus/corporate networks, and some mesh routers enable **AP/client isolation**, which blocks device-to-device traffic even when both devices have internet access. Try a trusted mobile hotspot with both devices connected, then restart peer2pair.

</details>

<details>
<summary>Graceful shutdown</summary>

The shared configuration enables graceful server shutdown with a **20-second timeout per lifecycle phase**. Stop the server with `Ctrl+C` or the IDE Stop action. Validate shutdown with an active client before relying on it in production; an open connection should not hold a lifecycle phase indefinitely.

</details>

## Automated verification

Run the repository checks:

```bash
./mvnw -B test
./scripts/test-js.sh
git diff --check
```

**Current backend result: 37 tests passing.** The JavaScript command runs pure-logic tests and syntax-checks browser scripts. These automated checks do not replace the real-device, network-isolation, TURN, large-file, and fault-injection checks below.

## Pre-Production Manual Validation Checklist

- [ ] **Real-device LAN:** Join from a second device on the same Wi-Fi, verify the host address and temporary certificate warning, transfer a file, and compare the saved file's SHA-256.
- [ ] **Large LAN transfer (>85 MB):** Complete an end-to-end transfer, verify saved size and SHA-256 on both devices, and record browser, OS, storage backend, and available disk space.
- [ ] **Very large transfer (>2 GiB):** Repeat where storage permits; confirm completion, saved size, and SHA-256.
- [ ] **Real-device swarm and TURN/AP isolation:** Test signaling-mode transfers between real devices over direct connectivity and a network that blocks direct peer connections; confirm the configured TURN relay is used. Exercise LAN mode on an AP-isolated network and a trusted hotspot.
- [ ] **Corruption and disconnects:** Interrupt LAN and swarm transfers, reconnect/retry/resume, and verify final hashes. Using a controlled test proxy or test build, inject a corrupt chunk and confirm it is rejected and never advertised as verified.
- [ ] **Shutdown with an active client:** Stop the server while a client connection is open; confirm shutdown completes within the configured **20-second lifecycle phase timeout** and the port can be rebound after restart.
- [ ] **Dependency vulnerability scan:** Run a current dependency vulnerability scan and review production network/TLS deployment policy. The automated commands above do not run this scan.

For detailed setup and troubleshooting, see the [tutorial](TUTORIAL.md).
