# Production TURN / STUN Relay Setup (coturn)

OmniDrop uses WebRTC DataChannels for peer-to-peer encrypted file transfer. File bytes **never pass through the signaling server**, but peers behind symmetric NAT, mobile carrier NAT, or restrictive enterprise firewalls require a TURN relay. TURN relays only ciphertext (AES-256-GCM); it cannot read file contents.

## 1. Generate a strong shared secret

```bash
openssl rand -hex 32
```

Keep this secret out of source control. Never expose it to browsers.

## 2. Example coturn configuration

`/etc/turnserver.conf`:

```conf
listening-port=3478
tls-listening-port=5349
alt-tls-listening-port=5349
listening-ip=0.0.0.0
relay-ip=<PUBLIC_IP>
external-ip=<PUBLIC_IP>

# Coturn REST API authentication (short-lived HMAC-SHA1 credentials)
use-auth-secret
static-auth-secret=<32-byte-hex-secret-from-step-1>

realm=omnidrop.example.com
server-name=omnidrop.example.com
cert=/etc/letsencrypt/live/omnidrop.example.com/fullchain.pem
pkey=/etc/letsencrypt/live/omnidrop.example.com/privkey.pem

# Restrict relay ports and disable unwanted services
min-port=49152
max-port=65535
no-multicast-peers
no-cli
no-loopback-peers
fingerprint
lt-cred-mech

# Logging: metadata only, never file bytes (WebRTC data is opaque to coturn)
log-file=/var/log/turnserver/turnserver.log
simple-log
```

Firewall: allow UDP 3478 (STUN/TURN), UDP 49152–65535 (relay), and TCP 5349 (TLS TURN) if configured.

## 3. Configure OmniDrop signaling profile

```bash
export TURN_URL='turn:omnidrop.example.com:3478'
export TURN_SHARED_SECRET='<same-32-byte-hex-secret>'
export STUN_URLS='stun:omnidrop.example.com:3478'

./mvnw spring-boot:run -Dspring-boot.run.profiles=signaling
```

Or set in `src/main/resources/application-signaling.properties`:

```properties
omnidrop.ice-servers.stun-urls=${STUN_URLS:stun:stun.l.google.com:19302}
omnidrop.ice-servers.turn-url=${TURN_URL:}
omnidrop.ice-servers.turn-shared-secret=${TURN_SHARED_SECRET:}
omnidrop.turn-credential-ttl-seconds=600
omnidrop.signaling.allow-static-turn-credentials=false
```

## 4. How ephemeral credentials work

- Browser derives `roomHash = SHA-256("OmniDrop:v2:room:" + 256-bit secret)` and requests `/api/ice-config?roomHash=<64-hex>`.
- Server returns `username = "<expiry-unix-seconds>:<first-12-hex-of-roomHash>"` and `credential = Base64(HMAC-SHA1(turn-shared-secret, username))` (coturn REST API format), valid for 60–3600 s (default 600 s). Response has `Cache-Control: no-store`.
- `/api/diagnostics` exposes only booleans and the TTL — never the shared secret, TURN URL, username, or credential.
- Static credentials (`TURN_USER` / `TURN_CREDENTIAL`) are **disabled by default**; enable `omnidrop.signaling.allow-static-turn-credentials=true` only for a private test relay.

## 5. Verification

1. Open the Diagnostics panel in the signaling UI and confirm `TURN: ephemeral` and observed `Direct` or `Relayed` path per peer.
2. Test from two devices behind different NATs (e.g., desktop Wi-Fi + phone hotspot) and confirm `pathType` shows `Relayed` when direct fails.
3. Export Diagnostics (`omnidrop-diagnostics.json`) and confirm no secrets, keys, tokens, SDP, or IP addresses are present.

> **Validation limitation:** CI verifies HMAC credential generation and `/api/diagnostics` redaction with automated tests; a live external coturn server is not bundled or started in CI. Run steps 1–3 against your own relay before production deployment.
