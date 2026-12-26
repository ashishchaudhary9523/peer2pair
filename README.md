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
