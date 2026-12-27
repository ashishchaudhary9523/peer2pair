package com.implementomnidrop.codebase.transport.lan;

import com.implementomnidrop.codebase.engine.ChunkCryptoEngine;
import com.implementomnidrop.codebase.engine.DropboxInboxService;
import com.implementomnidrop.codebase.engine.NetworkInterfaceProbe;
import com.implementomnidrop.codebase.engine.RoomPinService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

@RestController
@RequestMapping("/api")
@Profile("lan")
public class LanBroadcastController {

    @Autowired
    private ChunkCryptoEngine cryptoEngine;

    @Autowired
    private RoomPinService pinService;

    @Autowired
    private DropboxInboxService dropboxInbox;

    @Autowired(required = false)
    private NetworkInterfaceProbe probe;

    @org.springframework.beans.factory.annotation.Value("${server.port:8443}")
    private int port;

    @GetMapping("/mode")
    public Mono<ResponseEntity<HashMap<String, Object>>> getMode(ServerWebExchange exchange) {
        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        InetSocketAddress remote = exchange.getRequest().getRemoteAddress();
        boolean isLoopback = remote != null
                && remote.getAddress() != null
                && remote.getAddress().isLoopbackAddress();

        HashMap<String, Object> res = new HashMap<>();
        res.put("mode", "lan");
        res.put("hasActiveSession", session != null);
        if (session != null) {
            res.put("sessionId", session.sessionId);
        }
        res.put("locked", pinService.isLocked());
        res.put("dropboxEnabled", cryptoEngine.isDropboxEnabled());
        res.put("dropboxPrivacy", "plaintext-in-host-ram");
        res.put("isLoopback", isLoopback);
        if (probe != null) {
            res.put("activeIp", probe.getActiveIp());
            res.put("port", port);
            res.put("candidateIps", probe.getDiagnostics().get("candidateIps"));
        }
        return Mono.just(ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(res));
    }

    @PostMapping("/join")
    public Mono<ResponseEntity<HashMap<String, Object>>> join(
            @RequestBody Map<String, String> body,
            ServerWebExchange exchange) {
        String pin = body != null ? body.get("pin") : null;
        InetSocketAddress remote = exchange.getRequest().getRemoteAddress();
        String clientIp = (remote != null && remote.getAddress() != null)
                ? remote.getAddress().getHostAddress()
                : "unknown";
        String userAgent = exchange.getRequest().getHeaders().getFirst("User-Agent");

        if (pin == null || pin.isBlank() || !pinService.validatePin(pin, clientIp)) {
            ResponseEntity<HashMap<String, Object>> forbidden =
                    ResponseEntity.status(HttpStatus.FORBIDDEN).build();
            return Mono.just(forbidden);
        }

        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        if (session == null) {
            ResponseEntity<HashMap<String, Object>> notFound =
                    ResponseEntity.status(HttpStatus.NOT_FOUND).build();
            return Mono.just(notFound);
        }

        String seatToken = pinService.createSeat(clientIp, userAgent, session.sessionId);
        if (seatToken == null) {
            ResponseEntity<HashMap<String, Object>> full =
                    ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).build();
            return Mono.just(full);
        }

        HashMap<String, Object> res = new HashMap<>();
        res.put("seatToken", seatToken);
        res.put("sessionId", session.sessionId);
        res.put("fileName", session.fileName);
        res.put("mimeType", session.mimeType);
        res.put("totalSize", session.totalSize);
        res.put("chunkSize", session.chunkSize);
        res.put("totalChunks", session.totalChunks);
        res.put("baseIV", Base64.getEncoder().encodeToString(session.baseIV));
        res.put("dropboxEnabled", cryptoEngine.isDropboxEnabled());

        return Mono.just(ResponseEntity.ok(res));
    }

    @PostMapping(value = "/dropbox", consumes = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    public Mono<ResponseEntity<HashMap<String, Object>>> uploadDropboxEntry(
            @RequestBody Flux<DataBuffer> content,
            @RequestHeader(value = "Authorization", required = false) String auth,
            @RequestHeader(value = "X-File-Name", required = false) String encodedFileName,
            ServerWebExchange exchange) {
        String token = extractToken(auth);
        RoomPinService.SeatRecord seat = token != null ? pinService.getSeat(token) : null;
        if (seat == null) {
            return Mono.just(ResponseEntity.status(HttpStatus.UNAUTHORIZED).build());
        }
        if (!cryptoEngine.isDropboxEnabled()) {
            return Mono.just(ResponseEntity.status(HttpStatus.FORBIDDEN).build());
        }

        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        if (session == null) {
            return Mono.just(ResponseEntity.status(HttpStatus.NOT_FOUND).build());
        }
        if (!session.sessionId.equals(seat.sessionId)) {
            return Mono.just(ResponseEntity.status(HttpStatus.FORBIDDEN).build());
        }

        String fileName = decodeDropboxFileName(encodedFileName);
        boolean clientEncrypted = "1".equals(
                exchange.getRequest().getHeaders().getFirst("X-Dropbox-E2EE"));
        return DataBufferUtils.join(content, dropboxInbox.getMaxEntryBytes())
                .map(buffer -> {
                    byte[] bytes = new byte[buffer.readableByteCount()];
                    try {
                        buffer.read(bytes);
                    } finally {
                        DataBufferUtils.release(buffer);
                    }
                    if (bytes.length == 0) {
                        return ResponseEntity.badRequest().<HashMap<String, Object>>build();
                    }
                    if (!cryptoEngine.isDropboxEnabled() || cryptoEngine.getCurrentSession() != session
                            || pinService.getSeat(token) != seat) {
                        return ResponseEntity.status(HttpStatus.FORBIDDEN).<HashMap<String, Object>>build();
                    }
                    DropboxInboxService.Entry entry = dropboxInbox.add(
                            session.sessionId, fileName, seat.clientIp, bytes, clientEncrypted);
                    if (entry == null) {
                        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                                .<HashMap<String, Object>>build();
                    }
                    HashMap<String, Object> response = new HashMap<>();
                    response.put("received", true);
                    response.put("fileName", entry.fileName);
                    response.put("size", entry.getSize());
                    response.put("e2ee", entry.encrypted);
                    return ResponseEntity.ok(response);
                })
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "Empty Dropbox entry")))
                .onErrorMap(DataBufferLimitException.class,
                        error -> new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE,
                                "Dropbox entry exceeds the in-memory limit", error));
    }


    @GetMapping("/manifest")
    public Mono<ResponseEntity<HashMap<String, Object>>> getManifest(
            @RequestHeader(value = "Authorization", required = false) String auth) {
        String token = extractToken(auth);
        RoomPinService.SeatRecord seat = token != null ? pinService.getSeat(token) : null;
        if (seat == null) {
            ResponseEntity<HashMap<String, Object>> unauthorized =
                    ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
            return Mono.just(unauthorized);
        }

        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        if (session == null) {
            ResponseEntity<HashMap<String, Object>> notFound =
                    ResponseEntity.status(HttpStatus.NOT_FOUND).build();
            return Mono.just(notFound);
        }
        if (!session.sessionId.equals(seat.sessionId)) {
            ResponseEntity<HashMap<String, Object>> forbidden =
                    ResponseEntity.status(HttpStatus.FORBIDDEN).build();
            return Mono.just(forbidden);
        }

        HashMap<String, Object> res = new HashMap<>();
        res.put("fileName", session.fileName);
        res.put("mimeType", session.mimeType);
        res.put("totalSize", session.totalSize);
        res.put("chunkSize", session.chunkSize);
        res.put("totalChunks", session.totalChunks);
        res.put("fileSha256", session.fileSha256);
        res.put("baseIV", Base64.getEncoder().encodeToString(session.baseIV));
        res.put("chunkHashes", session.chunkHashes);

        return Mono.just(ResponseEntity.ok(res));
    }

    @GetMapping(value = "/chunk/{index}", produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
    public Flux<DataBuffer> getChunk(
            @PathVariable int index,
            @RequestHeader(value = "Authorization", required = false) String auth) {
        String token = extractToken(auth);
        if (token == null) {
            return Flux.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Unauthorized"));
        }
        RoomPinService.SeatRecord seat = pinService.getSeat(token);
        if (seat == null) {
            return Flux.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Unauthorized"));
        }

        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        if (session == null) {
            return Flux.error(new ResponseStatusException(HttpStatus.NOT_FOUND, "No active session"));
        }
        if (!session.sessionId.equals(seat.sessionId)) {
            return Flux.error(new ResponseStatusException(HttpStatus.FORBIDDEN, "Session mismatch"));
        }
        if (index < 0 || index >= session.totalChunks) {
            return Flux.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid chunk index"));
        }

        boolean duplicate = !seat.requestedChunks.add(index);
        return Mono.fromCallable(() -> cryptoEngine.readChunk(session, index))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(chunk -> {
                    if (!duplicate) {
                        seat.bytesTransferred.addAndGet(chunk.remaining());
                        seat.chunksCompleted.incrementAndGet();
                        pinService.notifySeatChanged();
                    }
                    DataBuffer wrapped = DefaultDataBufferFactory.sharedInstance.wrap(chunk);
                    return Flux.just(wrapped);
                })
                .onErrorMap(IllegalArgumentException.class,
                        error -> new ResponseStatusException(HttpStatus.BAD_REQUEST, "Chunk out of bounds"));
    }

    @PostMapping("/verify")
    public Mono<ResponseEntity<Void>> verify(
            @RequestBody Map<String, Object> body,
            @RequestHeader(value = "Authorization", required = false) String auth) {
        String token = extractToken(auth);
        if (token == null) {
            ResponseEntity<Void> unauthorized =
                    ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
            return Mono.just(unauthorized);
        }
        RoomPinService.SeatRecord seat = pinService.getSeat(token);
        if (seat == null) {
            ResponseEntity<Void> unauthorized =
                    ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
            return Mono.just(unauthorized);
        }

        ChunkCryptoEngine.SessionState session = cryptoEngine.getCurrentSession();
        if (session == null) {
            ResponseEntity<Void> notFound =
                    ResponseEntity.status(HttpStatus.NOT_FOUND).build();
            return Mono.just(notFound);
        }
        if (!session.sessionId.equals(seat.sessionId)) {
            ResponseEntity<Void> forbidden =
                    ResponseEntity.status(HttpStatus.FORBIDDEN).build();
            return Mono.just(forbidden);
        }

        boolean completed = body != null && Boolean.TRUE.equals(body.get("completed"));
        Object shaObj = body != null ? body.get("sha256") : null;
        String sha256 = shaObj instanceof String s ? s.trim().toLowerCase(Locale.ROOT) : null;

        if (sha256 == null || !sha256.matches("^[0-9a-f]{64}$")) {
            return Mono.just(ResponseEntity.badRequest().build());
        }
        if (session.fileSha256 != null && !sha256.equalsIgnoreCase(session.fileSha256)) {
            return Mono.just(ResponseEntity.status(422).build());
        }
        // A seat cannot claim completion without having requested every chunk.
        if (completed && seat.requestedChunks.size() < session.totalChunks) {
            return Mono.just(ResponseEntity.status(HttpStatus.CONFLICT).build());
        }

        seat.verifiedSha256 = sha256;
        seat.completed = completed;
        pinService.notifySeatChanged();
        ResponseEntity<Void> ok = ResponseEntity.ok().build();
        return Mono.just(ok);
    }

    private String extractToken(String auth) {
        if (auth != null && auth.startsWith("Bearer ")) {
            String token = auth.substring(7).trim();
            return token.isEmpty() ? null : token;
        }
        return null;
    }

    private String decodeDropboxFileName(String encodedFileName) {
        if (encodedFileName == null || encodedFileName.isBlank()) {
            return "dropbox-file";
        }
        try {
            return ChunkCryptoEngine.sanitizeFilename(java.net.URLDecoder.decode(encodedFileName, StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid X-File-Name", e);
        }
    }
}
