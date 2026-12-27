package com.implementomnidrop.codebase.transport.wan;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.CloseStatus;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import org.springframework.web.reactive.socket.server.RequestUpgradeStrategy;
import org.springframework.web.reactive.socket.server.support.HandshakeWebSocketService;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;
import org.springframework.web.reactive.socket.server.upgrade.ReactorNettyRequestUpgradeStrategy;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.Sinks.EmitResult;
import reactor.netty.http.server.WebsocketServerSpec;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

@Configuration
@Profile("signaling")
public class SignalingWebSocketHandler implements WebSocketHandler {
    private static final Logger logger = LoggerFactory.getLogger(SignalingWebSocketHandler.class);
    private static final Pattern ROOM_HASH_PATTERN = Pattern.compile("^[0-9a-f]{64}$");
    private static final int MAX_PAYLOAD_BYTES = 64 * 1024; // 64 KiB strictly signaling-only
    private static final int MAX_MESSAGES_PER_WINDOW = 180; // per peer per 10s
    private static final long RATE_WINDOW_MS = 10_000L;
    private static final int MAX_OUTBOUND_BUFFER = 256; // bounded per-peer signaling sink
    private static final int MAX_ACTIVE_ROOMS = 512;
    private static final Set<String> RELAY_TYPES = Set.of("sdp-offer", "sdp-answer", "ice-candidate");

    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, RoomState> rooms = new ConcurrentHashMap<>();
    private final ScheduledExecutorService cleanupScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "omnidrop-signaling-cleanup");
        t.setDaemon(true);
        return t;
    });

    @Value("${omnidrop.max-seats:20}")
    private int maxSeats;

    @Value("${omnidrop.signaling-room-ttl-seconds:1800}")
    private long roomTtlSeconds;

    public SignalingWebSocketHandler() {
        cleanupScheduler.scheduleAtFixedRate(this::evictStaleRooms, 60, 60, TimeUnit.SECONDS);
    }

    private static final class PeerEntry {
        final String peerId;
        final String role;
        final Map<String, Object> meta;
        final WebSocketSession session;
        final Sinks.Many<String> outbound;
        final long joinedAt;
        long windowStartMs = Instant.now().toEpochMilli();
        int windowCount = 0;

        PeerEntry(String peerId, String role, Map<String, Object> meta, WebSocketSession session, Sinks.Many<String> outbound) {
            this.peerId = peerId;
            this.role = role;
            this.meta = meta;
            this.session = session;
            this.outbound = outbound;
            this.joinedAt = Instant.now().toEpochMilli();
        }

        synchronized boolean emit(String json) {
            if (json == null) return true;
            EmitResult result = outbound.tryEmitNext(json);
            if (result == EmitResult.FAIL_OVERFLOW || result == EmitResult.FAIL_ZERO_SUBSCRIBER) {
                // Slow consumer: terminate this peer instead of growing unbounded memory.
                outbound.tryEmitComplete();
                session.close(CloseStatus.POLICY_VIOLATION).subscribe();
                return false;
            }
            return result.isSuccess();
        }

        synchronized void complete() {
            outbound.tryEmitComplete();
        }

        synchronized boolean allowMessage(long nowMs) {
            if (nowMs - windowStartMs >= RATE_WINDOW_MS) {
                windowStartMs = nowMs;
                windowCount = 1;
                return true;
            }
            return ++windowCount <= MAX_MESSAGES_PER_WINDOW;
        }
    }

    private static final class RoomState {
        final String roomHash;
        final Map<String, PeerEntry> peers = new ConcurrentHashMap<>();
        final long createdAt = Instant.now().toEpochMilli();
        volatile long lastActivityAt = createdAt;

        RoomState(String roomHash) {
            this.roomHash = roomHash;
        }
    }

    @Bean
    public HandlerMapping webSocketHandlerMapping() {
        Map<String, WebSocketHandler> map = new HashMap<>();
        map.put("/ws/signal", this);
        SimpleUrlHandlerMapping handlerMapping = new SimpleUrlHandlerMapping();
        handlerMapping.setOrder(1);
        handlerMapping.setUrlMap(map);
        return handlerMapping;
    }

    @Bean
    public WebSocketHandlerAdapter handlerAdapter() {
        RequestUpgradeStrategy upgradeStrategy = new ReactorNettyRequestUpgradeStrategy(
                () -> WebsocketServerSpec.builder().maxFramePayloadLength(128 * 1024));
        return new WebSocketHandlerAdapter(new HandshakeWebSocketService(upgradeStrategy));
    }

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        final String peerId = generatePeerId();
        final Sinks.Many<String> outbound = Sinks.many().unicast()
                .onBackpressureBuffer(new java.util.concurrent.ArrayBlockingQueue<>(MAX_OUTBOUND_BUFFER));
        final String[] joinedRoomHash = {null};

        Mono<Void> sender = session.send(outbound.asFlux().map(session::textMessage))
                .doFinally(ignored -> cleanupPeer(joinedRoomHash[0], peerId));

        Mono<Void> receiver = session.receive()
                .flatMap(message -> handleMessage(session, peerId, outbound, joinedRoomHash, message))
                .then()
                .doFinally(ignored -> {
                    cleanupPeer(joinedRoomHash[0], peerId);
                    outbound.tryEmitComplete();
                });

        return Mono.when(sender, receiver);
    }

    private Mono<Void> handleMessage(
            WebSocketSession session,
            String peerId,
            Sinks.Many<String> outbound,
            String[] joinedRoomHash,
            WebSocketMessage message) {
        if (message.getType() != WebSocketMessage.Type.TEXT) {
            sendError(outbound, "unsupported-frame", "Only JSON text signaling frames are allowed.");
            return Mono.empty();
        }

        String text = message.getPayloadAsText(StandardCharsets.UTF_8);
        if (text.getBytes(StandardCharsets.UTF_8).length > MAX_PAYLOAD_BYTES) {
            sendError(outbound, "payload-too-large", "Signaling message exceeds 64 KiB limit.");
            outbound.tryEmitComplete();
            return Mono.delay(Duration.ofMillis(50)).then(session.close(CloseStatus.POLICY_VIOLATION));
        }

        Map<String, Object> payload;
        try {
            payload = mapper.readValue(text, new TypeReference<Map<String, Object>>() {});
        } catch (Exception e) {
            sendError(outbound, "invalid-json", "Invalid JSON payload.");
            return Mono.empty();
        }

        Object typeObj = payload.get("type");
        if (!(typeObj instanceof String type) || type.isBlank()) {
            sendError(outbound, "missing-type", "Message type is required.");
            return Mono.empty();
        }

        if ("join-room".equals(type)) {
            return handleJoinRoom(session, peerId, outbound, joinedRoomHash, payload);
        }

        if (RELAY_TYPES.contains(type)) {
            return handleRelayMessage(peerId, outbound, joinedRoomHash[0], type, payload);
        }

        sendError(outbound, "unknown-type", "Unknown signaling message type: " + type);
        return Mono.empty();
    }

    private Mono<Void> handleJoinRoom(
            WebSocketSession session,
            String peerId,
            Sinks.Many<String> outbound,
            String[] joinedRoomHash,
            Map<String, Object> payload) {
        Object roomHashObj = payload.get("roomHash");
        if (!(roomHashObj instanceof String roomHash) || !ROOM_HASH_PATTERN.matcher(roomHash).matches()) {
            sendError(outbound, "invalid-room", "roomHash must be a 64-character lowercase hex SHA-256 string.");
            outbound.tryEmitComplete();
            return Mono.delay(Duration.ofMillis(50)).then(session.close(CloseStatus.POLICY_VIOLATION));
        }

        if (joinedRoomHash[0] != null) {
            sendError(outbound, "already-joined", "This connection has already joined a room.");
            return Mono.empty();
        }

        if (rooms.size() >= MAX_ACTIVE_ROOMS && !rooms.containsKey(roomHash)) {
            sendError(outbound, "server-capacity", "Signaling server is at room capacity. Try again later.");
            outbound.tryEmitComplete();
            return Mono.delay(Duration.ofMillis(50)).then(session.close(new CloseStatus(4002, "Server capacity")));
        }

        String role = "receiver";
        Object roleObj = payload.get("role");
        if (roleObj instanceof String r && ("sender".equals(r) || "receiver".equals(r))) {
            role = r;
        }

        Map<String, Object> meta = sanitizeMeta(payload);
        final String resolvedRole = role;
        final boolean[] admitted = {false};
        final List<Map<String, Object>> existingPeers = new ArrayList<>();
        final List<PeerEntry> notifyPeers = new ArrayList<>();
        final PeerEntry[] selfHolder = {null};

        rooms.compute(roomHash, (hash, existing) -> {
            RoomState room = existing != null ? existing : new RoomState(hash);
            if (room.peers.size() >= maxSeats) {
                return room;
            }
            for (PeerEntry other : room.peers.values()) {
                Map<String, Object> info = new LinkedHashMap<>();
                info.put("peerId", other.peerId);
                info.put("role", other.role);
                if (other.meta != null && !other.meta.isEmpty()) {
                    info.put("meta", other.meta);
                }
                existingPeers.add(info);
                notifyPeers.add(other);
            }
            PeerEntry entry = new PeerEntry(peerId, resolvedRole, meta, session, outbound);
            selfHolder[0] = entry;
            room.peers.put(peerId, entry);
            room.lastActivityAt = Instant.now().toEpochMilli();
            admitted[0] = true;
            return room;
        });

        if (!admitted[0]) {
            sendError(outbound, "room-full", "Room is full.");
            outbound.tryEmitComplete();
            return Mono.delay(Duration.ofMillis(50)).then(session.close(new CloseStatus(4001, "Room full")));
        }

        joinedRoomHash[0] = roomHash;
        logger.debug("Peer {} ({}) joined room {}", peerId, resolvedRole, roomHash.substring(0, 8));

        Map<String, Object> welcome = new LinkedHashMap<>();
        welcome.put("type", "welcome");
        welcome.put("peerId", peerId);
        welcome.put("role", resolvedRole);
        welcome.put("peers", existingPeers);
        selfHolder[0].emit(toJson(welcome));

        Map<String, Object> joined = new LinkedHashMap<>();
        joined.put("type", "peer-joined");
        joined.put("peerId", peerId);
        joined.put("role", resolvedRole);
        if (!meta.isEmpty()) {
            joined.put("meta", meta);
        }
        String joinedJson = toJson(joined);
        if (joinedJson != null) {
            for (PeerEntry other : notifyPeers) {
                other.emit(joinedJson);
            }
        }
        return Mono.empty();
    }

    private Mono<Void> handleRelayMessage(
            String fromPeerId,
            Sinks.Many<String> senderOutbound,
            String roomHash,
            String type,
            Map<String, Object> payload) {
        if (roomHash == null) {
            sendError(senderOutbound, "not-in-room", "Join a room before sending signaling messages.");
            return Mono.empty();
        }

        RoomState room = rooms.get(roomHash);
        if (room == null) {
            sendError(senderOutbound, "room-closed", "Room is no longer active.");
            return Mono.empty();
        }

        PeerEntry sender = room.peers.get(fromPeerId);
        if (sender == null) {
            sendError(senderOutbound, "not-in-room", "Join a room before sending signaling messages.");
            return Mono.empty();
        }
        if (!sender.allowMessage(Instant.now().toEpochMilli())) {
            sender.emit(toJson(Map.of("type", "error", "code", "rate-limited", "message", "Too many signaling messages.")));
            return Mono.empty();
        }

        Object toPeerObj = payload.get("toPeerId");
        if (!(toPeerObj instanceof String toPeerId) || toPeerId.isBlank()) {
            sendError(senderOutbound, "missing-target", "toPeerId is required for targeted relay.");
            return Mono.empty();
        }

        PeerEntry target = room.peers.get(toPeerId);
        if (target == null) {
            sendError(senderOutbound, "peer-not-found", "Target peer is not in this room.");
            return Mono.empty();
        }

        room.lastActivityAt = Instant.now().toEpochMilli();

        Map<String, Object> forwarded = new LinkedHashMap<>(payload);
        forwarded.put("type", type);
        forwarded.put("fromPeerId", fromPeerId);
        forwarded.put("toPeerId", toPeerId);
        if (sender != null) {
            forwarded.put("role", sender.role);
        }
        // Strip roomHash/peerId spoofing fields if sent
        forwarded.remove("peerId");
        forwarded.remove("roomHash");

        target.emit(toJson(forwarded));
        return Mono.empty();
    }

    private void cleanupPeer(String roomHash, String peerId) {
        if (roomHash == null) return;
        final List<PeerEntry> remaining = new ArrayList<>();
        final boolean[] removed = {false};

        rooms.computeIfPresent(roomHash, (hash, room) -> {
            PeerEntry removedPeer = room.peers.remove(peerId);
            if (removedPeer != null) {
                removed[0] = true;
                room.lastActivityAt = Instant.now().toEpochMilli();
                remaining.addAll(room.peers.values());
            }
            return room.peers.isEmpty() ? null : room;
        });

        if (removed[0]) {
            logger.debug("Peer {} left room {}", peerId, roomHash.substring(0, 8));
            String leftJson = toJson(Map.of("type", "peer-left", "peerId", peerId));
            if (leftJson != null) {
                for (PeerEntry other : remaining) {
                    other.emit(leftJson);
                }
            }
        }
    }

    private void evictStaleRooms() {
        long cutoff = Instant.now().toEpochMilli() - (roomTtlSeconds * 1000L);
        rooms.forEach((hash, room) -> {
            if (room.lastActivityAt < cutoff) {
                RoomState evicted = rooms.remove(hash);
                if (evicted != null) {
                    logger.info("Evicting stale signaling room {}", hash.substring(0, 8));
                    for (PeerEntry peer : evicted.peers.values()) {
                        peer.emit(toJson(Map.of("type", "error", "code", "room-expired", "message", "Signaling room expired.")));
                        peer.complete();
                        peer.session.close(CloseStatus.GOING_AWAY).subscribe();
                    }
                }
            }
        });
    }

    public int getActiveRoomCount() {
        return rooms.size();
    }

    public int getRoomPeerCount(String roomHash) {
        RoomState room = rooms.get(roomHash);
        return room == null ? 0 : room.peers.size();
    }

    @PreDestroy
    public void shutdown() {
        cleanupScheduler.shutdownNow();
        rooms.values().forEach(room -> room.peers.values().forEach(peer -> {
            peer.complete();
            peer.session.close(CloseStatus.GOING_AWAY).subscribe();
        }));
        rooms.clear();
    }

    private Map<String, Object> sanitizeMeta(Map<String, Object> payload) {
        Map<String, Object> meta = new LinkedHashMap<>();
        Object metaObj = payload.get("meta");
        if (metaObj instanceof Map<?, ?> rawMeta) {
            Object fileName = rawMeta.get("fileName");
            if (fileName instanceof String s && !s.isBlank()) {
                meta.put("fileName", s.length() > 255 ? s.substring(0, 255) : s);
            }
            Object fileSize = rawMeta.get("fileSize");
            if (fileSize instanceof Number n) {
                meta.put("fileSize", n.longValue());
            }
        }
        return meta;
    }

    private void sendError(Sinks.Many<String> outbound, String code, String message) {
        sendJson(outbound, Map.of("type", "error", "code", code, "message", message));
    }

    private void sendJson(Sinks.Many<String> outbound, Map<String, Object> payload) {
        String json = toJson(payload);
        if (json != null) {
            outbound.tryEmitNext(json);
        }
    }

    private String toJson(Map<String, Object> payload) {
        try {
            return mapper.writeValueAsString(payload);
        } catch (Exception e) {
            logger.warn("Failed to serialize signaling message: {}", e.getMessage());
            return null;
        }
    }

    private String generatePeerId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
    }
}
