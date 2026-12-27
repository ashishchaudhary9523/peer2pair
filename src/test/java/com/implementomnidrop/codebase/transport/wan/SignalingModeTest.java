package com.implementomnidrop.codebase.transport.wan;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.client.ReactorNettyWebSocketClient;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.client.WebsocketClientSpec;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "omnidrop.max-seats=3",
                "omnidrop.ice-servers.stun-urls=stun:stun1.example:3478, , stun:stun2.example:3478",
                "omnidrop.ice-servers.turn-url=turn:turn.example:3478",
                "omnidrop.ice-servers.turn-user=omni",
                "omnidrop.ice-servers.turn-credential=secret",
                "omnidrop.signaling.allow-static-turn-credentials=true"
        }
)
@ActiveProfiles("signaling")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class SignalingModeTest {

    private static final String ROOM_A = "a".repeat(64);
    private final ObjectMapper mapper = new ObjectMapper();

    @LocalServerPort
    private int port;

    @Autowired
    private SignalingWebSocketHandler wsHandler;

    @Test
    void testModeAndIceConfigParsing() {
        WebTestClient client = WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + port)
                .build();

        client.get().uri("/api/mode")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().value("Cache-Control", v -> assertTrue(v.contains("no-store")))
                .expectBody(Map.class)
                .value(body -> assertEquals("signaling", body.get("mode")));

        client.get().uri("/api/ice-config")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().value("Cache-Control", v -> assertTrue(v.contains("no-store")))
                .expectBody(Map.class)
                .value(body -> {
                    List<Map<String, Object>> servers = (List<Map<String, Object>>) body.get("iceServers");
                    assertEquals(2, servers.size());
                    assertEquals(List.of("stun:stun1.example:3478", "stun:stun2.example:3478"), servers.get(0).get("urls"));
                    assertEquals("turn:turn.example:3478", servers.get(1).get("urls"));
                    assertEquals("omni", servers.get(1).get("username"));
                    assertEquals("secret", servers.get(1).get("credential"));
                });

        // Blank STUN/TURN check on controller instance directly
        SignalingController blankCtrl = new SignalingController();
        ReflectionTestUtils.setField(blankCtrl, "stunUrls", " , ");
        ReflectionTestUtils.setField(blankCtrl, "turnUrl", "");
        ReflectionTestUtils.setField(blankCtrl, "turnUser", "");
        ReflectionTestUtils.setField(blankCtrl, "turnCredential", "");
        Map<String, Object> blankBody = blankCtrl.getIceConfig().block().getBody();
        assertNotNull(blankBody);
        assertTrue(((List<?>) blankBody.get("iceServers")).isEmpty());
    }

    @Test
    void testTargetedRelayRoomCapOversizeAndCleanup() throws Exception {
        WsClient p1 = connectWs();
        WsClient p2 = connectWs();
        WsClient p3 = connectWs();

        p1.send(Map.of("type", "join-room", "roomHash", ROOM_A, "role", "sender"));
        Map<String, Object> w1 = p1.awaitType("welcome");
        String id1 = (String) w1.get("peerId");

        p2.send(Map.of("type", "join-room", "roomHash", ROOM_A, "role", "receiver"));
        Map<String, Object> w2 = p2.awaitType("welcome");
        String id2 = (String) w2.get("peerId");

        p3.send(Map.of("type", "join-room", "roomHash", ROOM_A, "role", "receiver"));
        Map<String, Object> w3 = p3.awaitType("welcome");
        String id3 = (String) w3.get("peerId");

        assertNotEquals(id1, id2);
        assertNotEquals(id2, id3);
        assertEquals(3, wsHandler.getRoomPeerCount(ROOM_A));

        // 4th peer rejected by max-seats=3
        WsClient p4 = connectWs();
        p4.send(Map.of("type", "join-room", "roomHash", ROOM_A, "role", "receiver"));
        Map<String, Object> fullErr = p4.awaitType("error");
        assertEquals("room-full", fullErr.get("code"));

        // Targeted sdp-offer from p1 -> p2 must NOT reach p3, and fromPeerId/role must be stamped server-side
        p1.send(Map.of(
                "type", "sdp-offer",
                "toPeerId", id2,
                "fromPeerId", "spoofed-id",
                "role", "receiver",
                "sdp", Map.of("type", "offer", "sdp", "v=0")
        ));
        Map<String, Object> relayed = p2.awaitType("sdp-offer");
        assertEquals(id1, relayed.get("fromPeerId"));
        assertEquals(id2, relayed.get("toPeerId"));
        assertEquals("sender", relayed.get("role"));

        // Brief wait to ensure p3 did NOT receive p1->p2's offer
        Thread.sleep(150);
        assertFalse(p3.hasType("sdp-offer"), "Targeted sdp-offer must not leak to unrelated peer p3");

        // Receiver-to-receiver relay must also succeed (mesh discovery & negotiation) and not leak to p1
        p2.send(Map.of(
                "type", "sdp-offer",
                "toPeerId", id3,
                "sdp", Map.of("type", "offer", "sdp", "v=0")
        ));
        Map<String, Object> r2rOffer = p3.awaitType("sdp-offer");
        assertEquals(id2, r2rOffer.get("fromPeerId"));
        assertEquals(id3, r2rOffer.get("toPeerId"));
        assertEquals("receiver", r2rOffer.get("role"));
        Thread.sleep(100);
        assertFalse(p1.hasType("sdp-offer"), "Receiver-to-receiver sdp-offer must not leak to sender p1");

        // Unknown message type rejected
        p1.send(Map.of("type", "not-a-real-type"));
        Map<String, Object> unknownErr = p1.awaitType("error");
        assertEquals("unknown-type", unknownErr.get("code"));

        // Invalid roomHash rejected
        WsClient badRoom = connectWs();
        badRoom.send(Map.of("type", "join-room", "roomHash", "too-short"));
        Map<String, Object> badRoomErr = badRoom.awaitType("error");
        assertEquals("invalid-room", badRoomErr.get("code"));

        // Oversized payload (> 64 KiB) rejected
        WsClient bigClient = connectWs();
        String huge = "x".repeat(70 * 1024);
        bigClient.sendRaw("{\"type\":\"join-room\",\"roomHash\":\"" + ROOM_A + "\",\"pad\":\"" + huge + "\"}");
        Map<String, Object> bigErr = bigClient.awaitType("error");
        assertEquals("payload-too-large", bigErr.get("code"));

        // Close all peers -> room cleaned up
        p1.close();
        p2.close();
        p3.close();
        p4.close();
        badRoom.close();
        bigClient.close();

        long deadline = System.currentTimeMillis() + 2000;
        while (wsHandler.getActiveRoomCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(25);
        }
        assertEquals(0, wsHandler.getActiveRoomCount());
    }

    private WsClient connectWs() throws Exception {
        ReactorNettyWebSocketClient client = new ReactorNettyWebSocketClient(
                HttpClient.create(),
                () -> WebsocketClientSpec.builder().maxFramePayloadLength(128 * 1024));
        Sinks.Many<String> outbound = Sinks.many().unicast().onBackpressureBuffer();
        List<Map<String, Object>> inbox = new CopyOnWriteArrayList<>();
        CountDownLatch connected = new CountDownLatch(1);
        Sinks.One<Void> done = Sinks.one();

        client.execute(URI.create("ws://127.0.0.1:" + port + "/ws/signal"), session -> {
            connected.countDown();
            Mono<Void> send = session.send(outbound.asFlux().map(session::textMessage));
            Mono<Void> recv = session.receive()
                    .map(WebSocketMessage::getPayloadAsText)
                    .doOnNext(text -> {
                        try {
                            inbox.add(mapper.readValue(text, new TypeReference<Map<String, Object>>() {}));
                        } catch (Exception ignored) {}
                    })
                    .then();
            return Mono.when(send, recv).takeUntilOther(done.asMono());
        }).subscribe();

        assertTrue(connected.await(3, TimeUnit.SECONDS), "WebSocket did not connect in time");
        return new WsClient(mapper, outbound, inbox, done);
    }

    private static final class WsClient {
        private final ObjectMapper mapper;
        private final Sinks.Many<String> outbound;
        private final List<Map<String, Object>> inbox;
        private final Sinks.One<Void> done;

        WsClient(ObjectMapper mapper, Sinks.Many<String> outbound, List<Map<String, Object>> inbox, Sinks.One<Void> done) {
            this.mapper = mapper;
            this.outbound = outbound;
            this.inbox = inbox;
            this.done = done;
        }

        void send(Map<String, Object> msg) throws Exception {
            outbound.tryEmitNext(mapper.writeValueAsString(msg));
        }

        void sendRaw(String raw) {
            outbound.tryEmitNext(raw);
        }

        boolean hasType(String type) {
            return inbox.stream().anyMatch(m -> type.equals(m.get("type")));
        }

        Map<String, Object> awaitType(String type) throws InterruptedException {
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(3).toMillis();
            while (System.currentTimeMillis() < deadline) {
                for (Map<String, Object> m : inbox) {
                    if (type.equals(m.get("type"))) {
                        return m;
                    }
                }
                Thread.sleep(15);
            }
            fail("Timed out waiting for signaling message type '" + type + "'. Received: " + inbox);
            return Map.of();
        }

        void close() {
            outbound.tryEmitComplete();
            done.tryEmitEmpty();
        }
    }
}
