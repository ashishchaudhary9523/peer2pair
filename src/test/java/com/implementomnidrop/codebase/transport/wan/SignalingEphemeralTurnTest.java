package com.implementomnidrop.codebase.transport.wan;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "omnidrop.ice-servers.stun-urls=stun:stun.example.org:3478",
                "omnidrop.ice-servers.turn-url=turn:turn.example.org:3478",
                "omnidrop.ice-servers.turn-user=static-user",
                "omnidrop.ice-servers.turn-credential=static-password",
                "omnidrop.ice-servers.turn-shared-secret=test-shared-secret",
                "omnidrop.turn-credential-ttl-seconds=120",
                "omnidrop.signaling.allow-static-turn-credentials=false"
        })
@ActiveProfiles("signaling")
public class SignalingEphemeralTurnTest {

    @LocalServerPort
    private int port;

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void iceConfigReturnsOnlyEphemeralCoturnCredentials() throws Exception {
        String roomHash = "a".repeat(64);
        Map<String, Object> body = client().get().uri("/api/ice-config?roomHash=" + roomHash)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().cacheControl(org.springframework.http.CacheControl.noStore())
                .expectBody(Map.class)
                .returnResult().getResponseBody();
        assertNotNull(body);
        assertEquals(true, body.get("turnEphemeral"));
        assertEquals(120, ((Number) body.get("turnCredentialTtlSeconds")).intValue());

        List<Map<String, Object>> servers = (List<Map<String, Object>>) body.get("iceServers");
        assertEquals(2, servers.size());
        Map<String, Object> turn = servers.get(1);
        String username = (String) turn.get("username");
        String credential = (String) turn.get("credential");
        assertTrue(username.startsWith("") && username.contains(":" + roomHash.substring(0, 12)));
        long expiry = Long.parseLong(username.substring(0, username.indexOf(':')));
        assertTrue(expiry > System.currentTimeMillis() / 1000L);
        assertTrue(expiry <= System.currentTimeMillis() / 1000L + 120);

        Mac hmac = Mac.getInstance("HmacSHA1");
        hmac.init(new SecretKeySpec("test-shared-secret".getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
        assertEquals(Base64.getEncoder().encodeToString(hmac.doFinal(username.getBytes(StandardCharsets.UTF_8))),
                credential);
        assertNotEquals("static-password", credential);
    }

    @Test
    void invalidRoomHashIsRejected() {
        client().get().uri("/api/ice-config?roomHash=short").exchange().expectStatus().isBadRequest();
        client().get().uri("/api/ice-config?roomHash=" + "z".repeat(64)).exchange().expectStatus().isBadRequest();
    }

    @Test
    void diagnosticsExposeNonSecretConfigurationOnly() {
        String body = client().get().uri("/api/diagnostics")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().cacheControl(org.springframework.http.CacheControl.noStore())
                .expectBody(String.class)
                .returnResult().getResponseBody();
        assertNotNull(body);
        assertTrue(body.contains("\"turnEphemeral\":true"));
        assertTrue(body.contains("\"turnCredentialTtlSeconds\":120"));
        assertFalse(body.contains("test-shared-secret"));
        assertFalse(body.contains("static-password"));
        assertFalse(body.contains("turn.example.org"));
    }
}
