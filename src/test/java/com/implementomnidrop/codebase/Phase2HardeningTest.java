package com.implementomnidrop.codebase;

import com.implementomnidrop.codebase.engine.ChunkCryptoEngine;
import com.implementomnidrop.codebase.engine.RoomPinService;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT,
        properties = {"omnidrop.max-upload-bytes=2097152", "omnidrop.seat-ttl-seconds=1"})
@ActiveProfiles("lan")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class Phase2HardeningTest {

    @Autowired
    private ChunkCryptoEngine cryptoEngine;

    @Autowired
    private RoomPinService pinService;

    private WebTestClient createHttpsClient() throws Exception {
        SslContext sslContext = SslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE)
                .build();
        HttpClient httpClient = HttpClient.create().secure(ssl -> ssl.sslContext(sslContext));
        return WebTestClient.bindToServer(new ReactorClientHttpConnector(httpClient))
                .baseUrl("https://127.0.0.1:8443")
                .build();
    }

    private Map<String, Object> uploadSmallFile(WebTestClient client) throws Exception {
        byte[] payload = "phase-two-hardening-payload".repeat(8).getBytes();
        return client.post()
                .uri("/host/upload")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("X-File-Name", "phase2.bin")
                .bodyValue(payload)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();
    }

    private String join(WebTestClient client) {
        Map<String, Object> result = client.post()
                .uri("/api/join")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("pin", pinService.generateCurrentPin()))
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();
        assertNotNull(result);
        return (String) result.get("seatToken");
    }

    @Test
    void verifyRequiresRealSha256AndAllChunksBeforeCompletion() throws Exception {
        WebTestClient client = createHttpsClient();
        Map<String, Object> upload = uploadSmallFile(client);
        String token = join(client);
        String validSha = (String) client.get().uri("/api/manifest")
                .header("Authorization", "Bearer " + token)
                .exchange().expectStatus().isOk()
                .expectBody(Map.class).returnResult().getResponseBody().get("fileSha256");
        assertNotNull(validSha);

        // Missing hash must be rejected (no false "Verified" status)
        client.post().uri("/api/verify")
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("completed", true))
                .exchange().expectStatus().isBadRequest();

        // Fake hash must be rejected
        client.post().uri("/api/verify")
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("completed", true, "sha256", "0".repeat(64)))
                .exchange().expectStatus().isEqualTo(422);

        // Valid hash but zero chunks fetched must NOT mark seat complete
        client.post().uri("/api/verify")
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("completed", true, "sha256", validSha))
                .exchange().expectStatus().isEqualTo(409);

        int totalChunks = ((Number) upload.get("totalChunks")).intValue();
        for (int i = 0; i < totalChunks; i++) {
            client.get().uri("/api/chunk/" + i)
                    .header("Authorization", "Bearer " + token)
                    .exchange().expectStatus().isOk()
                    .expectBody(byte[].class).returnResult();
        }
        client.post().uri("/api/verify")
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("completed", true, "sha256", validSha))
                .exchange().expectStatus().isOk();
    }

    @Test
    void duplicateChunkRequestsDoNotInflateSeatMetrics() throws Exception {
        WebTestClient client = createHttpsClient();
        uploadSmallFile(client);
        String token = join(client);
        for (int repeat = 0; repeat < 3; repeat++) {
            client.get().uri("/api/chunk/0")
                    .header("Authorization", "Bearer " + token)
                    .exchange().expectStatus().isOk()
                    .expectBody(byte[].class).returnResult();
        }
        RoomPinService.SeatRecord seat = pinService.getSeat(token);
        assertNotNull(seat);
        assertEquals(1, seat.chunksCompleted.get());
    }

    @Test
    void seatExpiresAfterTtl() throws Exception {
        WebTestClient client = createHttpsClient();
        uploadSmallFile(client);
        String token = join(client);
        assertNotNull(pinService.getSeat(token));
        Thread.sleep(1200);
        assertNull(pinService.getSeat(token), "Expired seat token must be rejected");
    }

    @Test
    void createSessionEnforcesUploadLimitAndSanitizesFileName() throws Exception {
        byte[] small = new byte[1024];
        Path temp = Files.createTempFile("omnidrop-phase2-", ".bin");
        try {
            Files.write(temp, small);
            ChunkCryptoEngine.SessionState state = cryptoEngine.createSession(
                    temp, "application/octet-stream");
            assertNotNull(state.sessionId);
            assertEquals(temp.getFileName().toString(), state.fileName);

            Files.write(temp, new byte[3 * 1024 * 1024]);
            assertThrows(org.springframework.web.server.ResponseStatusException.class,
                    () -> cryptoEngine.createSession(temp, "application/octet-stream"));
        } finally {
            cryptoEngine.wipeNow();
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void readChunkUsesPositionalIoAndMatchesMappedBuffer() throws Exception {
        byte[] payload = new byte[150000];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) (i % 197);
        Path temp = Files.createTempFile("omnidrop-readchunk-", ".bin");
        try {
            Files.write(temp, payload);
            ChunkCryptoEngine.SessionState state = cryptoEngine.createSession(temp, "application/octet-stream");
            for (int i = 0; i < state.totalChunks; i++) {
                ByteBuffer read = cryptoEngine.readChunk(state, i);
                assertNotNull(read);
                long pos = (long) i * (state.chunkSize + 16L);
                long scratchSize = Files.size(state.scratchFile);
                int expectedLen = (int) Math.min(state.chunkSize + 16L, scratchSize - pos);
                assertEquals(expectedLen, read.remaining());
                if (state.mappedBuffer != null) {
                    ByteBuffer mapped = state.mappedBuffer.duplicate();
                    mapped.position((int) pos);
                    byte[] expected = new byte[expectedLen];
                    mapped.get(expected);
                    assertArrayEquals(expected, read.array());
                }
            }
        } finally {
            cryptoEngine.wipeNow();
            Files.deleteIfExists(temp);
        }
    }

    @Test
    void cspIncludesHardenedDirectives() throws Exception {
        WebTestClient client = createHttpsClient();
        client.get().uri("/api/mode").exchange()
                .expectStatus().isOk()
                .expectHeader().value("Content-Security-Policy", value -> {
                    assertTrue(value.contains("base-uri 'none'"));
                    assertTrue(value.contains("frame-ancestors 'none'"));
                    assertTrue(value.contains("form-action 'self'"));
                    assertFalse(value.contains("connect-src 'self' ws: wss:"));
                });
    }
}
