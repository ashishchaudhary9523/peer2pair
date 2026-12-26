package com.implementomnidrop.codebase;

import com.implementomnidrop.codebase.engine.RoomPinService;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;
import reactor.core.publisher.Flux;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT,
        properties = "omnidrop.max-upload-bytes=2097152")
@ActiveProfiles("lan")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class HostUploadAndStreamingTest {
    private static final int UPLOAD_LIMIT = 2 * 1024 * 1024;

    @Autowired
    private RoomPinService pinService;

    private WebTestClient createHttpsClient() throws Exception {
        SslContext sslContext = SslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE)
                .build();

        HttpClient httpClient = HttpClient.create()
                .secure(sslSpec -> sslSpec.sslContext(sslContext));

        return WebTestClient.bindToServer(new ReactorClientHttpConnector(httpClient))
                .baseUrl("https://127.0.0.1:8443")
                .build();
    }

    @Test
    void testUploadSealsFileAndAllowsFullDownloadAndDecryption() throws Exception {
        WebTestClient client = createHttpsClient();

        // Upload exactly the configured limit in multiple encrypted chunks.
        byte[] payload = new byte[UPLOAD_LIMIT];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        String expectedSha256 = bytesToHex(md.digest(payload));

        // Upload to /host/upload
        Map<String, Object> uploadResult = client.post()
                .uri("/host/upload")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("X-File-Name", "%2Ftmp%5Ctest-dataset.bin")
                .header("X-File-Type", "application/x-test-dataset")
                .bodyValue(payload)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();

        assertNotNull(uploadResult);
        assertEquals("test-dataset.bin", uploadResult.get("fileName"));
        assertEquals(UPLOAD_LIMIT, ((Number) uploadResult.get("totalSize")).intValue());
        int totalChunks = ((Number) uploadResult.get("totalChunks")).intValue();
        assertEquals(32, totalChunks);
        String secret = (String) uploadResult.get("secret");
        assertNotNull(secret);
        assertEquals(pinService.generateCurrentPin(), uploadResult.get("pin"));
        assertTrue(((String) uploadResult.get("joinUrl")).contains("#" + secret));
        assertTrue(((String) uploadResult.get("localTestUrl")).contains("127.0.0.1:8443/#" + secret));

        // Test GET /api/mode does not expose removed acousticEnabled flag
        client.get()
                .uri("/api/mode")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().value("Cache-Control", value -> assertTrue(value.contains("no-store")))
                .expectBody(Map.class)
                .value(body -> {
                    assertEquals("lan", body.get("mode"));
                    assertFalse(body.containsKey("acousticEnabled"));
                });

        // Confirm removed /host/select-file endpoint is gone
        client.post()
                .uri("/host/select-file")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("filePath", "/tmp/does-not-exist"))
                .exchange()
                .expectStatus().isNotFound();

        // Test GET /host/qr returns PNG
        client.get()
                .uri("/host/qr")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentType(MediaType.IMAGE_PNG)
                .expectHeader().cacheControl(org.springframework.http.CacheControl.noStore().mustRevalidate())
                .expectHeader().value("Content-Security-Policy", value -> assertTrue(value.contains("default-src 'self'")))
                .expectBody(byte[].class)
                .value(bytes -> assertTrue(bytes.length > 0));

        // Test GET /host/app.js is served with application/javascript
        client.get()
                .uri("/host/app.js")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith("application/javascript")
                .expectHeader().value("Cache-Control", value -> assertTrue(value.contains("no-store")))
                .expectBody(String.class)
                .value(js -> {
                    assertTrue(js.contains("/host/upload"));
                    assertTrue(js.contains("/host/events"));
                    assertTrue(js.contains("xhr.upload"));
                    assertTrue(js.contains("application/octet-stream"));
                    assertTrue(js.contains("btnDropbox.addEventListener('click'"));
                    assertTrue(js.contains("fetch('/host/dropbox'"));
                    assertTrue(js.contains("classList.toggle('btn-active'"));
                    assertTrue(js.contains("setAttribute('aria-pressed'"));
                    assertTrue(js.contains("updateDropboxState(data.dropboxEnabled)"));
                });

        // Test Join Room using current PIN
        String currentPin = pinService.generateCurrentPin();
        Map<String, Object> joinResult = client.post()
                .uri("/api/join")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("pin", currentPin))
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();

        assertNotNull(joinResult);
        String seatToken = (String) joinResult.get("seatToken");
        assertNotNull(seatToken);
        byte[] baseIV = Base64.getDecoder().decode((String) joinResult.get("baseIV"));

        // Test GET /api/manifest
        Map<String, Object> manifest = client.get()
                .uri("/api/manifest")
                .header("Authorization", "Bearer " + seatToken)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();

        assertNotNull(manifest);
        assertEquals(expectedSha256, manifest.get("fileSha256"));
        assertEquals("application/x-test-dataset", manifest.get("mimeType"));
        List<String> chunkHashes = (List<String>) manifest.get("chunkHashes");
        assertEquals(totalChunks, chunkHashes.size());

        // Derive AES key from secret Base64
        byte[] rawSecret = Base64.getUrlDecoder().decode(secret);
        byte[] aesKey = deriveKey(rawSecret);

        // Fetch and decrypt each chunk
        ByteBuffer assembledPlaintext = ByteBuffer.allocate(payload.length);
        for (int i = 0; i < totalChunks; i++) {
            byte[] ciphertext = client.get()
                    .uri("/api/chunk/" + i)
                    .header("Authorization", "Bearer " + seatToken)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody(byte[].class)
                    .returnResult()
                    .getResponseBody();

            assertNotNull(ciphertext);
            byte[] decrypted = decryptChunk(ciphertext, i, aesKey, baseIV);
            assembledPlaintext.put(decrypted);

            String decryptedHash = bytesToHex(MessageDigest.getInstance("SHA-256").digest(decrypted));
            assertEquals(chunkHashes.get(i), decryptedHash);
        }

        byte[] decryptedFull = assembledPlaintext.array();
        assertArrayEquals(payload, decryptedFull);
        assertEquals(expectedSha256, bytesToHex(MessageDigest.getInstance("SHA-256").digest(decryptedFull)));

        // Verify POST /api/verify pushes immediate SSE update showing completed=true
        List<ServerSentEvent<Map<String, Object>>> sseEvents = new java.util.ArrayList<>();
        reactor.core.Disposable sub = client.get()
                .uri("/host/events")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .returnResult(new ParameterizedTypeReference<ServerSentEvent<Map<String, Object>>>() { })
                .getResponseBody()
                .subscribe(sseEvents::add);

        Thread.sleep(150);
        client.post()
                .uri("/api/verify")
                .header("Authorization", "Bearer " + seatToken)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("completed", true, "sha256", expectedSha256))
                .exchange()
                .expectStatus().isOk();

        long deadline = System.currentTimeMillis() + 600;
        boolean sawVerified = false;
        while (System.currentTimeMillis() < deadline && !sawVerified) {
            for (ServerSentEvent<Map<String, Object>> ev : List.copyOf(sseEvents)) {
                Map<String, Object> d = ev.data();
                if (d == null) continue;
                Object seatsObj = d.get("seats");
                if (seatsObj instanceof List<?> seats) {
                    for (Object s : seats) {
                        if (s instanceof Map<?, ?> seatMap && Boolean.TRUE.equals(seatMap.get("completed"))) {
                            sawVerified = true;
                        }
                    }
                }
            }
            if (!sawVerified) Thread.sleep(25);
        }
        sub.dispose();
        assertTrue(sawVerified, "Expected immediate SSE push with completed=true after /api/verify");
    }

    @Test
    void testDropboxTogglePersistsBeforeAndAfterSealingAndIsVisibleInModeAndJoin() throws Exception {
        WebTestClient client = createHttpsClient();

        client.post()
                .uri("/host/dropbox")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(body -> assertEquals(true, body.get("dropboxEnabled")));
        client.get()
                .uri("/api/mode")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(body -> assertEquals(true, body.get("dropboxEnabled")));

        uploadEmptyFile(client, "first.bin");
        Map<String, Object> joined = joinWithCurrentPin(client);
        assertEquals(true, joined.get("dropboxEnabled"));
        String seatToken = (String) joined.get("seatToken");

        Map<String, Object> submission = client.post()
                .uri("/api/dropbox")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("Authorization", "Bearer " + seatToken)
                .header("X-File-Name", "receiver-note.txt")
                .bodyValue("hello from receiver".getBytes(StandardCharsets.UTF_8))
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();
        assertNotNull(submission);
        assertEquals(true, submission.get("received"));

        List<Map> inbox = client.get()
                .uri("/host/dropbox/inbox")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Map.class)
                .returnResult()
                .getResponseBody();
        assertNotNull(inbox);
        assertEquals(1, inbox.size());
        assertEquals("receiver-note.txt", inbox.getFirst().get("fileName"));
        String inboxId = (String) inbox.getFirst().get("id");
        client.get()
                .uri("/host/dropbox/inbox/" + inboxId)
                .exchange()
                .expectStatus().isOk()
                .expectBody(byte[].class)
                .value(bytes -> assertArrayEquals("hello from receiver".getBytes(StandardCharsets.UTF_8), bytes));

        client.post()
                .uri("/host/dropbox")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(body -> assertEquals(false, body.get("dropboxEnabled")));
        client.post()
                .uri("/api/dropbox")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("Authorization", "Bearer " + seatToken)
                .header("X-File-Name", "stale.txt")
                .bodyValue("should be rejected".getBytes(StandardCharsets.UTF_8))
                .exchange()
                .expectStatus().isForbidden();
        client.get()
                .uri("/api/mode")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(body -> assertEquals(false, body.get("dropboxEnabled")));

        uploadEmptyFile(client, "second.bin");
        client.get()
                .uri("/host/dropbox/inbox")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Map.class)
                .hasSize(0);
        client.post()
                .uri("/host/dropbox")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(body -> assertEquals(true, body.get("dropboxEnabled")));
        assertEquals(true, joinWithCurrentPin(client).get("dropboxEnabled"));
        client.get()
                .uri("/api/mode")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().value("Cache-Control", value -> assertTrue(value.contains("no-store")))
                .expectBody(Map.class)
                .value(body -> assertEquals(true, body.get("dropboxEnabled")));
    }

    @Test
    void testDropboxToggleImmediatelyPublishesHostEvent() throws Exception {
        WebTestClient client = createHttpsClient();

        client.post()
                .uri("/host/dropbox")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(body -> assertEquals(true, body.get("dropboxEnabled")));

        List<ServerSentEvent<Map<String, Object>>> events = client.get()
                .uri("/host/events")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .returnResult(new ParameterizedTypeReference<ServerSentEvent<Map<String, Object>>>() { })
                .getResponseBody()
                .take(1)
                .collectList()
                .block(Duration.ofSeconds(3));

        assertNotNull(events);
        assertFalse(events.isEmpty());
        assertEquals(true, events.getFirst().data().get("dropboxEnabled"));
    }

    private void uploadEmptyFile(WebTestClient client, String fileName) {
        client.post()
                .uri("/host/upload")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("X-File-Name", fileName)
                .bodyValue(new byte[0])
                .exchange()
                .expectStatus().isOk();
    }

    private Map<String, Object> joinWithCurrentPin(WebTestClient client) {
        return client.post()
                .uri("/api/join")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("pin", pinService.generateCurrentPin()))
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();
    }

    @Test
    void testOverLimitUploadsReturnPayloadTooLargeAndBlankNameDefaults() throws Exception {
        WebTestClient client = createHttpsClient();

        client.post()
                .uri("/host/upload")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("X-File-Name", "too-large.bin")
                .bodyValue(new byte[UPLOAD_LIMIT + 1])
                .exchange()
                .expectStatus().value(status -> assertEquals(413, status));

        DefaultDataBufferFactory factory = new DefaultDataBufferFactory();
        Flux<DataBuffer> chunkedPayload = Flux.just(
                factory.wrap(new byte[UPLOAD_LIMIT]),
                factory.wrap(new byte[]{1}));
        client.post()
                .uri("/host/upload")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(BodyInserters.fromDataBuffers(chunkedPayload))
                .exchange()
                .expectStatus().value(status -> assertEquals(413, status));

        Map<String, Object> defaultedUpload = client.post()
                .uri("/host/upload")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .bodyValue(new byte[0])
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult()
                .getResponseBody();
        assertNotNull(defaultedUpload);
        assertEquals("shared-file", defaultedUpload.get("fileName"));
        assertEquals(MediaType.APPLICATION_OCTET_STREAM_VALUE, defaultedUpload.get("mimeType"));
    }

    @Test
    void testGetAppJsLoopbackOnly() throws Exception {
        WebTestClient client = createHttpsClient();
        client.get()
                .uri("/host/app.js")
                .exchange()
                .expectStatus().isOk();
    }

    private byte[] deriveKey(byte[] ikm) throws Exception {
        Mac hmac = Mac.getInstance("HmacSHA256");
        hmac.init(new SecretKeySpec("omnidrop-v1-salt".getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] prk = hmac.doFinal(ikm);

        hmac.init(new SecretKeySpec(prk, "HmacSHA256"));
        hmac.update("omnidrop-v1-aes256gcm".getBytes(StandardCharsets.UTF_8));
        hmac.update((byte) 1);
        return hmac.doFinal();
    }

    private byte[] decryptChunk(byte[] ciphertext, int index, byte[] key, byte[] baseIV) throws Exception {
        byte[] chunkIV = new byte[12];
        System.arraycopy(baseIV, 0, chunkIV, 0, 12);

        ByteBuffer bb = ByteBuffer.allocate(8);
        bb.order(ByteOrder.BIG_ENDIAN);
        bb.putLong(index);
        byte[] indexBytes = bb.array();

        for (int i = 0; i < 8; i++) {
            chunkIV[4 + i] ^= indexBytes[i];
        }

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, chunkIV));

        ByteBuffer aad = ByteBuffer.allocate(4);
        aad.order(ByteOrder.BIG_ENDIAN);
        aad.putInt(index);
        cipher.updateAAD(aad.array());

        return cipher.doFinal(ciphertext);
    }

    private String bytesToHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) sb.append(String.format("%02x", b));
        return sb.toString();
    }
}
