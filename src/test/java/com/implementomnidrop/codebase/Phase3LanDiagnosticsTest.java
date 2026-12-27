package com.implementomnidrop.codebase;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
@ActiveProfiles("lan")
public class Phase3LanDiagnosticsTest {

    private WebTestClient client() throws Exception {
        SslContext sslContext = SslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE).build();
        return WebTestClient.bindToServer(new ReactorClientHttpConnector(
                HttpClient.create().secure(ssl -> ssl.sslContext(sslContext))))
                .baseUrl("https://127.0.0.1:8443").build();
    }

    @Test
    void diagnosticsExposesRankedInterfacesAndOfflineNotes() throws Exception {
        Map<String, Object> diag = client().get().uri("/host/diagnostics").exchange()
                .expectStatus().isOk()
                .expectHeader().cacheControl(org.springframework.http.CacheControl.noStore())
                .expectBody(Map.class).returnResult().getResponseBody();
        assertNotNull(diag);
        assertEquals("lan", diag.get("mode"));
        assertNotNull(diag.get("activeIp"));
        assertNotNull(diag.get("selectionReason"));
        assertTrue(diag.get("candidateIps") instanceof List<?>);
        assertTrue(diag.get("interfaces") instanceof List<?>);
        @SuppressWarnings("unchecked")
        List<String> notes = (List<String>) diag.get("notes");
        assertTrue(notes.stream().anyMatch(n -> n.contains("without internet")));
    }

    @Test
    void modeExposesManualIpFallbackCandidatesAndNoInternetDependencies() throws Exception {
        Map<String, Object> mode = client().get().uri("/api/mode").exchange()
                .expectStatus().isOk()
                .expectBody(Map.class).returnResult().getResponseBody();
        assertNotNull(mode);
        assertNotNull(mode.get("activeIp"));
        assertEquals(8443, ((Number) mode.get("port")).intValue());
        assertTrue(mode.get("candidateIps") instanceof List<?>);
        assertFalse(mode.containsKey("stunUrls"));
        assertFalse(mode.containsKey("turnUrl"));
    }

    @Test
    void qrRejectsUnrecognizedOverrideIpWithoutBreaking() throws Exception {
        byte[] defaultQr = client().get().uri("/host/qr").exchange()
                .expectStatus().isOk()
                .expectHeader().contentType(MediaType.IMAGE_PNG)
                .expectBody(byte[].class).returnResult().getResponseBody();
        byte[] bogusQr = client().get().uri("/host/qr?ip=203.0.113.99").exchange()
                .expectStatus().isOk()
                .expectBody(byte[].class).returnResult().getResponseBody();
        assertNotNull(defaultQr);
        assertArrayEquals(defaultQr, bogusQr, "Unknown IP must not alter QR content");
    }
}
