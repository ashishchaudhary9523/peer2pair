package com.implementomnidrop.codebase;

import com.implementomnidrop.codebase.config.SecurityWebFilter;
import com.implementomnidrop.codebase.engine.NetworkInterfaceProbe;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@ActiveProfiles("lan")
public class SecurityWebFilterTest {

    @Autowired
    private SecurityWebFilter securityFilter;

    @Autowired
    private NetworkInterfaceProbe probe;

    @Test
    void testHostEndpointForbiddenFromNonLoopback() {
        MockServerHttpRequest request = MockServerHttpRequest.post("/host/upload")
                .header("Host", "127.0.0.1:8443")
                .header("Content-Type", "application/octet-stream")
                .header("X-File-Name", "example.bin")
                .header("X-File-Type", "application/octet-stream")
                .remoteAddress(new InetSocketAddress("192.168.1.50", 12345))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> Mono.empty();
        securityFilter.filter(exchange, chain).block();

        assertEquals(403, exchange.getResponse().getStatusCode().value());
    }

    @Test
    void testDropboxToggleForbiddenFromNonLoopback() {
        MockServerHttpRequest request = MockServerHttpRequest.post("/host/dropbox")
                .header("Host", "127.0.0.1:8443")
                .remoteAddress(new InetSocketAddress("192.168.1.50", 12345))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        securityFilter.filter(exchange, ex -> Mono.empty()).block();

        assertEquals(403, exchange.getResponse().getStatusCode().value());
    }

    @Test
    void testRawUploadHeadersReachLoopbackHandlerWithStrictCsp() {
        MockServerHttpRequest request = MockServerHttpRequest.post("/host/upload")
                .header("Host", "127.0.0.1:8443")
                .header("Content-Type", "application/octet-stream")
                .header("X-File-Name", "example%20file.bin")
                .header("X-File-Type", "application/octet-stream")
                .remoteAddress(new InetSocketAddress("127.0.0.1", 12345))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);
        AtomicBoolean handlerReached = new AtomicBoolean();

        securityFilter.filter(exchange, ex -> {
            handlerReached.set(true);
            return Mono.empty();
        }).block();

        assertTrue(handlerReached.get());
        assertTrue(exchange.getResponse().getHeaders().getFirst("Content-Security-Policy")
                .contains("default-src 'self'; script-src 'self'"));
    }

    @Test
    void testHostAppJsForbiddenFromNonLoopback() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/host/app.js")
                .header("Host", "127.0.0.1:8443")
                .remoteAddress(new InetSocketAddress("192.168.1.50", 12345))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> Mono.empty();
        securityFilter.filter(exchange, chain).block();

        assertEquals(403, exchange.getResponse().getStatusCode().value());
    }

    @Test
    void testHostEndpointAllowedFromLoopback() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/host")
                .header("Host", "127.0.0.1:8443")
                .remoteAddress(new InetSocketAddress("127.0.0.1", 12345))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> Mono.empty();
        securityFilter.filter(exchange, chain).block();

        assertEquals(null, exchange.getResponse().getStatusCode());
    }

    @Test
    void testPathTraversalForbidden() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/../etc/passwd")
                .header("Host", "127.0.0.1:8443")
                .remoteAddress(new InetSocketAddress("127.0.0.1", 12345))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> Mono.empty();
        securityFilter.filter(exchange, chain).block();

        assertEquals(403, exchange.getResponse().getStatusCode().value());
    }
}
