package com.implementomnidrop.codebase.config;

import com.implementomnidrop.codebase.engine.NetworkInterfaceProbe;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SecurityWebFilter implements WebFilter {

    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();
    private final Map<String, Bucket> wsBuckets = new ConcurrentHashMap<>();
    
    @Autowired(required = false)
    private NetworkInterfaceProbe probe;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String path = request.getURI().getPath();
        String clientIp = request.getRemoteAddress() != null ? request.getRemoteAddress().getAddress().getHostAddress() : "unknown";

        // 1. DNS Rebinding Protection
        if (probe != null) {
            String host = request.getHeaders().getFirst("Host");
            if (!isValidHost(host)) {
                exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
                return exchange.getResponse().setComplete();
            }
        }

        // 2. Loopback Lock on /host/**
        if (path.startsWith("/host")) {
            InetSocketAddress remote = request.getRemoteAddress();
            if (remote == null || !remote.getAddress().isLoopbackAddress()) {
                exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
                return exchange.getResponse().setComplete();
            }
        }

        // 3. Bucket4j Rate Limiting
        if (path.equals("/api/join") || path.equals("/api/dropbox")) {
            Bucket bucket = buckets.computeIfAbsent(clientIp, k -> createNewBucket());
            if (!bucket.tryConsume(1)) {
                exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                return exchange.getResponse().setComplete();
            }
        } else if (path.equals("/ws/signal")) {
            Bucket bucket = wsBuckets.computeIfAbsent(clientIp, k -> createWsBucket());
            if (!bucket.tryConsume(1)) {
                exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                return exchange.getResponse().setComplete();
            }
        }

        // 4. Path Traversal Immunity
        if (path.contains("..")) {
            exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
            return exchange.getResponse().setComplete();
        }

        // 5. Hardened Response Headers
        exchange.getResponse().getHeaders().add("X-Content-Type-Options", "nosniff");
        exchange.getResponse().getHeaders().add("Referrer-Policy", "no-referrer");
        exchange.getResponse().getHeaders().add("X-Frame-Options", "DENY");
        exchange.getResponse().getHeaders().add("Content-Security-Policy", 
                "default-src 'self'; script-src 'self'; worker-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'");

        return chain.filter(exchange);
    }

    private boolean isValidHost(String host) {
        if (host == null) return false;
        host = host.split(":")[0].toLowerCase();
        String lanIp = probe.getActiveIp();
        return host.equals(lanIp) || host.equals("127.0.0.1") || host.equals("localhost") || 
               host.equals("[::1]") || host.equals("roomdrop.local");
    }

    private Bucket createNewBucket() {
        return Bucket.builder()
                .addLimit(Bandwidth.classic(10, Refill.greedy(10, Duration.ofMinutes(1))))
                .build();
    }

    private Bucket createWsBucket() {
        return Bucket.builder()
                .addLimit(Bandwidth.classic(60, Refill.greedy(60, Duration.ofMinutes(1))))
                .build();
    }
}
