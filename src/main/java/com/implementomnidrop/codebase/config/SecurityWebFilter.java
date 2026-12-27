package com.implementomnidrop.codebase.config;

import com.implementomnidrop.codebase.engine.NetworkInterfaceProbe;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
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
import java.net.URI;
import java.time.Duration;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SecurityWebFilter implements WebFilter {

    private static final int MAX_TRACKED_IPS = 2048;

    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();
    private final Map<String, Bucket> wsBuckets = new ConcurrentHashMap<>();
    private final Map<String, Bucket> iceBuckets = new ConcurrentHashMap<>();
    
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

        // 3. Bucket4j Rate Limiting + WebSocket Origin validation
        if (path.equals("/api/join") || path.equals("/api/dropbox")) {
            Bucket bucket = getOrCreateBucket(buckets, clientIp, this::createNewBucket);
            if (!bucket.tryConsume(1)) {
                exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                return exchange.getResponse().setComplete();
            }
        } else if (path.equals("/ws/signal")) {
            String origin = request.getHeaders().getFirst("Origin");
            String host = request.getHeaders().getFirst("Host");
            if (!isAllowedWsOrigin(origin, host, request.getURI().getScheme())) {
                exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
                return exchange.getResponse().setComplete();
            }
            Bucket bucket = getOrCreateBucket(wsBuckets, clientIp, this::createWsBucket);
            if (!bucket.tryConsume(1)) {
                exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                return exchange.getResponse().setComplete();
            }
        } else if (path.equals("/api/ice-config") || path.equals("/api/diagnostics")) {
            Bucket bucket = getOrCreateBucket(iceBuckets, clientIp, this::createIceBucket);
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
        String authority = hostAuthority(request);
        String wsConnect = authority == null
                ? "ws: wss:"
                : "'self' ws://" + authority + " wss://" + authority;
        exchange.getResponse().getHeaders().add("X-Content-Type-Options", "nosniff");
        exchange.getResponse().getHeaders().add("Referrer-Policy", "no-referrer");
        exchange.getResponse().getHeaders().add("X-Frame-Options", "DENY");
        exchange.getResponse().getHeaders().add("Content-Security-Policy",
                "default-src 'self'; script-src 'self'; worker-src 'self'; connect-src " + wsConnect
                        + "; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; "
                        + "base-uri 'none'; form-action 'self'; object-src 'none'; frame-ancestors 'none'");
        if (path.equals("/") || path.startsWith("/js/")) {
            exchange.getResponse().getHeaders().add("Cache-Control", "no-cache, must-revalidate");
        }

        return chain.filter(exchange);
    }

    private String hostAuthority(ServerHttpRequest request) {
        String host = request.getHeaders().getFirst("Host");
        if (host == null || host.isBlank() || !host.matches("^[A-Za-z0-9._\\[\\]:-]+$")) {
            return null;
        }
        return host;
    }

    private boolean isAllowedWsOrigin(String origin, String hostHeader, String requestScheme) {
        // Non-browser clients (CLI, tests) omit Origin header
        if (origin == null || origin.isBlank()) {
            return true;
        }
        try {
            URI originUri = URI.create(origin);
            String originHost = originUri.getHost();
            if (originHost == null || originHost.isBlank()) return false;
            String originScheme = originUri.getScheme();
            if (!"http".equals(originScheme) && !"https".equals(originScheme)) return false;
            boolean expectSecure = "https".equals(requestScheme) || "wss".equals(requestScheme);
            if (expectSecure != "https".equals(originScheme)) return false;
            if (hostHeader == null || hostHeader.isBlank()) return false;
            String expectedHost = hostHeader.startsWith("[")
                    ? hostHeader.substring(0, hostHeader.indexOf(']') + 1)
                    : hostHeader.split(":")[0];
            if (!originHost.equalsIgnoreCase(expectedHost)) return false;
            // If Origin specifies an explicit port, require it to match Host's port (with scheme defaults).
            int originPort = originUri.getPort();
            if (originPort != -1) {
                String hostPortPart = hostHeader.startsWith("[")
                        ? hostHeader.substring(hostHeader.indexOf(']') + 1)
                        : hostHeader.contains(":") ? hostHeader.substring(hostHeader.lastIndexOf(':')) : "";
                int expectedPort = hostPortPart.startsWith(":")
                        ? Integer.parseInt(hostPortPart.substring(1))
                        : (expectSecure ? 443 : 80);
                if (originPort != expectedPort) return false;
            }
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Bounded tracking without resetting existing clients' rate-limit buckets when full
     * (clearing the map on overflow would allow a rate-limit bypass).
     */
    private Bucket getOrCreateBucket(Map<String, Bucket> map, String key, java.util.function.Supplier<Bucket> factory) {
        Bucket existing = map.get(key);
        if (existing != null) return existing;
        if (map.size() >= MAX_TRACKED_IPS) {
            Iterator<String> it = map.keySet().iterator();
            if (it.hasNext()) {
                map.remove(it.next());
            }
        }
        return map.computeIfAbsent(key, k -> factory.get());
    }

    private boolean isValidHost(String host) {
        if (host == null) return false;
        host = (host.startsWith("[")
                ? host.substring(0, Math.min(host.length(), host.indexOf(']') + 1))
                : host.split(":")[0]).toLowerCase();
        String lanIp = probe.getActiveIp();
        return host.equals(lanIp) || host.equals("127.0.0.1") || host.equals("localhost") || 
               host.equals("[::1]") || host.equals("roomdrop.local");
    }

    private Bucket createNewBucket() {
        return Bucket.builder()
                .addLimit(Bandwidth.builder()
                        .capacity(10)
                        .refillGreedy(10, Duration.ofMinutes(1))
                        .build())
                .build();
    }

    private Bucket createWsBucket() {
        return Bucket.builder()
                .addLimit(Bandwidth.builder()
                        .capacity(60)
                        .refillGreedy(60, Duration.ofMinutes(1))
                        .build())
                .build();
    }

    private Bucket createIceBucket() {
        return Bucket.builder()
                .addLimit(Bandwidth.builder()
                        .capacity(30)
                        .refillGreedy(30, Duration.ofMinutes(1))
                        .build())
                .build();
    }
}
