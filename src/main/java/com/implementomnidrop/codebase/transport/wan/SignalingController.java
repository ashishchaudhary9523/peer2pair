package com.implementomnidrop.codebase.transport.wan;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

@RestController
@RequestMapping("/api")
@Profile("signaling")
public class SignalingController {
    private static final Pattern ROOM_HASH_PATTERN = Pattern.compile("^[0-9a-f]{64}$");
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    @Value("${omnidrop.ice-servers.stun-urls:}")
    private String stunUrls;

    @Value("${omnidrop.ice-servers.turn-url:}")
    private String turnUrl;

    @Value("${omnidrop.ice-servers.turn-user:}")
    private String turnUser;

    @Value("${omnidrop.ice-servers.turn-credential:}")
    private String turnCredential;

    /**
     * Coturn REST API shared secret (`--use-auth-secret static-auth-secret=...`).
     * When configured, short-lived HMAC-SHA1 credentials replace static TURN credentials.
     */
    @Value("${omnidrop.ice-servers.turn-shared-secret:}")
    private String turnSharedSecret;

    @Value("${omnidrop.turn-credential-ttl-seconds:600}")
    private int turnCredentialTtlSeconds;

    @Value("${omnidrop.signaling.allow-static-turn-credentials:true}")
    private boolean allowStaticTurnCredentials;

    @GetMapping("/mode")
    public Mono<ResponseEntity<Map<String, Object>>> getMode() {
        boolean stunConfigured = hasStun();
        boolean turnConfigured = hasTurn();
        boolean ephemeralTurn = turnConfigured && hasTurnSharedSecret();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("mode", "signaling");
        body.put("stunConfigured", stunConfigured);
        body.put("turnConfigured", turnConfigured);
        body.put("relayAvailable", turnConfigured);
        body.put("turnEphemeral", ephemeralTurn);
        body.put("turnCredentialTtlSeconds", ephemeralTurn ? effectiveTtlSeconds() : null);
        return Mono.just(ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(body));
    }

    /**
     * Non-secret connectivity configuration for the diagnostics screen.
     * Never exposes TURN URLs, usernames, credentials, or shared secrets.
     */
    @GetMapping("/diagnostics")
    public Mono<ResponseEntity<Map<String, Object>>> getDiagnostics() {
        boolean ephemeralTurn = hasTurn() && hasTurnSharedSecret();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("mode", "signaling");
        body.put("stunConfigured", hasStun());
        body.put("turnConfigured", hasTurn());
        body.put("turnEphemeral", ephemeralTurn);
        body.put("turnCredentialTtlSeconds", ephemeralTurn ? effectiveTtlSeconds() : null);
        body.put("staticTurnCredentialsAllowed", allowStaticTurnCredentials);
        body.put("relayGuidance", !hasTurn()
                ? "No TURN relay configured: peers behind symmetric NAT or restrictive firewalls may not connect. See docs/COTURN-SETUP.md."
                : ephemeralTurn
                    ? "Short-lived HMAC TURN credentials are issued per room (see docs/COTURN-SETUP.md)."
                    : "Static TURN credentials are in use; prefer omnidrop.ice-servers.turn-shared-secret for short-lived credentials.");
        return Mono.just(ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(body));
    }

    private boolean hasStun() {
        if (stunUrls == null || stunUrls.isBlank()) return false;
        return Arrays.stream(stunUrls.split(",")).map(String::trim).anyMatch(s -> !s.isEmpty());
    }

    private boolean hasTurn() {
        return turnUrl != null && !turnUrl.isBlank();
    }

    private boolean hasTurnSharedSecret() {
        return turnSharedSecret != null && !turnSharedSecret.isBlank();
    }

    private int effectiveTtlSeconds() {
        return Math.max(60, Math.min(3600, turnCredentialTtlSeconds));
    }

    public Mono<ResponseEntity<Map<String, Object>>> getIceConfig() {
        return getIceConfig(null);
    }

    @GetMapping("/ice-config")
    public Mono<ResponseEntity<Map<String, Object>>> getIceConfig(
            @RequestParam(value = "roomHash", required = false) String roomHash) {
        if (roomHash != null && !ROOM_HASH_PATTERN.matcher(roomHash).matches()) {
            return Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid roomHash"));
        }
        List<Map<String, Object>> iceServers = new ArrayList<>();

        if (stunUrls != null && !stunUrls.isBlank()) {
            List<String> parsedStun = Arrays.stream(stunUrls.split(","))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .toList();
            if (!parsedStun.isEmpty()) {
                Map<String, Object> stunEntry = new LinkedHashMap<>();
                stunEntry.put("urls", parsedStun.size() == 1 ? parsedStun.getFirst() : parsedStun);
                iceServers.add(stunEntry);
            }
        }

        boolean ephemeral = false;
        if (hasTurn() && hasTurnSharedSecret()) {
            int ttl = effectiveTtlSeconds();
            long expiry = (System.currentTimeMillis() / 1000L) + ttl;
            String tokenSuffix = roomHash != null ? roomHash.substring(0, 12) : randomHex(8);
            String username = expiry + ":" + tokenSuffix;
            String credential = coturnHmacCredential(turnSharedSecret, username);
            Map<String, Object> turnEntry = new LinkedHashMap<>();
            turnEntry.put("urls", turnUrl.trim());
            turnEntry.put("username", username);
            turnEntry.put("credential", credential);
            iceServers.add(turnEntry);
            ephemeral = true;
        } else if (hasTurn() && allowStaticTurnCredentials
                && turnUser != null && !turnUser.isBlank()
                && turnCredential != null && !turnCredential.isBlank()) {
            Map<String, Object> turnEntry = new LinkedHashMap<>();
            turnEntry.put("urls", turnUrl.trim());
            turnEntry.put("username", turnUser.trim());
            turnEntry.put("credential", turnCredential.trim());
            iceServers.add(turnEntry);
        }

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("iceServers", iceServers);
        body.put("turnEphemeral", ephemeral);
        body.put("turnCredentialTtlSeconds", ephemeral ? effectiveTtlSeconds() : null);
        return Mono.just(ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(body));
    }

    /** Coturn REST API credential: Base64(HMAC-SHA1(static-auth-secret, username)). */
    private String coturnHmacCredential(String secret, String username) {
        try {
            Mac hmac = Mac.getInstance("HmacSHA1");
            hmac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
            return Base64.getEncoder().encodeToString(hmac.doFinal(username.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to generate ephemeral TURN credential", e);
        }
    }

    private String randomHex(int bytes) {
        byte[] b = new byte[bytes];
        SECURE_RANDOM.nextBytes(b);
        StringBuilder sb = new StringBuilder(bytes * 2);
        for (byte value : b) {
            sb.append(String.format("%02x", value));
        }
        return sb.toString();
    }
}
