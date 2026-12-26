package com.implementomnidrop.codebase.transport.wan;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
@Profile("signaling")
public class SignalingController {

    @Value("${omnidrop.ice-servers.stun-urls:}")
    private String stunUrls;

    @Value("${omnidrop.ice-servers.turn-url:}")
    private String turnUrl;

    @Value("${omnidrop.ice-servers.turn-user:}")
    private String turnUser;

    @Value("${omnidrop.ice-servers.turn-credential:}")
    private String turnCredential;

    @GetMapping("/mode")
    public Mono<ResponseEntity<Map<String, Object>>> getMode() {
        Map<String, Object> body = Map.of("mode", "signaling");
        return Mono.just(ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(body));
    }

    @GetMapping("/ice-config")
    public Mono<ResponseEntity<Map<String, Object>>> getIceConfig() {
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

        if (turnUrl != null && !turnUrl.isBlank()) {
            Map<String, Object> turnEntry = new LinkedHashMap<>();
            turnEntry.put("urls", turnUrl.trim());
            if (turnUser != null && !turnUser.isBlank()) {
                turnEntry.put("username", turnUser.trim());
            }
            if (turnCredential != null && !turnCredential.isBlank()) {
                turnEntry.put("credential", turnCredential.trim());
            }
            iceServers.add(turnEntry);
        }

        Map<String, Object> body = Map.of("iceServers", iceServers);
        return Mono.just(ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header("Pragma", "no-cache")
                .body(body));
    }
}
