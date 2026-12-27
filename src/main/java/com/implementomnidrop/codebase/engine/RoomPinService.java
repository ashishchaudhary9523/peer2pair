package com.implementomnidrop.codebase.engine;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Service
public class RoomPinService {

    @Value("${omnidrop.max-seats:20}")
    private int maxSeats;

    @Value("${omnidrop.max-pin-failures:3}")
    private int maxPinFailures;

    @Value("${omnidrop.pin-rotation-seconds:15}")
    private int pinRotationSeconds;

    @Value("${omnidrop.pin-ban-duration-seconds:300}")
    private long pinBanDurationSeconds;

    @Value("${omnidrop.seat-ttl-seconds:300}")
    private long seatTtlSeconds;

    private final byte[] pinSecret = new byte[32];
    private final AtomicInteger activeSeats = new AtomicInteger(0);
    private final AtomicBoolean locked = new AtomicBoolean(false);
    private final Map<String, FailureState> ipFailures = new ConcurrentHashMap<>();
    private final Map<String, SeatRecord> seatTokens = new ConcurrentHashMap<>();
    private final Sinks.Many<Long> seatStateChanges = Sinks.many().multicast().directBestEffort();
    private final AtomicLong seatChangeSeq = new AtomicLong(0);
    private final SecureRandom secureRandom = new SecureRandom();

    private static final class FailureState {
        final int count;
        final long lastFailureMs;

        FailureState(int count, long lastFailureMs) {
            this.count = count;
            this.lastFailureMs = lastFailureMs;
        }
    }

    public RoomPinService() {
        secureRandom.nextBytes(pinSecret);
    }

    public static class SeatRecord {
        public String seatId;
        public String clientIp;
        public String userAgent;
        public String sessionId;
        public long joinedAt;
        public final AtomicLong bytesTransferred = new AtomicLong(0);
        public final AtomicInteger chunksCompleted = new AtomicInteger(0);
        public final java.util.Set<Integer> requestedChunks = java.util.concurrent.ConcurrentHashMap.newKeySet();
        public volatile String verifiedSha256;
        public volatile boolean completed;
    }

    public String generateCurrentPin() {
        long interval = System.currentTimeMillis() / 1000 / pinRotationSeconds;
        return calculateTotp(interval);
    }

    public boolean validatePin(String pin, String clientIp) {
        if (pin == null || pin.isBlank()) return false;
        if (isIpBanned(clientIp)) return false;
        if (locked.get()) return false;
        if (activeSeats.get() >= maxSeats) return false;

        long nowInterval = System.currentTimeMillis() / 1000 / pinRotationSeconds;
        String currentPin = calculateTotp(nowInterval);
        String previousPin = calculateTotp(nowInterval - 1);
        if (constantTimeEquals(currentPin, pin) || constantTimeEquals(previousPin, pin)) {
            ipFailures.remove(clientIp);
            return true;
        } else {
            long now = System.currentTimeMillis();
            ipFailures.compute(clientIp, (k, existing) -> {
                if (existing == null || isExpired(existing, now)) {
                    return new FailureState(1, now);
                }
                return new FailureState(existing.count + 1, now);
            });
            return false;
        }
    }

    private boolean isExpired(FailureState state, long nowMs) {
        return (nowMs - state.lastFailureMs) >= (pinBanDurationSeconds * 1000L);
    }

    private boolean constantTimeEquals(String a, String b) {
        byte[] ba = a.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] bb = b.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return java.security.MessageDigest.isEqual(ba, bb);
    }

    public String createSeat(String clientIp, String userAgent, String sessionId) {
        if (activeSeats.incrementAndGet() > maxSeats) {
            activeSeats.decrementAndGet();
            return null;
        }
        String token = base64Url(32);
        SeatRecord record = new SeatRecord();
        record.seatId = java.util.UUID.randomUUID().toString();
        record.clientIp = clientIp;
        record.userAgent = userAgent;
        record.sessionId = sessionId;
        record.joinedAt = System.currentTimeMillis();
        seatTokens.put(token, record);
        notifySeatChanged();
        return token;
    }

    public SeatRecord getSeat(String token) {
        if (token == null || token.isBlank()) return null;
        SeatRecord seat = seatTokens.get(token);
        if (seat == null) return null;
        if (isSeatExpired(seat, System.currentTimeMillis())) {
            if (seatTokens.remove(token, seat)) {
                activeSeats.updateAndGet(v -> Math.max(0, v - 1));
                notifySeatChanged();
            }
            return null;
        }
        return seat;
    }

    private boolean isSeatExpired(SeatRecord seat, long nowMs) {
        long ttlMs = Math.max(1000L, seatTtlSeconds * 1000L);
        return (nowMs - seat.joinedAt) >= ttlMs;
    }

    public void pruneExpiredSeats() {
        long now = System.currentTimeMillis();
        boolean removed = false;
        for (Map.Entry<String, SeatRecord> entry : seatTokens.entrySet()) {
            SeatRecord seat = entry.getValue();
            if (isSeatExpired(seat, now) && seatTokens.remove(entry.getKey(), seat)) {
                activeSeats.updateAndGet(v -> Math.max(0, v - 1));
                removed = true;
            }
        }
        if (removed) {
            notifySeatChanged();
        }
    }

    public boolean revokeSeatById(String seatId) {
        if (seatId == null || seatId.isBlank()) return false;
        for (Map.Entry<String, SeatRecord> entry : seatTokens.entrySet()) {
            if (seatId.equals(entry.getValue().seatId)) {
                if (seatTokens.remove(entry.getKey(), entry.getValue())) {
                    activeSeats.updateAndGet(v -> Math.max(0, v - 1));
                    notifySeatChanged();
                    return true;
                }
            }
        }
        return false;
    }

    public boolean isIpBanned(String clientIp) {
        FailureState state = ipFailures.get(clientIp);
        if (state == null) return false;
        if (isExpired(state, System.currentTimeMillis())) {
            ipFailures.remove(clientIp, state);
            return false;
        }
        return state.count >= maxPinFailures;
    }

    public void setLocked(boolean lock) {
        locked.set(lock);
    }

    public boolean isLocked() {
        return locked.get();
    }

    public int getActiveSeats() {
        pruneExpiredSeats();
        return activeSeats.get();
    }

    public Map<String, SeatRecord> getAllSeats() {
        pruneExpiredSeats();
        return seatTokens;
    }

    public void notifySeatChanged() {
        seatStateChanges.tryEmitNext(seatChangeSeq.incrementAndGet());
    }

    public Flux<Long> seatStateChanges() {
        return seatStateChanges.asFlux();
    }

    public void reset() {
        activeSeats.set(0);
        locked.set(false);
        ipFailures.clear();
        seatTokens.clear();
        notifySeatChanged();
    }

    private String calculateTotp(long interval) {
        try {
            Mac hmac = Mac.getInstance("HmacSHA256");
            hmac.init(new SecretKeySpec(pinSecret, "HmacSHA256"));
            byte[] hash = hmac.doFinal(ByteBuffer.allocate(8).putLong(interval).array());
            int offset = hash[hash.length - 1] & 0xf;
            int binary = ((hash[offset] & 0x7f) << 24) |
                         ((hash[offset + 1] & 0xff) << 16) |
                         ((hash[offset + 2] & 0xff) << 8) |
                         (hash[offset + 3] & 0xff);
            int otp = binary % 10000;
            return String.format("%04d", otp);
        } catch (Exception e) {
            return "0000";
        }
    }

    private String base64Url(int bytes) {
        byte[] b = new byte[bytes];
        secureRandom.nextBytes(b);
        return java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(b);
    }
}
