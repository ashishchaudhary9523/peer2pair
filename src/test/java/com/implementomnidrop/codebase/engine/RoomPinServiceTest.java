package com.implementomnidrop.codebase.engine;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class RoomPinServiceTest {

    @Autowired
    private RoomPinService pinService;

    @Test
    public void testPinGenerationAndValidation() {
        String pin = pinService.generateCurrentPin();
        assertNotNull(pin);
        assertEquals(4, pin.length());

        assertTrue(pinService.validatePin(pin, "192.168.1.100"));
        assertFalse(pinService.validatePin("0000", "192.168.1.101"));
    }

    @Test
    public void testSeatCapping() {
        for (int i = 0; i < 20; i++) {
            assertNotNull(pinService.createSeat("192.168.1." + i, "TestAgent", "test-session"));
        }
        assertNull(pinService.createSeat("192.168.1.99", "TestAgent", "test-session"));
        String pin = pinService.generateCurrentPin();
        assertFalse(pinService.validatePin(pin, "192.168.1.21"));
    }

    @Test
    public void testConcurrentAtomicByteCounting() throws Exception {
        String token = pinService.createSeat("127.0.0.1", "TestAgent", "concurrent-session");
        assertNotNull(token);
        RoomPinService.SeatRecord seat = pinService.getSeat(token);
        assertNotNull(seat);

        int threads = 8;
        int iterationsPerThread = 1000;
        long bytesPerIteration = 65552L;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            futures.add(pool.submit(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                for (int i = 0; i < iterationsPerThread; i++) {
                    seat.bytesTransferred.addAndGet(bytesPerIteration);
                    seat.chunksCompleted.incrementAndGet();
                }
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        assertEquals((long) threads * iterationsPerThread * bytesPerIteration, seat.bytesTransferred.get());
        assertEquals(threads * iterationsPerThread, seat.chunksCompleted.get());
    }
}
