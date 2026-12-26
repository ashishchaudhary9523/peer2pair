package com.implementomnidrop.codebase.engine;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;
import io.netty.buffer.PooledByteBufAllocator;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = "omnidrop.max-upload-bytes=1048576")
@ActiveProfiles("lan")
public class ChunkCryptoEngineStreamingTest {

    @Autowired
    private ChunkCryptoEngine cryptoEngine;

    @Test
    void testFilenameSanitization() {
        assertEquals("report.pdf", ChunkCryptoEngine.sanitizeFilename("report.pdf"));
        assertEquals("report.pdf", ChunkCryptoEngine.sanitizeFilename("../../../report.pdf"));
        assertEquals("secret.txt", ChunkCryptoEngine.sanitizeFilename("C:\\Users\\Admin\\secret.txt"));
        assertEquals("document.docx", ChunkCryptoEngine.sanitizeFilename("foo/bar/baz/document.docx"));
        assertEquals("unnamed-file", ChunkCryptoEngine.sanitizeFilename(""));
        assertEquals("unnamed-file", ChunkCryptoEngine.sanitizeFilename(null));
        assertEquals("cleaned-name.png", ChunkCryptoEngine.sanitizeFilename("\u0000\u001Fcleaned-name.png"));
    }

    @Test
    void testSealStreamMultiChunk() {
        byte[] chunk1 = "A".repeat(65536).getBytes(StandardCharsets.UTF_8);
        byte[] chunk2 = "B".repeat(1000).getBytes(StandardCharsets.UTF_8);

        DataBuffer buf1 = DefaultDataBufferFactory.sharedInstance.wrap(chunk1);
        DataBuffer buf2 = DefaultDataBufferFactory.sharedInstance.wrap(chunk2);

        Flux<DataBuffer> stream = Flux.just(buf1, buf2);

        StepVerifier.create(cryptoEngine.sealStream("../../my-file.txt", "text/plain", stream))
                .assertNext(session -> {
                    assertNotNull(session);
                    assertEquals("my-file.txt", session.fileName);
                    assertEquals(65536 + 1000, session.totalSize);
                    assertEquals(2, session.totalChunks);
                    assertEquals(2, session.chunkHashes.size());
                    assertNotNull(session.fileSha256);
                    assertNotNull(session.secretBase64);
                    assertNotNull(session.mappedBuffer);
                })
                .verifyComplete();
    }

    @Test
    void testPooledBufferReleasedAfterCompletionAndOverflow() {
        NettyDataBufferFactory factory = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        NettyDataBuffer completeBuffer = (NettyDataBuffer) factory.allocateBuffer(128);
        completeBuffer.write(new byte[128]);
        StepVerifier.create(cryptoEngine.sealStream("complete.bin", "application/octet-stream",
                        Flux.<DataBuffer>just(completeBuffer).doFinally(signal -> DataBufferUtils.release(completeBuffer))))
                .expectNextCount(1)
                .verifyComplete();
        assertEquals(0, completeBuffer.getNativeBuffer().refCnt());

        NettyDataBuffer oversizedBuffer = (NettyDataBuffer) factory.allocateBuffer(1024 * 1024 + 1);
        oversizedBuffer.write(new byte[1024 * 1024 + 1]);
        StepVerifier.create(cryptoEngine.sealStream("oversized.bin", "application/octet-stream",
                        Flux.<DataBuffer>just(oversizedBuffer).doFinally(signal -> DataBufferUtils.release(oversizedBuffer))))
                .expectErrorMatches(error -> error instanceof ResponseStatusException responseError
                        && responseError.getStatusCode().value() == 413)
                .verify();
        assertEquals(0, oversizedBuffer.getNativeBuffer().refCnt());
    }

    @Test
    void testPooledBufferReleasedWhenUploadIsCancelled() {
        NettyDataBufferFactory factory = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        NettyDataBuffer buffer = (NettyDataBuffer) factory.allocateBuffer(128);
        buffer.write(new byte[128]);
        Flux<DataBuffer> neverCompletingContent = Flux.concat(
                Flux.<DataBuffer>just(buffer).doFinally(signal -> DataBufferUtils.release(buffer)),
                Flux.never());

        StepVerifier.create(cryptoEngine.sealStream("cancelled.bin", "application/octet-stream", neverCompletingContent))
                .thenAwait(Duration.ofMillis(100))
                .thenCancel()
                .verify();

        assertEquals(0, buffer.getNativeBuffer().refCnt());
        assertNull(cryptoEngine.getCurrentSession());
    }
}
