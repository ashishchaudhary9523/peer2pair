package com.implementomnidrop.codebase.engine;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("lan")
public class ChunkCryptoEngineTest {

    @Autowired
    private ChunkCryptoEngine cryptoEngine;

    @Test
    public void testEncryptionRoundTrip() throws Exception {
        Path tempFile = Files.createTempFile("test", ".txt");
        String content = "Hello OmniDrop ".repeat(1000);
        Files.writeString(tempFile, content);

        ChunkCryptoEngine.SessionState session = cryptoEngine.createSession(tempFile, "text/plain");

        assertNotNull(session);
        assertEquals(tempFile.getFileName().toString(), session.fileName);
        assertTrue(session.totalChunks > 0);
        assertNotNull(session.mappedBuffer);

        cryptoEngine.wipeNow();
        assertNull(cryptoEngine.getCurrentSession());
        assertFalse(Files.exists(session.scratchFile));
        
        Files.deleteIfExists(tempFile);
    }

    @Test
    void readsChunkAtOffsetBeyondTwoGiB() throws Exception {
        int chunkSize = 64 * 1024;
        long encryptedChunkSize = (long) chunkSize + 16;
        int chunkIndex = (int) (Integer.MAX_VALUE / encryptedChunkSize) + 1;
        long chunkOffset = chunkIndex * encryptedChunkSize;
        int finalChunkLength = 23;
        Path sparseFile = Files.createTempFile("omnidrop-large-offset-", ".enc");

        try {
            try (FileChannel channel = FileChannel.open(sparseFile, StandardOpenOption.WRITE)) {
                channel.position(chunkOffset + finalChunkLength - 1);
                channel.write(ByteBuffer.wrap(new byte[] { 42 }));
            }

            ChunkCryptoEngine.SessionState state = new ChunkCryptoEngine.SessionState();
            state.scratchFile = sparseFile;
            state.chunkSize = chunkSize;
            state.totalChunks = chunkIndex + 1;

            ByteBuffer chunk = cryptoEngine.readChunk(state, chunkIndex);

            assertTrue(chunkOffset > Integer.MAX_VALUE);
            assertEquals(finalChunkLength, chunk.remaining());
            assertEquals(0, chunk.get());
            chunk.position(chunk.limit() - 1);
            assertEquals(42, chunk.get());
        } finally {
            Files.deleteIfExists(sparseFile);
        }
    }
}
