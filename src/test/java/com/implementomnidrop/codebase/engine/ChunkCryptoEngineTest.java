package com.implementomnidrop.codebase.engine;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.nio.file.Files;
import java.nio.file.Path;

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
}
