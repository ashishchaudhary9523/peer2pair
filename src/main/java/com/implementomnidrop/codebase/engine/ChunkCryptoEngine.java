package com.implementomnidrop.codebase.engine;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

@Component
public class ChunkCryptoEngine {
    private static final Logger logger = LoggerFactory.getLogger(ChunkCryptoEngine.class);
    private static final String HKDF_SALT = "omnidrop-v1-salt";
    private static final String HKDF_INFO = "omnidrop-v1-aes256gcm";

    @Value("${omnidrop.chunk-size-bytes:65536}")
    private int chunkSize;

    @Value("${omnidrop.session-ttl-seconds:300}")
    private int sessionTtl;

    @Value("${omnidrop.max-upload-bytes:262144000}")
    private long maxUploadBytes;

    private final SecureRandom secureRandom = new SecureRandom();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final AtomicBoolean dropboxEnabled = new AtomicBoolean(false);
    private final Sinks.Many<Boolean> dropboxStateChanges = Sinks.many().replay().latest();

    private SessionState currentSession;
    private ScheduledFuture<?> activeWipeTask;
    private volatile Consumer<String> sessionWipeListener = ignored -> { };

    public static class SessionState {
        public String sessionId;
        public String fileName;
        public String mimeType;
        public long totalSize;
        public int chunkSize;
        public int totalChunks;
        public String fileSha256;
        public byte[] baseIV;
        public String secretBase64;
        public byte[] aesKey;
        public List<String> chunkHashes;
        public Path scratchFile;
        public MappedByteBuffer mappedBuffer;

        public void wipe() {
            if (aesKey != null) java.util.Arrays.fill(aesKey, (byte) 0);
            if (mappedBuffer != null) {
                // MappedByteBuffer cleanup is tricky in Java, usually happens on GC
                mappedBuffer = null;
            }
            if (scratchFile != null) {
                try (FileChannel channel = FileChannel.open(scratchFile, StandardOpenOption.WRITE)) {
                    long size = Files.size(scratchFile);
                    ByteBuffer zero = ByteBuffer.allocate(64 * 1024);
                    while (channel.position() < size) {
                        channel.write(zero.duplicate());
                    }
                    channel.force(true);
                } catch (IOException e) {
                    logger.warn("Zeroing scratch file failed: {}", e.getMessage());
                }
                try {
                    Files.deleteIfExists(scratchFile);
                } catch (IOException e) {
                    logger.warn("Deleting scratch file failed: {}", e.getMessage());
                }
            }
        }
    }

    public static String sanitizeFilename(String filename) {
        if (filename == null || filename.isBlank()) {
            return "unnamed-file";
        }
        int lastUnix = filename.lastIndexOf('/');
        int lastWin = filename.lastIndexOf('\\');
        int lastSep = Math.max(lastUnix, lastWin);
        if (lastSep >= 0) {
            filename = filename.substring(lastSep + 1);
        }
        filename = filename.replaceAll("[\\p{Cntrl}\\u0000-\\u001F\\u007F-\\u009F]", "").trim();
        if (filename.isBlank() || ".".equals(filename) || "..".equals(filename)) {
            return "unnamed-file";
        }
        return filename;
    }

    public Mono<SessionState> sealStream(String rawFileName, String mimeType, Flux<DataBuffer> content) {
        return Mono.defer(() -> {
            wipeNow();

            String cleanFileName = sanitizeFilename(rawFileName);
            String cleanMimeType = (mimeType == null || mimeType.isBlank()) ? "application/octet-stream" : mimeType;

            SessionState state = new SessionState();
            state.sessionId = java.util.UUID.randomUUID().toString();
            state.fileName = cleanFileName;
            state.mimeType = cleanMimeType;
            state.chunkSize = this.chunkSize;
            state.baseIV = new byte[12];
            secureRandom.nextBytes(state.baseIV);

            byte[] secret = new byte[32];
            secureRandom.nextBytes(secret);
            state.secretBase64 = Base64.getUrlEncoder().withoutPadding().encodeToString(secret);

            try {
                state.aesKey = deriveKey(secret);
                state.scratchFile = Files.createTempFile("omnidrop-", ".enc");
            } catch (Exception e) {
                return Mono.error(e);
            }

            state.chunkHashes = new ArrayList<>();
            StreamSealer sealer;
            try {
                sealer = new StreamSealer(state);
            } catch (Exception e) {
                state.wipe();
                return Mono.error(e);
            }

            return content.map(DataBufferUtils::retain)
                    .publishOn(Schedulers.boundedElastic(), 1)
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                    .doOnNext(sealer::accept)
                    .then(Mono.fromCallable(sealer::finish).subscribeOn(Schedulers.boundedElastic()))
                    .doOnSuccess(session -> {
                        synchronized (ChunkCryptoEngine.this) {
                            cancelActiveWipeTask();
                            currentSession = session;
                            activeWipeTask = scheduler.schedule(
                                    () -> wipeIfSessionMatches(session.sessionId),
                                    sessionTtl,
                                    TimeUnit.SECONDS);
                        }
                    })
                    .doOnError(error -> sealer.abort())
                    .doOnCancel(sealer::abort);
        });
    }

    private final class StreamSealer {
        private final SessionState state;
        private final FileChannel out;
        private final MessageDigest fullFileDigest;
        private final byte[] chunkBuffer = new byte[chunkSize];
        private int chunkPos;
        private int chunkIndex;
        private long totalBytes;
        private boolean closed;

        private StreamSealer(SessionState state) throws Exception {
            this.state = state;
            this.out = FileChannel.open(state.scratchFile, StandardOpenOption.READ, StandardOpenOption.WRITE);
            this.fullFileDigest = MessageDigest.getInstance("SHA-256");
        }

        private synchronized void accept(DataBuffer dataBuffer) {
            try {
                while (dataBuffer.readableByteCount() > 0) {
                    int toRead = Math.min(dataBuffer.readableByteCount(), chunkSize - chunkPos);
                    if (toRead > maxUploadBytes - totalBytes) {
                        throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE,
                                "Upload exceeds max limit of " + maxUploadBytes + " bytes");
                    }
                    dataBuffer.read(chunkBuffer, chunkPos, toRead);
                    chunkPos += toRead;
                    totalBytes += toRead;

                    if (chunkPos == chunkSize) {
                        sealChunk(chunkSize);
                        chunkPos = 0;
                    }
                }
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException("Failed to seal upload chunk", e);
            } finally {
                DataBufferUtils.release(dataBuffer);
            }
        }

        private void sealChunk(int length) throws Exception {
            byte[] plaintext = java.util.Arrays.copyOf(chunkBuffer, length);
            try {
                fullFileDigest.update(plaintext);
                state.chunkHashes.add(bytesToHex(MessageDigest.getInstance("SHA-256").digest(plaintext)));
                byte[] ciphertext = encryptChunk(plaintext, chunkIndex++, state.aesKey, state.baseIV);
                writeFully(ByteBuffer.wrap(ciphertext));
            } finally {
                java.util.Arrays.fill(plaintext, (byte) 0);
                java.util.Arrays.fill(chunkBuffer, 0, length, (byte) 0);
            }
        }

        private void writeFully(ByteBuffer buffer) throws IOException {
            while (buffer.hasRemaining()) {
                out.write(buffer);
            }
        }

        private synchronized SessionState finish() throws Exception {
            if (chunkPos > 0) {
                sealChunk(chunkPos);
                chunkPos = 0;
            }
            out.close();
            closed = true;

            state.totalSize = totalBytes;
            state.totalChunks = chunkIndex;
            state.fileSha256 = bytesToHex(fullFileDigest.digest());

            long encryptedSize = Files.size(state.scratchFile);
            // MappedByteBuffer is limited to 2 GiB; larger sessions use positional FileChannel reads.
            if (encryptedSize > 0 && encryptedSize <= Integer.MAX_VALUE) {
                try (FileChannel encryptedFile = FileChannel.open(state.scratchFile, StandardOpenOption.READ)) {
                    state.mappedBuffer = encryptedFile.map(FileChannel.MapMode.READ_ONLY, 0, encryptedSize);
                }
            }
            java.util.Arrays.fill(chunkBuffer, (byte) 0);
            return state;
        }

        private synchronized void abort() {
            if (!closed) {
                try {
                    out.close();
                } catch (IOException ignored) {
                }
                closed = true;
            }
            java.util.Arrays.fill(chunkBuffer, (byte) 0);
            state.wipe();
        }
    }

    public synchronized SessionState createSession(Path sourceFile, String mimeType) throws Exception {
        long sourceSize = Files.size(sourceFile);
        if (sourceSize > maxUploadBytes) {
            throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE,
                    "Upload exceeds max limit of " + maxUploadBytes + " bytes");
        }
        if (currentSession != null) wipeNow();

        SessionState state = new SessionState();
        state.sessionId = java.util.UUID.randomUUID().toString();
        state.fileName = sanitizeFilename(sourceFile.getFileName() != null
                ? sourceFile.getFileName().toString() : "shared-file");
        state.mimeType = mimeType;
        state.totalSize = sourceSize;
        state.chunkSize = this.chunkSize;
        state.totalChunks = (int) Math.ceil((double) state.totalSize / state.chunkSize);
        state.baseIV = new byte[12];
        secureRandom.nextBytes(state.baseIV);
        
        byte[] secret = new byte[32];
        secureRandom.nextBytes(secret);
        state.secretBase64 = Base64.getUrlEncoder().withoutPadding().encodeToString(secret);
        state.aesKey = deriveKey(secret);

        state.chunkHashes = new ArrayList<>();
        state.scratchFile = Files.createTempFile("omnidrop-", ".enc");
        
        MessageDigest fullFileDigest = MessageDigest.getInstance("SHA-256");
        
        try (FileChannel out = FileChannel.open(state.scratchFile, StandardOpenOption.READ, StandardOpenOption.WRITE);
             FileChannel in = FileChannel.open(sourceFile, StandardOpenOption.READ)) {
            
            for (int i = 0; i < state.totalChunks; i++) {
                long pos = (long) i * state.chunkSize;
                int len = (int) Math.min(state.chunkSize, state.totalSize - pos);
                ByteBuffer buffer = ByteBuffer.allocate(len);
                int offset = 0;
                while (buffer.hasRemaining()) {
                    int read = in.read(buffer, pos + offset);
                    if (read < 0) {
                        throw new IOException("Unexpected EOF while reading source file at offset " + (pos + offset));
                    }
                    offset += read;
                }
                byte[] plaintext = buffer.array();
                
                fullFileDigest.update(plaintext);
                state.chunkHashes.add(bytesToHex(MessageDigest.getInstance("SHA-256").digest(plaintext)));
                
                byte[] ciphertext = encryptChunk(plaintext, i, state.aesKey, state.baseIV);
                ByteBuffer encBuf = ByteBuffer.wrap(ciphertext);
                while (encBuf.hasRemaining()) {
                    out.write(encBuf);
                }
            }
        }
        
        state.fileSha256 = bytesToHex(fullFileDigest.digest());
        long encryptedSize = Files.size(state.scratchFile);
        if (encryptedSize > 0 && encryptedSize <= Integer.MAX_VALUE) {
            try (FileChannel encryptedFile = FileChannel.open(state.scratchFile, StandardOpenOption.READ)) {
                state.mappedBuffer = encryptedFile.map(FileChannel.MapMode.READ_ONLY, 0, encryptedSize);
            }
        }

        cancelActiveWipeTask();
        currentSession = state;
        activeWipeTask = scheduler.schedule(
                () -> wipeIfSessionMatches(state.sessionId),
                sessionTtl,
                TimeUnit.SECONDS);
        return state;
    }

    public synchronized SessionState sealFilesAsZip(List<Path> files) throws Exception {
        Path tempZip = Files.createTempFile("omnidrop-shipment-", ".zip");
        try {
            try (ZipOutputStream zos = new ZipOutputStream(Files.newOutputStream(tempZip))) {
                for (Path file : files) {
                    String safeEntryName = sanitizeFilename(file.getFileName() != null ? file.getFileName().toString() : "file");
                    zos.putNextEntry(new ZipEntry(safeEntryName));
                    Files.copy(file, zos);
                    zos.closeEntry();
                }
            }
            return createSession(tempZip, "application/zip");
        } finally {
            Files.deleteIfExists(tempZip);
        }
    }

    private synchronized void cancelActiveWipeTask() {
        if (activeWipeTask != null) {
            activeWipeTask.cancel(false);
            activeWipeTask = null;
        }
    }

    private synchronized void wipeIfSessionMatches(String sessionId) {
        if (currentSession != null && currentSession.sessionId.equals(sessionId)) {
            wipeNow();
        }
    }

    public synchronized void wipeNow() {
        cancelActiveWipeTask();
        if (currentSession != null) {
            String sessionId = currentSession.sessionId;
            currentSession.wipe();
            currentSession = null;
            try {
                sessionWipeListener.accept(sessionId);
            } catch (RuntimeException e) {
                logger.warn("Session cleanup listener failed: {}", e.getMessage());
            }
            logger.info("Session wiped and state cleared.");
        }
    }

    public boolean isDropboxEnabled() {
        return dropboxEnabled.get();
    }

    public synchronized boolean toggleDropbox() {
        while (true) {
            boolean enabled = dropboxEnabled.get();
            if (dropboxEnabled.compareAndSet(enabled, !enabled)) {
                boolean newState = !enabled;
                dropboxStateChanges.tryEmitNext(newState);
                return newState;
            }
        }
    }

    public Flux<Boolean> dropboxStateChanges() {
        return dropboxStateChanges.asFlux();
    }

    public void setSessionWipeListener(Consumer<String> listener) {
        sessionWipeListener = listener != null ? listener : ignored -> { };
    }

    private byte[] deriveKey(byte[] ikm) throws Exception {
        Mac hmac = Mac.getInstance("HmacSHA256");
        hmac.init(new SecretKeySpec(HKDF_SALT.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] prk = hmac.doFinal(ikm);
        
        hmac.init(new SecretKeySpec(prk, "HmacSHA256"));
        hmac.update(HKDF_INFO.getBytes(StandardCharsets.UTF_8));
        hmac.update((byte) 1);
        return hmac.doFinal(); // First 32 bytes
    }

    private byte[] encryptChunk(byte[] plaintext, int index, byte[] key, byte[] baseIV) throws Exception {
        byte[] chunkIV = new byte[12];
        System.arraycopy(baseIV, 0, chunkIV, 0, 12);
        
        ByteBuffer bb = ByteBuffer.allocate(8);
        bb.order(ByteOrder.BIG_ENDIAN);
        bb.putLong(index);
        byte[] indexBytes = bb.array();
        
        for (int i = 0; i < 8; i++) {
            chunkIV[4 + i] ^= indexBytes[i];
        }

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, chunkIV));
        
        ByteBuffer aad = ByteBuffer.allocate(4);
        aad.order(ByteOrder.BIG_ENDIAN);
        aad.putInt(index);
        cipher.updateAAD(aad.array());
        
        return cipher.doFinal(plaintext);
    }

    /**
     * Reads one encrypted chunk by positional FileChannel I/O. Bounded memory (at most chunkSize + 16)
     * and safe for scratch files larger than the 2 GiB MappedByteBuffer limit.
     */
    public ByteBuffer readChunk(SessionState state, int index) throws IOException {
        if (state == null || state.scratchFile == null || index < 0 || index >= state.totalChunks) {
            throw new IllegalArgumentException("Invalid chunk index or session");
        }
        long encryptedChunkSize = (long) state.chunkSize + 16L;
        long pos = (long) index * encryptedChunkSize;
        long fileSize = Files.size(state.scratchFile);
        if (pos >= fileSize) {
            throw new IOException("Chunk offset beyond encrypted scratch file");
        }
        int len = (int) Math.min(encryptedChunkSize, fileSize - pos);
        ByteBuffer buffer = ByteBuffer.allocate(len);
        try (FileChannel channel = FileChannel.open(state.scratchFile, StandardOpenOption.READ)) {
            int offset = 0;
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer, pos + offset);
                if (read < 0) {
                    throw new IOException("Unexpected EOF reading encrypted chunk " + index);
                }
                offset += read;
            }
        }
        buffer.flip();
        return buffer;
    }

    public synchronized SessionState getCurrentSession() {
        return currentSession;
    }

    @PreDestroy
    public void shutdown() {
        wipeNow();
        scheduler.shutdown();
    }

    private String bytesToHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) sb.append(String.format("%02x", b));
        return sb.toString();
    }
}
