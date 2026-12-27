package com.implementomnidrop.codebase.engine;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class DropboxInboxService {

    @Value("${omnidrop.dropbox-max-entry-bytes:1048576}")
    private int maxEntryBytes;

    @Value("${omnidrop.dropbox-max-entries:50}")
    private int maxEntries;

    private final Map<String, Entry> entries = new LinkedHashMap<>();

    public Entry add(String sessionId, String fileName, String uploader, byte[] content) {
        return add(sessionId, fileName, uploader, content, false);
    }

    public synchronized Entry add(String sessionId, String fileName, String uploader, byte[] content,
                                  boolean encrypted) {
        if (entries.size() >= maxEntries) {
            return null;
        }
        Entry entry = new Entry(
                UUID.randomUUID().toString(),
                sessionId,
                ChunkCryptoEngine.sanitizeFilename(fileName),
                uploader == null || uploader.isBlank() ? "unknown" : uploader,
                System.currentTimeMillis(),
                content.clone(),
                encrypted);
        entries.put(entry.id, entry);
        return entry;
    }

    public synchronized List<Map<String, Object>> listForSession(String sessionId) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Entry entry : entries.values()) {
            if (entry.sessionId.equals(sessionId)) {
                result.add(Map.of(
                        "id", entry.id,
                        "fileName", entry.fileName,
                        "uploader", entry.uploader,
                        "size", entry.content.length,
                        "createdAt", entry.createdAt,
                        "e2ee", entry.encrypted));
            }
        }
        return result;
    }

    public synchronized Entry get(String sessionId, String id) {
        Entry entry = entries.get(id);
        return entry != null && entry.sessionId.equals(sessionId) ? entry : null;
    }

    public synchronized void clearSession(String sessionId) {
        entries.values().removeIf(entry -> entry.sessionId.equals(sessionId));
    }

    public int getMaxEntryBytes() {
        return maxEntryBytes;
    }

    public static final class Entry {
        public final String id;
        public final String sessionId;
        public final String fileName;
        public final String uploader;
        public final long createdAt;
        public final boolean encrypted;
        private final byte[] content;

        private Entry(String id, String sessionId, String fileName, String uploader, long createdAt,
                      byte[] content, boolean encrypted) {
            this.id = id;
            this.sessionId = sessionId;
            this.fileName = fileName;
            this.uploader = uploader;
            this.createdAt = createdAt;
            this.content = content;
            this.encrypted = encrypted;
        }

        public byte[] getContent() {
            return content.clone();
        }

        public int getSize() {
            return content.length;
        }
    }
}