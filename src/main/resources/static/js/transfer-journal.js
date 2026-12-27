/**
 * transfer-journal.js - Persistent, privacy-preserving transfer journal (IndexedDB).
 * Stores chunk-completion bitfields and OPFS temp-file names so interrupted
 * transfers can resume across page refreshes and network drops.
 * Never stores encryption keys, secrets, seat tokens, file contents, or IP addresses.
 */
(function (global) {
    'use strict';

    const DB_NAME = 'omnidrop-transfer-journal';
    const DB_VERSION = 1;
    const STORE_NAME = 'transfers';
    const DEFAULT_TTL_MS = 24 * 60 * 60 * 1000; // 24 hours
    const MAX_ENTRIES = 40;

    let dbPromise = null;

    function isAvailable() {
        return typeof indexedDB !== 'undefined' && indexedDB !== null;
    }

    function openDb() {
        if (!isAvailable()) return Promise.resolve(null);
        if (dbPromise) return dbPromise;
        dbPromise = new Promise((resolve) => {
            try {
                const req = indexedDB.open(DB_NAME, DB_VERSION);
                req.onupgradeneeded = () => {
                    const db = req.result;
                    if (!db.objectStoreNames.contains(STORE_NAME)) {
                        const store = db.createObjectStore(STORE_NAME, { keyPath: 'transferId' });
                        store.createIndex('byUpdated', 'updatedAt', { unique: false });
                    }
                };
                req.onsuccess = () => resolve(req.result);
                req.onerror = () => {
                    dbPromise = null;
                    resolve(null);
                };
                req.onblocked = () => resolve(null);
            } catch (_) {
                dbPromise = null;
                resolve(null);
            }
        });
        return dbPromise;
    }

    function withStore(mode, fn) {
        return openDb().then((db) => {
            if (!db) return null;
            return new Promise((resolve) => {
                try {
                    const tx = db.transaction(STORE_NAME, mode);
                    const store = tx.objectStore(STORE_NAME);
                    let result = null;
                    let failed = false;
                    tx.oncomplete = () => resolve(failed ? null : result);
                    tx.onerror = () => { failed = true; resolve(null); };
                    tx.onabort = () => { failed = true; resolve(null); };
                    result = fn(store, tx);
                } catch (_) {
                    resolve(null);
                }
            });
        });
    }

    function encodeBitmap(bits) {
        if (!bits) return '';
        const packed = new Uint8Array(Math.ceil(bits.length / 8));
        for (let i = 0; i < bits.length; i++) {
            if (bits[i]) packed[i >> 3] |= (1 << (i & 7));
        }
        let binary = '';
        for (let i = 0; i < packed.length; i++) binary += String.fromCharCode(packed[i]);
        return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
    }

    function decodeBitmap(b64, totalChunks) {
        const out = new Uint8Array(totalChunks);
        if (!b64) return out;
        try {
            const padded = b64.replace(/-/g, '+').replace(/_/g, '/')
                + '='.repeat((4 - (b64.length % 4)) % 4);
            const binary = atob(padded);
            for (let i = 0; i < Math.min(binary.length, Math.ceil(totalChunks / 8)); i++) {
                const byte = binary.charCodeAt(i);
                for (let bit = 0; bit < 8; bit++) {
                    const idx = i * 8 + bit;
                    if (idx < totalChunks && (byte & (1 << bit))) out[idx] = 1;
                }
            }
        } catch (_) {
            return new Uint8Array(totalChunks);
        }
        return out;
    }

    function countBitmap(bits) {
        let count = 0;
        for (let i = 0; i < bits.length; i++) if (bits[i]) count++;
        return count;
    }

    function makeTransferId(mode, tag, fileName, totalSize, totalChunks) {
        const clean = String(tag || '').replace(/[^a-zA-Z0-9._:-]/g, '').slice(0, 48);
        return `${mode}:${clean}:${totalSize}:${totalChunks}:${String(fileName || '').replace(/[^a-zA-Z0-9._-]/g, '_').slice(0, 48)}`;
    }

    async function saveTransfer(record) {
        if (!record || !record.transferId) return false;
        const now = Date.now();
        const clean = {
            ...record,
            createdAt: record.createdAt || now,
            updatedAt: now,
            expiresAt: now + (record.ttlMs || DEFAULT_TTL_MS),
            // Defensive: strip anything that must never be persisted
            secretBase64: undefined,
            seatToken: undefined,
            pin: undefined,
            key: undefined
        };
        const ok = await withStore('readwrite', (store) => store.put(clean));
        return ok !== null;
    }

    function getTransfer(transferId) {
        if (!transferId) return Promise.resolve(null);
        return withStore('readonly', (store) => {
            const req = store.get(transferId);
            return req;
        }).then((req) => (req && req.result) ? req.result : null);
    }

    function listTransfers() {
        return withStore('readonly', (store) => store.getAll())
            .then((req) => (req && Array.isArray(req.result)) ? req.result : []);
    }

    function deleteTransfer(transferId) {
        if (!transferId) return Promise.resolve(false);
        return withStore('readwrite', (store) => store.delete(transferId)).then((r) => r !== null);
    }

    /** Removes expired records and caps journal size by oldest updatedAt. */
    async function pruneExpired(now) {
        const ts = now || Date.now();
        const entries = await listTransfers();
        const removable = entries
            .filter((e) => (e.expiresAt && e.expiresAt <= ts) || (e.completedAt && e.completedAt <= ts - DEFAULT_TTL_MS))
            .map((e) => e.transferId);
        let sorted = entries.slice().sort((a, b) => (a.updatedAt || 0) - (b.updatedAt || 0));
        while (sorted.length > MAX_ENTRIES) {
            removable.push(sorted.shift().transferId);
        }
        for (const id of new Set(removable)) {
            await deleteTransfer(id);
        }
        return new Set(removable);
    }

    /** Prunes expired journal records and orphaned OPFS temp files older than TTL. */
    async function cleanupExpiredArtifacts(now, activeNames) {
        const ts = now || Date.now();
        const entries = await listTransfers();
        const files = global.FileStore && typeof global.FileStore.listTempFiles === 'function'
            ? await global.FileStore.listTempFiles()
            : [];
        const plan = global.TransferQueue
            ? global.TransferQueue.planExpiredCleanup(entries, files, ts, activeNames, DEFAULT_TTL_MS, MAX_ENTRIES)
            : { removedRecords: [], removedFiles: [] };
        const removedRecords = [];
        for (const id of plan.removedRecords) {
            if (await deleteTransfer(id)) removedRecords.push(id);
        }
        const removedFiles = [];
        if (global.FileStore && typeof global.FileStore.removeTempFile === 'function') {
            for (const name of plan.removedFiles) {
                if (await global.FileStore.removeTempFile(name)) removedFiles.push(name);
            }
        }
        return { removedRecords, removedFiles };
    }

    global.TransferJournal = {
        DEFAULT_TTL_MS,
        MAX_ENTRIES,
        isAvailable,
        encodeBitmap,
        decodeBitmap,
        countBitmap,
        makeTransferId,
        saveTransfer,
        getTransfer,
        listTransfers,
        deleteTransfer,
        pruneExpired,
        cleanupExpiredArtifacts
    };
})(typeof globalThis !== 'undefined' ? globalThis : (typeof window !== 'undefined' ? window : this));
