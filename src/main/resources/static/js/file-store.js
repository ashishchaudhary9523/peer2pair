/**
 * file-store.js - High-speed, low-memory temporary file storage using OPFS with Blob fallback.
 * Prefers a dedicated Worker using FileSystemSyncAccessHandle for true random-access I/O,
 * avoiding per-chunk createWritable()/close() overhead and O(N^2) file copies.
 * Used by both LAN Mode (lan-downloader.js) and Signaling P2P Swarm Mode (wan-swarm.js).
 */
(function (global) {
    'use strict';

    const FULL_HASH_MAX_BYTES = 100 * 1024 * 1024; // 100 MiB cap for extra in-memory full-file hash
    const MAX_MEMORY_FALLBACK_BYTES = 128 * 1024 * 1024;
    const HOT_CACHE_MAX_ENTRIES = 64; // ~4 MiB hot cache for encrypted swarm forwarding
    const TMP_DIR_NAME = 'omnidrop-tmp';

    const activeCleanups = new Set();
    const activeObjectUrls = new Set();
    const TAB_ID = randomId().slice(0, 8);

    // Shared OPFS sync-access-handle worker (created lazily)
    let opfsWorker = null;
    let opfsWorkerDisabled = false;
    let opfsMsgSeq = 0;
    let opfsHandleSeq = 0;
    const opfsPending = new Map();

    function isOpfsAvailable() {
        return typeof navigator !== 'undefined'
            && !!navigator.storage
            && typeof navigator.storage.getDirectory === 'function'
            && typeof window !== 'undefined'
            && !!window.isSecureContext;
    }

    function randomId() {
        if (typeof window !== 'undefined' && window.crypto && typeof window.crypto.randomUUID === 'function') {
            return window.crypto.randomUUID();
        }
        if (typeof window !== 'undefined' && window.crypto && typeof window.crypto.getRandomValues === 'function') {
            const bytes = new Uint8Array(16);
            window.crypto.getRandomValues(bytes);
            return Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
        }
        return `${Date.now()}-${Math.random().toString(16).slice(2)}`;
    }

    function makeTempName(prefix, ext) {
        return `${prefix}-${TAB_ID}-${randomId()}.${ext}`;
    }

    function toHex(buffer) {
        return Array.from(new Uint8Array(buffer))
            .map((b) => b.toString(16).padStart(2, '0'))
            .join('');
    }

    async function getTmpDir() {
        const root = await navigator.storage.getDirectory();
        return root.getDirectoryHandle(TMP_DIR_NAME, { create: true });
    }

    async function safeRemove(dirHandle, name) {
        if (!dirHandle || !name) return;
        try {
            await dirHandle.removeEntry(name);
        } catch (_) {
            // File may already be removed or browser denied cleanup
        }
    }

    function ensureOpfsWorker() {
        if (opfsWorkerDisabled || typeof Worker === 'undefined') return null;
        if (opfsWorker) return opfsWorker;
        try {
            opfsWorker = new Worker('/js/opfs-worker.js?v=20261227b');
            opfsWorker.onmessage = (event) => {
                const { id, ok, data, written, error } = event.data || {};
                const pending = opfsPending.get(id);
                if (!pending) return;
                opfsPending.delete(id);
                if (ok) {
                    pending.resolve(data !== undefined ? data : written);
                } else {
                    pending.reject(new Error(error || 'OPFS worker error'));
                }
            };
            opfsWorker.onerror = (ev) => {
                const err = new Error((ev && ev.message) || 'OPFS worker failed to start.');
                opfsWorkerDisabled = true;
                for (const p of opfsPending.values()) {
                    p.reject(err);
                }
                opfsPending.clear();
                try { opfsWorker.terminate(); } catch (_) {}
                opfsWorker = null;
            };
            return opfsWorker;
        } catch (_) {
            opfsWorkerDisabled = true;
            return null;
        }
    }

    function callOpfsWorker(msg, transferList) {
        const worker = ensureOpfsWorker();
        if (!worker) {
            return Promise.reject(new Error('OPFS sync worker unavailable.'));
        }
        const id = ++opfsMsgSeq;
        return new Promise((resolve, reject) => {
            opfsPending.set(id, { resolve, reject });
            worker.postMessage({ ...msg, id }, transferList || []);
        });
    }

    async function tryOpenSyncHandle(tempName, totalSize, preserveExisting) {
        if (!isOpfsAvailable() || opfsWorkerDisabled) return null;
        const handleId = ++opfsHandleSeq;
        try {
            await callOpfsWorker({
                type: 'open',
                handleId,
                name: tempName,
                totalSize: typeof totalSize === 'number' ? totalSize : 0,
                preserveExisting: !!preserveExisting
            });
            return handleId;
        } catch (_) {
            return null;
        }
    }

    /**
     * Creates a sequential/random-access output store for decrypted chunks.
     * Prefers OPFS SyncAccessHandle in a Worker, then a single persistent OPFS WritableStream
     * (never reopened per chunk), and finally an in-memory Blob array fallback.
     */
    async function createOutputStore(options) {
        const fileName = (options && options.fileName) || 'shared-file';
        const mimeType = (options && options.mimeType) || 'application/octet-stream';
        const chunkSize = (options && options.chunkSize) || 65536;
        const totalSize = (options && typeof options.totalSize === 'number') ? options.totalSize : 0;
        const prefix = (options && options.prefix) || 'out';
        const resumeName = (options && typeof options.resumeName === 'string'
            && /^[A-Za-z0-9._-]+$/.test(options.resumeName)) ? options.resumeName : null;
        const preserveExisting = !!(resumeName && options && options.preserveExisting);

        let mode = 'memory';
        let backend = 'memory'; // 'sync' | 'writable' | 'memory'
        let dirHandle = null;
        let fileHandle = null;
        let tempName = null;
        let syncHandleId = null;
        let writable = null;
        let writeChain = Promise.resolve();
        let finalized = false;
        let cleaned = false;
        const memoryChunks = [];
        const writtenChunkSizes = new Map(); // index -> byteLength
        let writtenBytesTotal = 0;

        if (isOpfsAvailable()) {
            try {
                dirHandle = await getTmpDir();
                tempName = resumeName || makeTempName(prefix, 'tmp');
                // Fast path: dedicated Worker with FileSystemSyncAccessHandle
                syncHandleId = await tryOpenSyncHandle(tempName, totalSize, preserveExisting);
                if (syncHandleId !== null) {
                    mode = 'opfs';
                    backend = 'sync';
                } else {
                    // Fallback: single persistent FileSystemWritableFileStream (opened once, closed on finalize)
                    fileHandle = await dirHandle.getFileHandle(tempName, { create: true });
                    writable = await fileHandle.createWritable({ keepExistingData: preserveExisting });
                    mode = 'opfs';
                    backend = 'writable';
                }
                console.log(`[OmniDrop] Output store opened (mode=${mode}, backend=${backend}, totalSize=${totalSize}, chunkSize=${chunkSize}, file=${tempName}, resumed=${preserveExisting})`);
            } catch (err) {
                console.warn('[OmniDrop] OPFS output store unavailable, falling back to memory:', err);
                if (syncHandleId !== null) {
                    try { await callOpfsWorker({ type: 'close', handleId: syncHandleId, remove: true }); } catch (__) {}
                    syncHandleId = null;
                }
                await safeRemove(dirHandle, tempName);
                dirHandle = null;
                fileHandle = null;
                tempName = null;
                writable = null;
                mode = 'memory';
                backend = 'memory';
            }
        }
        if (backend === 'memory' && totalSize > MAX_MEMORY_FALLBACK_BYTES) {
            throw new Error('OPFS is unavailable and this file is too large for a safe in-memory buffer. Use Chrome/Edge/Firefox on HTTPS or localhost.');
        }

        function recordWrittenChunk(index, byteLength) {
            const prev = writtenChunkSizes.get(index);
            if (prev !== undefined) {
                writtenBytesTotal -= prev;
            }
            writtenChunkSizes.set(index, byteLength);
            writtenBytesTotal += byteLength;
        }

        const store = {
            get mode() {
                return mode;
            },
            get backend() {
                return backend;
            },
            get opfsName() {
                return tempName;
            },
            writeChunk(index, buffer) {
                if (cleaned) return Promise.resolve();
                const position = index * chunkSize;
                const byteLength = buffer ? buffer.byteLength : 0;

                if (totalSize > 0) {
                    if (position + byteLength > totalSize) {
                        const err = new Error(`Chunk ${index} write exceeds totalSize (${position} + ${byteLength} > ${totalSize}).`);
                        console.error('[OmniDrop] Output store bounds error:', err.message);
                        return Promise.reject(err);
                    }
                    if (position + chunkSize <= totalSize && byteLength !== chunkSize) {
                        console.warn(`[OmniDrop] Unexpected non-final chunk ${index} length: got ${byteLength}, expected ${chunkSize}`);
                    }
                }

                if (backend === 'sync' && syncHandleId !== null) {
                    const bytes = buffer instanceof Uint8Array
                        ? buffer.slice()
                        : new Uint8Array(buffer.slice(0));
                    const p = writeChain.then(async () => {
                        if (cleaned || syncHandleId === null) return;
                        const written = await callOpfsWorker(
                            { type: 'write', handleId: syncHandleId, position, data: bytes.buffer },
                            [bytes.buffer]
                        );
                        if (typeof written === 'number' && written !== byteLength) {
                            throw new Error(`Chunk ${index} short OPFS sync write: ${written}/${byteLength} bytes.`);
                        }
                        recordWrittenChunk(index, byteLength);
                    });
                    writeChain = p.catch(() => {});
                    return p;
                }

                if (backend === 'writable' && fileHandle) {
                    const copy = buffer instanceof Uint8Array ? buffer.slice() : buffer.slice(0);
                    const p = writeChain.then(async () => {
                        if (cleaned || !fileHandle) return;
                        if (!writable) {
                            writable = await fileHandle.createWritable({ keepExistingData: true });
                        }
                        // Use atomic positioned write rather than separate seek()+write()
                        await writable.write({ type: 'write', position, data: copy });
                        recordWrittenChunk(index, byteLength);
                    });
                    writeChain = p.catch(() => {});
                    return p;
                }

                memoryChunks[index] = buffer;
                recordWrittenChunk(index, byteLength);
                return Promise.resolve();
            },
            async writeStream(stream) {
                if (cleaned) {
                    throw new Error('Temporary file store was already cleared.');
                }
                const reader = stream.getReader();
                const chunk = new Uint8Array(chunkSize);
                let chunkLength = 0;
                let totalBytes = 0;
                let index = 0;
                try {
                    while (true) {
                        const { done, value } = await reader.read();
                        if (done) break;
                        totalBytes += value.byteLength;
                        if (totalBytes > totalSize) {
                            throw new Error(`Stream exceeds declared output size (${totalSize} bytes).`);
                        }
                        let offset = 0;
                        while (offset < value.byteLength) {
                            const take = Math.min(chunkSize - chunkLength, value.byteLength - offset);
                            chunk.set(value.subarray(offset, offset + take), chunkLength);
                            chunkLength += take;
                            offset += take;
                            if (chunkLength === chunkSize) {
                                await store.writeChunk(index++, chunk.slice(0, chunkLength));
                                chunk.fill(0, 0, chunkLength);
                                chunkLength = 0;
                            }
                        }
                    }
                    if (chunkLength > 0) {
                        await store.writeChunk(index, chunk.slice(0, chunkLength));
                    }
                    if (totalBytes !== totalSize) {
                        throw new Error(`Stream size mismatch (${totalBytes} bytes; expected ${totalSize}).`);
                    }
                    return totalBytes;
                } catch (err) {
                    try {
                        await reader.cancel(err);
                    } catch (_) {}
                    throw err;
                } finally {
                    chunk.fill(0);
                    reader.releaseLock();
                }
            },
            async verifyChunks(bitmap, expectedHashes) {
                const verified = new Uint8Array(bitmap ? bitmap.length : 0);
                if (!bitmap || !Array.isArray(expectedHashes)) return verified;
                if (!global.crypto || !global.crypto.subtle) {
                    throw new Error('Chunk integrity checks are unavailable in this browser.');
                }
                await writeChain;
                let writableFile = null;
                try {
                    if (backend === 'writable' && fileHandle) {
                        if (writable) {
                            await writable.close();
                            writable = null;
                        }
                        writableFile = await fileHandle.getFile();
                    }
                    for (let index = 0; index < bitmap.length; index++) {
                        if (!bitmap[index]) continue;
                        const expectedHash = expectedHashes[index];
                        if (typeof expectedHash !== 'string' || !/^[a-f0-9]{64}$/i.test(expectedHash)) continue;
                        const position = index * chunkSize;
                        const length = Math.min(chunkSize, totalSize - position);
                        if (length <= 0) continue;

                        let data;
                        if (backend === 'sync' && syncHandleId !== null) {
                            data = await callOpfsWorker({
                                type: 'read',
                                handleId: syncHandleId,
                                position,
                                length
                            });
                        } else if (writableFile) {
                            data = await writableFile.slice(position, position + length).arrayBuffer();
                        } else {
                            continue;
                        }

                        if (data.byteLength !== length) continue;
                        const digest = toHex(await global.crypto.subtle.digest('SHA-256', data));
                        if (digest === expectedHash.toLowerCase()) verified[index] = 1;
                    }
                } finally {
                    if (backend === 'writable' && fileHandle && !cleaned && !writable) {
                        writable = await fileHandle.createWritable({ keepExistingData: true });
                    }
                }
                return verified;
            },
            async finalize() {
                if (cleaned) {
                    throw new Error('Temporary file store was already cleared.');
                }
                if (backend === 'sync' && syncHandleId !== null) {
                    await writeChain;
                    if (!finalized) {
                        const hid = syncHandleId;
                        syncHandleId = null;
                        const closeInfo = await callOpfsWorker({ type: 'close', handleId: hid, remove: false });
                        if (closeInfo && typeof closeInfo.size === 'number' && totalSize > 0 && closeInfo.size !== totalSize) {
                            console.error('[OmniDrop] OPFS sync file size mismatch after flush/close:', {
                                expectedSize: totalSize,
                                actualSize: closeInfo.size,
                                writtenBytesTotal,
                                writtenChunks: writtenChunkSizes.size
                            });
                        }
                        finalized = true;
                    }
                    // Acquire handle AFTER sync access handle is flushed & closed
                    fileHandle = await dirHandle.getFileHandle(tempName, { create: false });
                    const opfsFile = await fileHandle.getFile();
                    return new File([opfsFile], fileName, { type: mimeType });
                }
                if (backend === 'writable' && writable) {
                    await writeChain;
                    if (!finalized) {
                        await writable.close();
                        writable = null;
                        finalized = true;
                    }
                    const opfsFile = await fileHandle.getFile();
                    return new File([opfsFile], fileName, { type: mimeType });
                }
                finalized = true;
                return new File(memoryChunks, fileName, { type: mimeType });
            },
            async verifyFullSha256(file, expectedSha256) {
                if (typeof expectedSha256 !== 'string' || !/^[a-f0-9]{64}$/i.test(expectedSha256)) {
                    throw new Error('The sender did not provide a valid full-file SHA-256; integrity cannot be verified.');
                }
                const actualSize = file ? file.size : -1;
                if (actualSize !== totalSize) {
                    console.error('[OmniDrop] Full-file size mismatch before SHA-256:', {
                        expected: expectedSha256.toLowerCase(),
                        expectedSize: totalSize,
                        actualSize,
                        writtenBytesTotal,
                        writtenChunks: writtenChunkSizes.size,
                        mode,
                        backend
                    });
                    throw new Error('The received file is incomplete; missing or damaged chunks must be downloaded again.');
                }
                if (!file || typeof file.stream !== 'function' || !global.Sha256Stream) {
                    throw new Error('Streaming SHA-256 unavailable; integrity cannot be verified.');
                }
                // Stream the assembled file in bounded slices: O(1) RAM for any file size.
                const hasher = new global.Sha256Stream();
                const reader = file.stream().getReader();
                const SLICE_BYTES = 1024 * 1024;
                try {
                    let pending = new Uint8Array(0);
                    while (true) {
                        const { done, value } = await reader.read();
                        if (done) break;
                        let chunk = value;
                        if (pending.length > 0) {
                            const combined = new Uint8Array(pending.length + chunk.length);
                            combined.set(pending);
                            combined.set(chunk, pending.length);
                            chunk = combined;
                            pending = new Uint8Array(0);
                        }
                        for (let off = 0; off + SLICE_BYTES <= chunk.length; off += SLICE_BYTES) {
                            hasher.update(chunk.subarray(off, off + SLICE_BYTES));
                        }
                        const rest = chunk.length % SLICE_BYTES;
                        if (rest > 0) pending = chunk.subarray(chunk.length - rest);
                    }
                    if (pending.length > 0) hasher.update(pending);
                } finally {
                    reader.releaseLock();
                }
                const digest = hasher.hex();
                if (digest !== expectedSha256.toLowerCase()) {
                    console.error('[OmniDrop] Full-file SHA-256 mismatch:', {
                        expected: expectedSha256.toLowerCase(),
                        actual: digest,
                        expectedSize: totalSize,
                        actualSize,
                        writtenBytesTotal,
                        writtenChunks: writtenChunkSizes.size,
                        mode,
                        backend
                    });
                    throw new Error('Full-file SHA-256 verification failed.');
                }
                return digest;
            },
            async cleanup() {
                if (cleaned) return;
                cleaned = true;
                activeCleanups.delete(cleanupFn);
                if (syncHandleId !== null) {
                    const hid = syncHandleId;
                    syncHandleId = null;
                    try {
                        await writeChain;
                    } catch (_) {}
                    try {
                        await callOpfsWorker({ type: 'close', handleId: hid, remove: true });
                    } catch (_) {}
                }
                if (writable) {
                    try { await writable.abort(); } catch (_) {}
                    writable = null;
                }
                memoryChunks.length = 0;
                if (dirHandle && tempName) {
                    await safeRemove(dirHandle, tempName);
                }
                dirHandle = null;
                fileHandle = null;
                tempName = null;
            },
            async suspend() {
                if (cleaned) return;
                await writeChain;
                cleaned = true;
                activeCleanups.delete(cleanupFn);
                if (syncHandleId !== null) {
                    const hid = syncHandleId;
                    syncHandleId = null;
                    await callOpfsWorker({ type: 'close', handleId: hid, remove: false });
                }
                if (writable) {
                    await writable.close();
                    writable = null;
                }
                memoryChunks.length = 0;
                dirHandle = null;
                fileHandle = null;
                tempName = null;
            }
        };

        const cleanupFn = () => store.cleanup();
        activeCleanups.add(cleanupFn);
        return store;
    }

    /**
     * Creates a random-access encrypted slot cache for P2P swarm forwarding.
     * Prefers a single persistent OPFS FileSystemSyncAccessHandle (in opfs-worker.js) so
     * random-access writes and cold reads never reopen/copy the backing file.
     * Falls back to a single persistent WritableStream (flushed only on cold cache misses)
     * or a bounded in-memory LRU cache.
     */
    async function createEncryptedSlotCache(options) {
        const slotSize = (options && options.slotSize) || (65536 + 16);
        const prefix = (options && options.prefix) || 'enc';
        const fallbackMaxEntries = (options && options.fallbackMaxEntries) || 256;
        const resumeName = (options && typeof options.resumeName === 'string'
            && /^[A-Za-z0-9._-]+$/.test(options.resumeName)) ? options.resumeName : null;
        const preserveExisting = !!(resumeName && options && options.preserveExisting);
        const cachedBitmap = (preserveExisting && options && options.cachedBitmap) ? options.cachedBitmap : null;
        const totalChunks = (options && typeof options.totalChunks === 'number') ? options.totalChunks : 0;
        const totalSize = (options && typeof options.totalSize === 'number') ? options.totalSize : 0;

        let mode = 'memory';
        let backend = 'memory'; // 'sync' | 'writable' | 'memory'
        let dirHandle = null;
        let fileHandle = null;
        let tempName = null;
        let syncHandleId = null;
        let writable = null;
        let writableDirty = false;
        let writeChain = Promise.resolve();
        let cleaned = false;

        const hotCache = new Map(); // index -> { data: Uint8Array, flushed: boolean }
        const lengths = new Map(); // index -> byteLength

        if (isOpfsAvailable()) {
            try {
                dirHandle = await getTmpDir();
                tempName = resumeName || makeTempName(prefix, 'enc');
                syncHandleId = await tryOpenSyncHandle(tempName, preserveExisting ? totalChunks * slotSize : 0, preserveExisting);
                if (syncHandleId !== null) {
                    mode = 'opfs';
                    backend = 'sync';
                } else {
                    fileHandle = await dirHandle.getFileHandle(tempName, { create: true });
                    writable = await fileHandle.createWritable({ keepExistingData: preserveExisting });
                    mode = 'opfs';
                    backend = 'writable';
                }
                if (preserveExisting && global.TransferJournal && cachedBitmap) {
                    const bits = global.TransferJournal.decodeBitmap(cachedBitmap, totalChunks);
                    for (let i = 0; i < totalChunks; i++) {
                        if (!bits[i]) continue;
                        const start = i * (slotSize - 16);
                        lengths.set(i, Math.min(slotSize, totalSize - start));
                    }
                }
            } catch (_) {
                if (syncHandleId !== null) {
                    try { await callOpfsWorker({ type: 'close', handleId: syncHandleId, remove: true }); } catch (__) {}
                    syncHandleId = null;
                }
                lengths.clear();
                await safeRemove(dirHandle, tempName);
                dirHandle = null;
                fileHandle = null;
                tempName = null;
                writable = null;
                mode = 'memory';
                backend = 'memory';
            }
        }

        function setHot(index, bytes, flushed) {
            if (hotCache.has(index)) {
                hotCache.delete(index);
            }
            hotCache.set(index, { data: bytes, flushed });
            const max = mode === 'opfs' ? HOT_CACHE_MAX_ENTRIES : fallbackMaxEntries;
            if (hotCache.size > max) {
                for (const [key, entry] of hotCache.entries()) {
                    if (mode === 'memory' || entry.flushed) {
                        hotCache.delete(key);
                        break;
                    }
                }
            }
        }

        const cache = {
            get mode() {
                return mode;
            },
            get opfsName() {
                return tempName;
            },
            has(index) {
                return lengths.has(index);
            },
            put(index, arrayBuffer) {
                if (cleaned) return Promise.resolve();
                const bytes = arrayBuffer instanceof Uint8Array
                    ? arrayBuffer.slice()
                    : new Uint8Array(arrayBuffer.slice(0));
                lengths.set(index, bytes.byteLength);

                if (backend === 'sync' && syncHandleId !== null) {
                    setHot(index, bytes, false);
                    const position = index * slotSize;
                    const transferCopy = bytes.slice();
                    writeChain = writeChain.then(async () => {
                        if (cleaned || syncHandleId === null) return;
                        try {
                            await callOpfsWorker(
                                { type: 'write', handleId: syncHandleId, position, data: transferCopy.buffer },
                                [transferCopy.buffer]
                            );
                            const entry = hotCache.get(index);
                            if (entry) entry.flushed = true;
                        } catch (err) {
                            console.warn('[OmniDrop] OPFS sync enc-cache write failed, switching to memory:', err);
                            mode = 'memory';
                            backend = 'memory';
                        }
                    });
                    return writeChain;
                }

                if (backend === 'writable' && fileHandle) {
                    setHot(index, bytes, false);
                    const position = index * slotSize;
                    writeChain = writeChain.then(async () => {
                        if (cleaned || !fileHandle) return;
                        try {
                            if (!writable) {
                                writable = await fileHandle.createWritable({ keepExistingData: true });
                            }
                            await writable.write({ type: 'write', position, data: bytes });
                            writableDirty = true;
                            const entry = hotCache.get(index);
                            if (entry) entry.flushed = true;
                        } catch (err) {
                            console.warn('[OmniDrop] OPFS writable enc-cache write failed, switching to memory:', err);
                            if (writable) {
                                try { await writable.abort(); } catch (__) {}
                                writable = null;
                            }
                            mode = 'memory';
                            backend = 'memory';
                        }
                    });
                    return writeChain;
                }

                setHot(index, bytes, true);
                return Promise.resolve();
            },
            async get(index) {
                if (cleaned) return null;
                const expectedLen = lengths.get(index);
                if (expectedLen === undefined) return null;

                const hot = hotCache.get(index);
                if (hot) {
                    // Refresh LRU order
                    hotCache.delete(index);
                    hotCache.set(index, hot);
                    return hot.data.slice().buffer;
                }

                if (backend === 'sync' && syncHandleId !== null) {
                    await writeChain;
                    if (cleaned || syncHandleId === null) return null;
                    const position = index * slotSize;
                    return callOpfsWorker({
                        type: 'read',
                        handleId: syncHandleId,
                        position,
                        length: expectedLen
                    });
                }

                if (backend === 'writable' && fileHandle) {
                    // Flush persistent writable once on a cold read (NOT on every write)
                    let readBuf = null;
                    writeChain = writeChain.then(async () => {
                        if (cleaned || !fileHandle) return;
                        if (writable && writableDirty) {
                            await writable.close();
                            writable = null;
                            writableDirty = false;
                        }
                        const file = await fileHandle.getFile();
                        const start = index * slotSize;
                        readBuf = await file.slice(start, start + expectedLen).arrayBuffer();
                    });
                    await writeChain;
                    return readBuf;
                }

                return null;
            },
            async cleanup() {
                if (cleaned) return;
                cleaned = true;
                activeCleanups.delete(cleanupFn);
                hotCache.clear();
                lengths.clear();
                if (syncHandleId !== null) {
                    const hid = syncHandleId;
                    syncHandleId = null;
                    try { await writeChain; } catch (_) {}
                    try {
                        await callOpfsWorker({ type: 'close', handleId: hid, remove: true });
                    } catch (_) {}
                }
                if (writable) {
                    try { await writable.abort(); } catch (_) {}
                    writable = null;
                }
                writableDirty = false;
                if (dirHandle && tempName) {
                    await safeRemove(dirHandle, tempName);
                }
                dirHandle = null;
                fileHandle = null;
                tempName = null;
            },
            async suspend() {
                if (cleaned) return;
                await writeChain;
                cleaned = true;
                activeCleanups.delete(cleanupFn);
                hotCache.clear();
                lengths.clear();
                if (syncHandleId !== null) {
                    const hid = syncHandleId;
                    syncHandleId = null;
                    await callOpfsWorker({ type: 'close', handleId: hid, remove: false });
                }
                if (writable) {
                    await writable.close();
                    writable = null;
                }
                writableDirty = false;
                dirHandle = null;
                fileHandle = null;
                tempName = null;
            }
        };

        const cleanupFn = () => cache.cleanup();
        activeCleanups.add(cleanupFn);
        return cache;
    }

    function revokeActiveObjectUrl() {
        for (const url of activeObjectUrls) URL.revokeObjectURL(url);
        activeObjectUrls.clear();
    }

    /**
     * Renders persistent Save / Share / Clear Temporary Copy actions for a finished File/Blob.
     */
    function renderSaveActions(opts) {
        const {
            container,
            containerId = 'omnidrop-save-actions',
            file,
            fileName,
            mimeType,
            files,
            autoClick = true,
            onClear
        } = opts;

        revokeActiveObjectUrl();
        const saveFiles = Array.isArray(files) && files.length > 0
            ? files
            : [{ file, fileName, mimeType }];

        const existing = document.getElementById(containerId);
        if (existing) existing.remove();

        const actions = document.createElement('div');
        actions.id = containerId;
        actions.style.cssText = 'margin-top:16px;display:flex;flex-wrap:wrap;gap:10px;justify-content:center;';

        const shareFiles = [];
        const downloadLinks = [];
        for (const entry of saveFiles) {
            const entryName = entry.fileName || fileName || 'shared-file';
            const entryMime = entry.mimeType || mimeType || 'application/octet-stream';
            const url = URL.createObjectURL(entry.file);
            activeObjectUrls.add(url);
            const downloadLink = document.createElement('a');
            downloadLink.href = url;
            downloadLink.download = entryName;
            downloadLink.textContent = `Save ${entry.label || entryName}`;
            downloadLink.style.cssText =
                'display:inline-flex;align-items:center;justify-content:center;padding:12px 18px;border-radius:8px;background:#03dac6;color:#000;text-decoration:none;font-weight:700;cursor:pointer;';
            actions.appendChild(downloadLink);
            downloadLinks.push(downloadLink);
            shareFiles.push(entry.file instanceof File
                ? entry.file
                : new File([entry.file], entryName, { type: entryMime }));
        }

        try {
            if (navigator.canShare && navigator.canShare({ files: shareFiles })) {
                const shareBtn = document.createElement('button');
                shareBtn.type = 'button';
                shareBtn.textContent = 'Share / Save to Photos';
                shareBtn.style.cssText =
                    'padding:12px 18px;border-radius:8px;border:1px solid #03dac6;background:transparent;color:#03dac6;font-weight:700;cursor:pointer;';
                shareBtn.addEventListener('click', () => {
                    navigator.share({ files: shareFiles, title: fileName || shareFiles[0].name }).catch(() => {});
                });
                actions.appendChild(shareBtn);
            }
        } catch (_) {
            // Browser does not support file sharing
        }

        if (typeof onClear === 'function') {
            const clearBtn = document.createElement('button');
            clearBtn.type = 'button';
            clearBtn.textContent = 'Clear Temporary Copy';
            clearBtn.style.cssText =
                'padding:12px 18px;border-radius:8px;border:1px solid #cf6679;background:transparent;color:#cf6679;font-weight:700;cursor:pointer;';
            clearBtn.addEventListener('click', async () => {
                clearBtn.disabled = true;
                revokeActiveObjectUrl();
                actions.remove();
                await onClear();
            });
            actions.appendChild(clearBtn);
        }

        (container || document.body).appendChild(actions);

        if (autoClick) {
            if (downloadLinks.length === 1) downloadLinks[0].click();
        }
    }

    function clearAllObjectUrls() {
        revokeActiveObjectUrl();
    }

    async function estimateStorage() {
        if (typeof navigator === 'undefined' || !navigator.storage || !navigator.storage.estimate) {
            return { available: null, quota: null, usage: null };
        }
        try {
            const est = await navigator.storage.estimate();
            return {
                quota: est.quota ?? null,
                usage: est.usage ?? null,
                available: (est.quota != null && est.usage != null)
                    ? Math.max(0, est.quota - est.usage) : null
            };
        } catch (_) {
            return { available: null, quota: null, usage: null };
        }
    }

    /** Lists persisted OPFS temp files for storage visibility and expiry cleanup. */
    async function listTempFiles() {
        if (!isOpfsAvailable()) return [];
        try {
            const dir = await getTmpDir();
            const out = [];
            for await (const [name, handle] of dir.entries()) {
                if (handle.kind !== 'file') continue;
                try {
                    const file = await handle.getFile();
                    out.push({ name, size: file.size, lastModified: file.lastModified });
                } catch (_) {
                    out.push({ name, size: null, lastModified: null });
                }
            }
            return out;
        } catch (_) {
            return [];
        }
    }

    async function removeTempFile(name) {
        if (!isOpfsAvailable() || !/^[A-Za-z0-9._-]+$/.test(name || '')) return false;
        try {
            const dir = await getTmpDir();
            await safeRemove(dir, name);
            return true;
        } catch (_) {
            return false;
        }
    }

    // Keep OPFS temporary files across reload so transfers can resume; explicit
    // "Clear Temporary Copy", session stop, and expiry cleanup remove them.
    window.addEventListener('beforeunload', () => {
        revokeActiveObjectUrl();
    });

    global.FileStore = {
        isOpfsAvailable,
        createOutputStore,
        createEncryptedSlotCache,
        renderSaveActions,
        clearAllObjectUrls,
        estimateStorage,
        listTempFiles,
        removeTempFile,
        FULL_HASH_MAX_BYTES
    };
})(typeof window !== 'undefined' ? window : this);
