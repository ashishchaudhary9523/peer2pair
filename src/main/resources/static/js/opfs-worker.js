/**
 * opfs-worker.js - Dedicated Worker for high-speed synchronous OPFS random-access I/O.
 * Uses FileSystemSyncAccessHandle so chunks are written/read in place without reopening
 * or copying the entire file on every 64 KiB chunk.
 */
'use strict';

const TMP_DIR_NAME = 'omnidrop-tmp';
const handles = new Map(); // handleId -> { accessHandle, dirHandle, name }
let cachedDirHandle = null;

async function getTmpDir() {
    if (!cachedDirHandle) {
        const root = await navigator.storage.getDirectory();
        cachedDirHandle = await root.getDirectoryHandle(TMP_DIR_NAME, { create: true });
    }
    return cachedDirHandle;
}

self.onmessage = async (event) => {
    const msg = event.data || {};
    const { id, type, handleId } = msg;

    try {
        if (type === 'open') {
            const dirHandle = await getTmpDir();
            const fileHandle = await dirHandle.getFileHandle(msg.name, { create: true });
            if (typeof fileHandle.createSyncAccessHandle !== 'function') {
                throw new Error('createSyncAccessHandle is not supported in this browser.');
            }
            const accessHandle = await fileHandle.createSyncAccessHandle();
            const initialSize = (typeof msg.totalSize === 'number' && msg.totalSize >= 0) ? msg.totalSize : 0;
            if (msg.preserveExisting) {
                if (accessHandle.getSize() > initialSize) accessHandle.truncate(initialSize);
            } else {
                accessHandle.truncate(initialSize);
            }
            handles.set(handleId, { accessHandle, dirHandle, name: msg.name });
            self.postMessage({ id, ok: true });
            return;
        }

        const entry = handles.get(handleId);
        if (!entry) {
            throw new Error(`OPFS handle ${handleId} is not open.`);
        }

        if (type === 'write') {
            const bytes = msg.data instanceof Uint8Array ? msg.data : new Uint8Array(msg.data);
            let offset = 0;
            while (offset < bytes.byteLength) {
                const view = offset === 0 ? bytes : bytes.subarray(offset);
                const w = entry.accessHandle.write(view, { at: msg.position + offset });
                if (w <= 0) {
                    throw new Error(`OPFS short write at position ${msg.position + offset} (${offset}/${bytes.byteLength} bytes written).`);
                }
                offset += w;
            }
            self.postMessage({ id, ok: true, written: offset });
            return;
        }

        if (type === 'read') {
            const length = msg.length;
            const buf = new Uint8Array(length);
            const bytesRead = entry.accessHandle.read(buf, { at: msg.position });
            const out = bytesRead === length ? buf.buffer : buf.slice(0, bytesRead).buffer;
            self.postMessage({ id, ok: true, data: out }, [out]);
            return;
        }

        if (type === 'flush') {
            entry.accessHandle.flush();
            self.postMessage({ id, ok: true });
            return;
        }

        if (type === 'close') {
            handles.delete(handleId);
            let size = null;
            let closeError = null;
            try {
                entry.accessHandle.flush();
            } catch (err) {
                closeError = err;
            }
            try {
                if (typeof entry.accessHandle.getSize === 'function') {
                    size = entry.accessHandle.getSize();
                }
            } catch (_) {}
            try {
                entry.accessHandle.close();
            } catch (err) {
                if (!closeError) closeError = err;
            }
            if (msg.remove) {
                try {
                    await entry.dirHandle.removeEntry(entry.name);
                } catch (_) {}
            }
            if (closeError && !msg.remove) {
                self.postMessage({
                    id,
                    ok: false,
                    error: (closeError && (closeError.message || closeError.name)) || String(closeError)
                });
                return;
            }
            self.postMessage({ id, ok: true, data: { size } });
            return;
        }

        throw new Error(`Unknown OPFS worker message type: ${type}`);
    } catch (err) {
        self.postMessage({
            id,
            ok: false,
            error: (err && (err.message || err.name)) || String(err)
        });
    }
};
