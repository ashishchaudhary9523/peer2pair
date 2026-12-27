importScripts('sha256-stream.js');

const SALT = 'omnidrop-v1-salt';
const INFO = 'omnidrop-v1-aes256gcm';

let cachedKey = null;
let cachedBaseIV = null;
let hashStream = null;

self.onmessage = async (e) => {
    const { type, payload } = e.data || {};

    if (type === 'init') {
        try {
            cachedKey = await deriveKey(payload.secretBase64);
            cachedBaseIV = new Uint8Array(payload.baseIV);
            self.postMessage({ type: 'ready' });
        } catch (err) {
            self.postMessage({ type: 'error', payload: { index: null, requestId: null, message: formatError(err) } });
        }
        return;
    }

    if (type === 'decrypt-chunk') {
        const { chunk, index, expectedHash, requestId } = payload;
        try {
            if (!cachedKey || !cachedBaseIV) {
                throw new Error('Crypto worker not initialized.');
            }
            const decrypted = await decryptChunk(chunk, index, cachedKey, cachedBaseIV);
            if (expectedHash) {
                const actualHash = toHex(await crypto.subtle.digest('SHA-256', decrypted));
                if (actualHash !== expectedHash.toLowerCase()) {
                    throw new Error(`SHA-256 mismatch on chunk ${index}`);
                }
            }
            self.postMessage(
                { type: 'chunk-decrypted', payload: { decrypted, index, requestId: requestId ?? null } },
                [decrypted]
            );
        } catch (err) {
            self.postMessage({
                type: 'error',
                payload: { index, requestId: requestId ?? null, message: formatError(err) }
            });
        }
        return;
    }

    if (type === 'encrypt-chunk') {
        const { chunk, index, requestId } = payload;
        try {
            if (!cachedKey || !cachedBaseIV) {
                throw new Error('Crypto worker not initialized.');
            }
            const hash = toHex(await crypto.subtle.digest('SHA-256', chunk));
            const encrypted = await encryptChunk(chunk, index, cachedKey, cachedBaseIV);
            self.postMessage(
                { type: 'chunk-encrypted', payload: { encrypted, hash, index, requestId: requestId ?? null } },
                [encrypted]
            );
        } catch (err) {
            self.postMessage({
                type: 'error',
                payload: { index, requestId: requestId ?? null, message: formatError(err) }
            });
        }
        return;
    }

    if (type === 'hash-init') {
        hashStream = new self.Sha256Stream();
        self.postMessage({ type: 'hash-ready', payload: { requestId: payload?.requestId ?? null } });
        return;
    }

    if (type === 'hash-update') {
        try {
            if (!hashStream) throw new Error('Hash stream not initialized.');
            hashStream.update(new Uint8Array(payload.bytes));
            self.postMessage({ type: 'hash-progress', payload: { requestId: payload.requestId ?? null } });
        } catch (err) {
            self.postMessage({
                type: 'error',
                payload: { index: null, requestId: payload?.requestId ?? null, message: formatError(err) }
            });
        }
        return;
    }

    if (type === 'hash-final') {
        try {
            if (!hashStream) throw new Error('Hash stream not initialized.');
            const hash = hashStream.hex();
            hashStream = null;
            self.postMessage({ type: 'hash-result', payload: { hash, requestId: payload?.requestId ?? null } });
        } catch (err) {
            self.postMessage({
                type: 'error',
                payload: { index: null, requestId: payload?.requestId ?? null, message: formatError(err) }
            });
        }
    }
};

function decodeBase64Url(secretBase64) {
    const normalized = secretBase64.trim().replace(/-/g, '+').replace(/_/g, '/');
    const padded = normalized + '='.repeat((4 - (normalized.length % 4)) % 4);
    return Uint8Array.from(atob(padded), (c) => c.charCodeAt(0));
}

function toHex(buffer) {
    return Array.from(new Uint8Array(buffer))
        .map((b) => b.toString(16).padStart(2, '0'))
        .join('');
}

function formatError(err) {
    return (err && (err.message || err.name)) ? (err.message || err.name) : String(err);
}

async function deriveKey(secretBase64) {
    const ikm = decodeBase64Url(secretBase64);
    const saltBytes = new TextEncoder().encode(SALT);
    const infoBytes = new TextEncoder().encode(INFO);

    const masterKey = await crypto.subtle.importKey('raw', ikm, 'HKDF', false, ['deriveKey']);
    return crypto.subtle.deriveKey(
        { name: 'HKDF', salt: saltBytes, info: infoBytes, hash: 'SHA-256' },
        masterKey,
        { name: 'AES-GCM', length: 256 },
        false,
        ['encrypt', 'decrypt']
    );
}

function buildChunkParams(index, baseIV) {
    const chunkIV = new Uint8Array(baseIV);
    const indexData = new DataView(new ArrayBuffer(8));
    indexData.setBigUint64(0, BigInt(index), false);
    const indexBytes = new Uint8Array(indexData.buffer);

    for (let i = 0; i < 8; i++) {
        chunkIV[4 + i] ^= indexBytes[i];
    }

    const aad = new DataView(new ArrayBuffer(4));
    aad.setInt32(0, index, false);

    return { chunkIV, aad: aad.buffer };
}

async function decryptChunk(ciphertext, index, aesKey, baseIV) {
    const { chunkIV, aad } = buildChunkParams(index, baseIV);
    return crypto.subtle.decrypt(
        { name: 'AES-GCM', iv: chunkIV, additionalData: aad, tagLength: 128 },
        aesKey,
        ciphertext
    );
}

async function encryptChunk(plaintext, index, aesKey, baseIV) {
    const { chunkIV, aad } = buildChunkParams(index, baseIV);
    return crypto.subtle.encrypt(
        { name: 'AES-GCM', iv: chunkIV, additionalData: aad, tagLength: 128 },
        aesKey,
        plaintext
    );
}
