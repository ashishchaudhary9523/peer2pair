/**
 * transfer-queue.js - Small pure helpers for queued file batches and storage hygiene.
 */
(function (global) {
    'use strict';

    const MAX_ACTIVE_TRANSFERS = 1;
    const DEFAULT_TTL_MS = 24 * 60 * 60 * 1000;
    const MAX_JOURNAL_ENTRIES = 40;
    const SKIP_COMPRESSION_EXTENSIONS = /\.(?:7z|aac|avif|br|bz2|flac|gif|gz|heic|jpe?g|m4a|mkv|mov|mp3|mp4|ogg|png|rar|webm|webp|xz|zip|zst)$/i;
    let queueId = 0;

    function findDuplicate(files, candidate) {
        const name = String(candidate && (candidate.name || candidate.fileName) || '').toLowerCase();
        const size = candidate && (candidate.size ?? candidate.originalSize);
        if (!name || typeof size !== 'number') return null;
        for (const file of files || []) {
            const existingName = String(file && (file.name || file.fileName) || '').toLowerCase();
            const existingSize = file && (file.size ?? file.originalSize);
            if (name !== existingName || size !== existingSize) continue;
            const hash = candidate.sha256 || candidate.hash;
            const existingHash = file.sha256 || file.hash;
            if (hash && existingHash && String(hash).toLowerCase() !== String(existingHash).toLowerCase()) continue;
            return { file, certainty: hash && existingHash ? 'exact' : 'possible' };
        }
        return null;
    }

    function removeQueuedFile(items, target) {
        return items
            .map((item) => ({ ...item, files: item.files.filter((file) => file !== target) }))
            .filter((item) => item.files.length > 0);
    }

    function addBatch(items, files, duplicatePolicy) {
        let queue = (items || []).slice();
        const accepted = [];
        const duplicates = [];
        const skipped = [];
        const policy = ['warn', 'skip', 'replace'].includes(duplicatePolicy) ? duplicatePolicy : 'warn';

        for (const file of files || []) {
            const existingFiles = queue.flatMap((item) => item.files).concat(accepted);
            const duplicate = findDuplicate(existingFiles, file);
            if (duplicate) {
                duplicates.push({ candidate: file, existing: duplicate.file, certainty: duplicate.certainty });
                if (policy === 'skip') {
                    skipped.push(file);
                    continue;
                }
                if (policy === 'replace') {
                    queue = removeQueuedFile(queue, duplicate.file);
                    const acceptedIndex = accepted.indexOf(duplicate.file);
                    if (acceptedIndex !== -1) accepted.splice(acceptedIndex, 1);
                }
            }
            accepted.push(file);
        }

        let batch = null;
        if (accepted.length > 0) {
            batch = {
                id: `queue-${Date.now()}-${++queueId}`,
                files: accepted,
                paused: false,
                status: 'queued'
            };
            queue.push(batch);
        }
        return { queue, batch, duplicates, skipped };
    }

    function moveItem(items, id, offset) {
        const queue = (items || []).slice();
        const from = queue.findIndex((item) => item.id === id);
        if (from < 0) return queue;
        const to = Math.max(0, Math.min(queue.length - 1, from + offset));
        if (to === from) return queue;
        const [item] = queue.splice(from, 1);
        queue.splice(to, 0, item);
        return queue;
    }

    function getRunnableItems(items, activeCount, maxActive, queuePaused) {
        if (queuePaused) return [];
        const slots = Math.max(0, Math.min(MAX_ACTIVE_TRANSFERS, maxActive || MAX_ACTIVE_TRANSFERS) - (activeCount || 0));
        if (!slots) return [];
        return (items || []).filter((item) => item.status === 'queued' && !item.paused).slice(0, slots);
    }

    function isCompressionEligible(fileName, mimeType) {
        const name = String(fileName || '');
        const type = String(mimeType || '').toLowerCase();
        if (/^(image|audio|video)\//.test(type) || SKIP_COMPRESSION_EXTENSIONS.test(name)) return false;
        return true;
    }

    function planExpiredCleanup(records, files, now, activeNames, ttlMs, maxEntries) {
        const timestamp = now || Date.now();
        const ttl = ttlMs || DEFAULT_TTL_MS;
        const max = maxEntries || MAX_JOURNAL_ENTRIES;
        const removable = new Set((records || [])
            .filter((record) => record.state === 'CANCELLED'
                || (record.expiresAt && record.expiresAt <= timestamp)
                || (record.completedAt && record.completedAt <= timestamp - ttl))
            .map((record) => record.transferId));
        const oldestFirst = (records || []).slice().sort((a, b) => (a.updatedAt || 0) - (b.updatedAt || 0));
        while (oldestFirst.length > max) removable.add(oldestFirst.shift().transferId);

        const removeNames = new Set();
        for (const record of records || []) {
            if (!removable.has(record.transferId)) continue;
            if (record.opfsName) removeNames.add(record.opfsName);
            if (record.encCacheName) removeNames.add(record.encCacheName);
        }
        const active = new Set(activeNames || []);
        const removedFiles = (files || [])
            .filter((file) => !active.has(file.name)
                && (removeNames.has(file.name) || (file.lastModified && timestamp - file.lastModified > ttl)))
            .map((file) => file.name);
        return {
            removedRecords: Array.from(removable),
            removedFiles: Array.from(new Set(removedFiles))
        };
    }

    global.TransferQueue = {
        MAX_ACTIVE_TRANSFERS,
        DEFAULT_TTL_MS,
        findDuplicate,
        addBatch,
        moveItem,
        getRunnableItems,
        isCompressionEligible,
        planExpiredCleanup
    };
})(typeof globalThis !== 'undefined' ? globalThis : (typeof window !== 'undefined' ? window : this));
