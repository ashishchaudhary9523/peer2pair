/**
 * Pure-JS harness runnable with JavaScriptCore (macOS) or Node.js (no browser required).
 * Tests incremental SHA-256, connectivity diagnostics, and transfer intelligence helpers.
 */
var fs = typeof require === 'function' ? require('fs') : null;
function loadJs(path) {
    if (fs) {
        (0, eval)(fs.readFileSync(path, 'utf8'));
    } else if (typeof load === 'function') {
        load(path);
    } else {
        throw new Error('No JS file loader available');
    }
}
function assert(cond, msg) {
    if (!cond) throw new Error('ASSERT FAILED: ' + msg);
}
function assertEq(actual, expected, msg) {
    if (actual !== expected) throw new Error('ASSERT FAILED: ' + msg + ' (got ' + actual + ', expected ' + expected + ')');
}

loadJs('src/main/resources/static/js/sha256-stream.js');
loadJs('src/main/resources/static/js/connectivity.js');
loadJs('src/main/resources/static/js/transfer-intel.js');
loadJs('src/main/resources/static/js/transfer-queue.js');

// 1. SHA-256 streaming vectors (including irregular slice boundaries)
var vectors = {
    0: 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
    1: 'e7cf46a078fed4fafd0b5e3aff144802b853f8ae459a4f0c14add3314b7cc3a6',
    55: '2900465fcb533e05a158fd2b3be0e5e3b03740d83060aa3580e0d98a96bf2384',
    56: '31454ff48ef36af2f08fd511bdc37d9d5855ac23e992e5ff5445cb6b7674a674',
    64: '94eb5de4943613fd048dc93393ab06877405faa39c11f53e9386083339833e7e',
    65: 'fc518669b6eb4b4dd91827ecacef86689c725bd5bab888fd3b26dbb196eec954',
    100000: '9fa23337b39dbf9829b4b9a9d947bcac2e7cc4c5e94941330c733dbd4738718e',
    1500000: '16065f6dcdd16c877db200ed9c35f56898537fab73c1c41cb4ed309c1ba0abe2'
};
for (var nStr in vectors) {
    var n = parseInt(nStr, 10);
    var data = new Uint8Array(n);
    for (var i = 0; i < n; i++) data[i] = (i * 37 + 11) % 256;
    var h = new Sha256Stream();
    var off = 0, slice = 777;
    while (off < n) {
        var end = Math.min(n, off + slice);
        h.update(data.subarray(off, end));
        off = end;
        slice = (slice * 7) % 1301 + 13;
    }
    assertEq(h.hex(), vectors[nStr], 'SHA-256 vector ' + n);
}

// 2. Connectivity explanations & candidate classification
var C = globalThis.Connectivity;
assert(C.explainFailure('NO_TURN_RELAY').indexOf('TURN') >= 0, 'NO_TURN_RELAY explanation');
assert(C.explainFailure('ROOM_AUTH').indexOf('256-bit') >= 0, 'ROOM_AUTH requires 256-bit key');
assertEq(C.classifyCandidate('candidate:1 1 udp 2122260223 192.168.0.2 51234 typ host'), 'host', 'host candidate');
assertEq(C.classifyCandidate('candidate:2 1 udp 1686052607 203.0.113.5 51234 typ srflx'), 'srflx', 'srflx candidate');
assertEq(C.classifyCandidate('candidate:3 1 udp 41819902 203.0.113.9 51234 typ relay'), 'relay', 'relay candidate');

// 3. Measured ping RTT / loss / throughput
var q = C.createQualityTracker();
assertEq(q.snapshot().rttMs, null, 'no RTT before pong');
q.observePingSent(1, 1000);
q.observePingSent(2, 3000);
q.observePingSent(3, 5000);
assertEq(q.observePong(1, 1040), 40, 'first RTT 40ms');
assertEq(q.observePong(2, 3090), 90, 'second RTT 90ms');
assertEq(q.snapshot().samples, 2, 'two RTT samples');
assertEq(q.snapshot().pingLossPct, 33.3, 'one of three pings missing');
var t0 = Date.now();
q.observeBytes(200000, t0 - 10);
assertEq(q.observeBytes(200000, t0 + 1990), 200000, 'throughput over 2s');

// 4. Diagnostic log redaction & report compilation
var log = C.createDiagnosticLog(5);
log.add('warn', 'signaling', 'Signaling closed', {
    key: 'SECRET',
    secretBase64: 'ABC',
    token: 'BEARER',
    sdp: 'v=0...',
    code: 1006,
    reason: 'timeout'
});
assertEq(JSON.stringify(log.list()).indexOf('SECRET'), -1, 'redacts key');
assertEq(JSON.stringify(log.list()).indexOf('BEARER'), -1, 'redacts token');
assert(log.list()[0].details.code === 1006, 'keeps safe numeric detail');
var report = C.compileReport({
    mode: 'signaling',
    serverConfig: { stunConfigured: false, turnConfigured: false },
    wsState: 'closed',
    peers: [{ peerId: 'abcdef123456', role: 'receiver', pathType: 'Direct', rttMs: 42 }],
    log: log.list()
});
assertEq(report.problems.length, 2, 'reports missing ICE + signaling closed');
assertEq(report.peers[0].id, 'abcdef', 'short peer id only');
assertEq(JSON.stringify(report).indexOf('SECRET'), -1, 'report has no secrets');

// 5. Transfer Intelligence route decisions, backoff, ETA, proof
var T = globalThis.TransferIntel;
var Q = globalThis.TransferQueue;
var expectedStates = ['QUEUED', 'CONNECTING', 'TRANSFERRING', 'PAUSED', 'RECONNECTING', 'VERIFYING', 'COMPLETED', 'FAILED', 'CANCELLED'];
for (var stateIndex = 0; stateIndex < expectedStates.length; stateIndex++) {
    var stateName = expectedStates[stateIndex];
    assertEq(T.STATES[stateName], stateName, 'explicit transfer state ' + stateName);
}
for (var a = 0; a < 10; a++) {
    var delay = T.computeBackoffMs(a, 1000, 15000);
    assert(delay >= 650 && delay <= 15000, 'backoff within bounds ' + delay);
}
var originalRandom = Math.random;
Math.random = function () { return 0; };
assertEq(T.computeBackoffMs(0, 100, 1000), 65, 'first retry uses jittered base delay');
assertEq(T.computeBackoffMs(1, 100, 1000), 130, 'second retry backs off exponentially');
assertEq(T.computeBackoffMs(8, 100, 1000), 650, 'retry delay respects cap');
Math.random = originalRandom;
assertEq(T.formatEta(1000, 0), '—', 'no ETA without speed');
assertEq(T.formatEta(1000, 100), '10s', 'ETA seconds');
var direct = { dc: { readyState: 'open' }, pathType: 'Direct', rttMs: 25, failureCount: 0 };
var relayed = { dc: { readyState: 'open' }, pathType: 'Relayed', rttMs: 300, failureCount: 1 };
assert(T.computePeerHealthScore(direct) > T.computePeerHealthScore(relayed), 'direct healthier than relayed');
assertEq(T.recommendConcurrency([relayed], 16), 4, 'reduces concurrency on failures');
assertEq(T.recommendConcurrency([direct], 16), 16, 'full concurrency on healthy direct');
var fastPeer = {
    dc: { readyState: 'open' }, pathType: 'Direct', rttMs: 50,
    bytesPerSec: 16 * 1024 * 1024, requestCount: 100, failedRequestCount: 0, timeoutCount: 0
};
var slowPeer = {
    dc: { readyState: 'open' }, pathType: 'Direct', rttMs: 300,
    bytesPerSec: 1024, requestCount: 100, failedRequestCount: 20, timeoutCount: 10
};
assert(T.computePeerHealthScore(fastPeer) > T.computePeerHealthScore(slowPeer), 'throughput, latency, and errors affect peer score');
assertEq(T.recommendConcurrency([fastPeer], 16), 16, 'high bandwidth permits full concurrency');
assert(T.recommendConcurrency([slowPeer], 16) < T.recommendConcurrency([fastPeer], 16), 'bandwidth-aware concurrency adapts per peer');
var oldRandom = Math.random;
Math.random = function () { return 0; };
assertEq(T.selectRarestChunk([
    new Uint8Array([1, 1, 1, 1]),
    new Uint8Array([1, 1, 0, 0]),
    new Uint8Array([1, 0, 0, 0])
], 0, new Uint8Array([1, 1, 1, 1])), 2, 'rarest-first chooses a least-shared chunk');
assertEq(T.selectRarestChunk([
    new Uint8Array([1, 1, 1]),
    new Uint8Array([0, 0, 0])
], 0, new Uint8Array([1, 1, 1])), 0, 'single seeder remains a valid fallback');
Math.random = oldRandom;
assertEq(T.shouldForwardChunks('receiver', false), false, 'receiver forwarding opt-out');
assertEq(T.shouldForwardChunks('receiver', true), true, 'receiver forwarding opt-in');
assertEq(T.shouldForwardChunks('sender', false), true, 'sender still serves original chunks');
var checkedChunk = new Uint8Array([7, 13, 29, 41]);
var checkedHasher = new Sha256Stream();
checkedHasher.update(checkedChunk);
var checkedHash = checkedHasher.hex();
assertEq(T.matchesChunkHash(checkedChunk, checkedHash), true, 'manifest chunk hash accepts intact chunk');
checkedChunk[0] ^= 0xff;
assertEq(T.matchesChunkHash(checkedChunk, checkedHash), false, 'manifest chunk hash rejects poisoned chunk');
var decision = T.evaluateRouteDecision({
    openPeers: [direct, relayed], turnConfigured: true, stunConfigured: true,
    forwardingEnabled: true, chunksFromPeers: 7, concurrency: 8,
    measuredThroughputBytesPerSec: 2 * 1024 * 1024,
    retryCount: 3,
    fallbackReason: 'Signaling reconnected twice.'
});
assert(decision.routeLabel.indexOf('Hybrid') >= 0, 'hybrid route label');
assertEq(decision.averageRttMs, 163, 'route explanation uses measured average RTT');
assertEq(decision.retryCount, 3, 'route explanation includes measured retry count');
var routeExplanation = T.formatRouteExplanation({
    transport: 'webrtc',
    openPeers: [direct, relayed],
    retryCount: 3,
    measuredThroughputBytesPerSec: 2 * 1024 * 1024,
    fallbackReason: 'Signaling reconnected twice.'
});
assert(routeExplanation.indexOf('Hybrid Direct + TURN Relay') >= 0, 'route formatter identifies direct and relay mix');
assert(routeExplanation.indexOf('163 ms') >= 0, 'route formatter includes average RTT');
assert(routeExplanation.indexOf('2.0 MB/s') >= 0, 'route formatter includes measured throughput');
assert(routeExplanation.indexOf('3 retry') >= 0, 'route formatter includes retry count');
assert(routeExplanation.indexOf('Signaling reconnected twice.') >= 0, 'route formatter includes fallback reason');
var lanExplanation = T.formatRouteExplanation({
    transport: 'lan',
    retryCount: 1,
    measuredThroughputBytesPerSec: 4096
});
assert(lanExplanation.indexOf('LAN transfer') === 0, 'route formatter distinguishes LAN delivery');
assert(lanExplanation.indexOf('1 retry') >= 0, 'LAN explanation includes retry count');
assertEq(T.generateTransferProof({
    fileName: 'a.bin', totalSize: 1234, fileSha256: 'a'.repeat(64), status: T.STATES.COMPLETED
}), null, 'receipt is blocked without a successful verification gate');
var proof = T.generateTransferProof({
    transferId: 'transfer-1',
    sessionId: 'session-1',
    fileName: 'bundle',
    totalSize: 1234,
    wireSizeBytes: 1200,
    fileSha256: 'a'.repeat(64),
    verificationMode: 'bundle-and-file-sha256',
    verificationPassed: true,
    transport: 'webrtc-swarm',
    files: [{ fileName: 'a.bin', relativePath: 'folder/a.bin', sizeBytes: 1234, sha256: 'b'.repeat(64) }],
    routeSummary: decision,
    chunksFromSender: 2,
    chunksFromPeers: 1,
    totalChunks: 3,
    retryCount: 3,
    resumedChunks: 0,
    completedAt: Date.UTC(2026, 0, 2)
});
assert(T.isVerifiedReceipt(proof), 'verified receipt passes schema gate');
assertEq(proof.schemaVersion, '2.0', 'receipt schema version');
assertEq(proof.timestampUtc, '2026-01-02T00:00:00.000Z', 'receipt timestamp is UTC');
assertEq(proof.transferId, 'transfer-1', 'receipt transfer ID');
assertEq(proof.sessionId, 'session-1', 'receipt session ID');
assertEq(proof.manifest.files[0].relativePath, 'folder/a.bin', 'receipt preserves relative file path');
assertEq(proof.manifest.files[0].sha256, 'b'.repeat(64), 'receipt includes per-file SHA-256');
assertEq(proof.manifest.bundle.sha256, 'a'.repeat(64), 'receipt includes bundle SHA-256');
assertEq(proof.chunkCounts.retries, 3, 'receipt includes retries');
assert(proof.scopeDisclaimer.indexOf('legal identity, authorship, or who operated the sending device') >= 0, 'receipt includes explicit scope disclaimer');
assert(T.formatTransferReceipt(proof).indexOf(proof.scopeDisclaimer) >= 0, 'text receipt includes the same disclaimer');
assertEq(T.generateTransferProof({
    fileName: 'a.bin', totalSize: 1234, fileSha256: 'a'.repeat(64), verificationPassed: false
}), null, 'receipt is blocked when integrity verification fails');

// 6. File queue, duplicate handling, compression eligibility, and storage expiry planning
var queued = Q.addBatch([], [{ name: 'one.txt', size: 10 }, { name: 'two.txt', size: 20 }], 'warn').queue;
queued = Q.addBatch(queued, [{ name: 'three.txt', size: 30 }], 'warn').queue;
assertEq(Q.moveItem(queued, queued[1].id, -1)[0].files[0].name, 'three.txt', 'queue reorder moves a batch earlier');
assertEq(Q.getRunnableItems(queued, 0, 10, false).length, 1, 'queue active concurrency remains bounded');
assertEq(Q.getRunnableItems(queued, 0, 1, true).length, 0, 'paused queue has no runnable items');
assertEq(Q.getRunnableItems(queued, 1, 1, false).length, 0, 'active transfer consumes the queue slot');
var duplicateTarget = { name: 'same.txt', size: 42, hash: 'a'.repeat(64) };
assertEq(Q.findDuplicate([duplicateTarget], { name: 'SAME.txt', size: 42, hash: 'a'.repeat(64) }).certainty, 'exact', 'duplicate hashes confirm exact matches');
assertEq(Q.findDuplicate([duplicateTarget], { name: 'same.txt', size: 42, hash: 'b'.repeat(64) }), null, 'different hashes distinguish same name and size');
assertEq(Q.findDuplicate([duplicateTarget], { name: 'same.txt', size: 42 }).certainty, 'possible', 'name and size warn when hashes are unavailable');
var duplicateQueue = Q.addBatch([
    { id: 'existing', files: [duplicateTarget], status: 'queued', paused: false }
], [{ name: 'same.txt', size: 42 }], 'skip');
assertEq(duplicateQueue.batch, null, 'skip duplicate policy does not enqueue matching files');
assertEq(duplicateQueue.skipped.length, 1, 'skip policy reports skipped duplicate');
var replacedQueue = Q.addBatch([
    { id: 'existing', files: [duplicateTarget], status: 'queued', paused: false }
], [{ name: 'same.txt', size: 42 }], 'replace');
assertEq(replacedQueue.queue.length, 1, 'replace policy removes the queued duplicate');
assertEq(replacedQueue.queue[0].files[0].name, 'same.txt', 'replace policy queues the replacement');
assertEq(Q.isCompressionEligible('notes.txt', 'text/plain'), true, 'text files are compression eligible');
assertEq(Q.isCompressionEligible('movie.mp4', 'video/mp4'), false, 'video compression is skipped');
assertEq(Q.isCompressionEligible('photo.png', 'application/octet-stream'), false, 'known compressed image extensions are skipped');
var cleanupPlan = Q.planExpiredCleanup([
    { transferId: 'expired', expiresAt: 50, opfsName: 'expired.tmp', updatedAt: 900 },
    { transferId: 'cancelled', state: 'CANCELLED', encCacheName: 'cancelled.tmp', updatedAt: 950 },
    { transferId: 'active', state: 'TRANSFERRING', updatedAt: 990 }
], [
    { name: 'expired.tmp', lastModified: 990 },
    { name: 'cancelled.tmp', lastModified: 990 },
    { name: 'old-orphan.tmp', lastModified: 700 },
    { name: 'recent.tmp', lastModified: 950 }
], 1000, ['cancelled.tmp'], 100, 10);
assertEq(cleanupPlan.removedRecords.indexOf('expired') >= 0, true, 'expired journal record is scheduled for cleanup');
assertEq(cleanupPlan.removedRecords.indexOf('cancelled') >= 0, true, 'cancelled journal record is scheduled for cleanup');
assertEq(cleanupPlan.removedFiles.indexOf('expired.tmp') >= 0, true, 'linked expired OPFS artifact is scheduled for cleanup');
assertEq(cleanupPlan.removedFiles.indexOf('old-orphan.tmp') >= 0, true, 'old unreferenced OPFS artifact expires');
assertEq(cleanupPlan.removedFiles.indexOf('cancelled.tmp'), -1, 'active OPFS artifacts are protected');
assertEq(cleanupPlan.removedFiles.indexOf('recent.tmp'), -1, 'recent unreferenced OPFS artifact is retained');
var cancelledCleanup = Q.planExpiredCleanup([
    { transferId: 'cancelled', state: 'CANCELLED', opfsName: 'cancelled.tmp' }
], [{ name: 'cancelled.tmp', lastModified: 990 }], 1000, [], 100, 10);
assertEq(cancelledCleanup.removedFiles.indexOf('cancelled.tmp') >= 0, true, 'cancelled OPFS artifacts are removed when not active');

console.log('ALL JS DIAGNOSTICS & INTELLIGENCE TESTS PASS');
