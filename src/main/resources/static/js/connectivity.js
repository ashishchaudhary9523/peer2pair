/**
 * connectivity.js - Adaptive connectivity & diagnostics for OmniDrop.
 * Every metric is measured at runtime from WebRTC/WebSocket events; no fabricated
 * latency, loss, route classification, or success states.
 * Contains no secrets, file contents, or IP addresses in exported diagnostics.
 */
(function (global) {
    'use strict';

    const MAX_LOG_ENTRIES = 120;
    const MAX_PING_WINDOW = 40;

    const EXPLANATIONS = Object.freeze({
        'NO_WEBRTC': 'This browser does not expose RTCPeerConnection (WebRTC). Use a current Chrome, Edge, Firefox, or Safari over HTTPS/localhost.',
        'NO_SECURE_CONTEXT': 'Web Crypto / WebRTC require HTTPS or localhost. Open the share link over HTTPS.',
        'NO_ICE_SERVERS': 'No STUN or TURN server is configured. Direct connections work only on the same LAN or when both peers have public addresses.',
        'NO_TURN_RELAY': 'STUN is configured but no TURN relay is available. Peers behind symmetric NAT or restrictive firewalls may fail to connect.',
        'ICE_FAILED': 'WebRTC ICE negotiation failed. Check network/firewall settings or configure a TURN relay (see COTURN-SETUP.md).',
        'ICE_DISCONNECTED': 'The peer path dropped temporarily. OmniDrop will keep requesting missing chunks until the connection recovers.',
        'SIGNALING_CLOSED': 'The signaling WebSocket closed. Reconnecting automatically with backoff; completed chunks are preserved.',
        'SIGNALING_EXHAUSTED': 'Signaling could not reconnect after multiple attempts. Check whether the signaling server is reachable and press Retry.',
        'SIGNALING_ORIGIN': 'Signaling rejected the browser Origin. Open the page from the same host as the signaling server.',
        'ROOM_AUTH': 'Room authorization failed. Re-copy the full Share Link or the 256-bit Decryption Key (the 6-character code alone cannot join).',
        'TURN_EXPIRED': 'Short-lived TURN credentials expired. Reconnect or reload to fetch fresh credentials from /api/ice-config.',
        'DATA_STALLED': 'The data channel has not delivered chunks recently; retrying from other available peers.',
        'OFFLINE': 'The browser reports no network connection. Wait for connectivity to return; the transfer will resume from completed chunks.',
        'UNKNOWN': 'Connectivity problem detected. Open Diagnostics for measured details.'
    });

    function explainFailure(code, detail) {
        const base = EXPLANATIONS[code] || EXPLANATIONS.UNKNOWN;
        return detail ? `${base} (${detail})` : base;
    }

    function classifyCandidate(candidate) {
        if (!candidate) return 'unknown';
        const str = typeof candidate === 'string' ? candidate : (candidate.candidate || '');
        if (/\btyp relay\b/.test(str)) return 'relay';
        if (/\btyp srflx\b/.test(str) || /\btyp prflx\b/.test(str)) return 'srflx';
        if (/\btyp host\b/.test(str)) return 'host';
        return 'other';
    }

    function createIceDiagnostics(onUpdate) {
        const state = {
            startedAt: Date.now(),
            gatheringMs: null,
            gatheringState: 'new',
            connectionState: 'new',
            iceConnectionState: 'new',
            candidates: { host: 0, srflx: 0, relay: 0, other: 0 },
            failureReason: null
        };
        const emit = () => {
            if (typeof onUpdate === 'function') onUpdate(snapshot());
        };
        function snapshot() {
            return {
                gatheringMs: state.gatheringMs,
                gatheringState: state.gatheringState,
                connectionState: state.connectionState,
                iceConnectionState: state.iceConnectionState,
                candidates: { ...state.candidates },
                failureReason: state.failureReason
            };
        }
        function attach(pc) {
            if (!pc) return snapshot();
            state.startedAt = Date.now();
            pc.onicecandidate = (prev => (e) => {
                if (prev) { try { prev.call(pc, e); } catch (_) {} }
                if (e && e.candidate) {
                    const type = classifyCandidate(e.candidate);
                    state.candidates[type] = (state.candidates[type] || 0) + 1;
                } else if (e) {
                    state.gatheringMs = Date.now() - state.startedAt;
                }
                emit();
            })(pc.onicecandidate);
            pc.onicegatheringstatechange = (prev => (e) => {
                if (prev) { try { prev.call(pc, e); } catch (_) {} }
                state.gatheringState = pc.iceGatheringState || 'unknown';
                if (state.gatheringState === 'complete' && state.gatheringMs === null) {
                    state.gatheringMs = Date.now() - state.startedAt;
                }
                emit();
            })(pc.onicegatheringstatechange);
            pc.oniceconnectionstatechange = (prev => (e) => {
                if (prev) { try { prev.call(pc, e); } catch (_) {} }
                state.iceConnectionState = pc.iceConnectionState || 'unknown';
                if (state.iceConnectionState === 'failed') {
                    state.failureReason = explainFailure('ICE_FAILED');
                } else if (state.iceConnectionState === 'disconnected') {
                    state.failureReason = explainFailure('ICE_DISCONNECTED');
                } else if (['connected', 'completed'].includes(state.iceConnectionState)) {
                    state.failureReason = null;
                }
                emit();
            })(pc.oniceconnectionstatechange);
            return snapshot();
        }
        return { attach, snapshot };
    }

    function createQualityTracker() {
        let sentSeq = 0;
        const sent = []; // { seq, sentAt, rttMs }
        const received = new Set();
        let ewmaRttMs = null;
        let pathType = 'Inspecting';
        let bytesReceived = 0;
        let windowStart = Date.now();
        let bytesPerSec = 0;

        return {
            nextPingId() {
                return ++sentSeq;
            },
            observePingSent(seq, now) {
                sent.push({ seq, sentAt: now === undefined ? Date.now() : now, rttMs: null });
                while (sent.length > MAX_PING_WINDOW) sent.shift();
            },
            observePong(seq, now) {
                const timestamp = now === undefined ? Date.now() : now;
                received.add(seq);
                const entry = sent.find((s) => s.seq === seq);
                if (entry && entry.rttMs === null) {
                    const rtt = Math.max(0, timestamp - entry.sentAt);
                    entry.rttMs = rtt;
                    ewmaRttMs = ewmaRttMs === null ? rtt : Math.round(ewmaRttMs * 0.7 + rtt * 0.3);
                    return rtt;
                }
                return null;
            },
            observeBytes(bytes, now) {
                const timestamp = now === undefined ? Date.now() : now;
                if (timestamp < windowStart) windowStart = timestamp;
                bytesReceived += Math.max(0, bytes || 0);
                const elapsed = (timestamp - windowStart) / 1000;
                if (elapsed >= 2) {
                    bytesPerSec = Math.round(bytesReceived / elapsed);
                    bytesReceived = 0;
                    windowStart = timestamp;
                }
                return bytesPerSec;
            },
            setPathType(type) {
                pathType = type || 'Inspecting';
            },
            snapshot() {
                const measured = sent.filter((s) => s.rttMs !== null);
                const lossPct = sent.length > 0
                    ? Math.round(((sent.length - measured.length) / sent.length) * 1000) / 10
                    : 0;
                return {
                    rttMs: ewmaRttMs,
                    samples: measured.length,
                    pingLossPct: lossPct,
                    bytesPerSec,
                    pathType
                };
            }
        };
    }

    function createDiagnosticLog(maxEntries) {
        const limit = maxEntries || MAX_LOG_ENTRIES;
        const entries = [];
        return {
            add(level, category, message, details) {
                entries.push({
                    at: new Date().toISOString(),
                    level: level || 'info',
                    category: category || 'general',
                    message: String(message || '').slice(0, 300),
                    details: details && typeof details === 'object' ? sanitizeDetails(details) : undefined
                });
                while (entries.length > limit) entries.shift();
            },
            list() {
                return entries.slice();
            },
            clear() {
                entries.length = 0;
            }
        };
    }

    /** Never include secrets, tokens, raw ICE candidate strings, or file bytes. */
    function sanitizeDetails(obj) {
        const out = {};
        const blocked = /key|secret|token|password|credential|candidate|sdp|authorization|filename/i;
        for (const [k, v] of Object.entries(obj)) {
            if (blocked.test(k)) continue;
            if (typeof v === 'number' || typeof v === 'boolean' || typeof v === 'string') {
                out[k] = typeof v === 'string' ? v.slice(0, 120) : v;
            }
        }
        return out;
    }

    function compileReport(ctx) {
        const {
            mode = 'signaling',
            serverConfig = {},
            wsState = 'closed',
            signalingStatus = '',
            peers = [],
            ice = null,
            quality = null,
            route = null,
            log = []
        } = ctx || {};
        const ts = new Date().toISOString();
        const problems = [];
        if (mode === 'signaling') {
            if (!serverConfig.stunConfigured && !serverConfig.turnConfigured) {
                problems.push(explainFailure('NO_ICE_SERVERS'));
            } else if (!serverConfig.turnConfigured) {
                problems.push(explainFailure('NO_TURN_RELAY'));
            }
            if (wsState !== 'open') {
                problems.push(explainFailure(signalingStatus.includes('multiple attempts') ? 'SIGNALING_EXHAUSTED' : 'SIGNALING_CLOSED'));
            }
            if (ice && ice.failureReason && !problems.includes(ice.failureReason)) {
                problems.push(ice.failureReason);
            }
        }
        return {
            reportVersion: '1.0',
            generatedAt: ts,
            mode,
            serverConfig: {
                stunConfigured: !!serverConfig.stunConfigured,
                turnConfigured: !!serverConfig.turnConfigured,
                turnEphemeral: !!serverConfig.turnEphemeral,
                turnCredentialTtlSeconds: serverConfig.turnCredentialTtlSeconds ?? null
            },
            signaling: { state: wsState, status: signalingStatus.slice(0, 200) },
            peers: peers.map((p) => ({
                id: (p.peerId || '').slice(0, 6),
                role: p.role,
                pathType: p.pathType,
                rttMs: p.rttMs ?? null,
                pingLossPct: p.pingLossPct ?? null,
                failureCount: p.failureCount || 0,
                dataChannelState: p.dc ? p.dc.readyState : 'closed'
            })),
            iceGathering: ice,
            measuredQuality: quality,
            routeDecision: route,
            problems,
            log: log.slice(-40)
        };
    }

    function formatLatency(ms) {
        return typeof ms === 'number' && Number.isFinite(ms) ? `${Math.round(ms)} ms` : '—';
    }

    function formatLoss(pct) {
        return typeof pct === 'number' && Number.isFinite(pct) ? `${pct.toFixed(1)}%` : '—';
    }

    global.Connectivity = {
        MAX_LOG_ENTRIES,
        EXPLANATIONS,
        explainFailure,
        classifyCandidate,
        createIceDiagnostics,
        createQualityTracker,
        createDiagnosticLog,
        sanitizeDetails,
        compileReport,
        formatLatency,
        formatLoss
    };
})(typeof globalThis !== 'undefined' ? globalThis : (typeof window !== 'undefined' ? window : this));
