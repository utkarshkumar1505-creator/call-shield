/**
 * Call Shield backend on Netlify Server.
 *
 * Port of src/callshield/server/app.py:
 *   GET  /health       liveness + active detector name
 *   POST /api/score    score an uploaded WAV file, returns the window timeline
 *   WS   /ws/stream    live 16 kHz PCM16LE microphone audio -> per-window states
 *   WS   /twilio       Twilio Media Streams (8 kHz µ-law) -> alerts published per user
 *   WS   /ws/alerts    authenticated alert subscription (?user_id=&token=)
 *
 * Audio is processed in memory only; nothing is written to disk or logged.
 */
import { timingSafeEqual } from 'node:crypto';
import { getWebSockets, onShutdown, upgradeWebSocket } from '@netlify/server';
import {
  FlatnessDetector,
  SessionEngine,
  AlertDecider,
  mulawDecode,
  newStreamDecider,
  toModelRate,
} from './lib/dsp.mjs';
import { decodeWav, WavDecodeError } from './lib/wav.mjs';

const env = (name, fallback) => {
  const raw = process.env[name];
  const value = raw === undefined || raw === '' ? NaN : Number(raw);
  return Number.isFinite(value) ? value : fallback;
};

const settings = {
  MAX_UPLOAD_MB: env('MAX_UPLOAD_MB', 25),
  MAX_FRAME_BYTES: env('MAX_FRAME_BYTES', 65536),
  MAX_SESSION_SECONDS: env('MAX_SESSION_SECONDS', 1800),
  MAX_SESSIONS: env('MAX_SESSIONS', 100),
};

const detector = new FlatnessDetector();
const activeSessions = new Set();
const alertSubscribers = new Map(); // user_id -> Set<WebSocket>

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': '*',
};

const json = (body, status = 200) =>
  Response.json(body, { status, headers: { ...CORS_HEADERS, 'Cache-Control': 'no-store' } });
const fail = (status, detail) => json({ detail }, status);

// ---------------------------------------------------------------------------
// HTTP routes
// ---------------------------------------------------------------------------

async function scoreUpload(req) {
  const maxBytes = settings.MAX_UPLOAD_MB * 1024 * 1024;
  const declared = Number(req.headers.get('content-length') || 0);
  if (declared > maxBytes + 64 * 1024) {
    return fail(413, `File exceeds maximum allowed size of ${settings.MAX_UPLOAD_MB} MB`);
  }

  let form;
  try {
    form = await req.formData();
  } catch {
    return fail(422, 'Expected multipart/form-data with a "file" field.');
  }
  const file = form.get('file');
  if (!file || typeof file === 'string') {
    return fail(422, 'Missing "file" upload field.');
  }

  const name = (file.name || '').toLowerCase();
  const type = (file.type || '').toLowerCase();
  if (!(name.endsWith('.wav') || type.includes('wav') || type.includes('audio'))) {
    return fail(415, 'Unsupported audio format. Only WAV format is currently supported.');
  }
  if (file.size > maxBytes) {
    return fail(413, `File exceeds maximum allowed size of ${settings.MAX_UPLOAD_MB} MB`);
  }

  let decoded;
  try {
    decoded = decodeWav(new Uint8Array(await file.arrayBuffer()));
  } catch (err) {
    const msg = err instanceof WavDecodeError ? err.message : 'Unreadable WAV data.';
    return fail(415, `Failed to decode WAV audio: ${msg}`);
  }

  const samples = toModelRate(decoded.samples, decoded.sampleRate);
  const engine = new SessionEngine({ detector, decider: newStreamDecider() });
  const timeline = engine.feed(samples).map(({ t, score, level }) => ({ t, score, level }));
  return json({ timeline });
}

// ---------------------------------------------------------------------------
// WebSocket helpers
// ---------------------------------------------------------------------------

async function messageBytes(data) {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (typeof Blob !== 'undefined' && data instanceof Blob) return new Uint8Array(await data.arrayBuffer());
  return null;
}

/** Accepts a WebSocket, tracks it, and processes messages strictly in order. */
function acceptSocket(req, onMessage, onClose) {
  const { socket, response } = upgradeWebSocket(req, { idleTimeout: 30 });
  socket.binaryType = 'arraybuffer';
  const startedAt = Date.now();
  let chain = Promise.resolve();
  let closed = false;

  const close = (code, reason) => {
    if (closed) return;
    closed = true;
    try {
      socket.close(code, reason);
    } catch {
      // already closing
    }
  };

  activeSessions.add(socket);
  socket.addEventListener('message', (event) => {
    chain = chain
      .then(async () => {
        if (closed) return;
        if (Date.now() - startedAt > settings.MAX_SESSION_SECONDS * 1000) {
          close(1008, 'Session duration exceeded');
          return;
        }
        await onMessage(event.data, close);
      })
      .catch((err) => {
        console.error('[callshield] socket handler error:', err?.message ?? err);
        close(1011, 'Internal error');
      });
  });
  socket.addEventListener('close', () => {
    closed = true;
    activeSessions.delete(socket);
    onClose?.();
  });
  return { socket, response, close };
}

function rejectBusy(req) {
  const { response, close } = acceptSocket(req, () => {});
  queueMicrotask(() => close(1013, 'Maximum active sessions reached'));
  return response;
}

// ---------------------------------------------------------------------------
// WebSocket routes
// ---------------------------------------------------------------------------

function streamSocket(req) {
  const engine = new SessionEngine({ detector, decider: newStreamDecider() });
  const { socket, response } = acceptSocket(req, async (data, close) => {
    const bytes = await messageBytes(data);
    if (!bytes || bytes.length === 0) return;
    if (bytes.length > settings.MAX_FRAME_BYTES) {
      close(1008, 'Frame size exceeds maximum allowed bytes');
      return;
    }
    const count = bytes.length >> 1;
    const view = new DataView(bytes.buffer, bytes.byteOffset, count * 2);
    const samples = new Float32Array(count);
    for (let i = 0; i < count; i++) samples[i] = view.getInt16(i * 2, true) / 32768;
    for (const state of engine.feed(samples)) socket.send(JSON.stringify(state));
  });
  return response;
}

function publishAlert(userId, payload) {
  const subs = alertSubscribers.get(userId);
  if (!subs) return;
  const text = JSON.stringify(payload);
  for (const sub of subs) {
    try {
      sub.send(text);
    } catch {
      // subscriber went away; cleaned up on close
    }
  }
}

function twilioSocket(req) {
  let userId = 'default_user';
  const engine = new SessionEngine({
    detector,
    decider: new AlertDecider({ thr: 0, k: 4, n: 6 }),
    sampleRateIn: 8000,
  });
  const { response } = acceptSocket(req, async (data, close) => {
    const text = typeof data === 'string' ? data : new TextDecoder().decode(await messageBytes(data));
    let event;
    try {
      event = JSON.parse(text);
    } catch {
      close(1008, 'Malformed JSON');
      return;
    }
    if (event?.event === 'start') {
      const custom = event.start?.customParameters ?? {};
      if (custom.user_id !== undefined) userId = String(custom.user_id);
    } else if (event?.event === 'media') {
      const payload = event.media?.payload;
      if (!payload) return;
      const raw = Buffer.from(String(payload), 'base64');
      if (raw.length > settings.MAX_FRAME_BYTES) {
        close(1008, 'Frame size exceeds maximum allowed bytes');
        return;
      }
      for (const state of engine.feed(mulawDecode(raw))) {
        const alert = state.level === 'ALERT';
        publishAlert(userId, {
          ...state,
          alert,
          message: alert
            ? 'This voice may be AI-generated. Hang up and call back on a number you know.'
            : 'Voice analysis in progress.',
        });
      }
    } else if (event?.event === 'stop') {
      close(1000, 'Stream stopped');
    }
  });
  return response;
}

function tokenMatches(provided) {
  const expected = process.env.CALLSHIELD_TOKEN;
  if (!expected || !provided) return false;
  const a = Buffer.from(String(provided));
  const b = Buffer.from(expected);
  return a.length === b.length && timingSafeEqual(a, b);
}

function alertsSocket(req, url) {
  const userId = url.searchParams.get('user_id');
  const token = url.searchParams.get('token');
  if (!userId || !tokenMatches(token)) {
    const { response, close } = acceptSocket(req, () => {});
    queueMicrotask(() => close(4401, 'Unauthorized'));
    return response;
  }
  let subscribed;
  const { socket, response } = acceptSocket(
    req,
    () => {}, // keep-alive pings from the client are ignored
    () => {
      const subs = alertSubscribers.get(userId);
      subs?.delete(subscribed);
      if (subs && subs.size === 0) alertSubscribers.delete(userId);
    },
  );
  subscribed = socket;
  if (!alertSubscribers.has(userId)) alertSubscribers.set(userId, new Set());
  alertSubscribers.get(userId).add(socket);
  return response;
}

// ---------------------------------------------------------------------------
// Entry
// ---------------------------------------------------------------------------

onShutdown(async ({ drained }) => {
  for (const s of getWebSockets()) {
    try {
      s.close(1012, 'Server restarting');
    } catch {
      // ignore
    }
  }
  await drained;
});

export default async (req) => {
  const url = new URL(req.url);
  const path = url.pathname.replace(/\/+$/, '') || '/';
  const isUpgrade = (req.headers.get('upgrade') || '').toLowerCase() === 'websocket';

  if (isUpgrade) {
    if (!['/ws/stream', '/twilio', '/ws/alerts'].includes(path)) {
      return new Response('Not found', { status: 404 });
    }
    if (activeSessions.size >= settings.MAX_SESSIONS) return rejectBusy(req);
    if (path === '/ws/stream') return streamSocket(req);
    if (path === '/twilio') return twilioSocket(req);
    return alertsSocket(req, url);
  }

  if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS_HEADERS });

  if (path === '/health' || path === '/api/health') {
    return json({ status: 'ok', detector: detector.name });
  }
  if (path === '/api/score') {
    if (req.method !== 'POST') return fail(405, 'Method Not Allowed');
    return scoreUpload(req);
  }
  if (path.startsWith('/ws/') || path === '/twilio') {
    return fail(426, 'This endpoint requires a WebSocket connection.');
  }
  return fail(404, 'Not Found');
};

export const config = {
  path: ['/api/*', '/ws/*', '/twilio', '/health'],
};
