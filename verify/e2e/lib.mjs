// Shared helpers for real Socket.IO + HTTP verification against SwiftChat.
import http from 'node:http';
import crypto from 'node:crypto';
import { io } from 'socket.io-client';

export const BASE_URL = process.env.SWIFTCHAT_URL || 'http://127.0.0.1:9000';
export const JWT_SECRET = process.env.JWT_SECRET_KEY || 'verify-jwt-secret-key-2026-12-10-0123456789';

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function uuidLike(seed) {
  // Deterministic-ish stable user ids are fine (USER.user_id is varchar).
  return 'uid-' + crypto.createHash('sha1').update(String(seed)).digest('hex').slice(0, 24);
}

// Mint an HS256 JWT compatible with utils.GenerateToken / GetClaims (dgrijalva/jwt-go).
export function mintJwt({ id, email, name, photo = '' }) {
  const b64url = (obj) => Buffer.from(JSON.stringify(obj)).toString('base64url');
  const header = b64url({ alg: 'HS256', typ: 'JWT' });
  const now = Math.floor(Date.now() / 1000);
  const claims = b64url({
    id,
    user_email: email,
    user_name: name,
    user_photo: photo,
    exp: now + 3600,
    iat: now,
  });
  const sig = crypto.createHmac('sha256', JWT_SECRET).update(`${header}.${claims}`).digest('base64url');
  return `${header}.${claims}.${sig}`;
}

// Minimal JSON HTTP client that manually tracks the connect.sid cookie.
export function httpRequest(method, path, { cookie, body, token, headers = {} } = {}) {
  const url = new URL(BASE_URL + path);
  const payload = body === undefined ? null : Buffer.from(JSON.stringify(body));
  const reqHeaders = { ...headers };
  if (payload) reqHeaders['Content-Type'] = 'application/json';
  if (payload) reqHeaders['Content-Length'] = payload.length;
  if (cookie) reqHeaders['Cookie'] = cookie;
  if (token) reqHeaders['Authorization'] = token; // server expects raw JWT, no Bearer prefix
  return new Promise((resolve, reject) => {
    const req = http.request(
      { hostname: url.hostname, port: url.port, path: url.pathname + url.search, method, headers: reqHeaders },
      (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          const raw = Buffer.concat(chunks).toString('utf8');
          let json = null;
          try { json = JSON.parse(raw); } catch { /* non-json */ }
          const setCookies = res.headers['set-cookie'] || [];
          resolve({ status: res.statusCode, headers: res.headers, body: json, raw, setCookies });
        });
      }
    );
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

// Extract the connect.sid cookie pair from a Set-Cookie header list.
export function extractSidCookie(setCookies) {
  for (const sc of setCookies) {
    const m = /(connect\.sid=[^;]+)/.exec(sc);
    if (m) return m[1];
  }
  return null;
}

// Register (or re-register) a test user through the real signup flow; the server
// creates the USER row and a Redis-backed session, returning the session cookie.
// The backend enforces a unique user_name (column varchar(10)), so the name is
// always generated unique here; assertions key off id/email instead.
export async function registerUser({ email, name, id } = {}) {
  const userEmail = email || `user_${crypto.randomBytes(6).toString('hex')}@test.local`;
  const userId = id || uuidLike(userEmail);
  const userName = ('u' + crypto.randomBytes(4).toString('hex')).slice(0, 9);
  const token = mintJwt({ id: userId, email: userEmail, name: userName });
  const res = await httpRequest('POST', '/api/v1/auth/signup', {
    token,
    body: { user_name: userName, user_photo: '' },
  });
  if (res.status !== 201) {
    throw new Error(`signup failed for ${userEmail} (name=${userName}): ${res.status} ${res.raw.slice(0, 300)}`);
  }
  const cookie = extractSidCookie(res.setCookies);
  if (!cookie) throw new Error(`signup did not set connect.sid for ${userEmail}: ${JSON.stringify(res.setCookies)}`);
  return { id: userId, email: userEmail, name: userName, cookie, token };
}

export async function createRoom(cookie, otherEmail) {
  const res = await httpRequest('POST', '/api/v1/rooms/check', { cookie, body: { email: otherEmail } });
  if (res.status !== 200 || !res.body?.room_id) {
    throw new Error(`createRoom failed: ${res.status} ${res.raw.slice(0, 300)}`);
  }
  return res.body.room_id;
}

export async function getHistory(cookie, roomId) {
  const res = await httpRequest('POST', '/api/v1/messages/history', { cookie, body: { room_id: roomId } });
  if (res.status !== 200) throw new Error(`history failed: ${res.status} ${res.raw.slice(0, 300)}`);
  return res.body.data || [];
}

export async function getChatList(cookie) {
  const res = await httpRequest('GET', '/api/v1/rooms/chat-list', { cookie });
  if (res.status !== 200) throw new Error(`chat-list failed: ${res.status} ${res.raw.slice(0, 300)}`);
  return res.body.data || [];
}

// Create a real Socket.IO client on the /chat namespace, authenticated by the
// same session cookie the HTTP APIs use. Returns the socket immediately (so
// callers can attach listeners before any event arrives) plus a `connected`
// promise that resolves with the socket on the namespace connect event.
// Transient polling/XHR errors are retried by the client; only the overall
// connect timeout rejects the promise.
export function createSocket(cookie, { transports, name = 'client', connectTimeoutMs = 25000 } = {}) {
  const socket = io(BASE_URL + '/chat', {
    path: '/socket.io',
    transports: transports || ['polling', 'websocket'],
    extraHeaders: cookie ? { Cookie: cookie } : undefined,
    reconnection: true,
    reconnectionAttempts: 6,
    reconnectionDelay: 150,
    reconnectionDelayMax: 800,
    timeout: 10000,
  });
  socket.__name = name;
  let settled = false;
  const connected = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      reject(new Error(`socket ${name} connect timeout`));
    }, connectTimeoutMs);
    socket.on('connect', () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(socket);
    });
    socket.on('connect_error', (err) => {
      // socket.io keeps retrying while reconnectionAttempts remain; surface
      // transient transport failures only as a warning, never as an unhandled
      // rejection (the timeout is the hard failure).
      process.stdout.write(`[socket ${name}] transient connect_error: ${err?.message || err}\n`);
    });
  });
  // Ensure the promise is considered handled even if a caller attaches its
  // await slightly later (e.g. awaiting a sibling socket first).
  connected.catch(() => {});
  return { socket, connected };
}

// Convenience: create + wait for connect, returning the socket.
export async function connectSocket(cookie, opts = {}) {
  const { connected } = createSocket(cookie, opts);
  return connected;
}

// Connect with whole-socket retries for bursty local environments where a
// single handshake can stall. `onSocket(socket)` runs on every attempt so
// callers can attach listeners to the socket that ends up succeeding.
export async function connectSocketRetry(cookie, opts = {}, attempts = 4) {
  let lastErr;
  for (let attempt = 0; attempt < attempts; attempt++) {
    const box = createSocket(cookie, { connectTimeoutMs: 12000, ...opts });
    try {
      if (opts.onSocket) opts.onSocket(box.socket);
      return await box.connected;
    } catch (e) {
      lastErr = e;
      try { box.socket.close(); } catch { /* noop */ }
      await sleep(250 * (attempt + 1));
    }
  }
  throw lastErr || new Error('connectSocketRetry exhausted');
}

// Emit a Socket.IO event expecting the server's ack callback.
export function emitAck(socket, event, data, { timeoutMs = 10000 } = {}) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`ack timeout for ${event}`)), timeoutMs);
    socket.emit(event, data, (resp) => { clearTimeout(t); resolve(resp); });
  });
}

// Deterministic roster fetch via the server's getOnlineUsers ack.
export async function fetchRoster(socket) {
  const roster = await emitAck(socket, 'getOnlineUsers', {}, { timeoutMs: 10000 });
  if (!Array.isArray(roster)) throw new Error(`getOnlineUsers returned non-array: ${JSON.stringify(roster)}`);
  return roster;
}

// Force every layer of a socket.io client closed (namespace socket, manager
// and engine transport) so rapid cycle tests do not leave half-open transports.
export function forceCloseSocket(socket) {
  if (!socket) return;
  try { socket.close?.(); } catch { /* noop */ }
  try { socket.disconnect?.(); } catch { /* noop */ }
  try { socket.io?.close?.(); } catch { /* noop */ }
  try { socket.io?.engine?.close?.(); } catch { /* noop */ }
}

// Collect events of `eventName` for `ms`; returns list of {at, payload}.
export function collect(socket, eventName, ms) {
  const events = [];
  const handler = (payload) => events.push({ at: Date.now(), payload });
  socket.on(eventName, handler);
  return new Promise((resolve) => setTimeout(() => {
    socket.off(eventName, handler);
    resolve(events);
  }, ms));
}

// Wait until predicate() returns truthy or timeout.
export async function waitFor(predicate, { timeoutMs = 5000, intervalMs = 20, label = 'condition' } = {}) {
  const start = Date.now();
  let lastErr;
  while (Date.now() - start < timeoutMs) {
    try {
      const v = await predicate();
      if (v) return v;
    } catch (e) { lastErr = e; }
    await sleep(intervalMs);
  }
  throw new Error(`waitFor timeout: ${label}${lastErr ? ' (' + lastErr.message + ')' : ''}`);
}

export function p95(values) {
  if (!values.length) return Infinity;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.95) - 1);
  return sorted[idx];
}

export function assert(cond, msg) {
  if (!cond) throw new Error('ASSERT FAILED: ' + msg);
}

// Minimal test runner with pass/fail accounting.
export class Suite {
  constructor(name) {
    this.name = name;
    this.results = [];
    this.only = (process.env.ONLY || '').split(',').map((s) => s.trim()).filter(Boolean);
  }
  async test(name, fn) {
    if (this.only.length && !this.only.some((prefix) => name.startsWith(prefix))) {
      console.log(`  SKIP  ${name}`);
      return;
    }
    const t0 = Date.now();
    try {
      await fn();
      this.results.push({ name, ok: true, ms: Date.now() - t0 });
      console.log(`  PASS  ${name} (${Date.now() - t0}ms)`);
    } catch (e) {
      this.results.push({ name, ok: false, ms: Date.now() - t0, error: e.stack || e.message });
      console.log(`  FAIL  ${name} (${Date.now() - t0}ms)\n        ${e.message}`);
    }
  }
  summary() {
    const passed = this.results.filter((r) => r.ok).length;
    console.log(`\n[${this.name}] ${passed}/${this.results.length} passed`);
    return { passed, total: this.results.length, failures: this.results.filter((r) => !r.ok) };
  }
}
