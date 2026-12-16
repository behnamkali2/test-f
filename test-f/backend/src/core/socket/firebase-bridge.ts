/**
 * Firebase Realtime Database bridge.
 * Uses Node `https` module (not global fetch) for reliable Windows/Node connectivity.
 *
 * Paths (must match Android FirebaseLink):
 *   devices/{deviceId}/presence
 *   devices/{deviceId}/events/{push}   device -> server
 *   devices/{deviceId}/orders/{push}   server -> device
 *   devices/{deviceId}/binary/{push}   device binary frames
 */
import https from 'node:https';
import http from 'node:http';
import { URL } from 'node:url';
import { log, errMsg } from '../../shared/logger/index.js';
import { env } from '../../config/index.js';

export type FirebaseOrderWriter = (deviceId: string, envelopeJson: string) => Promise<void>;

export interface FirebaseBridgeHandlers {
  onPresence?: (deviceId: string, online: boolean, meta?: Record<string, unknown>) => void;
  onEvent?: (deviceId: string, channel: string, payload: string) => void;
  onBinary?: (deviceId: string, b64: string, len: number) => void;
}

const DEFAULT_URL = 'https://lab-firebase-a72f8-default-rtdb.europe-west1.firebasedatabase.app';

function baseUrl(): string {
  try {
    const fromEnv = typeof env?.firebaseRtdbUrl === 'string' ? env.firebaseRtdbUrl : undefined;
    const raw = fromEnv || process.env.FIREBASE_RTDB_URL || DEFAULT_URL;
    return String(raw).replace(/\/+$/, '');
  } catch {
    return (process.env.FIREBASE_RTDB_URL || DEFAULT_URL).replace(/\/+$/, '');
  }
}

function authQuery(): string {
  try {
    const token =
      (typeof env?.firebaseRtdbAuth === 'string' && env.firebaseRtdbAuth) ||
      process.env.FIREBASE_RTDB_AUTH ||
      '';
    return token ? `?auth=${encodeURIComponent(token)}` : '';
  } catch {
    const token = process.env.FIREBASE_RTDB_AUTH || '';
    return token ? `?auth=${encodeURIComponent(token)}` : '';
  }
}

function pathUrl(relative: string): string {
  const base = baseUrl();
  const rel = relative.startsWith('/') ? relative : `/${relative}`;
  return `${base}${rel}.json${authQuery()}`;
}

interface HttpResult {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
}

function request(
  urlStr: string,
  opts: {
    method?: string;
    headers?: Record<string, string>;
    body?: string;
    signal?: AbortSignal;
    timeoutMs?: number;
  } = {},
): Promise<HttpResult> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const done = (err?: Error, res?: HttpResult) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(res!);
    };

    let u: URL;
    try {
      u = new URL(urlStr);
    } catch (e) {
      done(new Error(`Invalid URL: ${urlStr}`));
      return;
    }

    const isHttps = u.protocol === 'https:';
    const lib = isHttps ? https : http;
    const method = opts.method || 'GET';
    const headers: Record<string, string> = { ...(opts.headers || {}) };
    const bodyBuf = opts.body ? Buffer.from(opts.body, 'utf8') : null;
    if (bodyBuf) {
      headers['Content-Length'] = String(bodyBuf.length);
      if (!headers['Content-Type']) headers['Content-Type'] = 'application/json';
    }

    const req = lib.request(
      {
        protocol: u.protocol,
        hostname: u.hostname,
        port: u.port || (isHttps ? 443 : 80),
        path: u.pathname + u.search,
        method,
        headers,
        // Windows sometimes needs this for certain corporate proxies; keep defaults otherwise
        rejectUnauthorized: true,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
        res.on('end', () => {
          done(undefined, {
            status: res.statusCode || 0,
            headers: res.headers,
            body: Buffer.concat(chunks),
          });
        });
        res.on('error', (e) => done(e));
      },
    );

    req.on('error', (e) => {
      done(new Error(`request failed for ${urlStr}: ${e.message}`));
    });

    const timeoutMs = opts.timeoutMs ?? 30000;
    req.setTimeout(timeoutMs, () => {
      req.destroy();
      done(new Error(`timeout ${timeoutMs}ms for ${urlStr}`));
    });

    if (opts.signal) {
      if (opts.signal.aborted) {
        req.destroy();
        done(new Error('aborted'));
        return;
      }
      opts.signal.addEventListener(
        'abort',
        () => {
          req.destroy();
          done(new Error('aborted'));
        },
        { once: true },
      );
    }

    if (bodyBuf) req.write(bodyBuf);
    req.end();
  });
}

/** Streaming GET for SSE — returns the IncomingMessage so caller can read lines. */
function requestStream(
  urlStr: string,
  headers: Record<string, string>,
  signal?: AbortSignal,
): Promise<http.IncomingMessage> {
  return new Promise((resolve, reject) => {
    let u: URL;
    try {
      u = new URL(urlStr);
    } catch (e) {
      reject(new Error(`Invalid URL: ${urlStr}`));
      return;
    }
    const isHttps = u.protocol === 'https:';
    const lib = isHttps ? https : http;
    const req = lib.request(
      {
        protocol: u.protocol,
        hostname: u.hostname,
        port: u.port || (isHttps ? 443 : 80),
        path: u.pathname + u.search,
        method: 'GET',
        headers,
        rejectUnauthorized: true,
      },
      (res) => {
        if ((res.statusCode || 0) < 200 || (res.statusCode || 0) >= 300) {
          res.resume();
          reject(new Error(`SSE open failed: ${res.statusCode} for ${urlStr}`));
          return;
        }
        resolve(res);
      },
    );
    req.on('error', (e) => reject(new Error(`SSE request failed for ${urlStr}: ${e.message}`)));
    // no overall timeout for SSE — connection stays open
    if (signal) {
      if (signal.aborted) {
        req.destroy();
        reject(new Error('aborted'));
        return;
      }
      signal.addEventListener(
        'abort',
        () => {
          req.destroy();
        },
        { once: true },
      );
    }
    req.end();
  });
}

async function httpJson(method: string, url: string, body?: string): Promise<unknown> {
  const res = await request(url, { method, body, timeoutMs: 20000 });
  if (res.status < 200 || res.status >= 300) {
    throw new Error(`${method} ${url} -> ${res.status} ${res.body.toString('utf8').slice(0, 200)}`);
  }
  const t = res.body.toString('utf8');
  if (!t || t === 'null') return null;
  try {
    return JSON.parse(t);
  } catch {
    return t;
  }
}

/** Push an order envelope to the device (real-time for SSE client). */
export async function pushOrderToDevice(deviceId: string, envelopeJson: string): Promise<void> {
  const url = pathUrl(`devices/${deviceId}/orders`);
  const body = JSON.stringify({
    payload: envelopeJson,
    ts: Date.now(),
  });
  await httpJson('POST', url, body);
}

/** Write presence / meta helper */
export async function writeDeviceMeta(deviceId: string, meta: Record<string, unknown>): Promise<void> {
  await httpJson('PUT', pathUrl(`devices/${deviceId}/meta`), JSON.stringify(meta));
}

type SseController = { abort: () => void };

/**
 * Stream child events under `devices/` using Firebase REST SSE.
 * Falls back to polling if SSE cannot be established.
 */
export function startFirebaseDeviceListener(handlers: FirebaseBridgeHandlers): SseController {
  let aborted = false;
  let currentAbort: AbortController | null = null;
  let sseFailures = 0;

  const run = async () => {
    log.info(`[firebase-bridge] RTDB base: ${baseUrl()}`);
    try {
      const probe = await request(pathUrl(''), { method: 'GET', timeoutMs: 15000 });
      log.info(`[firebase-bridge] probe ${probe.status}`);
    } catch (e) {
      log.warn(`[firebase-bridge] probe failed: ${errMsg(e)} — will keep retrying`);
    }

    // Immediate snapshot so already-online devices appear without waiting for SSE
    try {
      await pollOnce(handlers, new AbortController().signal);
      log.info('[firebase-bridge] initial devices snapshot done');
    } catch (e) {
      log.warn(`[firebase-bridge] initial snapshot failed: ${errMsg(e)}`);
    }

    while (!aborted) {
      const ac = new AbortController();
      currentAbort = ac;
      try {
        if (sseFailures >= 3) {
          await pollOnce(handlers, ac.signal);
          sseFailures++;
          if (sseFailures >= 8) sseFailures = 0; // retry SSE later
        } else {
          await listenOnce(handlers, ac.signal);
          sseFailures = 0;
        }
      } catch (e) {
        if (!aborted) {
          sseFailures++;
          log.warn(`[firebase-bridge] SSE error: ${errMsg(e)}`);
        }
      }
      if (aborted) break;
      await sleep(sseFailures >= 3 ? 3000 : 2000);
    }
  };

  void run();

  return {
    abort: () => {
      aborted = true;
      currentAbort?.abort();
    },
  };
}

async function pollOnce(handlers: FirebaseBridgeHandlers, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  const url = pathUrl('devices');
  const res = await request(url, { method: 'GET', signal, timeoutMs: 20000 });
  if (res.status < 200 || res.status >= 300) throw new Error(`poll HTTP ${res.status}`);
  const t = res.body.toString('utf8');
  if (!t || t === 'null') return;
  let data: unknown;
  try {
    data = JSON.parse(t);
  } catch {
    return;
  }
  if (!data || typeof data !== 'object') return;
  for (const [deviceId, deviceNode] of Object.entries(data as Record<string, unknown>)) {
    ingestDeviceSnapshot(deviceId, deviceNode, handlers);
  }
}

async function listenOnce(handlers: FirebaseBridgeHandlers, signal: AbortSignal): Promise<void> {
  const url = pathUrl('devices');
  const res = await requestStream(
    url,
    {
      Accept: 'text/event-stream',
      'Cache-Control': 'no-cache',
    },
    signal,
  );

  let buffer = '';
  let eventName = 'message';
  let dataLines: string[] = [];

  const flush = () => {
    if (dataLines.length === 0) return;
    const data = dataLines.join('\n');
    dataLines = [];
    const name = eventName;
    eventName = 'message';
    if (name === 'keep-alive' || name === 'cancel' || name === 'auth_revoked') return;
    try {
      handleSseData(name, data, handlers);
    } catch (e) {
      log.warn(`[firebase-bridge] handle error: ${errMsg(e)}`);
    }
  };

  await new Promise<void>((resolve, reject) => {
    res.setEncoding('utf8');
    res.on('data', (chunk: string) => {
      if (signal.aborted) return;
      buffer += chunk;
      let idx: number;
      while ((idx = buffer.indexOf('\n')) >= 0) {
        let line = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 1);
        if (line.endsWith('\r')) line = line.slice(0, -1);
        if (line === '') {
          flush();
          continue;
        }
        if (line.startsWith('event:')) {
          eventName = line.slice(6).trim();
        } else if (line.startsWith('data:')) {
          dataLines.push(line.slice(5).trim());
        }
      }
    });
    res.on('end', () => resolve());
    res.on('error', (e) => reject(e));
    if (signal.aborted) {
      res.destroy();
      resolve();
    } else {
      signal.addEventListener(
        'abort',
        () => {
          res.destroy();
          resolve();
        },
        { once: true },
      );
    }
  });
}

function handleSseData(_eventName: string, data: string, handlers: FirebaseBridgeHandlers): void {
  if (!data || data === 'null') return;
  let root: { path?: string; data?: unknown };
  try {
    root = JSON.parse(data) as { path?: string; data?: unknown };
  } catch {
    return;
  }
  const path = root.path ?? '/';
  const node = root.data;
  if (node === null || node === undefined) return;

  const parts = path.split('/').filter(Boolean);

  if (parts.length === 0) {
    if (typeof node === 'object' && node) {
      for (const [deviceId, deviceNode] of Object.entries(node as Record<string, unknown>)) {
        ingestDeviceSnapshot(deviceId, deviceNode, handlers);
      }
    }
    return;
  }

  const deviceId = parts[0];
  if (!deviceId) return;

  if (parts[1] === 'presence') {
    const online =
      typeof node === 'object' && node && 'online' in (node as object)
        ? Boolean((node as { online?: boolean }).online)
        : Boolean(node);
    handlers.onPresence?.(
      deviceId,
      online,
      typeof node === 'object' && node ? (node as Record<string, unknown>) : undefined,
    );
    return;
  }

  if (parts[1] === 'events') {
    if (parts.length >= 3) {
      extractEvent(deviceId, node, handlers);
    } else if (typeof node === 'object' && node) {
      for (const v of Object.values(node as Record<string, unknown>)) {
        extractEvent(deviceId, v, handlers);
      }
    }
    return;
  }

  if (parts[1] === 'binary') {
    if (parts.length >= 3) {
      extractBinary(deviceId, node, handlers);
    } else if (typeof node === 'object' && node) {
      for (const v of Object.values(node as Record<string, unknown>)) {
        extractBinary(deviceId, v, handlers);
      }
    }
  }
}

function ingestDeviceSnapshot(deviceId: string, deviceNode: unknown, handlers: FirebaseBridgeHandlers): void {
  if (!deviceNode || typeof deviceNode !== 'object') return;
  const d = deviceNode as Record<string, unknown>;
  if (d.presence) {
    const p = d.presence as { online?: boolean };
    handlers.onPresence?.(deviceId, Boolean(p.online), p as Record<string, unknown>);
  }
  if (d.events && typeof d.events === 'object') {
    for (const v of Object.values(d.events as Record<string, unknown>)) {
      extractEvent(deviceId, v, handlers);
    }
  }
  if (d.binary && typeof d.binary === 'object') {
    for (const v of Object.values(d.binary as Record<string, unknown>)) {
      extractBinary(deviceId, v, handlers);
    }
  }
}

function extractEvent(deviceId: string, node: unknown, handlers: FirebaseBridgeHandlers): void {
  if (!node || typeof node !== 'object') return;
  const o = node as { channel?: string; payload?: string };
  const channel = o.channel ?? 'event';
  const payload = o.payload ?? JSON.stringify(node);
  handlers.onEvent?.(deviceId, channel, payload);
}

function extractBinary(deviceId: string, node: unknown, handlers: FirebaseBridgeHandlers): void {
  if (!node || typeof node !== 'object') return;
  const o = node as { b64?: string; len?: number };
  if (!o.b64) return;
  handlers.onBinary?.(deviceId, o.b64, o.len ?? 0);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
