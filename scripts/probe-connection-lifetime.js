'use strict';

// Read-only /models probe. Never sends inference requests or logs credentials/bodies.
// Run with the same Node runtime as the gateway; --direct adds a direct-route control.
const fs = require('fs');
const path = require('path');
const https = require('https');
const { loadConfig, deepMerge } = require('../lib/config');
const { attempt } = require('../lib/upstream');

const cfg = loadConfig([]);
const target = new URL(`${cfg.upstream.baseUrl}/models`);
if (target.protocol !== 'https:') throw new Error('Probe requires the configured HTTPS upstream');
const startedAt = Date.now();
const deadline = startedAt + 340000;
const logPath = path.resolve(__dirname, '../logs/connection-lifetime-probe-2026-11-21.jsonl');
const runId = new Date(startedAt).toISOString();
const sockets = new Set();
const requests = new Set();
const delays = new Map();
const metadata = new WeakMap();
const routeState = new Map();
let activeRoute;
let serial = 0;
let stopping = false;
const log = (event, details = {}) => {
  const entry = { ts: new Date().toISOString(), runId, event, elapsedMs: Date.now() - startedAt, ...details };
  const text = JSON.stringify(entry);
  fs.appendFileSync(logPath, text + '\n');
  process.stdout.write(text + '\n');
};
const originalRequest = https.request;
https.request = function (options, ...args) {
  const route = activeRoute;
  const req = originalRequest.call(this, options, ...args);
  if (!route || options.hostname !== target.hostname) return req;
  requests.add(req);
  req.once('close', () => requests.delete(req));
  req.once('socket', (socket) => {
    let meta = metadata.get(socket);
    if (!meta) {
      meta = { id: `${route}-${++serial}`, assignedAt: Date.now() };
      metadata.set(socket, meta);
      sockets.add(socket);
      log('socket-assigned-first', { route, socketId: meta.id });
      socket.on('end', () => log('socket-end', {
        route, socketId: meta.id, socketAgeMs: Date.now() - meta.assignedAt, localCleanup: stopping,
      }));
      socket.on('error', (error) => log('socket-error', {
        route, socketId: meta.id, socketAgeMs: Date.now() - meta.assignedAt,
        code: error.code || 'UNKNOWN', localCleanup: stopping,
      }));
      socket.on('close', (hadError) => {
        sockets.delete(socket);
        log('socket-close', { route, socketId: meta.id, socketAgeMs: Date.now() - meta.assignedAt,
          hadError, localCleanup: stopping });
      });
    }
    routeState.set(route, meta);
    log('request-socket', { route, socketId: meta.id, socketAgeMs: Date.now() - meta.assignedAt,
      reused: !!req.reusedSocket });
  });
  return req;
};

const quietLog = { debug() {}, info() {}, warn() {}, error() {}, block() {} };
const stop = () => {
  if (stopping) return;
  stopping = true;
  for (const request of requests) request.destroy();
  for (const socket of sockets) socket.destroy();
  for (const [timer, resolve] of delays) { clearTimeout(timer); resolve(); }
  delays.clear();
};
const stopTimer = setTimeout(stop, 340000);
process.once('SIGINT', stop);
process.once('SIGTERM', stop);

async function runRoute(route) {
  const routeCfg = deepMerge(cfg, {
    upstream: { resolvedProxy: route === 'direct' ? '' : cfg.upstream.resolvedProxy },
    http: { keepAlive: true, maxSockets: 1 },
    timeout: { connectMs: 15000, idleMs: 15000, collectMs: 20000 },
  });
  while (!stopping && Date.now() < deadline) {
    const sentAt = Date.now();
    activeRoute = route;
    const pending = attempt({ cfg: routeCfg, target, method: 'GET',
      headers: { accept: 'application/json', 'accept-encoding': 'identity',
        ...(cfg.upstream.apiKey ? { authorization: `Bearer ${cfg.upstream.apiKey}` } : {}) },
      body: null, expectStream: false, sentAt, log: quietLog, clientRes: null,
      firstEventMs: Math.min(20000, deadline - sentAt), headersMs: 20000,
      deadlineAt: Math.min(deadline, sentAt + 20000) });
    activeRoute = undefined;
    const result = await pending;
    const meta = routeState.get(route);
    log('request-result', { route, socketId: meta?.id,
      socketAgeMs: meta ? Date.now() - meta.assignedAt : undefined,
      status: result.status || result.upstreamHttpStatus || null, action: result.action,
      code: result.code, requestElapsedMs: Date.now() - sentAt,
      reused: result.transport?.reusedConnection });
    if (result.action !== 'response' || result.status !== 200) {
      log('route-stopped', { route, reason: 'non-success-response' });
      return;
    }
    const delayMs = Math.min(20000 - (Date.now() - sentAt), deadline - Date.now());
    if (delayMs > 0 && !stopping) await new Promise((resolve) => {
      const timer = setTimeout(() => { delays.delete(timer); resolve(); }, delayMs);
      delays.set(timer, resolve);
    });
  }
}

(async () => {
  log('probe-start', { routes: process.argv.includes('--direct') ? ['proxy', 'direct'] : ['proxy'],
    durationMs: 340000, intervalMs: 20000, runtime: process.version });
  await Promise.all([runRoute('proxy'), ...(process.argv.includes('--direct') ? [runRoute('direct')] : [])]);
  stop();
  clearTimeout(stopTimer);
  https.request = originalRequest;
  log('probe-finished');
})().catch((error) => {
  stop();
  clearTimeout(stopTimer);
  log('probe-failed', { code: error.code || error.name });
  process.exitCode = 1;
});
