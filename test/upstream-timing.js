'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const net = require('node:net');
const https = require('node:https');
const fs = require('node:fs');
const path = require('node:path');
const { once, EventEmitter } = require('node:events');
const { attempt } = require('../lib/upstream');
const { DEFAULTS, deepMerge } = require('../lib/config');

async function listen(t, server) {
  const sockets = new Set();
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    socket.once('end', () => socket.end());
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    const closed = once(server, 'close');
    server.close();
    for (const socket of sockets) socket.destroy();
    await closed;
  });
  return server.address().port;
}

function send(target, cfg = {}, extra = {}) {
  return attempt({ cfg: deepMerge(DEFAULTS, cfg), target: new URL(target), method: 'POST',
    headers: { 'content-type': 'application/json', 'content-length': '2' }, body: Buffer.from('{}'),
    expectStream: false, sentAt: Date.now(), firstEventMs: 500, headersMs: 1000,
    ...extra });
}

test('HTTP 200 with an empty SSE body reports actual bytes instead of a parser failure', async (t) => {
  const port = await listen(t, http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end();
    });
  }));
  const result = await send(`http://127.0.0.1:${port}/v1beta/models/gemini-example:streamGenerateContent`, {}, { expectStream: true });
  assert.equal(result.kind, 'stream-ended');
  assert.equal(result.upstreamHttpStatus, 200);
  assert.equal(result.upstreamBodyBytes, 0);
  assert.equal(result.upstreamContentType, 'text/event-stream');
  assert.equal(result.emptyStream, true);
  assert.equal(result.errorOrigin, 'upstream');
  assert.match(result.errorText, /响应体为 0 字节/);
});

test('non-empty malformed SSE records response format and a bounded preview', async (t) => {
  const port = await listen(t, http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(JSON.stringify({ candidates: [], diagnostic: 'x'.repeat(1800) }));
    });
  }));
  const result = await send(`http://127.0.0.1:${port}/stream`, {}, { expectStream: true });
  assert.equal(result.kind, 'stream-ended');
  assert.equal(result.emptyStream, false);
  assert.ok(result.upstreamBodyBytes > 1800);
  assert.equal(result.upstreamContentEncoding, 'identity');
  assert.match(result.errorText, /candidates/);
  assert.ok(result.errorText.length < 1600);
});

test('a first-event timeout is not misclassified as a completed empty stream', async (t) => {
  const port = await listen(t, http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.flushHeaders();
    });
  }));
  const result = await send(`http://127.0.0.1:${port}/stream`, {}, { expectStream: true, firstEventMs: 150 });
  assert.equal(result.kind, 'stream-timeout');
  assert.equal(result.emptyStream, false);
  assert.equal(result.upstreamBodyBytes, 0);
  assert.equal(result.errorOrigin, 'gateway');
});

test('direct request milestones distinguish a fresh connection from keepalive reuse', async (t) => {
  const port = await listen(t, http.createServer((req, res) => {
    req.resume();
    req.on('end', () => { res.writeHead(200, { 'content-type': 'application/json' }); res.end('{}'); });
  }));
  const url = `http://127.0.0.1:${port}/v1/messages`;
  const first = await send(url);
  assert.equal(first.action, 'response');
  assert.equal(first.transport.viaProxy, false);
  assert.equal(first.transport.reusedConnection, false);
  assert.ok(first.transport.tcpConnectedMs >= first.transport.socketAssignedMs);
  assert.ok(first.transport.requestSentMs >= first.transport.tcpConnectedMs);
  const second = await send(url);
  assert.equal(second.transport.reusedConnection, true);
  assert.equal(second.transport.tcpConnectedMs, undefined);
  assert.ok(second.transport.requestSentMs >= 0);
});

test('direct TLS failure identifies the handshake instead of waiting for headers', async (t) => {
  const port = await listen(t, net.createServer((socket) => socket.once('data', () => socket.destroy())));
  const result = await send(`https://127.0.0.1:${port}/v1/messages`);
  assert.equal(result.kind, 'network');
  assert.equal(result.transport.transportPhase, 'tls-handshake');
  assert.equal(result.transport.tlsReadyMs, undefined);
  assert.equal(result.transport.requestSentMs, undefined);
});

test('HTTP proxy CONNECT has separate tunnel milestones and is reusable', async (t) => {
  const target = http.createServer((req, res) => {
    req.resume();
    req.on('end', () => { res.writeHead(200, { 'content-type': 'application/json' }); res.end('{}'); });
  });
  const proxy = http.createServer();
  proxy.on('connect', (req, socket) => {
    socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
    target.emit('connection', socket);
  });
  const port = await listen(t, proxy);
  const cfg = { upstream: { resolvedProxy: `http://127.0.0.1:${port}` } };
  const first = await send('http://timing-test.invalid/v1/messages', cfg);
  assert.equal(first.action, 'response');
  assert.equal(first.transport.viaProxy, true);
  assert.ok(first.transport.proxyTunnelMs >= first.transport.proxyTcpConnectedMs);
  assert.ok(first.transport.requestSentMs >= first.transport.proxyTunnelMs);
  const second = await send('http://timing-test.invalid/v1/messages', cfg);
  assert.equal(second.transport.reusedConnection, true);
  assert.equal(second.transport.proxyTunnelMs, undefined);
});

test('successful TLS through CONNECT records handshake and preserves keepalive', async (t) => {
  // Public test-only key/certificate. Validation is disabled only in this fixture.
  const target = https.createServer({
    key: fs.readFileSync(path.join(__dirname, 'fixtures/timing-key.pem')),
    cert: fs.readFileSync(path.join(__dirname, 'fixtures/timing-cert.pem')),
  }, (req, res) => {
    req.resume();
    req.on('end', () => { res.writeHead(200, { 'content-type': 'application/json' }); res.end('{}'); });
  });
  const targetPort = await listen(t, target);
  const proxy = http.createServer();
  proxy.on('connect', (req, socket) => {
    const upstream = net.connect(targetPort, '127.0.0.1', () => {
      socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      socket.pipe(upstream).pipe(socket);
    });
    upstream.on('error', () => socket.destroy());
    socket.once('close', () => upstream.destroy());
  });
  const port = await listen(t, proxy);
  const cfg = { upstream: { resolvedProxy: `http://127.0.0.1:${port}`, insecureTLS: true } };
  const first = await send('https://timing-test.invalid/v1/messages', cfg, { firstEventMs: 2000 });
  assert.equal(first.action, 'response');
  assert.ok(first.transport.tlsReadyMs >= first.transport.proxyTunnelMs);
  assert.ok(first.transport.requestSentMs >= first.transport.tlsReadyMs);
  const second = await send('https://timing-test.invalid/v1/messages', cfg);
  assert.equal(second.action, 'response');
  assert.equal(second.transport.reusedConnection, true);
  assert.equal(second.transport.tlsReadyMs, undefined);
});

for (const phase of ['proxy-connect', 'tls-handshake']) {
  test(`request deadline cancels a stalled ${phase} before socket assignment`, { timeout: 3000 }, async (t) => {
    let socketClosed;
    const closed = new Promise((resolve) => { socketClosed = resolve; });
    const proxy = http.createServer();
    proxy.on('connect', (req, socket) => {
      socket.on('close', socketClosed);
      socket.resume();
      if (phase === 'tls-handshake') socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
    });
    const port = await listen(t, proxy);
    const result = await send('https://timing-test.invalid/v1/messages', {
      upstream: { resolvedProxy: `http://127.0.0.1:${port}` }, timeout: { connectMs: 2000 },
    }, { firstEventMs: 120 });
    assert.equal(result.kind, 'stream-timeout');
    assert.equal(result.transport.transportPhase, phase);
    assert.equal(result.transport.socketAssignedMs, undefined);
    assert.ok(result.elapsedMs < 1000);
    await closed;
  });
}

test('client disconnect cancels pending TLS and the connection timeout bounds TLS independently', async (t) => {
  const proxy = http.createServer();
  proxy.on('connect', (req, socket) => {
    socket.resume();
    socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
  });
  const port = await listen(t, proxy);
  const cfg = { upstream: { resolvedProxy: `http://127.0.0.1:${port}` }, timeout: { connectMs: 120 } };
  const timeout = await send('https://timing-test.invalid/v1/messages', cfg);
  assert.equal(timeout.kind, 'network');
  assert.equal(timeout.code, 'ETIMEDOUT');
  assert.equal(timeout.transport.transportPhase, 'tls-handshake');
  const clientRes = new EventEmitter();
  const pending = send('https://timing-test.invalid/v1/messages', cfg, { clientRes });
  const timer = setTimeout(() => clientRes.emit('close'), 40);
  const cancelled = await pending;
  clearTimeout(timer);
  assert.equal(cancelled.kind, 'client-closed');
  assert.equal(clientRes.listenerCount('close'), 0);
});
