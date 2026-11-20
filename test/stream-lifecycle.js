'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { PassThrough } = require('node:stream');
const { EventEmitter, once } = require('node:events');
const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { assemble, collectAnthropicMessage } = require('../lib/assemble');
const { SSEMonitor } = require('../lib/sse');
const { clientTimeoutMs, requestDeadline, RequestBudgetStore } = require('../lib/request-budget');
const { deepMerge } = require('../lib/config');

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const event = (type, data = {}) => `event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`;
const start = event('message_start', { message: { id: 'msg_test', model: 'claude-test',
  type: 'message', role: 'assistant', usage: { input_tokens: 2, output_tokens: 0 } } });
function message(text = 'ok') {
  return start + event('content_block_start', { index: 0, content_block: { type: 'text', text: '' } }) +
    event('content_block_delta', { index: 0, delta: { type: 'text_delta', text } }) +
    event('content_block_stop', { index: 0 }) +
    event('message_delta', { delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 2 } }) + event('message_stop');
}

test('collector resolves at message_stop without waiting for HTTP EOF, even in prefix', async () => {
  for (const inPrefix of [false, true]) {
    const up = new PassThrough();
    const client = new EventEmitter();
    const pending = collectAnthropicMessage(up, inPrefix ? [Buffer.from(message('你好'))] : [], 'fallback', {
      clientRes: client, idleMs: 500, deadlineAt: Date.now() + 2000,
    });
    if (!inPrefix) up.write(message('你好'));
    const result = await pending;
    assert.equal(result.ok, true);
    assert.equal(result.message.content[0].text, '你好');
    assert.equal(result.message.usage.output_tokens, 2);
    assert.equal(up.destroyed, true);
    assert.equal(client.listenerCount('close'), 0);
    assert.ok(result.terminalAt >= result.firstContentAt);
  }
});

test('collector handles byte-split UTF-8 and CRLF and preserves tool/thinking blocks', async () => {
  const body = message('你好').replace(/\n/g, '\r\n');
  const up = new PassThrough();
  const pending = collectAnthropicMessage(up, [], 'fallback');
  for (const byte of Buffer.from(body)) up.write(Buffer.from([byte]));
  assert.equal((await pending).message.content[0].text, '你好');
  const tools = start + event('content_block_start', { index: 0, content_block: { type: 'thinking', thinking: '' } }) +
    event('content_block_delta', { index: 0, delta: { type: 'thinking_delta', thinking: 'reason' } }) +
    event('content_block_delta', { index: 0, delta: { type: 'signature_delta', signature: 'sig' } }) +
    event('content_block_stop', { index: 0 }) +
    event('content_block_start', { index: 1, content_block: { type: 'tool_use', id: 'tool_1', name: 'Bash', input: {} } }) +
    event('content_block_delta', { index: 1, delta: { type: 'input_json_delta', partial_json: '{"command":"pwd"}' } }) +
    event('content_block_stop', { index: 1 }) +
    event('message_delta', { delta: { stop_reason: 'tool_use' } }) + event('message_stop');
  const result = assemble(tools, 'fallback');
  assert.equal(result.ok, true);
  assert.deepEqual(result.message.content[0], { type: 'thinking', thinking: 'reason', signature: 'sig' });
  assert.deepEqual(result.message.content[1].input, { command: 'pwd' });
  assert.equal(assemble(tools.replace('{\\"command\\":\\"pwd\\"}', '{'), 'fallback').ok, false);
});

test('assembler rejects truncated, malformed and unclosed messages instead of inventing success', () => {
  const body = message();
  for (const broken of [body.replace(event('message_stop'), ''),
    body.replace(event('content_block_stop', { index: 0 }), ''),
    body.replace(event('message_delta', { delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 2 } }), ''),
    body.replace('"text":"ok"', '"text":invalid'),
    body.slice(0, body.indexOf('event: content_block_stop'))]) {
    assert.equal(assemble(broken, 'fallback').ok, false);
  }
});

test('collector cancels on idle, absolute deadline with pings, client close, and premature EOF', async () => {
  const idle = new PassThrough();
  const pendingIdle = collectAnthropicMessage(idle, [Buffer.from(start)], 'fallback', { idleMs: 40 });
  assert.equal((await pendingIdle).timeoutPhase, 'collect-idle');
  assert.equal(idle.destroyed, true);
  const pinging = new PassThrough();
  const timer = setInterval(() => pinging.write(': ping\n\n'), 10);
  try {
    const result = await collectAnthropicMessage(pinging, [Buffer.from(start)], 'fallback', {
      idleMs: 1000, deadlineAt: Date.now() + 80,
    });
    assert.equal(result.timeoutPhase, 'collect-total');
  } finally { clearInterval(timer); }
  const client = new EventEmitter();
  const up = new PassThrough();
  const pending = collectAnthropicMessage(up, [], 'fallback', { clientRes: client });
  client.emit('close');
  assert.equal((await pending).kind, 'client-closed');
  assert.equal(up.destroyed, true);
  const truncated = new PassThrough();
  const result = collectAnthropicMessage(truncated, [], 'fallback');
  truncated.end(message().replace(event('message_stop'), ''));
  assert.equal((await result).ok, false);
});

test('Stainless seconds are parsed safely with bounded response grace', () => {
  assert.equal(clientTimeoutMs({ 'x-stainless-timeout': '600' }), 600000);
  assert.equal(clientTimeoutMs({ 'x-stainless-timeout': '0.25' }), 250);
  for (const value of ['0', '-1', 'Infinity', 'NaN', '999999999999', ['600'], '']) {
    assert.equal(clientTimeoutMs({ 'x-stainless-timeout': value }), null);
  }
  assert.equal(requestDeadline(1000, 600000), 600000);
  assert.equal(requestDeadline(1000, 250), 1225);
});

test('request budgets share exact failures, isolate identities and expire without storing payloads', () => {
  let now = 0;
  const store = new RequestBudgetStore({ maxElapsedMs: 100, cooldownMs: 500, ttlMs: 500, maxEntries: 2 }, () => now);
  const key = store.fingerprint(['session', 'auth'], 'secret prompt');
  const first = store.acquire(key);
  store.failure(first, { errorStatus: 504, kind: 'stream-timeout', errorText: 'timeout' });
  store.release(first);
  now = 110;
  const retry = store.acquire(key);
  assert.equal(retry, first);
  assert.equal(retry.deadlineAt, 100);
  assert.equal(retry.lastFailure.errorStatus, 504);
  assert.notEqual(store.fingerprint(['other', 'auth'], 'secret prompt'), key);
  assert.notEqual(store.fingerprint(['session', 'other'], 'secret prompt'), key);
  assert.notEqual(store.fingerprint(['session', 'auth'], 'changed prompt'), key);
  assert.equal(JSON.stringify(retry).includes('secret prompt'), false);
  store.release(retry);
  now = 700;
  assert.notEqual(store.acquire(key), first);
  store.success(store.entries.get(key));
  assert.equal(store.entries.size, 0);
});

test('budget state is bounded, can be disabled and never evicts an active request', () => {
  assert.equal(new RequestBudgetStore({ maxElapsedMs: 0 }).acquire('key'), null);
  const store = new RequestBudgetStore({ maxElapsedMs: 100, maxEntries: 1 });
  const active = store.acquire('one');
  assert.equal(store.acquire('two'), null);
  assert.equal(store.entries.get('one'), active);
  store.release(active);
  assert.ok(store.acquire('two'));
  assert.equal(store.entries.size, 1);
  assert.equal(store.entries.has('one'), false);
});

test('monitor separates message_start from content arrival and timestamps terminal', () => {
  const monitor = new SSEMonitor();
  monitor.feed(Buffer.from(start));
  assert.equal(monitor.hasMeaningful, true);
  assert.equal(monitor.firstContentAt, null);
  monitor.feed(Buffer.from(message().slice(start.length)));
  assert.ok(monitor.firstContentAt);
  assert.ok(monitor.terminalAt >= monitor.firstContentAt);
});

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}

async function fixture(t, handler, override = {}) {
  let requests = 0;
  let closed = 0;
  const sockets = new Set();
  const upstream = http.createServer(async (req, res) => {
    for await (const ignored of req) { /* drain request */ }
    requests++;
    sockets.add(req.socket);
    res.on('close', () => closed++);
    handler(res, requests);
  });
  const port = await listen(upstream);
  const reservation = http.createServer();
  const gatewayPort = await listen(reservation);
  await new Promise((resolve) => reservation.close(resolve));
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-lifecycle-'));
  const config = deepMerge({
    listen: { host: '127.0.0.1', port: gatewayPort },
    upstream: { baseUrl: `http://127.0.0.1:${port}/v1`, proxy: 'direct', apiKey: 'sk-local-test' },
    retry: { maxAttempts: 1, sameRequest: { maxElapsedMs: 5000 } },
    timeout: { anthropicFirstEventMs: 2000, anthropicHeadersMs: 2000, idleMs: 1000,
      collectMs: 3000, auxiliaryMs: 2500, clientGraceMs: 10 },
    startup: { check: false }, image: { enabled: false }, advise: { enabled: false },
    log: { dir: path.join(tmp, 'logs'), level: 'debug', color: false },
  }, override);
  const configPath = path.join(tmp, 'config.json');
  fs.writeFileSync(configPath, JSON.stringify(config));
  const env = { ...process.env };
  for (const k of Object.keys(env)) if (/^ANY_GATEWAY_/i.test(k) || k === 'ANY_API_KEY') delete env[k];
  const child = spawn(process.execPath, [path.resolve(__dirname, '../gateway.js'), '--config', configPath], {
    env, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (c) => output += c);
  child.stderr.on('data', (c) => output += c);
  t.after(async () => {
    if (child.exitCode === null) { const exit = once(child, 'exit'); child.kill(); await exit; }
    upstream.closeAllConnections();
    await new Promise((resolve) => upstream.close(resolve));
    const resolved = path.resolve(tmp);
    assert.ok(resolved.startsWith(path.resolve(os.tmpdir()) + path.sep) && path.basename(resolved).startsWith('anygw-lifecycle-'));
    fs.rmSync(resolved, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${gatewayPort}`;
  let ready = false;
  for (let i = 0; i < 150 && !ready; i++) {
    try { ready = (await fetch(`${base}/__gateway/health`, { signal: AbortSignal.timeout(500) })).ok; } catch { /* booting */ }
    if (!ready) await delay(30);
  }
  assert.ok(ready, output);
  return {
    output: () => output, requests: () => requests, closed: () => closed, connections: () => sockets.size,
    logs: () => fs.readdirSync(path.join(tmp, 'logs')).filter((name) => name.endsWith('.jsonl'))
      .flatMap((name) => fs.readFileSync(path.join(tmp, 'logs', name), 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse)),
    reset: () => fetch(`${base}/__gateway/reset`).then((r) => r.json()),
    resetRequest: (fingerprint, method = 'POST') => fetch(`${base}/__gateway/requests/reset?fingerprint=${encodeURIComponent(fingerprint)}`, { method }),
    post: (body = {}, headers = {}, signal = AbortSignal.timeout(5000)) => fetch(`${base}/v1/messages`, {
      method: 'POST', headers: { 'content-type': 'application/json', ...headers }, signal,
      body: JSON.stringify({ model: 'claude-test', max_tokens: 100, stream: false,
        messages: [{ role: 'user', content: 'hi' }], metadata: { session_id: 'session-test' }, ...body }),
    }),
  };
}

test('gateway returns complete streamed and assembled responses while upstream leaves HTTP open', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(start);
    setTimeout(() => res.write(message().slice(start.length)), 20);
  });
  const json = await f.post();
  assert.equal(json.status, 200);
  assert.equal((await json.json()).content[0].text, 'ok');
  const stream = await f.post({ stream: true });
  assert.match(await stream.text(), /message_stop/);
  await delay(50);
  assert.equal(f.closed(), 2);
  assert.match(f.output(), /firstContentMs=/);
  assert.match(f.output(), /terminalToFinishMs=/);
});

test('gateway rejects truncated auxiliary responses and does not invent a successful classifier answer', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(message().replace(event('message_stop'), ''));
  });
  const response = await f.post();
  assert.equal(response.status, 502);
  assert.match(await response.text(), /消息不完整/);
});

test('success clears duplicate budgets and normally completed HTTP streams keep their connection', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(message());
  }, { retry: { sameRequest: { maxElapsedMs: 150 } } });
  for (const stream of [false, false, true, true]) {
    const response = await f.post({ stream });
    assert.equal(response.status, 200);
    await response.text();
    await delay(180);
  }
  assert.equal(f.requests(), 4);
  assert.equal(f.connections(), 1);
});

test('gateway applies client deadline during collection and labels its own timeout', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(start);
  });
  const response = await f.post({}, { 'x-stainless-timeout': '0.25' });
  assert.equal(response.status, 504);
  assert.equal(response.headers.get('x-gateway-error-origin'), 'gateway');
  assert.equal(response.headers.get('x-should-retry'), 'false');
  assert.match(await response.text(), /collect-total/);
  assert.match(f.output(), /clientTimeoutMs=250/);
  await delay(30);
  assert.equal(f.closed(), 1);
});

test('gateway cancels upstream when an auxiliary client disconnects after message_start', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(start);
  });
  const controller = new AbortController();
  const pending = f.post({}, {}, controller.signal).catch((err) => err);
  for (let i = 0; i < 50 && !f.requests(); i++) await delay(10);
  await delay(30);
  controller.abort();
  await pending;
  for (let i = 0; i < 50 && !f.closed(); i++) await delay(10);
  assert.equal(f.closed(), 1);
  assert.equal(f.requests(), 1);
});

test('gateway bounds repeated identical requests across client retries, isolating new input', async (t) => {
  const f = await fixture(t, () => {}, {
    retry: { sameRequest: { maxElapsedMs: 400 } },
    timeout: { anthropicFirstEventMs: 230, anthropicHeadersMs: 2000 },
  });
  const body = { stream: true };
  const first = await f.post(body, { 'x-stainless-retry-count': '0' });
  assert.equal(first.status, 504);
  await first.text();
  const second = await f.post(body, { 'x-stainless-retry-count': '1' });
  assert.equal(second.status, 504);
  await second.text();
  assert.equal(second.headers.get('x-should-retry'), 'false');
  const before = f.requests();
  const third = await f.post(body, { 'x-stainless-retry-count': '2' });
  assert.equal(third.status, 504);
  assert.equal(third.headers.get('x-should-retry'), 'false');
  await third.text();
  assert.equal(f.requests(), before);
  const changed = await f.post({ ...body, messages: [{ role: 'user', content: 'new turn' }] });
  await changed.text();
  assert.equal(f.requests(), before + 1);
  assert.match(f.output(), /sameRequestCount=3/);
  assert.ok((await f.reset()).clearedRequestBudgets > 0);
  const resetResponse = await f.post(body);
  await resetResponse.text();
  assert.equal(f.requests(), before + 2);
});

test('non-stream JSON body stalls are bounded after response headers', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.write('{"content":');
  }, { upstream: { streamify: false }, timeout: { idleMs: 70 } });
  const response = await f.post();
  assert.equal(response.status, 504);
  assert.match(await response.text(), /body-idle/);
});

const recoveryConfig = { retry: { maxAttempts: 4, maxElapsedMs: 100, networkRecoveryMs: 600,
  anthropicMinAttemptMs: 50, networkMaxAttempts: 2, baseDelayMs: 10, maxDelayMs: 10, jitterRatio: 0 } };

test('slow initial disconnect recovers internally and logs transport status separately', async (t) => {
  const f = await fixture(t, (res, n) => {
    if (n === 1) return setTimeout(() => res.destroy(), 200);
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(message());
  }, recoveryConfig);
  const response = await f.post({ stream: true });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /message_stop/);
  assert.equal(f.requests(), 2);
  await delay(50);
  const retry = f.logs().find((entry) => entry.next === '2/4');
  assert.equal(retry.retryBudgetScope, 'network-recovery');
  assert.equal(retry.upstreamHttpStatus, null);
  assert.equal(retry.upstreamHttpReceived, false);
  assert.equal(retry.gatewayStatus, 502);
  assert.equal(retry.transportCode, 'ECONNRESET');
  assert.equal(retry.rotate, 'no');
});

test('consecutive connection failures still stop at the network attempt cap', async (t) => {
  const f = await fixture(t, (res) => res.destroy(), recoveryConfig);
  const response = await f.post({ stream: true });
  assert.equal(response.status, 502);
  const body = await response.json();
  assert.equal(body.error.gateway.upstreamHttpStatus, null);
  assert.equal(body.error.gateway.gatewayStatus, 502);
  assert.equal(f.requests(), 2);
  await delay(50);
  assert.ok(f.logs().some((entry) => entry.reason === '网络故障尝试次数已用尽'));
});

test('a stalled recovery attempt ends within its fixed window', async (t) => {
  const f = await fixture(t, (res, n) => {
    if (n === 1) setTimeout(() => res.destroy(), 200);
  }, recoveryConfig);
  const started = Date.now();
  const response = await f.post({ stream: true });
  assert.equal(response.status, 504);
  await response.text();
  assert.equal(f.requests(), 2);
  assert.ok(Date.now() - started < 1500);
});

test('network recovery cannot exceed the client deadline', async (t) => {
  const f = await fixture(t, (res, n) => {
    if (n === 1) setTimeout(() => res.destroy(), 150);
  }, recoveryConfig);
  const started = Date.now();
  const response = await f.post({ stream: true }, { 'x-stainless-timeout': '0.4' });
  assert.equal(response.status, 504);
  await response.text();
  assert.equal(response.headers.get('x-should-retry'), 'false');
  assert.equal(f.requests(), 2);
  assert.ok(Date.now() - started < 1000);
});

test('network recovery cannot reset the shared request budget', async (t) => {
  const f = await fixture(t, (res, n) => {
    if (n === 1) setTimeout(() => res.destroy(), 150);
  }, deepMerge(recoveryConfig, { retry: { sameRequest: { maxElapsedMs: 400 } } }));
  const first = await f.post({ stream: true });
  assert.equal(first.status, 504);
  await first.text();
  assert.equal(first.headers.get('x-should-retry'), 'false');
  const second = await f.post({ stream: true });
  assert.equal(second.status, 504);
  await second.text();
  assert.equal(f.requests(), 2);
});

test('an actual upstream HTTP 502 does not open a transport recovery window', async (t) => {
  const f = await fixture(t, (res) => setTimeout(() => {
    res.writeHead(502, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ type: 'error', error: { type: 'api_error', message: 'upstream rejected' } }));
  }, 200), recoveryConfig);
  const response = await f.post({ stream: true });
  assert.equal(response.status, 502);
  await response.text();
  assert.equal(f.requests(), 1);
  await delay(50);
  const final = f.logs().find((entry) => entry.msg === '请求最终失败');
  assert.equal(final.upstreamHttpStatus, 502);
  assert.equal(final.gatewayStatus, 502);
  assert.equal(final.errorOrigin, 'upstream');
  assert.equal(final.retryBudgetScope, 'request-elapsed');
});

test('disconnect after output begins is reported without replay', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(start);
    setTimeout(() => res.destroy(), 50);
  }, recoveryConfig);
  const response = await f.post({ stream: true });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /event: error/);
  assert.equal(f.requests(), 1);
});

test('fixed cooldown admits the same request again and reports no-header timeout precisely', async (t) => {
  const f = await fixture(t, (res, n) => {
    if (n === 1) return;
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(message());
  }, { retry: { sameRequest: { maxElapsedMs: 150, cooldownMs: 450 } } });
  const first = await f.post({ stream: true });
  assert.equal(first.status, 504);
  assert.equal(first.headers.get('x-should-retry'), 'false');
  const firstBody = await first.json();
  assert.match(firstBody.error.message, /未收到上游 HTTP 响应头/);
  assert.doesNotMatch(firstBody.error.message, /校验失败/);
  assert.equal(firstBody.error.gateway.transportPhase, 'waiting-headers');
  assert.ok(firstBody.error.gateway.requestSentMs >= 0);
  const retryAt = first.headers.get('x-gateway-retry-at');
  for (let i = 0; i < 2; i++) {
    const blocked = await f.post({ stream: true });
    assert.equal(blocked.status, 504);
    assert.equal(blocked.headers.get('x-gateway-attempts'), '0');
    assert.equal(blocked.headers.get('x-gateway-retry-at'), retryAt);
    assert.match(await blocked.text(), /当前请求未转发/);
    await delay(30);
  }
  assert.equal(f.requests(), 1);
  await delay(Math.max(0, Date.parse(retryAt) - Date.now()) + 30);
  const recovered = await f.post({ stream: true });
  assert.equal(recovered.status, 200);
  assert.match(await recovered.text(), /message_stop/);
  assert.equal(f.requests(), 2);
});

test('targeted reset removes only the selected budget and requires POST', async (t) => {
  const f = await fixture(t, () => {}, { retry: { sameRequest: { maxElapsedMs: 120 } } });
  const a = { stream: true };
  const b = { stream: true, messages: [{ role: 'user', content: 'second request' }] };
  const first = await f.post(a);
  await first.text();
  const fingerprint = first.headers.get('x-gateway-request-fingerprint');
  const second = await f.post(b);
  await second.text();
  const invalid = await f.resetRequest('invalid');
  assert.equal(invalid.status, 400);
  await invalid.text();
  const readOnly = await f.resetRequest(fingerprint, 'GET');
  assert.equal(readOnly.status, 405);
  await readOnly.text();
  const reset = await f.resetRequest(fingerprint);
  assert.equal(reset.status, 200);
  assert.equal((await reset.json()).clearedRequestBudgets, 1);
  const blocked = await f.post(b);
  await blocked.text();
  assert.equal(f.requests(), 2);
  const retried = await f.post(a);
  await retried.text();
  assert.equal(f.requests(), 3);
});

test('response headers without events are distinguished from a missing HTTP response', async (t) => {
  const f = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.flushHeaders();
  }, { timeout: { anthropicFirstEventMs: 100 } });
  const response = await f.post({ stream: true });
  assert.equal(response.status, 504);
  const body = await response.json();
  assert.match(body.error.message, /已收到上游响应头/);
  assert.equal(body.error.gateway.transportPhase, 'waiting-first-event');
  assert.equal(body.error.gateway.upstreamHttpStatus, 200);
});
