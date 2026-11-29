'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { deepMerge } = require('../lib/config');
const { createKeyPools } = require('../lib/keys');

const { AT_BASE, streamAlias } = require('../lib/upstream-name');
const GATEWAY = path.resolve(__dirname, '..', 'gateway.js');
const MODEL = 'gpt-6.1-sol';
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const rateError = {
  type: 'too_many_requests', code: 'rate_limit_exceeded',
  message: `Your requests to ${MODEL} in swedencentral have exceeded token rate limit.`,
};

function event(res, type, data) {
  res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
}

function failStream(res, error = rateError, headers = {}, failedEvent = false) {
  res.writeHead(200, { 'content-type': 'text/event-stream', ...headers });
  event(res, 'response.created', { response: { id: 'resp_error', status: 'in_progress' } });
  if (failedEvent) event(res, 'response.failed', { response: { id: 'resp_error', status: 'failed', error } });
  else event(res, 'error', { error });
  res.end();
}

function jsonError(res, error, status = 200) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ error }));
}

function success(res, body, usage = { input_tokens: 123, output_tokens: 2 }, headers = {}) {
  res.writeHead(200, { 'content-type': 'text/event-stream', ...headers });
  event(res, 'response.created', { response: { id: 'resp_ok', status: 'in_progress', model: body.model } });
  event(res, 'response.output_item.added', { item: { type: 'message', role: 'assistant' } });
  event(res, 'response.output_text.delta', { delta: 'ok' });
  event(res, 'response.completed', { response: {
    id: 'resp_ok', status: 'completed', model: body.model, reasoning: body.reasoning,
    usage,
  } });
  res.end();
}

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}

async function fixture(t, handle, override = {}) {
  const requests = [];
  const upstream = http.createServer(async (req, res) => {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      const record = { at: Date.now(), path: req.url, headers: req.headers, body };
      requests.push(record);
      handle(res, record, requests);
    } catch (err) {
      if (!res.destroyed) jsonError(res, { message: err.message }, 500);
    }
  });
  const upstreamPort = await listen(upstream);
  const reservation = http.createServer();
  const gatewayPort = await listen(reservation);
  await new Promise((resolve) => reservation.close(resolve));
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-rate-'));
  let config = deepMerge({
    listen: { host: '127.0.0.1', port: gatewayPort },
    upstream: { baseUrl: `http://127.0.0.1:${upstreamPort}/v1`, proxy: 'direct', apiKeys: ['sk-bad-key', 'sk-good-key'] },
    retry: { maxAttempts: 6, rateLimitMaxAttempts: 2, maxElapsedMs: 5000, baseDelayMs: 10, maxDelayMs: 20, jitterRatio: 0 },
    timeout: { firstEventMs: 3000, headersMs: 3000 },
    startup: { check: false },
    advise: { enabled: false },
    image: { enabled: false },
    log: { dir: path.join(tmp, 'logs'), color: false, level: 'debug' },
  }, override);
  const configFile = path.join(tmp, 'config.json');
  fs.writeFileSync(configFile, JSON.stringify(config));
  const env = { ...process.env };
  for (const name of Object.keys(env)) {
    if (/^ANY_GATEWAY_/i.test(name) || name === 'ANY_API_KEY') delete env[name];
  }
  let output = '';
  const launch = (key = 'sk-bad-key') => {
    const processChild = spawn(process.execPath, [GATEWAY, '--config', configFile, '--key', key], {
      env, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'],
    });
    processChild.stdout.on('data', (chunk) => { output += chunk; });
    processChild.stderr.on('data', (chunk) => { output += chunk; });
    return processChild;
  };
  let child = launch();
  const stop = async () => {
    if (child.exitCode === null) {
      const exited = once(child, 'exit');
      child.kill();
      await exited;
    }
  };
  t.after(async () => {
    await stop();
    upstream.closeAllConnections();
    await new Promise((resolve) => upstream.close(resolve));
    const resolved = path.resolve(tmp);
    assert.ok(resolved.startsWith(path.resolve(os.tmpdir()) + path.sep) && path.basename(resolved).startsWith('anygw-rate-'));
    fs.rmSync(resolved, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${gatewayPort}`;
  const waitReady = async () => {
    const deadline = Date.now() + 8000;
    let ready = false;
    while (Date.now() < deadline && child.exitCode === null) {
      try {
        const health = await fetch(`${base}/__gateway/health`, { signal: AbortSignal.timeout(500) });
        ready = (await health.json()).ok;
        if (ready) break;
      } catch { /* gateway is starting */ }
      await delay(20);
    }
    assert.ok(ready, output);
  };
  await waitReady();
  return {
    requests, output: () => output,
    post: (body = {}, options = {}) => fetch(`${base}${options.path || '/v1/responses'}`, {
      method: 'POST',
      body: JSON.stringify({ model: MODEL, stream: true, reasoning: { effort: 'xhigh' }, input: [{ role: 'user', content: 'hi' }], ...body }),
      ...options,
      headers: { 'content-type': 'application/json', session_id: 'client-session', 'x-codex-turn-state': 'old-state', ...options.headers },
    }),
    stats: async () => (await fetch(`${base}/__gateway/stats`)).json(),
    admin: async (pathname) => (await fetch(`${base}${pathname}`)).json(),
    affinity: () => JSON.parse(fs.readFileSync(path.join(tmp, 'logs', 'session-affinity.json'), 'utf8')),
    restart: async (primaryKey = 'sk-bad-key', overrideConfig = {}) => {
      await stop();
      config = deepMerge(config, overrideConfig);
      fs.writeFileSync(configFile, JSON.stringify(config));
      child = launch(primaryKey);
      await waitReady();
    },
  };
}

test('isolated key pools reject overlapping, missing and invalid assignments', () => {
  for (const routing of [false, [], {}, { anthropic: [1], openai: [1] },
    { anthropic: [0], openai: [2] }, { anthropic: [1], openai: [3] },
    { anthropic: [1], openai: ['2'] }, { anthropic: [1], openai: [2], typo: [] }]) {
    assert.throws(() => createKeyPools(['key-a', 'key-b'], routing), /upstream.keyRouting/);
  }
  const routing = createKeyPools(['key-a', 'key-a', 'key-b', 'key-c'], { anthropic: [1], openai: [2, 3] });
  const claude = routing.forProtocol('anthropic');
  const codex = routing.forProtocol('openai');
  const first = codex.pick('model');
  codex.penalize(first, 'rate-limit', 'model');
  assert.equal(codex.pick('model').key, 'key-c');
  assert.equal(claude.pick('model').key, 'key-a');
  assert.equal(codex.byId(claude.entries[0].id), null);
  assert.deepEqual(routing.snapshot().map((entry) => entry.protocol), ['anthropic', 'openai', 'openai']);
  assert.equal(routing.resetAll(), 3);
  assert.equal(codex.coolingLeft('model'), 0);
});

function anthropicSuccess(res, body) {
  res.writeHead(200, { 'content-type': 'text/event-stream' });
  event(res, 'message_start', { message: { id: 'msg_keys', type: 'message', role: 'assistant',
    model: body.model, content: [], usage: { input_tokens: 10, output_tokens: 1 } } });
  event(res, 'content_block_delta', { index: 0, delta: { type: 'text_delta', text: 'ok' } });
  event(res, 'message_stop', {});
  res.end();
}

const isolatedRouting = { anthropic: [1], openai: [2] };
const claudeRequest = { model: 'claude-fable-5-2', messages: [{ role: 'user', content: 'hello' }],
  metadata: { user_id: 'user_abc_account_def_session_claude' } };

test('isolated key pools keep concurrent Claude and Codex calls on different keys', async (t) => {
  let releaseClaude;
  let signalClaude;
  const claudeArrived = new Promise((resolve) => { signalClaude = resolve; });
  const gw = await fixture(t, (res, req) => {
    if (req.path === '/v1/messages') {
      releaseClaude = () => anthropicSuccess(res, req.body);
      signalClaude();
    } else success(res, req.body);
  }, { upstream: { keyRouting: isolatedRouting }, timeout: { anthropicFirstEventMs: 10000, anthropicHeadersMs: 10000 } });
  const pendingClaude = gw.post(claudeRequest, { path: '/v1/messages' });
  await claudeArrived;
  const codex = await gw.post({}, { headers: { 'x-api-key': 'sk-bad-key' } });
  assert.equal(codex.status, 200);
  await codex.text();
  const [anth, openai] = gw.requests;
  assert.equal(anth.headers.authorization, 'Bearer sk-bad-key');
  assert.equal(anth.headers['x-api-key'], 'sk-bad-key');
  assert.equal(openai.headers.authorization, 'Bearer sk-good-key');
  assert.equal(openai.headers['x-api-key'], undefined);
  releaseClaude();
  assert.equal((await pendingClaude).status, 200);
  await (await pendingClaude).text();
  const again = await gw.post();
  await again.text();
  assert.equal(gw.requests.at(-1).headers.authorization, 'Bearer sk-good-key');
  assert.deepEqual((await gw.stats()).keys.map((entry) => entry.protocol), ['anthropic', 'openai']);
});

test('isolated key pools retry only within the assigned pool and honor its exhaustion', async (t) => {
  let failAll = false;
  const gw = await fixture(t, (res, req) => {
    if (req.path === '/v1/messages') return anthropicSuccess(res, req.body);
    if (failAll || req.headers.authorization === 'Bearer sk-good-key') return failStream(res);
    success(res, req.body);
  }, { upstream: { apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key'],
    keyRouting: { anthropic: [1], openai: [2, 3] } } });
  const first = await gw.post();
  assert.equal(first.status, 200);
  await first.text();
  assert.deepEqual(gw.requests.map((req) => req.headers.authorization), ['Bearer sk-good-key', 'Bearer sk-third-key']);
  failAll = true;
  const limited = await gw.post();
  assert.equal(limited.status, 429);
  assert.ok(Number(limited.headers.get('retry-after')) > 0);
  await limited.text();
  const before = gw.requests.length;
  const repeated = await gw.post();
  assert.equal(repeated.status, 429);
  await repeated.text();
  assert.equal(gw.requests.length, before);
  const claude = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(claude.status, 200);
  await claude.text();
  assert.equal(gw.requests.at(-1).headers.authorization, 'Bearer sk-bad-key');
});

test('isolated key pools with an empty assignment never fall back to client or shared keys', async (t) => {
  const gw = await fixture(t, (res, req) => success(res, req.body), {
    upstream: { keyRouting: { anthropic: [1, 2], openai: [] } },
  });
  const response = await gw.post({}, { headers: { authorization: 'Bearer sk-bad-key', 'x-api-key': 'sk-good-key' } });
  assert.equal(response.status, 503);
  assert.equal((await response.json()).error.code, 'client_key_pool_empty');
  assert.equal(gw.requests.length, 0);
});

test('encrypted history uses the assigned pool after repartitioning and retains the accepted key on restart', async (t) => {
  const gw = await fixture(t, (res, req) => success(res, req.body));
  await (await gw.post()).text();
  await gw.restart('sk-bad-key', { upstream: { keyRouting: isolatedRouting } });
  const encrypted = { input: [{ type: 'reasoning', encrypted_content: 'opaque', summary: [] }] };
  for (const session of ['client-session', 'unknown-old-session']) {
    const response = await gw.post(encrypted, { headers: { session_id: session, 'x-api-key': 'sk-bad-key' } });
    assert.equal(response.status, 200);
    await response.text();
    const last = gw.requests.at(-1);
    assert.equal(last.headers.authorization, 'Bearer sk-good-key');
    assert.equal(last.headers['x-api-key'], undefined);
    assert.equal(last.headers.session_id, session);
    assert.deepEqual(last.body.input, encrypted.input);
  }
  // Restore the shared pool with the old key first. The accepted replacement must still win.
  await gw.restart('sk-bad-key', { upstream: { keyRouting: null } });
  const resumed = await gw.post(encrypted);
  assert.equal(resumed.status, 200);
  await resumed.text();
  assert.equal(gw.requests.at(-1).headers.authorization, 'Bearer sk-good-key');
});

test('isolated key pools use the Claude assignment for optional channel probes too', async (t) => {
  const gw = await fixture(t, (res, req) => anthropicSuccess(res, req.body), {
    upstream: { keyRouting: { anthropic: [2], openai: [1] } },
    preflight: { enabled: true, minBodyBytes: 1 },
  });
  const response = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests.every((req) => req.headers.authorization === 'Bearer sk-good-key' && req.headers['x-api-key'] === 'sk-good-key'));
});

test('SSE token limit rotates key/session for plaintext history and preserves the large request', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.headers.authorization === 'Bearer sk-bad-key') failStream(res);
    else success(res, req.body);
  });
  const input = Array.from({ length: 116 }, () => ({ role: 'user', content: 'history' }));
  input.push({ type: 'function_call_output', call_id: 'call_large', output: 'x'.repeat(650000) });
  const response = await gw.post({ input, prompt_cache_key: 'client-session' });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /response.completed/);
  assert.equal(gw.requests.length, 2);
  const [first, second] = gw.requests;
  assert.notEqual(first.headers.authorization, second.headers.authorization);
  assert.notEqual(first.headers.session_id, second.headers.session_id);
  assert.equal(second.headers['x-codex-turn-state'], undefined);
  assert.equal(second.body.prompt_cache_key, second.headers.session_id);
  assert.deepEqual(second.body.input, input);
  assert.equal(second.body.model, MODEL);
  assert.equal(second.body.reasoning.effort, 'xhigh');
  const stats = await gw.stats();
  assert.equal(stats.retry429, 1);
  assert.equal(stats.ok, 1);
  assert.ok(stats.keys[0].cooling > 0);
  assert.match(gw.output(), /errorStatus=429/);
});

test('persistent SSE token limits return 429 after two attempts; repeated calls fail quickly per model', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.body.model === MODEL) failStream(res);
    else success(res, req.body);
  });
  const response = await gw.post();
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('x-gateway-attempts'), '2');
  assert.ok(Number(response.headers.get('retry-after')) > 0);
  assert.equal((await response.json()).error.code, 'rate_limit_exceeded');
  assert.equal(gw.requests.length, 2);
  const repeated = await gw.post();
  assert.equal(repeated.status, 429);
  assert.equal(repeated.headers.get('x-gateway-attempts'), '0');
  assert.ok(Number(repeated.headers.get('retry-after')) >= 50);
  await repeated.text();
  assert.equal(gw.requests.length, 2);
  const other = await gw.post({ model: 'gpt-6-astra' });
  assert.equal(other.status, 200);
  await other.text();
});

test('HTTP 200 JSON errors on the last attempt are failures, including a single-key cooldown', async (t) => {
  const gw = await fixture(t, (res) => jsonError(res, rateError), {
    upstream: { apiKeys: [] }, retry: { maxAttempts: 1 },
  });
  const response = await gw.post({ stream: false });
  assert.equal(response.status, 429);
  assert.equal((await response.json()).error.code, 'rate_limit_exceeded');
  const stats = await gw.stats();
  assert.equal(stats.ok, 0);
  assert.equal(stats.failed, 1);
  const repeated = await gw.post();
  assert.equal(repeated.status, 429);
  assert.equal(repeated.headers.get('x-gateway-attempts'), '0');
  assert.ok(Number(repeated.headers.get('retry-after')) >= 50);
  await repeated.text();
  assert.equal(gw.requests.length, 1);
});

test('retryOnStreamError=false still returns the real error without retrying', async (t) => {
  const gw = await fixture(t, (res) => failStream(res), { retry: { retryOnStreamError: false } });
  const response = await gw.post();
  assert.equal(response.status, 429);
  await response.text();
  assert.equal(gw.requests.length, 1);
  assert.equal((await gw.stats()).retries, 0);
});

test('response.failed insufficient_quota is not retried or counted as success', async (t) => {
  const gw = await fixture(t, (res) => failStream(res, {
    type: 'insufficient_quota', code: 'insufficient_quota', message: 'You exceeded your current quota.',
  }, {}, true));
  const response = await gw.post();
  assert.equal(response.status, 429);
  assert.equal((await response.json()).error.code, 'insufficient_quota');
  assert.equal(gw.requests.length, 1);
  assert.equal((await gw.stats()).ok, 0);
});

test('Retry-After and embedded millisecond hints are minimum waits even above maxDelayMs', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) failStream(res, { ...rateError, headers: { 'Retry-After-Ms': '1250' } }, { 'retry-after': '1' });
    else success(res, req.body);
  });
  const response = await gw.post();
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests[1].at - gw.requests[0].at >= 1200);
});

test('a server wait exceeding the retry budget returns immediately and is not shortened by cooldown caps', async (t) => {
  const gw = await fixture(t, (res) => failStream(res, rateError, { 'retry-after': '120' }), {
    retry: { maxElapsedMs: 200 }, upstream: { keyMaxCooldownMs: 5000 },
  });
  const started = Date.now();
  const response = await gw.post();
  assert.equal(response.status, 429);
  await response.text();
  assert.ok(Date.now() - started < 1000);
  assert.ok(Number(response.headers.get('retry-after')) >= 120);
  assert.equal(gw.requests.length, 1);
  assert.ok((await gw.stats()).keys[0].cooling >= 119);
});

test('a hanging retry is stopped within the remaining elapsed-time budget', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) jsonError(res, { type: 'server_error', message: 'temporary failure' }, 500);
    else {
      const timer = setTimeout(() => success(res, req.body), 5000);
      res.once('close', () => clearTimeout(timer));
    }
  }, { retry: { maxElapsedMs: 200 } });
  const started = Date.now();
  const response = await gw.post();
  assert.equal(response.status, 504);
  await response.text();
  assert.ok(Date.now() - started < 1100);
  assert.equal(gw.requests.length, 2);
});

for (const status of [408, 429]) {
  test(`Claude retains upstream ${status} instead of starting a retry with insufficient prefill time`, async (t) => {
    const gw = await fixture(t, (res) => {
      const timer = setTimeout(() => jsonError(res, { type: 'error', message: status === 429 ? 'Service Unavailable' : 'upstream request timeout' }, status), 150);
      res.once('close', () => clearTimeout(timer));
    }, { retry: { maxElapsedMs: 1000, anthropicMinAttemptMs: 900 },
      timeout: { anthropicFirstEventMs: 2000, anthropicHeadersMs: 2000 } });
    const response = await gw.post({ model: 'claude-fable-5-2', messages: [{ role: 'user', content: 'hi' }] }, { path: '/v1/messages' });
    assert.equal(response.status, status);
    const body = await response.text();
    assert.ok(body.includes(status === 429 ? 'Service Unavailable' : 'upstream request timeout'));
    assert.equal(gw.requests.length, 1);
    assert.ok(gw.output().includes('剩余重试时间不足以等待 Claude 首字'));
  });
}

test('one slow Claude response does not prevent a later recoverable retry', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    const timer = setTimeout(() => {
      if (requests.length === 2) return jsonError(res, { type: 'error', message: 'upstream request timeout' }, 408);
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      event(res, 'message_start', { message: { id: 'msg_latency', model: req.body.model,
        usage: { input_tokens: 180000, output_tokens: 1 } } });
      event(res, 'content_block_delta', { index: 0, delta: { type: 'text_delta', text: 'ok' } });
      event(res, 'message_stop', {});
      res.end();
    }, requests.length === 1 ? 350 : requests.length === 2 ? 200 : 10);
    res.once('close', () => clearTimeout(timer));
  }, { retry: { maxElapsedMs: 500, anthropicMinAttemptMs: 50 },
    timeout: { anthropicFirstEventMs: 2000, anthropicHeadersMs: 2000 } });
  const body = { model: 'claude-fable-5-2', messages: [{ role: 'user', content: 'hi' }] };
  const first = await gw.post(body, { path: '/v1/messages' });
  assert.equal(first.status, 200);
  await first.text();
  const second = await gw.post(body, { path: '/v1/messages' });
  assert.equal(second.status, 200);
  await second.text();
  assert.equal(gw.requests.length, 3);
});

test('Claude fallback cannot bypass the minimum remaining prefill budget', async (t) => {
  const gw = await fixture(t, (res) => {
    const timer = setTimeout(() => jsonError(res, { type: 'error', message: 'Service Unavailable' }, 503), 150);
    res.once('close', () => clearTimeout(timer));
  }, { retry: { maxElapsedMs: 1000, anthropicMinAttemptMs: 900, channelMaxAttempts: 1 },
    timeout: { anthropicFirstEventMs: 2000, anthropicHeadersMs: 2000 },
    model: { anthropicFallback: ['claude-backup'] } });
  const response = await gw.post({ model: 'claude-fable-5-2', messages: [{ role: 'user', content: 'hi' }] }, { path: '/v1/messages' });
  assert.equal(response.status, 503);
  await response.text();
  assert.equal(gw.requests.length, 1);
});

test('client cancellation during backoff prevents another upstream request', async (t) => {
  const gw = await fixture(t, (res) => failStream(res, rateError, { 'retry-after': '1' }));
  const controller = new AbortController();
  const pending = gw.post({}, { signal: controller.signal }).catch((err) => err);
  while (gw.requests.length === 0) await delay(10);
  await delay(30);
  controller.abort();
  assert.ok(await pending instanceof Error);
  await delay(1100);
  assert.equal(gw.requests.length, 1);
  assert.equal((await gw.stats()).clientClosed, 1);
});

test('the explicit luna alias is forwarded while primary-model requests keep their model and effort', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.body.model === 'gpt-6-luna') jsonError(res, { code: 'model_not_found', message: 'unsupported model' }, 404);
    else success(res, req.body);
  }, { model: { aliases: { 'gpt-6-luna': MODEL } } });
  const auxiliary = await gw.post({ model: 'gpt-6-luna', reasoning: { effort: 'low' } });
  assert.equal(auxiliary.status, 200);
  await auxiliary.text();
  const primary = await gw.post();
  assert.equal(primary.status, 200);
  await primary.text();
  assert.deepEqual(gw.requests.map((r) => [r.body.model, r.body.reasoning.effort]), [[MODEL, 'low'], [MODEL, 'xhigh']]);
  assert.match(gw.output(), /gpt-6-luna → gpt-6\.1-sol/);
});

test('rate-limit metadata on an ordinary JSON error does not change its classification or routing', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) jsonError(res, {
      type: 'server_error', message: 'temporary failure',
      headers: { 'x-ratelimit-reset-tokens': '6m0s', 'x-ratelimit-remaining-tokens': '0' },
    });
    else success(res, req.body);
  });
  const response = await gw.post();
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests.length, 2);
  assert.equal(gw.requests[0].headers.authorization, gw.requests[1].headers.authorization);
  assert.equal(gw.requests[0].headers.session_id, gw.requests[1].headers.session_id);
  assert.equal((await gw.stats()).retry429, 0);
});

const encryptedInput = (value = 'ciphertext-from-original') => [
  { type: 'reasoning', encrypted_content: value, summary: [] },
  { role: 'user', content: 'continue' },
];
const invalidCipher = { type: 'invalid_request_error', code: 'invalid_encrypted_content', message: 'encrypted history belongs to another account' };
const hasCipher = (body) => Array.isArray(body.input) && body.input.some((item) => item && item.encrypted_content);

test('encrypted history retries on its original key/session and preserves all request state', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) failStream(res);
    else if (req.headers.authorization !== 'Bearer sk-bad-key' || req.headers.session_id !== 'client-session') jsonError(res, invalidCipher, 400);
    else success(res, req.body);
  }, { upstream: { keyCooldownMs: 40, keyMaxCooldownMs: 100 } });
  const input = encryptedInput();
  const response = await gw.post({ input, prompt_cache_key: 'client-session' });
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests.length, 2);
  for (const req of gw.requests) {
    assert.equal(req.headers.authorization, 'Bearer sk-bad-key');
    assert.equal(req.headers.session_id, 'client-session');
    assert.equal(req.headers['x-codex-turn-state'], 'old-state');
    assert.equal(req.body.prompt_cache_key, 'client-session');
    assert.deepEqual(req.body.input, input);
    assert.equal(req.body.reasoning.effort, 'xhigh');
  }
  const stats = await gw.stats();
  assert.equal(stats.keySwitches, 0);
  assert.equal(stats.sessions.rotations, 0);
  assert.ok(gw.requests[1].at - gw.requests[0].at >= 25);
});

test('encrypted history does not use an available incompatible key, including follow-up calls during cooldown', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.headers.authorization === 'Bearer sk-bad-key') failStream(res);
    else jsonError(res, invalidCipher, 400);
  });
  const input = encryptedInput();
  const response = await gw.post({ input });
  assert.equal(response.status, 429);
  assert.ok(Number(response.headers.get('retry-after')) >= 50);
  await response.text();
  assert.equal(gw.requests.length, 1);
  const repeated = await gw.post({ input });
  assert.equal(repeated.status, 429);
  assert.equal(repeated.headers.get('x-gateway-attempts'), '0');
  assert.ok(Number(repeated.headers.get('retry-after')) >= 50);
  await repeated.text();
  assert.equal(gw.requests.length, 1);
  assert.equal((await gw.stats()).sessions.rotations, 0);
});

test('a successful non-primary key and session binding survive restart without storing secrets or history', async (t) => {
  let goodSession;
  const gw = await fixture(t, (res, req) => {
    if (hasCipher(req.body)) {
      if (req.headers.authorization !== 'Bearer sk-good-key' || req.headers.session_id !== goodSession) jsonError(res, invalidCipher, 400);
      else success(res, req.body);
    } else if (req.headers.authorization === 'Bearer sk-bad-key') failStream(res);
    else { goodSession = req.headers.session_id; success(res, req.body); }
  });
  const prime = await gw.post({ prompt_cache_key: 'client-session' });
  assert.equal(prime.status, 200);
  await prime.text();
  assert.notEqual(goodSession, 'client-session');
  const saved = JSON.stringify(gw.affinity());
  assert.ok(!saved.includes('sk-good-key') && !saved.includes('sk-bad-key') && !saved.includes('ciphertext'));
  await gw.restart();
  const response = await gw.post({ input: encryptedInput('ciphertext-from-good-key'), prompt_cache_key: 'client-session' });
  assert.equal(response.status, 200);
  await response.text();
  const last = gw.requests.at(-1);
  assert.equal(last.headers.authorization, 'Bearer sk-good-key');
  assert.equal(last.headers.session_id, goodSession);
  assert.equal(last.body.prompt_cache_key, goodSession);
  assert.equal(last.headers['x-codex-turn-state'], 'old-state');
});

test('an unsuccessful retry candidate cannot replace the last accepted route for subsequent encrypted history', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) success(res, req.body);
    else if (hasCipher(req.body)) {
      if (req.headers.authorization === 'Bearer sk-bad-key' && req.headers.session_id === 'client-session') success(res, req.body);
      else jsonError(res, invalidCipher, 400);
    } else if (req.headers.authorization === 'Bearer sk-bad-key') failStream(res);
    else jsonError(res, invalidCipher, 400);
  });
  const prime = await gw.post();
  assert.equal(prime.status, 200);
  await prime.text();
  const failed = await gw.post();
  assert.equal(failed.status, 400);
  await failed.text();
  assert.notEqual(gw.requests.at(-1).headers.session_id, 'client-session');
  assert.equal(gw.affinity().bindings[0].upstreamId, 'client-session');
  await gw.admin('/__gateway/reset');
  const recovered = await gw.post({ input: encryptedInput() });
  assert.equal(recovered.status, 200);
  await recovered.text();
  assert.equal(gw.requests.at(-1).headers.session_id, 'client-session');
  assert.equal(gw.requests.at(-1).headers.authorization, 'Bearer sk-bad-key');
});

test('a replacement key rejected by the upstream preserves history and the last accepted binding', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (hasCipher(req.body)) jsonError(res, invalidCipher, 400);
    else success(res, req.body);
  });
  await (await gw.post()).text();
  const saved = gw.affinity();
  await gw.restart('sk-good-key', { upstream: { apiKeys: ['sk-good-key'] } });
  const input = encryptedInput();
  for (const path of ['/v1/responses', '/v1/responses/compact']) {
    const response = await gw.post({ input }, { path });
    assert.equal(response.status, 400);
    assert.equal((await response.json()).error.code, 'invalid_encrypted_content');
    const last = gw.requests.at(-1);
    assert.equal(last.headers.authorization, 'Bearer sk-good-key');
    assert.equal(last.headers.session_id, 'client-session');
    assert.deepEqual(last.body.input, input);
  }
  assert.equal(gw.requests.length, 3);
  assert.deepEqual(gw.affinity(), saved);
});

test('an encrypted compaction item in ordinary Responses history is preserved on 400', async (t) => {
  const gw = await fixture(t, (res) => jsonError(res, invalidCipher, 400));
  const input = [{ type: 'compaction', encrypted_content: 'encrypted-summary' }, { role: 'user', content: 'continue' }];
  const response = await gw.post({ input });
  assert.equal(response.status, 400);
  await response.text();
  assert.equal(gw.requests.length, 1);
  assert.deepEqual(gw.requests[0].body.input, input);
  assert.equal((await gw.stats()).stripRetries, 0);
});

test('server-side response and conversation references also retain their original route on rate limits', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.headers.authorization === 'Bearer sk-bad-key') failStream(res);
    else jsonError(res, invalidCipher, 400);
  });
  for (const reference of [{ previous_response_id: 'resp_original' }, { conversation: { id: 'conv_original' } }]) {
    await gw.admin('/__gateway/reset');
    const response = await gw.post(reference);
    assert.equal(response.status, 429);
    await response.text();
  }
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests.every((req) => req.headers.authorization === 'Bearer sk-bad-key' && req.headers.session_id === 'client-session'));
});

test('encrypted history cannot automatically fall back to a different model or route', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.body.model === MODEL) jsonError(res, { type: 'new_api_error', code: 'get_channel_failed', message: 'no available channel' }, 500);
    else success(res, req.body);
  }, { model: { fallback: ['gpt-6-astra'] }, retry: { channelMaxAttempts: 2 } });
  const response = await gw.post({ input: encryptedInput() });
  assert.equal(response.status, 500);
  await response.text();
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests.every((req) => req.body.model === MODEL && req.headers.authorization === 'Bearer sk-bad-key' && req.headers.session_id === 'client-session'));
  assert.equal((await gw.stats()).fallbacks, 0);
});

test('a standalone compact request cannot discard its existing encrypted summary on a validation error', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (hasCipher(req.body)) jsonError(res, invalidCipher, 400);
    else success(res, req.body);
  });
  const input = [{ type: 'compaction', encrypted_content: 'irreplaceable-encrypted-summary' }, { role: 'user', content: 'compress' }];
  const response = await gw.post({ input, stream: false }, { path: '/v1/responses/compact' });
  assert.equal(response.status, 400);
  await response.text();
  assert.equal(gw.requests.length, 1);
  assert.deepEqual(gw.requests[0].body.input, input);
  assert.equal((await gw.stats()).stripRetries, 0);
});

test('TPM diagnostics retain quota headers and full context size even when most input is cached', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) success(res, req.body, {
      input_tokens: 302642, output_tokens: 6450,
      input_tokens_details: { cached_tokens: 250000 },
      output_tokens_details: { reasoning_tokens: 5623 },
    }, { 'x-ratelimit-limit-tokens': '300000' });
    else failStream(res, {
      ...rateError,
      message: rateError.message.replace('swedencentral', 'eastus2'),
      headers: { 'X-RateLimit-Limit-Project-Tokens': '100000' },
    }, {
      'x-ratelimit-limit-tokens': '300000',
      'x-ratelimit-remaining-tokens': '0',
      'x-ratelimit-reset-tokens': '3s',
    });
  }, { retry: { maxAttempts: 1 } });
  const prime = await gw.post();
  assert.equal(prime.status, 200);
  await prime.text();
  const limited = await gw.post();
  assert.equal(limited.status, 429);
  await limited.text();
  const recent = await gw.admin('/__gateway/recent?n=2');
  assert.equal(recent[0].usage.inputTokens, 302642);
  assert.equal(recent[0].usage.cachedInputTokens, 250000);
  assert.equal(recent[0].usage.uncachedInputTokens, 52642);
  assert.equal(recent[0].rateLimitInfo.tpmLimit, 300000);
  const failure = recent[1].attemptLog[0];
  assert.equal(failure.previousContextTokens, 302642);
  assert.equal(failure.rateLimitInfo.tpmLimit, 300000);
  assert.equal(failure.rateLimitInfo.tpmRemaining, 0);
  assert.equal(failure.rateLimitInfo.projectTpmLimit, 100000);
  assert.equal(failure.quotaRegion, 'eastus2');
  assert.ok(Number.isFinite(failure.elapsedMs) && Number.isFinite(failure.upstreamHeadersMs));
  assert.ok(failure.elapsedMs >= failure.upstreamHeadersMs);
  assert.match(gw.output(), /previousCachedInputTokens=250000/);
});

test('cache diagnostics distinguish zero cached tokens from an upstream that omits cache usage', async (t) => {
  const gw = await fixture(t, (res, req, requests) => success(res, req.body,
    requests.length === 1
      ? { input_tokens: 123, output_tokens: 2, input_tokens_details: { cached_tokens: 0 } }
      : { input_tokens: 123, output_tokens: 2 }));
  for (let i = 0; i < 2; i++) {
    const response = await gw.post();
    assert.equal(response.status, 200);
    await response.text();
  }
  const recent = await gw.admin('/__gateway/recent?n=2');
  assert.equal(recent[0].usage.cachedInputTokens, 0);
  assert.equal(recent[0].usage.uncachedInputTokens, 123);
  assert.equal(Object.hasOwn(recent[1].usage, 'cachedInputTokens'), false);
});

test('model cooldown is not reopened by concurrent failures arriving after its deadline', { timeout: 15000 }, async (t) => {
  const held = new Map();
  let signalArrived;
  const allArrived = new Promise((resolve) => { signalArrived = resolve; });
  const labels = ['first concurrent request', 'second concurrent request', 'third concurrent request'];
  const request = (label) => ({ ...claudeRequest, messages: [{ role: 'user', content: label }] });
  const gw = await fixture(t, (res, req) => {
    const label = req.body.messages[0].content;
    if (labels.includes(label)) {
      held.set(label, res);
      if (held.size === labels.length) signalArrived();
    } else anthropicSuccess(res, req.body);
  }, {
    retry: { maxAttempts: 1, channelMaxAttempts: 1 },
    model: { cooldownMs: 300, maxCooldownMs: 2400, fallback: [] },
    timeout: { anthropicFirstEventMs: 10000, anthropicHeadersMs: 10000 },
  });
  const pending = labels.map((label) => gw.post(request(label), { path: '/v1/messages' }));
  await allArrived;
  jsonError(held.get(labels[0]), { type: 'error', message: 'Service Unavailable' }, 429);
  const first = await pending[0];
  assert.equal(first.status, 429);
  await first.text();

  const cooling = await gw.post(request('check current cooldown'), { path: '/v1/messages' });
  assert.equal(cooling.status, 503);
  const retryAfter = Number(cooling.headers.get('retry-after'));
  assert.ok(Number.isFinite(retryAfter) && retryAfter > 0);
  await cooling.text();
  assert.equal(gw.requests.length, 3, 'the cooldown check must not reach upstream');
  await delay(retryAfter * 1000 + 20);

  for (const label of labels.slice(1)) {
    jsonError(held.get(label), { type: 'error', message: 'Service Unavailable' }, 429);
  }
  for (const pendingResponse of pending.slice(1)) {
    const response = await pendingResponse;
    assert.equal(response.status, 429);
    await response.text();
  }
  const recovered = await gw.post(request('new request after cooldown'), { path: '/v1/messages' });
  assert.equal(recovered.status, 200, 'old in-flight failures must not extend or reopen the expired cooldown');
  assert.match(await recovered.text(), /message_stop/);
  assert.equal(gw.requests.length, 4);
});

test('model cooldown responses identify the local decision and preserve the real upstream error', async (t) => {
  const cooldownMs = 3100;
  const gw = await fixture(t, (res) => {
    jsonError(res, { type: 'error', message: 'Service Unavailable' }, 429);
  }, {
    retry: { maxAttempts: 1, channelMaxAttempts: 1 },
    model: { cooldownMs, maxCooldownMs: 12000, fallback: [] },
  });
  const failed = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(failed.status, 429);
  assert.ok(Number(failed.headers.get('retry-after')) >= Math.ceil(cooldownMs / 1000),
    'the triggering upstream failure must advertise the model cooldown rounded up to seconds');
  await failed.text();
  const cooling = await gw.post({ ...claudeRequest, messages: [{ role: 'user', content: 'another request' }] },
    { path: '/v1/messages' });
  assert.equal(cooling.status, 503);
  const { error } = await cooling.json();
  assert.match(error.message, /模型.*冷却/);
  assert.doesNotMatch(error.message, /上游\s*503|get_channel_failed/);
  assert.equal(error.errorOrigin, 'gateway');
  assert.equal(error.upstreamHttpStatus, 429);
  assert.equal(error.lastUpstreamError, 'Service Unavailable');
  assert.equal(error.attempts, 0);
  assert.equal(gw.requests.length, 1);
});

test('model cooldown clears on a concurrent success and ignores older failures after recovery', { timeout: 15000 }, async (t) => {
  const held = new Map();
  let signalArrived;
  const allArrived = new Promise((resolve) => { signalArrived = resolve; });
  const labels = ['first failing request', 'concurrent successful request', 'late failing request'];
  const request = (label) => ({ ...claudeRequest, messages: [{ role: 'user', content: label }] });
  const gw = await fixture(t, (res, req) => {
    const label = req.body.messages[0].content;
    if (labels.includes(label)) {
      held.set(label, { res, body: req.body });
      if (held.size === labels.length) signalArrived();
    } else anthropicSuccess(res, req.body);
  }, {
    retry: { maxAttempts: 1, channelMaxAttempts: 1 },
    model: { cooldownMs: 3000, maxCooldownMs: 12000, fallback: [] },
    timeout: { anthropicFirstEventMs: 10000, anthropicHeadersMs: 10000 },
  });
  const pending = labels.map((label) => gw.post(request(label), { path: '/v1/messages' }));
  await allArrived;
  jsonError(held.get(labels[0]).res, { type: 'error', message: 'Service Unavailable' }, 429);
  const failed = await pending[0];
  assert.equal(failed.status, 429);
  await failed.text();
  const cooling = await gw.post(request('check cooldown before recovery'), { path: '/v1/messages' });
  assert.equal(cooling.status, 503);
  await cooling.text();
  assert.equal(gw.requests.length, 3);

  const successful = held.get(labels[1]);
  anthropicSuccess(successful.res, successful.body);
  const recovered = await pending[1];
  assert.equal(recovered.status, 200);
  assert.match(await recovered.text(), /message_stop/);
  jsonError(held.get(labels[2]).res, { type: 'error', message: 'Service Unavailable' }, 429);
  const lateFailure = await pending[2];
  assert.equal(lateFailure.status, 429);
  await lateFailure.text();
  const next = await gw.post(request('new request after recovery'), { path: '/v1/messages' });
  assert.equal(next.status, 200, 'an older failure must not undo a successful recovery');
  assert.match(await next.text(), /message_stop/);
  assert.equal(gw.requests.length, 4);
});

test('Claude same-route backoff grows between unavailable retries without changing key or session', { timeout: 10000 }, async (t) => {
  const failuresSentAt = [];
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length <= 2) {
      failuresSentAt.push(Date.now());
      jsonError(res, { type: 'error', message: 'Service Unavailable' }, 429);
    } else anthropicSuccess(res, req.body);
  }, {
    retry: { maxAttempts: 3, channelMaxAttempts: 3, baseDelayMs: 80, maxDelayMs: 400,
      jitterRatio: 0, channelDelayMs: 10, anthropicMinAttemptMs: 0, anthropicRotateOnUnavailable: false },
  });
  const response = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /message_stop/);
  assert.equal(gw.requests.length, 3);
  const [first, second, third] = gw.requests;
  assert.ok(second.at - failuresSentAt[0] >= 60, 'first retry must use the 80ms backoff, not the 10ms channel-switch delay');
  assert.ok(third.at - failuresSentAt[1] >= 140, 'second retry must grow to a 160ms backoff');
  assert.equal(first.headers.authorization, 'Bearer sk-bad-key');
  for (const request of gw.requests) {
    assert.equal(request.headers.authorization, first.headers.authorization);
    assert.equal(request.headers['x-api-key'], first.headers['x-api-key']);
    assert.equal(request.headers.session_id, first.headers.session_id);
    assert.deepEqual(request.body.metadata, first.body.metadata);
  }
  const stats = await gw.stats();
  assert.equal(stats.keySwitches, 0);
  assert.equal(stats.sessions.rotations, 0);
});

test('model cooldown is disabled by default and repeated client requests retain real upstream failures', async (t) => {
  const gw = await fixture(t, (res) => {
    jsonError(res, { type: 'error', message: 'Service Unavailable' }, 429);
  }, { retry: { maxAttempts: 2, channelMaxAttempts: 2, anthropicMinAttemptMs: 0 } });
  for (let i = 0; i < 3; i++) {
    const response = await gw.post(claudeRequest, { path: '/v1/messages' });
    assert.equal(response.status, 429, 'a previous unavailable response must not turn the next POST into a local 503');
    assert.equal(response.headers.get('x-gateway-error-origin'), 'upstream');
    assert.equal(response.headers.get('x-gateway-attempts'), '2');
    assert.equal(response.headers.get('retry-after'), null, 'no model cooldown may invent an upstream retry hint');
    const { error } = await response.json();
    assert.match(error.message, /Service Unavailable/);
    assert.doesNotMatch(error.message, /模型.*冷却|上游\s*503|get_channel_failed/);
    assert.equal(gw.requests.length, (i + 1) * 2, 'every client POST must reach the upstream after the earlier failure');
  }
});

test('disabled model cooldown preserves upstream Retry-After and waits before an internal retry', { timeout: 10000 }, async (t) => {
  let firstFailureSentAt;
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) firstFailureSentAt = Date.now();
    res.setHeader('retry-after', requests.length === 1 ? '1' : '7');
    jsonError(res, { type: 'error', message: 'Service Unavailable' }, 429);
  }, {
    model: { cooldownMs: 0 },
    retry: { maxAttempts: 2, channelMaxAttempts: 2, anthropicMinAttemptMs: 0,
      baseDelayMs: 10, maxDelayMs: 20, jitterRatio: 0 },
  });
  const response = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('x-gateway-error-origin'), 'upstream');
  assert.equal(response.headers.get('x-gateway-attempts'), '2');
  assert.ok(Number(response.headers.get('retry-after')) >= 7, 'the final upstream wait must not be removed or shortened');
  assert.match((await response.json()).error.message, /Service Unavailable/);
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests[1].at - firstFailureSentAt >= 950,
    'the upstream one-second wait must override the local 20ms backoff cap');
  assert.equal(gw.requests[1].headers.authorization, gw.requests[0].headers.authorization);
  assert.equal(gw.requests[1].headers.session_id, gw.requests[0].headers.session_id);
});


test('AT display alias preserves UTF-8 and partial matches at every stream split', () => {
  const host = new URL(AT_BASE).hostname.toUpperCase();
  const bytes = Buffer.from('响应：' + host + '，' + host + ' / an');
  for (let cut = 0; cut <= bytes.length; cut++) {
    const alias = streamAlias();
    const parts = [alias.push(bytes.subarray(0, cut)), alias.push(bytes.subarray(cut)), alias.finish()];
    assert.equal(Buffer.concat(parts).toString(), '响应：AT，AT / an');
  }
});

test('client errors, history, headers and SSE display AT while requests retain the real hostname', async (t) => {
  const host = new URL(AT_BASE).hostname;
  const gw = await fixture(t, (res, req) => {
    assert.equal(req.body.input, host);
    res.setHeader('x-upstream-name', host.toUpperCase());
    if (req.body.stream) {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      event(res, 'response.output_text.delta', { delta: host });
      event(res, 'response.completed', { response: { id: 'resp_alias', status: 'completed' } });
      res.end();
    } else jsonError(res, { type: 'invalid_request_error', message: '直连 ' + host + ' 失败' }, 400);
  });
  const failed = await gw.post({ stream: false, input: host });
  assert.equal(failed.status, 400);
  const body = await failed.text();
  assert.equal(JSON.parse(body).error.message, '直连 AT 失败');
  assert.equal(Number(failed.headers.get('content-length')), Buffer.byteLength(body));
  assert.equal(failed.headers.get('x-upstream-name'), 'AT');
  assert.ok(!JSON.stringify(await gw.admin('/__gateway/recent')).toLowerCase().includes(host));
  const streamed = await gw.post({ input: host });
  assert.equal(streamed.status, 200);
  const events = await streamed.text();
  assert.ok(events.includes('"delta":"AT"') && !events.includes(host));
});

test('AT is displayed in health, hello and circuit-breaker errors while CONNECT uses the actual host', async (t) => {
  const host = new URL(AT_BASE).hostname;
  const targets = [];
  const proxy = http.createServer();
  proxy.on('connect', (req, socket) => { targets.push(req.url); socket.destroy(); });
  const port = await listen(proxy);
  t.after(() => new Promise((resolve) => proxy.close(resolve)));
  const gw = await fixture(t, () => {}, {
    upstream: { baseUrl: 'AT', proxy: 'http://127.0.0.1:' + port },
    retry: { maxAttempts: 1, circuitBreaker: { threshold: 1, cooldownMs: 15000 } },
  });
  for (const path of ['/__gateway/health', '/api/hello']) {
    assert.equal((await gw.admin(path)).upstream, 'AT');
  }
  const failed = await gw.post();
  assert.equal(failed.status, 502);
  const error = (await failed.json()).error;
  assert.equal(error.upstream, 'AT');
  assert.ok(!JSON.stringify(error).toLowerCase().includes(host));
  const blocked = await gw.post();
  assert.equal(blocked.status, 503);
  assert.equal(blocked.headers.get('x-gateway-attempts'), '0');
  assert.match((await blocked.json()).error.message, /网关已熔断/);
  assert.deepEqual(targets, [host + ':443']);
});
