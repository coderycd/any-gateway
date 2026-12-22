'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const https = require('node:https');
const net = require('node:net');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { deepMerge } = require('../lib/config');
const { createKeyPools } = require('../lib/keys');
const { listen } = require('./helpers/listen');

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

async function fixture(t, handle, override = {}) {
  const requests = [];
  const upstream = http.createServer(async (req, res) => {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const raw = Buffer.concat(chunks).toString('utf8');
      const body = raw ? JSON.parse(raw) : {};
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
    get: (pathname, headers = {}) => fetch(`${base}${pathname}`, { headers }),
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

test('service tiers are preserved through key retries and logged separately from upstream tiers', async (t) => {
  let current;
  let rejected = false;
  const gw = await fixture(t, (res, req) => {
    if (current.retry && !rejected) {
      rejected = true;
      return jsonError(res, rateError, 429);
    }
    if (current.fail) return jsonError(res, rateError, 429);
    const tier = current.actual == null ? {} : { service_tier: current.actual };
    if (!current.stream) {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ id: 'resp_tier', model: req.body.model, output: [], ...tier }));
    }
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    if (current.chat) {
      res.write(`data: ${JSON.stringify({ model: req.body.model, choices: [{ delta: { content: 'ok' } }], ...tier })}\n\n`);
      return res.end('data: [DONE]\n\n');
    }
    event(res, 'response.created', { response: { model: req.body.model,
      ...(current.initial ? { service_tier: current.initial } : {}) } });
    event(res, 'response.output_text.delta', { delta: 'ok' });
    // The final tier can differ from response.created, and can arrive in a later HTTP chunk.
    setTimeout(() => {
      event(res, 'response.completed', { response: { id: 'resp_tier', status: 'completed', ...tier } });
      res.end();
    }, 30);
  });
  const cases = [
    { requested: 'priority', initial: 'priority', actual: 'default', stream: true },
    { requested: 'fast', actual: 'fast', stream: true, chat: true },
    { stream: true },
    { requested: 'fast', actual: 'priority', stream: false },
    { requested: 'priority', stream: false },
    { requested: 'priority', actual: 'priority', stream: true, retry: true },
    { requested: 'fast', stream: true, fail: true },
  ];
  for (current of cases) {
    const before = gw.requests.length;
    const response = await gw.post({ stream: current.stream,
      ...(current.requested ? { service_tier: current.requested } : {}) },
    { path: current.chat ? '/v1/chat/completions' : '/v1/responses' });
    assert.equal(response.status, current.fail ? 429 : 200);
    const raw = await response.text();
    for (const request of gw.requests.slice(before)) {
      assert.equal(request.body.service_tier, current.requested);
      assert.equal(request.body.reasoning.effort, 'xhigh');
      if (!current.requested) assert.equal(Object.hasOwn(request.body, 'service_tier'), false);
    }
    if (current.retry) {
      assert.equal(gw.requests.length - before, 2);
      assert.notEqual(gw.requests[before].headers.authorization, gw.requests[before + 1].headers.authorization);
    }
    if (!current.fail && current.actual) assert.ok(raw.includes(`"service_tier":"${current.actual}"`), raw);
    if (!current.fail && !current.actual) assert.equal(raw.includes('service_tier'), false);
    const recent = await (await gw.get('/__gateway/recent')).json();
    const record = recent.at(-1);
    assert.equal(record.requestedServiceTier, current.requested || 'unspecified');
    assert.equal(record.upstreamServiceTier, current.actual || 'unknown');
    assert.equal(!!record.failed, !!current.fail);
  }
  assert.match(gw.output(), /→ POST \/v1\/responses[^\n]*requestedServiceTier=priority/);
  assert.match(gw.output(), /← 流结束 completed[^\n]*requestedServiceTier=priority[^\n]*upstreamServiceTier=default/);
  assert.match(gw.output(), /← 200 完成[^\n]*requestedServiceTier=fast[^\n]*upstreamServiceTier=priority/);
  assert.match(gw.output(), /请求最终失败[^\n]*requestedServiceTier=fast[^\n]*upstreamServiceTier=unknown/);
});

test('default service tier fills only missing OpenAI generation fields and survives key failover', async (t) => {
  let current;
  let rejected = false;
  const gw = await fixture(t, (res, req) => {
    if (current.retry && !rejected) {
      rejected = true;
      return jsonError(res, rateError, 429);
    }
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ id: 'resp_default_tier', model: req.body.model, output: [],
      ...(req.body.service_tier == null ? {} : { service_tier: req.body.service_tier }) }));
  }, { model: { defaultServiceTier: 'priority' }, upstream: { streamify: false } });
  const health = await (await gw.get('/__gateway/health')).json();
  assert.equal(health.defaultServiceTier, 'priority');
  const cases = [
    { path: '/v1/responses', expected: 'priority', source: 'gateway-default' },
    { path: '/v1/chat/completions', expected: 'priority', source: 'gateway-default' },
    ...['default', 'auto', 'flex', 'fast', 'priority', null].map(value =>
      ({ path: '/v1/responses', value, expected: value, source: 'client' })),
    { path: '/v1/responses/compact' },
    { path: '/v1/embeddings' },
    { path: '/v1/messages' },
    { path: '/v1/messages/count_tokens' },
    { path: '/v1beta/models/gemini-example:generateContent' },
    { path: '/v1/responses', expected: 'priority', source: 'gateway-default', retry: true },
  ];
  for (current of cases) {
    const before = gw.requests.length;
    const response = await gw.post({ stream: false,
      ...(Object.hasOwn(current, 'value') ? { service_tier: current.value } : {}) }, { path: current.path });
    assert.equal(response.status, 200);
    await response.text();
    for (const request of gw.requests.slice(before)) {
      assert.equal(request.body.service_tier, current.expected, current.path);
      assert.equal(request.body.reasoning.effort, 'xhigh');
      if (current.expected === undefined) assert.equal(Object.hasOwn(request.body, 'service_tier'), false);
    }
    if (current.retry) {
      assert.equal(gw.requests.length - before, 2);
      assert.notEqual(gw.requests[before].headers.authorization, gw.requests[before + 1].headers.authorization);
    }
    if (current.source) {
      const recent = await (await gw.get('/__gateway/recent')).json();
      assert.equal(recent.at(-1).serviceTierSource, current.source);
      assert.equal(recent.at(-1).requestedServiceTier, current.expected || 'unspecified');
    }
  }
  assert.match(gw.output(), /→ POST \/v1\/responses[^\n]*requestedServiceTier=priority serviceTierSource=gateway-default/);
});

test('metadata-only Responses can retry without forwarding the rejected prefix', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length > 1) return success(res, req.body);
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    event(res, 'response.created', { response: { id: 'resp_rejected', status: 'in_progress' } });
    event(res, 'response.output_item.added', { item: { type: 'message', content: [] } });
    event(res, 'response.content_part.added', { part: { type: 'output_text', text: '' } });
    const timer = setTimeout(() => { event(res, 'response.failed', { response: { status: 'failed', error: rateError } }); res.end(); }, 40);
    t.after(() => clearTimeout(timer));
  });
  const response = await gw.post();
  assert.equal(response.status, 200);
  const raw = await response.text();
  assert.match(raw, /resp_ok/);
  assert.doesNotMatch(raw, /resp_rejected|rate_limit_exceeded|response.failed/);
  assert.equal(gw.requests.length, 2);
});

test('terminal stream failures preserve their error and are reported once without replay', async (t) => {
  const gw = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    event(res, 'response.created', { response: { id: 'resp_partial', status: 'in_progress' } });
    event(res, 'response.output_text.delta', { delta: 'partial answer' });
    const timer = setTimeout(() => event(res, 'response.failed', { response: { id: 'resp_partial', status: 'failed', error: rateError } }), 40);
    t.after(() => clearTimeout(timer));
    // Leave HTTP open: a terminal failure must finish without waiting for the 2s error grace.
  });
  const response = await gw.post();
  assert.equal(response.status, 200);
  const raw = await response.text();
  const events = raw.split('\n\n').flatMap(block => {
    const data = block.split('\n').find(line => line.startsWith('data: '));
    return data ? [JSON.parse(data.slice(6))] : [];
  });
  assert.equal(events.filter(e => e.type === 'response.failed').length, 1);
  assert.doesNotMatch(raw, /stream_truncated/);
  assert.match(raw, /partial answer/);
  assert.equal(gw.requests.length, 1);
  const recent = await (await gw.get('/__gateway/recent')).json();
  assert.equal(recent[0].failed, true);
  assert.equal(recent[0].status, 200);
  assert.equal(recent[0].errorStatus, 429);
  assert.equal(recent[0].upstreamError.code, 'rate_limit_exceeded');
  const stats = await gw.stats();
  assert.equal(stats.ok, 0);
  assert.equal(stats.failed, 1);
  assert.equal(stats.truncated, 0);
  assert.match(gw.output(), /← 流结束 failed/);
});

test('a nonterminal stream error receives one failure terminal with the original error', async (t) => {
  const gw = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    event(res, 'response.output_text.delta', { delta: 'partial' });
    const timer = setTimeout(() => { event(res, 'error', { error: rateError }); res.end(); }, 30);
    t.after(() => clearTimeout(timer));
  });
  const raw = await (await gw.post()).text();
  assert.equal((raw.match(/event: response.failed/g) || []).length, 1);
  assert.doesNotMatch(raw, /stream_truncated/);
  assert.match(raw, /rate_limit_exceeded/);
  assert.equal(gw.requests.length, 1);
});

const concurrencyRecovery = { retry: { maxElapsedMs: 150, sessionConcurrencyCrossPoolFailover: true,
  sessionConcurrencyRecoveryMs: 400, sessionConcurrencyMinAttemptMs: 40,
  baseDelayMs: 10, channelDelayMs: 10, maxDelayMs: 10, jitterRatio: 0 } };
const concurrencyError = { code: 'session_concurrency_limit', type: 'new_api_error', message: 'Channel concurrent session limit reached' };

test('slow concurrency rejection leaves a fixed recovery window for the fresh key', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    const timer = setTimeout(() => requests.length === 1 ? jsonError(res, concurrencyError, 429) : success(res, req.body),
      requests.length === 1 ? 100 : 200);
    t.after(() => clearTimeout(timer));
  }, concurrencyRecovery);
  const response = await gw.post({ input: [{ type: 'reasoning', encrypted_content: 'opaque', summary: [] }] });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /resp_ok/);
  assert.equal(gw.requests.length, 2);
  assert.notEqual(gw.requests[0].headers.authorization, gw.requests[1].headers.authorization);
  assert.equal(gw.requests[0].headers.session_id, gw.requests[1].headers.session_id);
  assert.match(gw.output(), /retryBudgetScope=session-concurrency-recovery/);
});

test('insufficient fresh-key time returns the original concurrency rejection', async (t) => {
  const gw = await fixture(t, (res) => {
    const timer = setTimeout(() => jsonError(res, concurrencyError, 429), 80);
    t.after(() => clearTimeout(timer));
  }, { retry: { ...concurrencyRecovery.retry, maxElapsedMs: 160, sessionConcurrencyRecoveryMs: 0, sessionConcurrencyMinAttemptMs: 150 } });
  const response = await gw.post();
  assert.equal(response.status, 429);
  assert.match(await response.text(), /session_concurrency_limit/);
  assert.equal(gw.requests.length, 1);
});

test('concurrency recovery respects the client deadline and retains the preceding HTTP rejection', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length !== 1) return;
    const timer = setTimeout(() => jsonError(res, concurrencyError, 429), 60);
    t.after(() => clearTimeout(timer));
  }, { retry: { ...concurrencyRecovery.retry, sessionConcurrencyMinAttemptMs: 0 }, timeout: { clientGraceMs: 10 } });
  const began = Date.now();
  const response = await gw.post({}, { headers: { 'x-stainless-timeout': '0.3' } });
  assert.equal(response.status, 504);
  const raw = await response.text();
  assert.ok(Date.now() - began < 1500);
  assert.equal(gw.requests.length, 2);
  assert.match(raw, /previousUpstreamHttpStatus/);
  const recent = await (await gw.get('/__gateway/recent')).json();
  assert.equal(recent[0].previousUpstreamHttpStatus, 429);
  assert.equal(recent[0].previousUpstreamErrorCode, 'session_concurrency_limit');
  assert.equal(recent[0].upstreamHttpStatus, null);
});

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

test('overlapping responses honor the latest outstanding upstream deadline for this key/model', () => {
  const pool = createKeyPools(['only-key']).shared;
  const key = pool.pick('model');
  pool.penalize(key, 'rate-limit', 'model', 30000);
  const deadline = pool.until(key, 'model');
  assert.ok(pool.coolingFor(key, 'model') > 0);
  for (const hint of [2000, 0, null]) {
    pool.penalize(key, 'rate-limit', 'model', hint);
    assert.equal(pool.until(key, 'model'), deadline);
  }
  pool.reward(key, 'model');
  assert.equal(pool.until(key, 'model'), deadline);
  assert.equal(pool.coolingLeft('other-model'), 0);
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

test('direct Antigravity key preserves Gemini requests and overrides a legacy client alias', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.path.includes('streamGenerateContent')) {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      return res.end(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'ok' }] }, finishReason: 'STOP' }] })}\n\n`);
    }
    success(res, req.body);
  }, { upstream: { keyRouting: { ...isolatedRouting, antigravity: [] },
    clientKeyRouting: { antigravity: 'anthropic' }, antigravityApiKey: '  sk-antigravity-direct  ' } });
  const body = { contents: [{ role: 'user', parts: [{ text: 'hello' }] }] };
  const response = await gw.post(body, { path: '/v1beta/models/gemini-example:streamGenerateContent?alt=sse',
    body: JSON.stringify(body), headers: { 'user-agent': 'Antigravity/1.0', authorization: 'Bearer sk-bad-key', 'x-goog-api-key': 'sk-bad-key' } });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /STOP/);
  assert.equal(gw.requests[0].headers.authorization, 'Bearer sk-antigravity-direct');
  assert.equal(gw.requests[0].headers['x-goog-api-key'], 'sk-antigravity-direct');
  assert.deepEqual(gw.requests[0].body, body);
  assert.equal(gw.requests[0].headers['anthropic-version'], undefined);
  await (await gw.post()).text();
  assert.equal(gw.requests[1].headers.authorization, 'Bearer sk-good-key');
  assert.match(gw.output(), /keyRoutingSource=antigravityApiKey/);
  assert.doesNotMatch(gw.output(), /sk-antigravity-direct/);
  assert.equal((await gw.stats()).antigravityKeyConfigured, true);
});

test('an empty Antigravity assignment asks for the dedicated field and works after it is filled', async (t) => {
  const gw = await fixture(t, (res, req) => success(res, req.body), {
    upstream: { keyRouting: { ...isolatedRouting, antigravity: [] }, antigravityApiKey: '' },
  });
  const denied = await gw.post({}, { headers: { 'user-agent': 'Antigravity/1.0' } });
  assert.equal(denied.status, 503);
  assert.match((await denied.json()).error.message, /upstream.antigravityApiKey/);
  assert.equal(gw.requests.length, 0);
  await gw.restart('sk-bad-key', { upstream: { antigravityApiKey: 'sk-antigravity-direct' } });
  const response = await gw.post({}, { headers: { 'user-agent': 'Antigravity/1.0' } });
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests[0].headers.authorization, 'Bearer sk-antigravity-direct');
});

test('direct Antigravity key works with a shared pool without mixing client credentials', async (t) => {
  const gw = await fixture(t, (res, req) => success(res, req.body), {
    upstream: { keyRouting: null, antigravityApiKey: 'sk-antigravity-direct' },
  });
  const response = await gw.post({}, { headers: { 'user-agent': 'Antigravity/1.0', 'x-api-key': 'sk-bad-key' } });
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests[0].headers.authorization, 'Bearer sk-antigravity-direct');
  assert.equal(gw.requests[0].headers['x-api-key'], undefined);
  await (await gw.post()).text();
  assert.equal(gw.requests[1].headers.authorization, 'Bearer sk-bad-key');
});

test('Antigravity explicitly reuses the first key while Gemini remains native and Codex keeps its pool', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.path.includes('streamGenerateContent')) {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      return res.end(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'ok' }] }, finishReason: 'STOP' }] })}\n\n`);
    }
    if (req.path === '/v1/messages') return anthropicSuccess(res, req.body);
    success(res, req.body);
  }, { upstream: { keyRouting: isolatedRouting, clientKeyRouting: { antigravity: 'anthropic' } } });
  const body = { contents: [{ role: 'user', parts: [{ text: 'hello' }] }], generationConfig: { temperature: 0.5 } };
  const response = await gw.post(body, { path: '/v1beta/models/gemini-example:streamGenerateContent?alt=sse',
    body: JSON.stringify(body), headers: { 'user-agent': 'Antigravity/1.0',
      authorization: 'Bearer sk-bad-key', 'x-goog-api-key': 'sk-bad-key' } });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /STOP/);
  const native = gw.requests[0];
  assert.equal(native.path, '/v1beta/models/gemini-example:streamGenerateContent?alt=sse');
  assert.equal(native.headers.authorization, 'Bearer sk-bad-key');
  assert.equal(native.headers['x-goog-api-key'], 'sk-bad-key');
  assert.equal(native.headers['anthropic-version'], undefined);
  assert.equal(native.headers['x-api-key'], undefined);
  assert.deepEqual(native.body, body);
  await (await gw.post()).text();
  assert.equal(gw.requests[1].headers.authorization, 'Bearer sk-good-key');
  await (await gw.post(claudeRequest, { path: '/v1/messages' })).text();
  assert.equal(gw.requests[2].headers.authorization, 'Bearer sk-bad-key');
  assert.match(gw.output(), /keyRoutingSource=clientKeyRouting/);
  assert.deepEqual((await gw.stats()).clientKeyRouting, { antigravity: 'anthropic' });
});

test('Antigravity client mapping to an empty pool refuses other client and shared keys', async (t) => {
  const gw = await fixture(t, (res, req) => success(res, req.body), {
    upstream: { keyRouting: { anthropic: [], openai: [1, 2] }, clientKeyRouting: { antigravity: 'anthropic' } },
  });
  const response = await gw.post({}, { headers: { 'user-agent': 'Antigravity/1.0', authorization: 'Bearer sk-good-key' } });
  assert.equal(response.status, 503);
  assert.equal((await response.json()).error.code, 'client_key_pool_empty');
  assert.equal(gw.requests.length, 0);
});

test('Antigravity Chat Completions streams its first token through its own key pool', async (t) => {
  let release;
  t.after(() => release?.());
  const gw = await fixture(t, (res, req) => {
    if (req.path === '/v1/models') {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ data: [] }));
    }
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(`data: ${JSON.stringify({ choices: [{ delta: { content: 'hello' } }] })}\n\n`);
    release = () => { res.end('data: [DONE]\n\n'); };
  }, { upstream: { apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-antigravity-key'],
    keyRouting: { anthropic: [1], openai: [2], antigravity: [3] } } });
  const body = { model: 'gemini-example', stream: true, messages: [{ role: 'user', content: 'hello' }] };
  const response = await gw.post(body, { path: '/v1/chat/completions', body: JSON.stringify(body),
    headers: { 'user-agent': 'Antigravity/1.0', 'x-goog-api-client': 'test/1.0' }, signal: AbortSignal.timeout(2000) });
  assert.equal(response.status, 200);
  release();
  assert.match(await response.text(), /hello/);
  assert.equal(gw.requests[0].headers.authorization, 'Bearer sk-antigravity-key');
  assert.equal(gw.requests[0].headers['user-agent'], 'Antigravity/1.0');
  assert.equal(gw.requests[0].headers['x-goog-api-client'], 'test/1.0');
  assert.deepEqual(gw.requests[0].body, body);
  const models = await gw.get('/v1/models', { 'user-agent': 'Antigravity/1.0' });
  assert.equal(models.status, 200);
  await models.text();
  assert.equal(gw.requests[1].headers.authorization, 'Bearer sk-antigravity-key');
  assert.equal(gw.requests[1].headers.session_id, undefined);
  assert.equal(gw.requests[1].headers.conversation_id, undefined);
  assert.deepEqual((await gw.stats()).keys.map((entry) => entry.protocol), ['anthropic', 'openai', 'antigravity']);
});

const geminiPath = '/v1beta/models/gemini-example:streamGenerateContent?alt=sse';
const geminiBody = { contents: [{ role: 'user', parts: [{ text: 'hello' }] }],
  generationConfig: { maxOutputTokens: 32, thinkingConfig: { thinkingBudget: 16 } },
  tools: [{ functionDeclarations: [{ name: 'lookup', parameters: { type: 'OBJECT' } }] }] };
const geminiResult = { candidates: [{ index: 0, finishReason: 'STOP', content: { role: 'model', parts: [
  { text: 'thinking', thought: true, thoughtSignature: 'opaque-reasoning-signature' },
  { functionCall: { name: 'lookup', args: { q: '中文' } }, thoughtSignature: 'opaque-tool-signature' },
  { text: 'OK' },
] } }], modelVersion: 'gemini-example', responseId: 'native-response',
usageMetadata: { promptTokenCount: 33, candidatesTokenCount: 13, thoughtsTokenCount: 4, cachedContentTokenCount: 7 } };
const geminiConfig = { gemini: { antigravityStreamViaGenerate: true, heartbeatMs: 10, timeoutMs: 1500 },
  upstream: { apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-gemini-key'],
    keyRouting: { anthropic: [1], openai: [2], antigravity: [3] } } };
const geminiOptions = { path: geminiPath, body: JSON.stringify(geminiBody),
  headers: { 'user-agent': 'Antigravity/1.0', accept: 'text/event-stream' } };
function geminiFrames(text) {
  // Matches the Go GenAI SDK: every nonempty line must be data containing JSON.
  return text.split('\n').filter(Boolean).map((line) => {
    assert.ok(line.startsWith('data: '), line);
    return JSON.parse(line.slice(6));
  });
}

test('concurrent Antigravity models keep native paths and independent outcomes despite force and aliases', async (t) => {
  let releaseNeon;
  t.after(() => releaseNeon?.());
  const error = { error: { code: 'model_not_found', type: 'new_api_error', message: 'No channel for gemini-4-carbon' } };
  const gw = await fixture(t, (res, req) => {
    if (req.path.includes('gemini-4-carbon:')) {
      res.writeHead(503, { 'content-type': 'application/json' });
      return res.end(JSON.stringify(error));
    }
    assert.equal(req.path, '/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse');
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'neon output' }] } }],
      modelVersion: 'gemini-4-neon' })}\n\n`);
    releaseNeon = () => res.end(`data: ${JSON.stringify({ candidates: [{ finishReason: 'STOP' }],
      modelVersion: 'gemini-4-neon' })}\n\n`);
  }, { upstream: geminiConfig.upstream,
    model: { force: 'gpt-do-not-inject', aliases: { 'gemini-4-neon': 'gemini-4-carbon' }, fallback: ['gemini-4-carbon'] } });
  const options = { body: JSON.stringify(geminiBody), headers: geminiOptions.headers, signal: AbortSignal.timeout(5000) };
  const neon = await gw.post({}, { ...options, path: '/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse' });
  assert.equal(neon.status, 200, 'the first native chunk must be forwarded before completion');
  const carbon = await gw.post({}, { ...options, path: '/v1beta/models/gemini-4-carbon:streamGenerateContent?alt=sse' });
  assert.equal(carbon.status, 503);
  assert.equal(carbon.headers.get('x-gateway-attempts'), '1');
  assert.deepEqual(await carbon.json(), error);
  assert.equal(gw.requests.length, 2);
  releaseNeon();
  assert.match(await neon.text(), /neon output/);
  for (const request of gw.requests) assert.deepEqual(request.body, geminiBody);
  const recent = await gw.admin('/__gateway/recent');
  for (const model of ['gemini-4-carbon', 'gemini-4-neon']) {
    const record = recent.find((r) => r.clientModel === model);
    assert.ok(record, JSON.stringify(recent));
    assert.equal(record.upstreamRequestedModel, model);
    assert.equal(record.requestModelSource, 'client-url');
    assert.equal(record.modelRewritten, false);
    assert.equal(record.clientPath, `/v1beta/models/${model}:streamGenerateContent`);
    assert.equal(record.status, model.endsWith('carbon') ? 503 : 200);
  }
  const repeated = await gw.post({}, { ...options, path: '/v1beta/models/gemini-4-carbon:streamGenerateContent?alt=sse' });
  assert.equal(repeated.status, 503);
  assert.deepEqual(await repeated.json(), error);
  assert.equal(gw.requests.length, 3, 'a new client request must still reach the upstream');
  assert.equal((await gw.stats()).fallbacks, 0);
  assert.match(gw.output(), /clientModel=gemini-4-neon upstreamRequestedModel=gemini-4-neon requestModelSource=client-url modelRewritten=false/);
});

test('Gemini bridge sends headers and JSON heartbeats before slow generation and preserves tools/signatures', async (t) => {
  let release;
  const gw = await fixture(t, (res) => {
    release = () => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(geminiResult));
    };
  }, { ...geminiConfig, timeout: { firstEventMs: 30, headersMs: 30 } });
  const response = await gw.post({}, { ...geminiOptions, signal: AbortSignal.timeout(1000) });
  assert.equal(response.headers.get('content-type'), 'text/event-stream; charset=utf-8');
  assert.equal(response.headers.get('x-gateway-gemini-mode'), 'generate-content');
  for (let n = 0; !release && n < 100; n++) await delay(5);
  assert.ok(release);
  await delay(90); // The ordinary 30 ms upstream timeout must not kill this mode.
  release();
  const frames = geminiFrames(await response.text());
  assert.ok(frames.length > 2);
  assert.ok(frames.slice(0, -1).every((frame) => JSON.stringify(frame) === '{}'));
  assert.deepEqual(frames.at(-1), geminiResult);
  const request = gw.requests[0];
  assert.equal(request.path, '/v1beta/models/gemini-example:generateContent');
  assert.deepEqual(request.body, geminiBody);
  assert.equal(request.headers.accept, 'application/json');
  assert.equal(request.headers.authorization, 'Bearer sk-gemini-key');
  assert.equal(request.headers['x-goog-api-key'], 'sk-gemini-key');
  assert.equal(request.headers.session_id, 'client-session'); // The caller's header is preserved, not synthesized.
  assert.equal(request.headers['x-api-key'], undefined);
  const stats = await gw.stats();
  assert.equal(stats.ok, 1);
  assert.equal(stats.attempts, 1);
  const recent = await gw.admin('/__gateway/recent');
  assert.equal(recent[0].geminiMode, 'generate-content');
  assert.equal(recent[0].usage.inputTokens, 33);
  assert.equal(recent[0].usage.outputTokens, 13);
  assert.equal(recent[0].usage.terminal, 'gemini.finish');
});

test('Gemini bridge errors use numeric native API codes after SSE headers are committed', async (t) => {
  const gw = await fixture(t, (res) => jsonError(res, {
    code: 'rate_limit', message: 'quota exhausted', status: 'RESOURCE_EXHAUSTED',
  }, 429), { ...geminiConfig, retry: { maxAttempts: 1 } });
  const response = await gw.post({}, geminiOptions);
  const frames = geminiFrames(await response.text());
  const error = frames.at(-1).error;
  assert.equal(error.code, 429);
  assert.equal(error.message, 'quota exhausted');
  assert.equal(error.status, 'RESOURCE_EXHAUSTED');
  assert.equal((await gw.stats()).failed, 1);
  assert.equal((await gw.stats()).ok, 0);
});

test('Gemini bridge reports explicit HTTP 200 errors and unparseable bodies', async (t) => {
  const bodies = [JSON.stringify({ error: { code: 500, message: 'native upstream failed' } }), '',
    '{invalid json', 'null' ];
  const gw = await fixture(t, (res, req, requests) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(bodies[requests.length - 1]);
  }, { ...geminiConfig, retry: { maxAttempts: 1 } });
  for (const body of bodies) {
    const response = await gw.post({}, geminiOptions);
    const error = geminiFrames(await response.text()).at(-1).error;
    assert.ok(error.code >= 400, body);
  }
  const stats = await gw.stats();
  assert.equal(stats.failed, bodies.length);
  assert.equal(stats.ok, 0);
});

test('Gemini bridge preserves valid upstream JSON without adding completion, candidates or limits', async (t) => {
  const responses = [{ candidates: [] }, {},
    { candidates: [{ content: { parts: [{ text: 'provided text' }] } }] },
    { usageMetadata: { promptTokenCount: 12 } }];
  const gw = await fixture(t, (res, req, requests) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(responses[requests.length - 1]));
  }, geminiConfig);
  for (const upstream of responses) {
    const frames = geminiFrames(await (await gw.post({}, geminiOptions)).text());
    assert.deepEqual(frames.at(-1), upstream);
    assert.ok(frames.slice(0, -1).every((frame) => Object.keys(frame).length === 0));
    assert.equal(frames.at(-1).candidates?.[0]?.finishReason, undefined);
  }
  const recent = await gw.admin('/__gateway/recent');
  assert.equal(recent[0].usage.inputTokens, undefined);
  assert.equal(recent[0].usage.outputTokens, undefined);
  assert.equal(recent[3].usage.inputTokens, 12);
  assert.equal(recent[3].usage.outputTokens, undefined);
  assert.equal(recent[3].usage.reasoningTokens, undefined);
});

test('actual upstream HTTP errors retain root fields, details and status without added defaults', async (t) => {
  const upstream = { request_id: 'upstream-original-id', error: { code: 'get_channel_failed',
    message: 'rate limit | permission denied', status: 'UPSTREAM_PROVIDED', details: [{ reason: 'original' }] } };
  const gw = await fixture(t, (res) => {
    res.writeHead(500, { 'content-type': 'application/json', 'x-ratelimit-limit-requests': '17' });
    res.end(JSON.stringify(upstream));
  }, { retry: { maxAttempts: 1 } });
  const response = await gw.post();
  assert.equal(response.status, 500);
  assert.equal(response.headers.get('x-gateway-status-origin'), 'upstream-http');
  assert.equal(response.headers.get('x-ratelimit-limit-requests'), '17');
  assert.deepEqual(await response.json(), upstream);
  assert.equal((await gw.stats()).retry429, 0);
});

test('Gemini bridge keeps upstream mixed channel errors and their actual HTTP statuses', async (t) => {
  const error = { code: 'get_channel_failed', type: 'new_api_error',
    message: 'vertex invalid_grant: account not found | Permission aiplatform.endpoints.predict denied | channel request rate limit' };
  const statuses = [500, 503, 429];
  const gw = await fixture(t, (res, req, requests) => jsonError(res, error, statuses[requests.length - 1]),
    { ...geminiConfig, retry: { maxAttempts: 1 } });
  for (const status of statuses) {
    const response = await gw.post({}, geminiOptions);
    const frame = geminiFrames(await response.text()).at(-1);
    assert.equal(frame.error.code, status);
    assert.equal(frame.error.status, undefined);
    assert.deepEqual(frame.upstreamError, error);
    assert.deepEqual(frame.upstreamResponse, { error });
    assert.equal(frame.error.gateway.upstreamHttpStatus, status);
    assert.equal(frame.error.gateway.statusOrigin, 'upstream-http');
  }
  assert.equal((await gw.stats()).sessions.cooling, 0);
  assert.doesNotMatch(gw.output(), /换 key 无解|模型级故障|已切换上游会话/);
});

test('Gemini bridge preserves upstream root metadata and real retry headers after SSE starts', async (t) => {
  const original = { request_id: 'original-rid', vendor_field: { trace: 'kept' },
    error: { message: 'backend overloaded', code: 'get_channel_failed', details: [{ reason: 'provided' }] } };
  const gw = await fixture(t, (res) => {
    res.writeHead(503, { 'content-type': 'application/json', 'retry-after': '19', 'x-ratelimit-limit-requests': '7' });
    res.end(JSON.stringify(original));
  }, { ...geminiConfig, retry: { maxAttempts: 1 } });
  const result = geminiFrames(await (await gw.post({}, geminiOptions)).text()).at(-1);
  assert.deepEqual(result.upstreamResponse, original);
  assert.deepEqual(result.upstreamError, original.error);
  assert.equal(result.request_id, original.request_id);
  assert.deepEqual(result.vendor_field, original.vendor_field);
  assert.equal(result.error.gateway.upstreamRetryHeaders['retry-after'], '19');
  assert.equal(result.error.gateway.upstreamRetryHeaders['x-ratelimit-limit-requests'], '7');
  assert.equal(result.error.gateway.retryAfterMs, 19000);
  assert.equal(result.error.status, undefined);
});

test('Gemini bridge forwards a safety-blocked native response without inventing candidates', async (t) => {
  const blocked = { promptFeedback: { blockReason: 'SAFETY' }, usageMetadata: { promptTokenCount: 9 } };
  const gw = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(blocked));
  }, geminiConfig);
  assert.deepEqual(geminiFrames(await (await gw.post({}, geminiOptions)).text()).at(-1), blocked);
});

test('Gemini bridge limits waiting before and after upstream headers and cancels the upstream', async (t) => {
  let closed = 0;
  const gw = await fixture(t, (res, req, requests) => {
    res.on('close', () => closed++);
    if (requests.length === 2) {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.flushHeaders();
      res.write('{"candidates":[');
    }
  }, { ...geminiConfig, gemini: { ...geminiConfig.gemini, timeoutMs: 100 }, retry: { maxAttempts: 1 } });
  for (let n = 0; n < 2; n++) {
    const response = await gw.post({}, { ...geminiOptions, signal: AbortSignal.timeout(2000) });
    assert.equal(geminiFrames(await response.text()).at(-1).error.code, 504);
  }
  for (let n = 0; closed < 2 && n < 100; n++) await delay(5);
  assert.equal(closed, 2);
});

test('Gemini bridge aborts generation when the client cancels and does not retry it', async (t) => {
  let closed = false;
  const gw = await fixture(t, (res) => {
    res.on('close', () => { closed = true; });
    res.writeHead(200, { 'content-type': 'application/json' });
    res.flushHeaders();
  }, geminiConfig);
  const response = await gw.post({}, geminiOptions);
  for (let n = 0; !gw.requests.length && n < 100; n++) await delay(5);
  await response.body.cancel();
  for (let n = 0; !closed && n < 100; n++) await delay(5);
  assert.ok(closed);
  assert.equal(gw.requests.length, 1);
  assert.equal((await gw.stats()).clientClosed, 1);
});

test('Gemini bridge retries a transient failure before emitting the final native result', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) return jsonError(res, { message: 'temporary backend failure' }, 503);
    const timer = setTimeout(() => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(geminiResult));
    }, 90);
    res.once('close', () => clearTimeout(timer));
  }, { ...geminiConfig, retry: { maxElapsedMs: 40 } });
  const frames = geminiFrames(await (await gw.post({}, geminiOptions)).text());
  assert.ok(frames.every((frame) => !frame.error));
  assert.deepEqual(frames.at(-1), geminiResult);
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests.every((req) => req.headers.authorization === 'Bearer sk-gemini-key'));
  assert.ok(gw.requests.every((req) => JSON.stringify(req.body) === JSON.stringify(geminiBody)));
});

test('Gemini bridge rejects unexpected SSE from generateContent and leaves other clients native', async (t) => {
  const gw = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(`data: ${JSON.stringify(geminiResult)}\n\n`);
  }, { ...geminiConfig, retry: { maxAttempts: 1 } });
  const bridged = geminiFrames(await (await gw.post({}, geminiOptions)).text());
  assert.equal(bridged.at(-1).error.code, 502);
  const native = await gw.post({}, { ...geminiOptions, headers: { 'user-agent': 'AnotherClient/1.0' } });
  assert.deepEqual(geminiFrames(await native.text()), [geminiResult]);
  assert.equal(gw.requests[1].path, geminiPath);
  assert.equal(native.headers.get('x-gateway-gemini-mode'), null);
});

test('native Gemini model discovery repairs bare resource names and leaves OpenAI lists intact', async (t) => {
  const gw = await fixture(t, (res, req) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(req.path.startsWith('/v1beta/models')
      ? { models: [{ name: 'gemini-example', supportedGenerationMethods: null }], nextPageToken: 'page-2' }
      : { data: [{ id: 'gemini-example' }] }));
  });
  const native = await gw.get('/v1beta/models?pageSize=20');
  assert.equal(native.status, 200);
  const raw = await native.text();
  assert.equal(Number(native.headers.get('content-length')), Buffer.byteLength(raw));
  assert.deepEqual(JSON.parse(raw), {
    models: [{ name: 'models/gemini-example', supportedGenerationMethods: null }], nextPageToken: 'page-2',
  });
  const openai = await gw.get('/v1/models');
  assert.deepEqual(await openai.json(), { data: [{ id: 'gemini-example' }] });
  assert.equal(gw.requests[0].path, '/v1beta/models?pageSize=20');
});

test('Antigravity native Gemini paths and credentials are forwarded without OpenAI body fields', async (t) => {
  const gw = await fixture(t, (res, req) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(req.path.startsWith('/v1beta/models?') ? { models: [] } : { candidates: [] }));
  }, { upstream: { keyRouting: { anthropic: [], openai: [2], antigravity: [1] } },
    model: { force: 'gpt-do-not-inject' } });
  const headers = { 'x-gateway-client': 'antigravity', 'x-goog-api-key': 'client-old-key' };
  const models = await gw.get('/v1beta/models?pageSize=20&key=client-old-key', headers);
  assert.equal(models.status, 200);
  await models.text();
  const body = { contents: [{ role: 'user', parts: [{ text: 'hello' }] }], generationConfig: { temperature: 0.5 } };
  const response = await gw.post(body, { path: '/v1beta/models/gemini-example:generateContent',
    body: JSON.stringify(body), headers: { ...headers, session_id: '' } });
  assert.equal(response.status, 200);
  await response.text();
  assert.deepEqual(gw.requests.map((r) => r.path), ['/v1beta/models?pageSize=20', '/v1beta/models/gemini-example:generateContent']);
  assert.ok(gw.requests.every((r) => r.headers.authorization === 'Bearer sk-bad-key' &&
    r.headers['x-goog-api-key'] === 'sk-bad-key' && r.headers['x-gateway-client'] === undefined));
  assert.deepEqual(gw.requests[1].body, body);
});

test('Antigravity empty upstream streams return HTTP 502 with response diagnostics', async (t) => {
  const gw = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end();
  }, { retry: { maxAttempts: 1 }, upstream: { keyRouting: isolatedRouting } });
  const body = { contents: [{ role: 'user', parts: [{ text: 'hello' }] }] };
  const response = await gw.post(body, {
    path: '/v1beta/models/gemini-example:streamGenerateContent?alt=sse', body: JSON.stringify(body),
    headers: { 'user-agent': 'Antigravity/1.0' },
  });
  assert.equal(response.status, 502);
  assert.equal(response.headers.get('x-gateway-attempts'), '1');
  const error = await response.json();
  assert.match(error.error.message, /响应体为 0 字节/);
  assert.equal(error.error.gateway.emptyStream, true);
  assert.equal(error.error.gateway.upstreamBodyBytes, 0);
  assert.equal(error.error.gateway.upstreamHttpStatus, 200);
  assert.equal(gw.requests.length, 1);
  assert.match(gw.output(), /upstreamAlt=sse/);
  assert.match(gw.output(), /emptyStream=true/);
});

test('Antigravity pool uses the requested wire protocol and never borrows an unassigned key', async (t) => {
  const gw = await fixture(t, (res, req) => anthropicSuccess(res, req.body), {
    upstream: { keyRouting: { anthropic: [], openai: [2], antigravity: [1] } },
  });
  const response = await gw.post(claudeRequest, { path: '/v1/messages', headers: { 'x-gateway-client': 'antigravity' } });
  assert.equal(response.status, 200);
  await response.text();
  assert.equal(gw.requests[0].headers['x-api-key'], 'sk-bad-key');
  assert.equal(gw.requests[0].headers['anthropic-version'], '2023-06-01');
  await gw.restart('sk-bad-key', { upstream: { keyRouting: { anthropic: [1], openai: [2], antigravity: [] } } });
  const denied = await gw.post({}, { headers: { 'x-gateway-client': 'antigravity' } });
  assert.equal(denied.status, 503);
  assert.equal((await denied.json()).error.code, 'client_key_pool_empty');
  assert.equal(gw.requests.length, 1);
});

test('model_not_found preserves upstream HTTP 503 without retrying, cooling or rotating a client session', async (t) => {
  const gw = await fixture(t, (res) => jsonError(res, { code: 'model_not_found', type: 'new_api_error',
    message: 'No available channel for model gemini-example under group default (distributor)' }, 503),
    { upstream: { keyRouting: isolatedRouting }, retry: { maxAttempts: 2 } });
  for (let i = 0; i < 2; i++) {
    const response = await gw.post({ model: 'gemini-example' }, { path: '/v1/chat/completions' });
    assert.equal(response.status, 503);
    assert.equal(response.headers.get('x-gateway-attempts'), '1');
    await response.text();
  }
  assert.ok(gw.requests.every((r) => r.headers.session_id === 'client-session'));
  assert.equal(gw.requests.length, 2);
  assert.equal((await gw.stats()).sessions.cooling, 0);
  assert.match(gw.output(), /本次上游返回模型\/渠道错误/);
});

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
    if (failAll || req.headers.authorization === 'Bearer sk-good-key') return failStream(res, rateError, { 'retry-after': '60' });
    success(res, req.body);
  }, { retry: { respectRetryAfter: false }, upstream: { apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key'],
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
  assert.equal(stats.keys[0].cooling, 0);
  assert.match(gw.output(), /errorStatus=429/);
});

test('hintless SSE limits cap each request at two attempts and allow the next POST', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.body.model === MODEL) failStream(res);
    else success(res, req.body);
  });
  const response = await gw.post();
  assert.equal(response.status, 429);
  assert.equal(response.headers.get('x-gateway-attempts'), '2');
  assert.equal(response.headers.get('retry-after'), null);
  assert.equal((await response.json()).error.code, 'rate_limit_exceeded');
  assert.equal(gw.requests.length, 2);
  const repeated = await gw.post();
  assert.equal(repeated.status, 429);
  assert.equal(repeated.headers.get('x-gateway-attempts'), '2');
  assert.equal(repeated.headers.get('retry-after'), null);
  await repeated.text();
  assert.equal(gw.requests.length, 4);
  const other = await gw.post({ model: 'gpt-6-astra' });
  assert.equal(other.status, 200);
  await other.text();
});

test('Claude concurrent-session 429s without a wait allow an immediate client retry even with legacy config', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length > 2) return anthropicSuccess(res, req.body);
    res.writeHead(429, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ type: 'error', error: { type: 'new_api_error', message: 'Channel concurrent session limit reached (20), please retry later' } }));
  }, { upstream: { keyRouting: isolatedRouting, keyCooldownMs: 60000, keyMaxCooldownMs: 600000 }, retry: { anthropicMinAttemptMs: 0 } });
  const first = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(first.status, 429);
  assert.equal(first.headers.get('retry-after'), null);
  assert.equal(first.headers.get('x-gateway-attempts'), '2');
  assert.match((await first.json()).error.message, /Channel concurrent session limit reached/);
  const retry = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(retry.status, 200);
  await retry.text();
  assert.equal(gw.requests.length, 3);
});

test('HTTP 200 JSON errors on the last attempt are failures, including a single-key cooldown', async (t) => {
  const gw = await fixture(t, (res) => {
    res.setHeader('retry-after', '3');
    jsonError(res, rateError);
  }, {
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
  assert.equal(repeated.headers.get('retry-after'), '3');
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
  // Leave room for Windows scheduling and request preparation so this test
  // exercises a hanging second attempt rather than correctly skipping it.
  const budgetMs = 1000;
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) jsonError(res, { type: 'server_error', message: 'temporary failure' }, 500);
    else {
      const timer = setTimeout(() => success(res, req.body), 5000);
      res.once('close', () => clearTimeout(timer));
    }
  }, { retry: { maxElapsedMs: budgetMs } });
  const started = Date.now();
  const response = await gw.post();
  assert.equal(response.status, 504);
  await response.text();
  assert.ok(Date.now() - started < budgetMs + 1000);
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

test('Codex preserves independent conversation and cache keys in encrypted Responses and compact requests', async (t) => {
  const gw = await fixture(t, (res, req) => {
    if (req.headers.conversation_id !== 'conversation-independent' || req.body.prompt_cache_key !== 'cache-independent') {
      return jsonError(res, invalidCipher, 400);
    }
    if (req.path.endsWith('/compact')) {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ id: 'compact-ok', output: [{ type: 'compaction', encrypted_content: 'new-summary' }] }));
    }
    success(res, req.body);
  });
  const input = encryptedInput();
  for (const pathname of ['/v1/responses', '/v1/responses/compact']) {
    const response = await gw.post({ input, prompt_cache_key: 'cache-independent', stream: !pathname.endsWith('/compact') },
      { path: pathname, headers: { conversation_id: 'conversation-independent' } });
    assert.equal(response.status, 200);
    await response.text();
    const request = gw.requests.at(-1);
    assert.equal(request.headers.session_id, 'client-session');
    assert.equal(request.headers.conversation_id, 'conversation-independent');
    assert.equal(request.headers['x-codex-turn-state'], 'old-state');
    assert.equal(request.body.prompt_cache_key, 'cache-independent');
    assert.deepEqual(request.body.input, input);
  }
  assert.equal((await gw.stats()).stripRetries, 0);
});

test('upstream encrypted validation errors remain unchanged on repeated Responses and compact requests by default', async (t) => {
  const original = { request_id: 'upstream-encrypted-rejection',
    error: { ...invalidCipher, param: '', details: [{ reason: 'upstream-provided' }] } };
  const gw = await fixture(t, (res) => {
    res.writeHead(400, { 'content-type': 'application/json', 'x-request-id': original.request_id });
    res.end(JSON.stringify(original));
  });
  const input = encryptedInput();
  for (const pathname of ['/v1/responses', '/v1/responses/compact', '/v1/responses']) {
    const response = await gw.post({ input }, { path: pathname, headers: { conversation_id: 'conversation-independent' } });
    assert.equal(response.status, 400);
    assert.equal(response.headers.get('x-gateway-status-origin'), 'upstream-http');
    assert.equal(response.headers.get('x-gateway-attempts'), '1');
    assert.deepEqual(await response.json(), original);
    const request = gw.requests.at(-1);
    assert.equal(request.headers.session_id, 'client-session');
    assert.equal(request.headers.conversation_id, 'conversation-independent');
    assert.deepEqual(request.body.input, input);
  }
  assert.equal(gw.requests.length, 3);
  const stats = await gw.stats();
  assert.equal(stats.stripRetries, 0);
  assert.equal(stats.keySwitches, 0);
  assert.equal(stats.sessions.rotations, 0);
  assert.match(gw.output(), /上游拒绝加密历史，保留原请求并返回上游错误/);
  assert.doesNotMatch(gw.output(), /可能是上游账号、组织或路由发生改变/);
});

test('Codex session aliases retain independent conversation and cache keys across retry and restart', async (t) => {
  let acceptedSession;
  const gw = await fixture(t, (res, req, requests) => {
    if (req.headers.conversation_id !== 'conversation-independent' || req.body.prompt_cache_key !== 'cache-independent') {
      return jsonError(res, invalidCipher, 400);
    }
    if (requests.length === 1) return failStream(res, rateError, { 'retry-after-ms': '40' });
    if (hasCipher(req.body) && req.headers['x-session-id'] !== acceptedSession) return jsonError(res, invalidCipher, 400);
    acceptedSession = req.headers['x-session-id'];
    success(res, req.body);
  });
  const headers = { session_id: '', 'x-session-id': 'client-alias', conversation_id: 'conversation-independent' };
  const prime = await gw.post({ prompt_cache_key: 'cache-independent' }, { headers });
  assert.equal(prime.status, 200);
  await prime.text();
  assert.notEqual(acceptedSession, 'client-alias');
  await gw.restart();
  const input = encryptedInput();
  const resumed = await gw.post({ input, prompt_cache_key: 'cache-independent' }, { headers });
  assert.equal(resumed.status, 200);
  await resumed.text();
  assert.equal(gw.requests.length, 3);
  for (const request of gw.requests) {
    assert.equal(request.headers.session_id, '');
    assert.equal(request.headers.conversation_id, 'conversation-independent');
    assert.equal(request.body.prompt_cache_key, 'cache-independent');
  }
  assert.equal(gw.requests[0].headers['x-session-id'], 'client-alias');
  assert.equal(gw.requests[1].headers['x-session-id'], acceptedSession);
  assert.equal(gw.requests[2].headers['x-session-id'], acceptedSession);
  assert.deepEqual(gw.requests[2].body.input, input);
});

test('session-bound conversation and cache keys follow an accepted retry on later plaintext requests', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) failStream(res, rateError, { 'retry-after-ms': '40' });
    else success(res, req.body);
  });
  for (let n = 0; n < 2; n++) {
    const response = await gw.post({ prompt_cache_key: 'client-session' }, { headers: { conversation_id: 'client-session' } });
    assert.equal(response.status, 200);
    await response.text();
  }
  assert.equal(gw.requests.length, 3);
  assert.notEqual(gw.requests[1].headers.session_id, 'client-session');
  assert.equal(gw.requests[2].headers.session_id, gw.requests[1].headers.session_id);
  for (const request of gw.requests) {
    assert.equal(request.headers.conversation_id, request.headers.session_id);
    assert.equal(request.body.prompt_cache_key, request.headers.session_id);
  }
});

test('encrypted history retries on its original key/session and preserves all request state', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) failStream(res, rateError, { 'retry-after-ms': '40' });
    else if (req.headers.authorization !== 'Bearer sk-bad-key' || req.headers.session_id !== 'client-session') jsonError(res, invalidCipher, 400);
    else success(res, req.body);
  });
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
    if (req.headers.authorization === 'Bearer sk-bad-key') failStream(res, rateError, { 'retry-after': '60' });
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
    const response = await gw.post(reference);
    assert.equal(response.status, 429);
    assert.equal(response.headers.get('x-gateway-attempts'), '2');
    await response.text();
  }
  assert.equal(gw.requests.length, 4);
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
  assert.equal(failed.headers.get('x-gateway-retry-after-origin'), 'gateway-policy');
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

test('native Gemini stream sends delayed SSE heartbeats while waiting, then streams native chunks and trailing usage', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) {
      // Slow native stream (> streamHeartbeatDelayMs): emits heartbeats, then real chunks + trailing usageMetadata.
      const timer = setTimeout(() => {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.write(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'part1' }] } }], modelVersion: 'gemini-example' })}\n\n`);
        setTimeout(() => {
          res.write(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'part2' }] }, finishReason: 'STOP' }], modelVersion: 'gemini-example' })}\n\n`);
          setTimeout(() => {
            res.end(`data: ${JSON.stringify({ candidates: [], usageMetadata: { promptTokenCount: 42, candidatesTokenCount: 9 } })}\n\n`);
          }, 20);
        }, 15);
      }, 90);
      res.once('close', () => clearTimeout(timer));
      return;
    }
    if (requests.length === 2) {
      // Slow failure after heartbeats started -> numeric Go GenAI SSE error frame.
      const timer = setTimeout(() => jsonError(res, { code: 'overloaded', message: 'slow upstream failed' }, 503), 90);
      res.once('close', () => clearTimeout(timer));
      return;
    }
    // Fast failure (< streamHeartbeatDelayMs) -> untouched raw HTTP 503 JSON.
    jsonError(res, { code: 'model_not_found', message: 'fast missing model' }, 503);
  }, {
    upstream: geminiConfig.upstream,
    gemini: { antigravityStreamViaGenerate: false, streamHeartbeatDelayMs: 35, heartbeatMs: 20, timeoutMs: 2000 },
    retry: { maxAttempts: 1 },
  });

  const slowOk = await gw.post({}, geminiOptions);
  assert.equal(slowOk.status, 200);
  assert.equal(slowOk.headers.get('x-gateway-gemini-mode'), 'stream-keepalive');
  const frames = geminiFrames(await slowOk.text());
  assert.ok(frames.length >= 4, JSON.stringify(frames));
  assert.equal(JSON.stringify(frames[0]), '{}');
  assert.ok(frames.some((f) => f.candidates?.[0]?.content?.parts?.[0]?.text === 'part1'));
  assert.ok(frames.some((f) => f.candidates?.[0]?.finishReason === 'STOP'));
  assert.equal(frames.at(-1).usageMetadata.promptTokenCount, 42);
  const recent = await gw.admin('/__gateway/recent?n=1');
  assert.equal(recent[0].usage.inputTokens, 42);
  assert.equal(recent[0].usage.outputTokens, 9);

  const slowFail = await gw.post({}, geminiOptions);
  assert.equal(slowFail.status, 200);
  assert.equal(slowFail.headers.get('x-gateway-gemini-mode'), 'stream-keepalive');
  const failFrames = geminiFrames(await slowFail.text());
  assert.equal(JSON.stringify(failFrames[0]), '{}');
  assert.equal(failFrames.at(-1).error.code, 503);
  assert.equal(failFrames.at(-1).error.message, 'slow upstream failed');

  const fastFail = await gw.post({}, geminiOptions);
  assert.equal(fastFail.status, 503);
  assert.equal(fastFail.headers.get('x-gateway-gemini-mode'), null);
  assert.equal((await fastFail.json()).error.code, 'model_not_found');
});

test('mid-stream Gemini native SSE truncation emits a numeric Go GenAI error frame', async (t) => {
  const gw = await fixture(t, (res) => {
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'half' }] } }] })}\n\n`);
    res.end();
  }, { upstream: geminiConfig.upstream, retry: { maxAttempts: 1 } });
  const response = await gw.post({}, geminiOptions);
  assert.equal(response.status, 200);
  const frames = geminiFrames(await response.text());
  assert.equal(frames[0].candidates[0].content.parts[0].text, 'half');
  assert.equal(frames.at(-1).error.code, 502);
  assert.match(frames.at(-1).error.message, /输出途中断开/);
});

test('non-retryable 400 slower than maxElapsedMs reports non-retryable reason instead of budget exhaustion', async (t) => {
  const gw = await fixture(t, (res) => {
    setTimeout(() => jsonError(res, invalidCipher, 400), 80);
  }, { retry: { maxElapsedMs: 40, maxAttempts: 3 } });
  const response = await gw.post({ input: encryptedInput() });
  assert.equal(response.status, 400);
  await response.text();
  assert.equal(gw.requests.length, 1);
  assert.match(gw.output(), /停止重试，向客户端返回本次失败.*reason=本次错误不重试/);
  assert.doesNotMatch(gw.output(), /reason=内部重试预算已用尽/);
});

test('session_concurrency_limit on a single-key pool keeps session with extended backoff while ordinary 429 syncs thread-id', async (t) => {
  const gw = await fixture(t, (res, req, requests) => {
    if (requests.length === 1) {
      return jsonError(res, { code: 'session_concurrency_limit', type: 'new_api_error',
        message: 'Channel concurrent session limit reached, please retry later' }, 429);
    }
    if (requests.length === 2) return success(res, req.body);
    if (requests.length === 3) return failStream(res, rateError);
    success(res, req.body);
  }, {
    upstream: { keyRouting: isolatedRouting },
    retry: { maxAttempts: 3, rateLimitMaxAttempts: 2, baseDelayMs: 40, maxDelayMs: 200, jitterRatio: 0 },
  });
  const headers = { session_id: '', 'session-id': 'client-session', 'thread-id': 'client-session' };
  const concurrent = await gw.post({ prompt_cache_key: 'client-session' }, { headers });
  assert.equal(concurrent.status, 200);
  await concurrent.text();
  assert.equal(gw.requests.length, 2);
  // Single-key pool must not mint a new session slot on session_concurrency_limit and must wait >= 3 * baseDelayMs.
  assert.equal(gw.requests[0].headers['session-id'], 'client-session');
  assert.equal(gw.requests[1].headers['session-id'], 'client-session');
  assert.equal(gw.requests[1].headers['thread-id'], 'client-session');
  assert.ok(gw.requests[1].at - gw.requests[0].at >= 100, `expected >=100ms concurrency backoff, got ${gw.requests[1].at - gw.requests[0].at}ms`);

  // Ordinary token rate limit still rotates session-id AND syncs matching thread-id.
  const tokenLimited = await gw.post({ prompt_cache_key: 'client-session' }, { headers });
  assert.equal(tokenLimited.status, 200);
  await tokenLimited.text();
  assert.equal(gw.requests.length, 4);
  assert.notEqual(gw.requests[3].headers['session-id'], 'client-session');
  assert.equal(gw.requests[3].headers['thread-id'], gw.requests[3].headers['session-id']);
});

test('session_concurrency_limit cross-pool failover only triggers on concurrency limit, uses extra keys, and returns to primary key next turn', async (t) => {
  const concurrencyError = {
    code: 'session_concurrency_limit',
    type: 'new_api_error',
    message: 'Channel concurrent session limit reached, please retry later',
  };
  let mode = 'normal';
  const gw = await fixture(t, (res, req) => {
    const auth = req.headers.authorization;
    if (mode === 'normal') {
      if (req.path === '/v1/messages') {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ id: 'msg_1', type: 'message', role: 'assistant', model: req.body.model, content: [{ type: 'text', text: 'ok' }], stop_reason: 'end_turn', usage: { input_tokens: 5, output_tokens: 2 } }));
      }
      if (/^\/v1beta\/models\//.test(req.path)) {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ candidates: [{ content: { parts: [{ text: 'ok' }] }, finishReason: 'STOP' }] }));
      }
      return success(res, req.body);
    }
    if (mode === 'ordinary-429') return jsonError(res, rateError, 429);
    if (mode === 'bad-502') {
      return jsonError(res, { message: 'openai_error', type: 'bad_response_status_code', code: 'bad_response_status_code' }, 502);
    }
    if (mode === 'only-4th-ok') {
      if (auth !== 'Bearer sk-fourth-key') return jsonError(res, concurrencyError, 429);
      return success(res, req.body);
    }
    if (mode === 'all-limited') return jsonError(res, concurrencyError, 429);
    return success(res, req.body);
  }, {
    upstream: {
      apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key', 'sk-fourth-key'],
      keyRouting: { anthropic: [1], openai: [2], antigravity: [3] },
      streamify: false,
    },
    retry: {
      maxAttempts: 3,
      rateLimitMaxAttempts: 2,
      sessionConcurrencyCrossPoolFailover: true,
      baseDelayMs: 10,
      channelDelayMs: 20,
      maxDelayMs: 200,
      jitterRatio: 0,
    },
  });

  // 1) Normal requests strictly stay on their own primary keys: Claude=1, OpenAI=2, Antigravity=3.
  const rClaude = await gw.post({ model: 'claude-fable-5-2', max_tokens: 8, messages: [{ role: 'user', content: 'hi' }] }, { path: '/v1/messages' });
  assert.equal(rClaude.status, 200);
  await rClaude.text();
  const rOpenAI = await gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-normal' } });
  assert.equal(rOpenAI.status, 200);
  await rOpenAI.text();
  const rAntigravity = await gw.post({ contents: [{ role: 'user', parts: [{ text: 'hi' }] }] }, {
    path: '/v1beta/models/gemini-4-neon:generateContent',
    headers: { 'user-agent': 'Antigravity/1.0' },
  });
  assert.equal(rAntigravity.status, 200);
  await rAntigravity.text();
  assert.deepEqual(gw.requests.slice(0, 3).map((r) => r.headers.authorization), [
    'Bearer sk-bad-key',
    'Bearer sk-good-key',
    'Bearer sk-third-key',
  ]);

  // 2) Ordinary TPM 429 and 502 bad_response_status_code must NOT borrow keys across pools.
  mode = 'ordinary-429';
  const before429 = gw.requests.length;
  const r429 = await gw.post({ model: MODEL });
  assert.equal(r429.status, 429);
  await r429.text();
  assert.ok(gw.requests.slice(before429).every((r) => r.headers.authorization === 'Bearer sk-good-key'));

  mode = 'bad-502';
  const before502 = gw.requests.length;
  const r502 = await gw.post({ model: MODEL });
  assert.equal(r502.status, 502);
  await r502.text();
  assert.ok(gw.requests.slice(before502).every((r) => r.headers.authorization === 'Bearer sk-good-key'));

  // 3) session_concurrency_limit tries 2 -> 1 -> 3 -> 4 (even beyond rateLimitMaxAttempts=2 and maxAttempts=3) keeping session-id.
  mode = 'only-4th-ok';
  const beforeFailover = gw.requests.length;
  const rFailover = await gw.post({ model: MODEL, prompt_cache_key: 'sess-keep' }, { headers: { 'session-id': 'sess-keep' } });
  assert.equal(rFailover.status, 200);
  await rFailover.text();
  const failoverReqs = gw.requests.slice(beforeFailover);
  assert.deepEqual(failoverReqs.map((r) => r.headers.authorization), [
    'Bearer sk-good-key',
    'Bearer sk-bad-key',
    'Bearer sk-third-key',
    'Bearer sk-fourth-key',
  ]);
  assert.ok(failoverReqs.every((r) => r.headers['session-id'] === 'sess-keep'));
  assert.match(gw.output(), /crossPoolFailover=true/);

  // 4) Next unrestricted OpenAI request returns to its primary key (#2).
  mode = 'normal';
  const beforeBack = gw.requests.length;
  const rBack = await gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-keep' } });
  assert.equal(rBack.status, 200);
  await rBack.text();
  assert.equal(gw.requests[beforeBack].headers.authorization, 'Bearer sk-good-key');

  // 5) When all keys hit session_concurrency_limit, stops cleanly after trying every key once and returns 429.
  mode = 'all-limited';
  const beforeAll = gw.requests.length;
  const rAll = await gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-all' } });
  assert.equal(rAll.status, 429);
  await rAll.text();
  assert.deepEqual(gw.requests.slice(beforeAll).map((r) => r.headers.authorization), [
    'Bearer sk-good-key',
    'Bearer sk-bad-key',
    'Bearer sk-third-key',
    'Bearer sk-fourth-key',
  ]);
});

test('encrypted history continuation fails over across pools on session_concurrency_limit without breaking primary affinity', async (t) => {
  const concurrencyError = {
    code: 'session_concurrency_limit',
    type: 'new_api_error',
    message: 'Channel concurrent session limit reached, please retry later',
  };
  let limitKey2 = false;
  const gw = await fixture(t, (res, req) => {
    if (limitKey2 && req.headers.authorization === 'Bearer sk-good-key') {
      return jsonError(res, concurrencyError, 429);
    }
    return success(res, req.body);
  }, {
    upstream: {
      apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key'],
      keyRouting: { anthropic: [1], openai: [2], antigravity: [3] },
    },
    retry: {
      maxAttempts: 6,
      rateLimitMaxAttempts: 2,
      preserveEncryptedHistory: true,
      sessionConcurrencyCrossPoolFailover: true,
      baseDelayMs: 10,
      channelDelayMs: 20,
      maxDelayMs: 200,
      jitterRatio: 0,
    },
  });

  const headers = { 'session-id': 'encrypted-session-1' };
  const encryptedBody = {
    model: MODEL,
    input: [{ type: 'reasoning', encrypted_content: 'opaque-blob', summary: [] }],
  };

  // Turn 1: establishes affinity to OpenAI primary key (#2).
  const turn1 = await gw.post({ model: MODEL }, { headers });
  assert.equal(turn1.status, 200);
  await turn1.text();
  assert.equal(gw.requests[0].headers.authorization, 'Bearer sk-good-key');

  // Turn 2: encrypted continuation hits session_concurrency_limit on #2 -> fails over to #1 keeping the same session.
  limitKey2 = true;
  const turn2 = await gw.post(encryptedBody, { headers });
  assert.equal(turn2.status, 200);
  await turn2.text();
  assert.deepEqual(gw.requests.slice(1, 3).map((r) => r.headers.authorization), [
    'Bearer sk-good-key',
    'Bearer sk-bad-key',
  ]);
  assert.equal(gw.requests[1].headers['session-id'], 'encrypted-session-1');
  assert.equal(gw.requests[2].headers['session-id'], 'encrypted-session-1');

  // Turn 3: once #2 is no longer limited, encrypted continuation returns to primary key #2 directly (Option A).
  limitKey2 = false;
  const turn3 = await gw.post(encryptedBody, { headers });
  assert.equal(turn3.status, 200);
  await turn3.text();
  assert.equal(gw.requests[3].headers.authorization, 'Bearer sk-good-key');
  assert.equal(gw.requests[3].headers['session-id'], 'encrypted-session-1');
});

test('native Gemini stream uses geminiFirstEventMs/geminiHeadersMs independently from generic firstEventMs', async (t) => {
  const gw = await fixture(t, (res, req) => {
    const timer = setTimeout(() => {
      if (req.path.includes('streamGenerateContent')) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'slow-gemini-ok' }] }, finishReason: 'STOP' }], modelVersion: 'gemini-example' })}\n\n`);
      } else {
        success(res, req.body);
      }
    }, 160);
    res.once('close', () => clearTimeout(timer));
  }, {
    upstream: geminiConfig.upstream,
    gemini: { antigravityStreamViaGenerate: false, streamHeartbeatDelayMs: 35, heartbeatMs: 20, timeoutMs: 2000 },
    timeout: { firstEventMs: 60, headersMs: 60, geminiFirstEventMs: 600, geminiHeadersMs: 600 },
    retry: { maxAttempts: 1 },
  });

  const stats = await gw.stats();
  assert.equal(stats.config.geminiFirstEventMs, 600);
  assert.equal(stats.config.geminiHeadersMs, 600);
  assert.match(gw.output(), /geminiFirstEvent=600ms/);

  const geminiRes = await gw.post({}, geminiOptions);
  assert.equal(geminiRes.status, 200);
  assert.equal(geminiRes.headers.get('x-gateway-gemini-mode'), 'stream-keepalive');
  const frames = geminiFrames(await geminiRes.text());
  assert.equal(JSON.stringify(frames[0]), '{}');
  assert.ok(frames.some((f) => f.candidates?.[0]?.content?.parts?.[0]?.text === 'slow-gemini-ok'));

  const openaiRes = await gw.post({ model: MODEL });
  assert.equal(openaiRes.status, 504);
  assert.equal(openaiRes.headers.get('x-gateway-error-origin'), 'gateway');
  await openaiRes.text();
});

test('native Gemini stream enforces geminiFirstEventMs when upstream stalls beyond it', async (t) => {
  const gw = await fixture(t, () => {}, {
    upstream: geminiConfig.upstream,
    gemini: { antigravityStreamViaGenerate: false, streamHeartbeatDelayMs: 35, heartbeatMs: 20, timeoutMs: 2000 },
    timeout: { firstEventMs: 3000, headersMs: 3000, geminiFirstEventMs: 110, geminiHeadersMs: 3000 },
    retry: { maxAttempts: 1 },
  });

  const res = await gw.post({}, geminiOptions);
  assert.equal(res.status, 200);
  assert.equal(res.headers.get('x-gateway-gemini-mode'), 'stream-keepalive');
  const frames = geminiFrames(await res.text());
  assert.equal(JSON.stringify(frames[0]), '{}');
  assert.equal(frames.at(-1).error.code, 504);
  assert.match(gw.output(), /GATEWAY_FIRST_EVENT_TIMEOUT/);
  assert.match(gw.output(), /首字超时\(110ms\)/);
});

test('pre-send TLS handshake reset via proxy retries with full protocol prefill timeout instead of networkRecoveryMs', async (t) => {
  let httpsRequests = 0;
  const target = https.createServer({
    key: fs.readFileSync(path.join(__dirname, 'fixtures/timing-key.pem')),
    cert: fs.readFileSync(path.join(__dirname, 'fixtures/timing-cert.pem')),
  }, (req, res) => {
    req.resume();
    req.on('end', () => {
      httpsRequests++;
      const timer = setTimeout(() => {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(`data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: 'recovered-after-tls' }] }, finishReason: 'STOP' }], modelVersion: 'gemini-example' })}\n\n`);
      }, 240);
      res.once('close', () => clearTimeout(timer));
    });
  });
  const targetPort = await listen(target);
  t.after(async () => {
    target.closeAllConnections();
    await new Promise((resolve) => target.close(resolve));
  });

  let tunnels = 0;
  const proxy = http.createServer();
  proxy.on('connect', (req, socket) => {
    tunnels++;
    if (tunnels === 1) {
      socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      // Drop during TLS handshake before any HTTP request bytes are sent.
      socket.once('data', () => socket.destroy());
      return;
    }
    const upstream = net.connect(targetPort, '127.0.0.1', () => {
      socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      socket.pipe(upstream).pipe(socket);
    });
    upstream.on('error', () => socket.destroy());
    socket.once('close', () => upstream.destroy());
  });
  const proxyPort = await listen(proxy);
  t.after(async () => {
    proxy.closeAllConnections();
    await new Promise((resolve) => proxy.close(resolve));
  });

  const gw = await fixture(t, () => {}, {
    upstream: {
      baseUrl: 'https://gemini-tls-test.invalid/v1',
      proxy: `http://127.0.0.1:${proxyPort}`,
      insecureTLS: true,
      apiKeys: geminiConfig.upstream.apiKeys,
      keyRouting: geminiConfig.upstream.keyRouting,
    },
    gemini: { antigravityStreamViaGenerate: false, streamHeartbeatDelayMs: 60, heartbeatMs: 25, timeoutMs: 3000 },
    retry: { maxAttempts: 6, maxElapsedMs: 120, networkRecoveryMs: 120, networkMaxAttempts: 2, baseDelayMs: 10, maxDelayMs: 10, jitterRatio: 0 },
    timeout: { firstEventMs: 50, headersMs: 50, geminiFirstEventMs: 1200, geminiHeadersMs: 1200 },
  });

  const response = await gw.post({}, { ...geminiOptions, signal: AbortSignal.timeout(4000) });
  assert.equal(response.status, 200);
  assert.equal(response.headers.get('x-gateway-gemini-mode'), 'stream-keepalive');
  const frames = geminiFrames(await response.text());
  assert.equal(JSON.stringify(frames[0]), '{}');
  assert.ok(frames.some((f) => f.candidates?.[0]?.content?.parts?.[0]?.text === 'recovered-after-tls'));
  assert.equal(tunnels, 2);
  assert.equal(httpsRequests, 1);
  assert.match(gw.output(), /transportPhase=tls-handshake/);
  assert.match(gw.output(), /retryBudgetScope=network-recovery/);
  assert.match(gw.output(), /next=2\/6/);
  assert.match(gw.output(), /← 流结束 completed.*attempt=2/);
});

test('pre-send TLS handshake retry still respects networkMaxAttempts and client deadline', async (t) => {
  let mode = 'drop-all';
  const target = https.createServer({
    key: fs.readFileSync(path.join(__dirname, 'fixtures/timing-key.pem')),
    cert: fs.readFileSync(path.join(__dirname, 'fixtures/timing-cert.pem')),
  }, (req) => {
    req.resume();
    // Hang forever after receiving request so client deadline must cut it off.
  });
  const targetPort = await listen(target);
  t.after(async () => {
    target.closeAllConnections();
    await new Promise((resolve) => target.close(resolve));
  });

  let tunnels = 0;
  const proxy = http.createServer();
  proxy.on('connect', (req, socket) => {
    tunnels++;
    if (mode === 'drop-all' || tunnels === 1) {
      socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      socket.once('data', () => socket.destroy());
      return;
    }
    const upstream = net.connect(targetPort, '127.0.0.1', () => {
      socket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      socket.pipe(upstream).pipe(socket);
    });
    upstream.on('error', () => socket.destroy());
    socket.once('close', () => upstream.destroy());
  });
  const proxyPort = await listen(proxy);
  t.after(async () => {
    proxy.closeAllConnections();
    await new Promise((resolve) => proxy.close(resolve));
  });

  const gw = await fixture(t, () => {}, {
    upstream: {
      baseUrl: 'https://tls-limit-test.invalid/v1',
      proxy: `http://127.0.0.1:${proxyPort}`,
      insecureTLS: true,
      apiKeys: geminiConfig.upstream.apiKeys,
      keyRouting: geminiConfig.upstream.keyRouting,
    },
    retry: {
      maxAttempts: 6,
      maxElapsedMs: 150,
      networkRecoveryMs: 150,
      networkMaxAttempts: 2,
      anthropicMinAttemptMs: 50,
      circuitBreaker: { threshold: 10, cooldownMs: 15000 },
      baseDelayMs: 10,
      maxDelayMs: 10,
      jitterRatio: 0,
    },
    timeout: { firstEventMs: 3000, headersMs: 3000, anthropicFirstEventMs: 3000, anthropicHeadersMs: 3000 },
  });

  // 1) Consecutive pre-send TLS resets stop at networkMaxAttempts=2.
  const failed = await gw.post(claudeRequest, { path: '/v1/messages' });
  assert.equal(failed.status, 502);
  await failed.text();
  assert.equal(tunnels, 2);
  assert.match(gw.output(), /网络故障尝试次数已用尽/);

  // 2) Pre-send TLS recovery still obeys x-stainless-timeout hard client deadline.
  tunnels = 0;
  mode = 'drop-first-then-stall';
  const started = Date.now();
  const timedOut = await gw.post({ ...claudeRequest, messages: [{ role: 'user', content: 'deadline-check' }] }, {
    path: '/v1/messages',
    headers: { 'x-stainless-timeout': '0.35' },
  });
  assert.equal(timedOut.status, 504);
  assert.equal(timedOut.headers.get('x-should-retry'), 'false');
  await timedOut.text();
  assert.equal(tunnels, 2);
  assert.ok(Date.now() - started < 1200, `expected client deadline to bound recovery, took ${Date.now() - started}ms`);
});

test('concurrent session_concurrency_limit failovers spread across least-loaded standby keys', async (t) => {
  const standbyAuths = [];
  let releaseFirstStandby;
  const firstStandbyHeld = new Promise((resolve) => { releaseFirstStandby = resolve; });
  const gw = await fixture(t, (res, req) => {
    const auth = req.headers.authorization;
    if (auth === 'Bearer sk-good-key') {
      return jsonError(res, concurrencyError, 429);
    }
    standbyAuths.push(auth);
    if (standbyAuths.length === 1) {
      // Hold the first standby attempt open so the concurrent request sees it inflight.
      const timer = setTimeout(() => {
        releaseFirstStandby();
        success(res, req.body);
      }, 150);
      t.after(() => clearTimeout(timer));
      return;
    }
    firstStandbyHeld.then(() => {
      if (!res.destroyed) success(res, req.body);
    });
  }, {
    upstream: {
      apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key'],
      keyRouting: { anthropic: [1], openai: [2], antigravity: [3] },
    },
    retry: {
      maxAttempts: 6,
      sessionConcurrencyCrossPoolFailover: true,
      sessionConcurrencyRecoveryMs: 4000,
      sessionConcurrencyMinAttemptMs: 50,
      baseDelayMs: 20,
      channelDelayMs: 30,
      maxDelayMs: 200,
      jitterRatio: 0,
    },
  });

  const p1 = gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-concurrent' } });
  await delay(15);
  const p2 = gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-concurrent' } });
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(r1.status, 200);
  assert.equal(r2.status, 200);
  await Promise.all([r1.text(), r2.text()]);
  assert.equal(standbyAuths.length, 2);
  assert.deepEqual(new Set(standbyAuths), new Set(['Bearer sk-bad-key', 'Bearer sk-third-key']));
});

test('sessionConcurrencyMaxRounds retries across multiple rounds with inter-round slot-release backoff', async (t) => {
  let mode = 'succeed-round-2';
  const gw = await fixture(t, (res, req, requests) => {
    if (mode === 'succeed-round-2' && requests.length >= 4) return success(res, req.body);
    return jsonError(res, concurrencyError, 429);
  }, {
    upstream: {
      apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key'],
      keyRouting: { anthropic: [1], openai: [2], antigravity: [3] },
    },
    retry: {
      maxAttempts: 6,
      rateLimitMaxAttempts: 2,
      sessionConcurrencyCrossPoolFailover: true,
      sessionConcurrencyMaxRounds: 3,
      sessionConcurrencyRecoveryMs: 10000,
      sessionConcurrencyMinAttemptMs: 50,
      baseDelayMs: 30,
      channelDelayMs: 10,
      maxDelayMs: 500,
      jitterRatio: 0,
    },
  });

  const ok = await gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-rounds' } });
  assert.equal(ok.status, 200);
  await ok.text();
  assert.deepEqual(gw.requests.map((r) => r.headers.authorization), [
    'Bearer sk-good-key',
    'Bearer sk-bad-key',
    'Bearer sk-third-key',
    'Bearer sk-good-key',
  ]);
  assert.ok(gw.requests.every((r) => r.headers['session-id'] === 'sess-rounds'));
  assert.ok(gw.requests[3].at - gw.requests[2].at >= 75,
    `expected inter-round slot-release backoff >=75ms, got ${gw.requests[3].at - gw.requests[2].at}ms`);
  assert.match(gw.output(), /开启新一轮重试/);

  mode = 'always-429';
  const before = gw.requests.length;
  const fail = await gw.post({ model: MODEL }, { headers: { 'session-id': 'sess-rounds-fail' } });
  assert.equal(fail.status, 429);
  await fail.text();
  assert.equal(gw.requests.length - before, 9);
});

test('encryptedContent400MaxRetries retries 400 invalid_encrypted_content verbatim on same key/session without stripping', async (t) => {
  let mode = 'recover-on-2nd';
  let phaseHits = 0;
  const gw = await fixture(t, (res, req) => {
    phaseHits++;
    if (mode === 'recover-on-2nd' && phaseHits === 2) return success(res, req.body);
    return jsonError(res, invalidCipher, 400);
  }, {
    upstream: {
      apiKeys: ['sk-bad-key', 'sk-good-key', 'sk-third-key'],
      keyRouting: { anthropic: [1], openai: [2], antigravity: [3] },
    },
    retry: {
      maxAttempts: 6,
      encryptedContent400MaxRetries: 2,
      baseDelayMs: 20,
      maxDelayMs: 100,
      jitterRatio: 0,
    },
  });

  const input = encryptedInput();
  const recovered = await gw.post({ model: MODEL, input }, { headers: { 'session-id': 'sess-enc-drift' } });
  assert.equal(recovered.status, 200);
  await recovered.text();
  assert.equal(gw.requests.length, 2);
  assert.ok(gw.requests.every((r) => r.headers.authorization === 'Bearer sk-good-key'));
  assert.ok(gw.requests.every((r) => r.headers['session-id'] === 'sess-enc-drift'));
  assert.ok(gw.requests.every((r) => JSON.stringify(r.body.input) === JSON.stringify(input)));
  assert.equal((await gw.stats()).stripRetries, 0);
  assert.match(gw.output(), /保持原 key\/会话和密文重试/);

  mode = 'always-400';
  phaseHits = 0;
  const before = gw.requests.length;
  const failed = await gw.post({ model: MODEL, input }, { headers: { 'session-id': 'sess-enc-drift' } });
  assert.equal(failed.status, 400);
  assert.equal((await failed.json()).error.code, 'invalid_encrypted_content');
  const slice = gw.requests.slice(before);
  assert.equal(slice.length, 3);
  assert.ok(slice.every((r) => r.headers.authorization === 'Bearer sk-good-key'));
  assert.ok(slice.every((r) => r.headers['session-id'] === 'sess-enc-drift'));
  assert.ok(slice.every((r) => JSON.stringify(r.body.input) === JSON.stringify(input)));
  assert.equal((await gw.stats()).stripRetries, 0);
});
