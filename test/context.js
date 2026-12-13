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
const { ModelContextCatalog, metadataWindow, anthropicSessionId } = require('../lib/context');
const T = require('../lib/transform');

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('limits use exact model IDs and response identity, never model names or output budgets', () => {
  const catalog = new ModelContextCatalog({ alias: 200000 });
  catalog.ingest({ data: [
    { id: 'actual', context_window: 1000000, max_output_tokens: 128000 },
    { id: 'output-only', max_tokens: 128000 },
  ] });
  assert.equal(catalog.resolve('alias', 'actual').contextWindow, 1000000);
  assert.equal(catalog.resolve('alias', 'actual').modelSource, 'upstream-response');
  assert.equal(catalog.resolve('alias', 'output-only').contextWindow, 0);
  assert.equal(catalog.resolve('alias', 'unknown[1M]').contextWindow, 0);
  assert.equal(catalog.resolve('alias').contextWindowSource, 'config');
  assert.equal(metadataWindow({ max_input_tokens: 200000, context_window: 1000000 }), 200000);
  assert.equal(metadataWindow({ limits: { context_length: 500000 } }), 500000);
  assert.equal(metadataWindow({ max_output_tokens: 128000, max_tokens: 128000 }), 0);
  catalog.ingest({ data: [{ id: 'actual' }] });
  assert.equal(catalog.resolve('alias', 'actual').contextWindow, 0);
  assert.deepEqual(new ModelContextCatalog(null).snapshot(), []);
});

test('Gemini model lists ingest inputTokenLimit without wiping OpenAI limits or using outputTokenLimit', () => {
  const catalog = new ModelContextCatalog();
  catalog.ingest({ data: [{ id: 'gpt-example', context_window: 256000 }] });
  catalog.ingest({ models: [
    { name: 'models/gemini-4-neon', inputTokenLimit: 1048576, outputTokenLimit: 65536 },
    { name: 'gemini-bare', input_token_limit: 524288 },
    { name: 'models/gemini-output-only', outputTokenLimit: 65536 },
  ] });
  assert.equal(catalog.resolve('gpt-example').contextWindow, 256000);
  assert.equal(catalog.resolve('gemini-4-neon').contextWindow, 1048576);
  assert.equal(catalog.resolve('gemini-4-neon').contextWindowSource, 'upstream-models');
  assert.equal(catalog.resolve('gemini-bare').contextWindow, 524288);
  assert.equal(catalog.resolve('gemini-output-only').contextWindow, 0);
  assert.equal(catalog.snapshot().length, 3);
  // Refreshing Gemini models replaces only Gemini entries, keeping OpenAI intact.
  catalog.ingest({ models: [{ name: 'models/gemini-4-neon' }] });
  assert.equal(catalog.resolve('gemini-4-neon').contextWindow, 0);
  assert.equal(catalog.resolve('gpt-example').contextWindow, 256000);
});

test('real log usage is quiet at 34.6% of 1M and warns near a confirmed 200K limit', () => {
  const actual = { ctxTokens: 345526, ctxSource: 'upstream', contextWindow: 1000000,
    bodyBytes: 1295974, messages: 265, bd: { thinkingChars: 406000, toolResultChars: 347000 } };
  assert.equal(T.sessionAdvice(actual), null);
  assert.equal(T.sessionAdvice({ ...actual, contextWindow: 0 }), null);
  assert.equal(T.sessionAdvice({ ...actual, contextWindow: 200000, ctxSource: 'previous' }), null);
  assert.equal(T.sessionAdvice({ ...actual, contextWindow: 200000, ctxSource: 'estimate' }), null);
  assert.equal(T.sessionAdvice({ ...actual, contextWindow: 200000, isCompact: true }), null);
  const near = T.sessionAdvice({ ...actual, contextWindow: 200000, ctxTokens: 180000 });
  assert.equal(near.contextPercent, 90);
  assert.equal(near.hard, false);
  assert.match(near.head, /180K\/200K tokens/);
  assert.equal(T.sessionAdvice({ ...actual, contextWindow: 200000, ctxTokens: 195000 }).hard, true);
  assert.equal(T.sessionAdvice({ ...actual, ctxTokens: 790000 }), null);
  assert.equal(T.sessionAdvice({ ...actual, ctxTokens: 800000 }).hard, false);
});

test('usage aliases do not double-count, and OpenAI cached tokens stay inside input_tokens', () => {
  assert.equal(T.contextTokensOf({ inputTokens: 2, input_tokens: 2, cacheRead: 17436,
    cache_read_input_tokens: 17436, cacheWrite: 328088, cache_creation_input_tokens: 328088 }), 345526);
  assert.equal(T.contextTokensOf({ input_tokens: 345526, input_tokens_details: { cached_tokens: 300000 } }), 345526);
  assert.equal(T.contextTokensOf({ inputTokens: -1, cacheRead: 'invalid', cacheWrite: Infinity }), 0);
});

test('Claude Code conversation IDs remain distinct from user identity and upstream rotation', () => {
  assert.equal(anthropicSessionId({ metadata: { user_id: 'user_abc_account_def_session_original' } }), 'original');
  assert.equal(anthropicSessionId({ metadata: { user_id: JSON.stringify({ session_id: 'json-session', account_uuid: 'abc' }) } }), 'json-session');
  assert.equal(anthropicSessionId({ metadata: { user_id: 'user_without_session' } }), '');
  assert.equal(anthropicSessionId({}), '');
});

function event(res, type, data) {
  res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
}

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}

async function fixture(t, override = {}) {
  const requests = [];
  const state = { model: 'reported-model', usage: { input_tokens: 2, cache_read_input_tokens: 17436,
    cache_creation_input_tokens: 328088, output_tokens: 4 }, text: 'hello', stopReason: 'end_turn', failure: false };
  const upstream = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const raw = Buffer.concat(chunks).toString('utf8');
    const body = raw ? JSON.parse(raw) : {};
    requests.push({ path: req.url, body, headers: req.headers, bytes: Buffer.byteLength(raw) });
    if (state.disconnectNext) {
      state.disconnectNext = false;
      req.socket.destroy();
      return;
    }
    if (state.delayMs) await delay(state.delayMs);
    const send = (status, data) => {
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(data));
    };
    if (req.url === '/v1/models') return send(200, { data: [{ id: 'small-model', context_window: 200000, max_output_tokens: 128000 }] });
    if (state.failure) {
      state.failure = false;
      if (state.retryAfter) res.setHeader('retry-after', state.retryAfter);
      return send(429, { type: 'error', error: state.error || { type: 'error', message: 'Service Unavailable' } });
    }
    const message = { id: 'msg_context', type: 'message', role: 'assistant', model: state.model,
      content: [{ type: 'text', text: state.text }], usage: state.usage, stop_reason: state.stopReason };
    if (!body.stream) return send(200, message);
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    event(res, 'message_start', { message: { ...message, content: [] } });
    event(res, 'content_block_start', { index: 0, content_block: { type: 'text', text: '' } });
    event(res, 'content_block_delta', { index: 0, delta: { type: 'text_delta', text: state.text } });
    if (state.truncate) return res.end();
    event(res, 'content_block_stop', { index: 0 });
    event(res, 'message_delta', { delta: { stop_reason: state.stopReason }, usage: { output_tokens: state.usage.output_tokens } });
    event(res, 'message_stop', {});
    res.end();
  });
  const upstreamPort = await listen(upstream);
  const reservation = http.createServer();
  const gatewayPort = await listen(reservation);
  await new Promise((resolve) => reservation.close(resolve));
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-context-'));
  const config = deepMerge({
    listen: { host: '127.0.0.1', port: gatewayPort },
    upstream: { baseUrl: `http://127.0.0.1:${upstreamPort}/v1`, proxy: 'direct', apiKeys: ['sk-context-one', 'sk-context-two'] },
    retry: { maxAttempts: 3, maxElapsedMs: 5000, anthropicMinAttemptMs: 50, baseDelayMs: 10, maxDelayMs: 20, jitterRatio: 0 },
    timeout: { anthropicHeadersMs: 1000, anthropicFirstEventMs: 1000 },
    model: { contextWindows: {} },
    startup: { check: false }, preflight: { enabled: false }, image: { enabled: false },
    log: { dir: path.join(tmp, 'logs'), color: false, level: 'debug' },
  }, override);
  const configFile = path.join(tmp, 'config.json');
  fs.writeFileSync(configFile, JSON.stringify(config));
  const env = { ...process.env };
  for (const name of Object.keys(env)) {
    if (/^ANY_GATEWAY_/i.test(name) || name === 'ANY_API_KEY') delete env[name];
  }
  const child = spawn(process.execPath, [path.resolve(__dirname, '..', 'gateway.js'), '--config', configFile], {
    env, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (chunk) => { output += chunk; });
  child.stderr.on('data', (chunk) => { output += chunk; });
  t.after(async () => {
    if (child.exitCode === null) {
      const exited = once(child, 'exit');
      child.kill();
      await exited;
    }
    upstream.closeAllConnections();
    await new Promise((resolve) => upstream.close(resolve));
    const resolved = path.resolve(tmp);
    assert.ok(resolved.startsWith(path.resolve(os.tmpdir()) + path.sep) && path.basename(resolved).startsWith('anygw-context-'));
    fs.rmSync(resolved, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${gatewayPort}`;
  let ready = false;
  const deadline = Date.now() + 8000;
  while (!ready && Date.now() < deadline && child.exitCode === null) {
    try { ready = (await (await fetch(`${base}/__gateway/health`)).json()).ok; } catch { /* Starting. */ }
    if (!ready) await delay(20);
  }
  assert.ok(ready, output);
  return {
    state, requests, output: () => output,
    get: async (pathname) => (await fetch(`${base}${pathname}`)).json(),
    post: async (body = {}) => {
      const response = await fetch(`${base}/v1/messages`, {
        method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ model: 'requested-model', stream: true, max_tokens: 64,
          output_config: { effort: 'medium' }, metadata: { user_id: 'user_abc_account_def_session_original' },
          tools: [{ name: 'Read', input_schema: { type: 'object' } }],
          messages: [{ role: 'user', content: 'hi' }], ...body }),
      });
      return { status: response.status, headers: response.headers, text: await response.text() };
    },
    logs: async () => {
      await delay(25);
      return fs.readdirSync(path.join(tmp, 'logs')).filter((name) => name.endsWith('.jsonl'))
        .flatMap((name) => fs.readFileSync(path.join(tmp, 'logs', name), 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse));
    },
  };
}

const capacityWarnings = (logs) => logs.filter((entry) => entry.level === 'warn' && /上下文.*模型窗口/.test(entry.msg));

test('compaction detection requires an instruction, not quoted history or an older request', () => {
  const body = (content) => ({ messages: [{ role: 'user', content }] });
  assert.equal(T.compactionReason('/v1/messages', body('Please summarize the conversation so far.')), 'summary-instruction');
  assert.equal(T.isCompactionRequest('/v1/messages', body('Check the conversation so far for errors.')), false);
  assert.equal(T.isCompactionRequest('/v1/messages', body('Quoted transcript:\nYour task is to create a detailed summary of the conversation so far')), false);
  assert.equal(T.isCompactionRequest('/v1/messages', { messages: [
    { role: 'user', content: 'Your task is to create a detailed summary of the conversation so far' },
    { role: 'assistant', content: 'Summary' }, { role: 'user', content: 'Continue working' },
  ] }), false);
  assert.equal(T.compactionReason('/v1/responses/compact', {}), 'compact-path');
});

test('long auxiliary calls preserve output budgets and do not trigger compaction warnings', async (t) => {
  const gw = await fixture(t);
  await gw.post();
  const auxiliary = { stream: false, tools: [], max_tokens: 2112,
    system: 's'.repeat(139000), stop_sequences: ['<END>'],
    messages: [{ role: 'user', content: 'Evaluate this transcript:\n' + 'conversation so far '.repeat(2100) }] };
  gw.state.text = '123456789';
  gw.state.stopReason = 'stop_sequence';
  for (let i = 0; i < 2; i++) {
    const result = await gw.post(auxiliary);
    assert.equal(result.status, 200);
    assert.equal(JSON.parse(result.text).content[0].text, '123456789');
    assert.equal(gw.requests.at(-1).body.max_tokens, 2112);
    assert.deepEqual(gw.requests.at(-1).body.stop_sequences, ['<END>']);
    assert.deepEqual(gw.requests.at(-1).body.messages, auxiliary.messages);
    assert.equal(gw.requests.at(-1).body.system, auxiliary.system);
    await gw.post();
  }
  const logs = await gw.logs();
  assert.equal(logs.filter((entry) => /压缩/.test(entry.msg)).length, 0);
  const calls = logs.filter((entry) => entry.msg === '→ POST /v1/messages' && entry.streamify);
  assert.equal(calls.length, 2);
  assert.ok(calls.every((entry) => entry.requestKind === 'auxiliary' && !entry.compactReason));
  const done = logs.filter((entry) => entry.msg === '← 200 完成');
  assert.ok(done.every((entry) => entry.requestKind === 'auxiliary' && entry.textChars === 9 &&
    entry.stopReason === 'stop_sequence' && entry.transportPhase === 'completed'));
  assert.ok(logs.filter((entry) => entry.msg === '首个有效事件到达，开始推流')
    .every((entry) => entry.transportPhase === 'streaming'));
  assert.ok(logs.filter((entry) => entry.msg === '← 流结束 completed')
    .every((entry) => entry.transportPhase === 'completed'));
});

test('large Claude Code history uses the reported 1M model, without byte/message warnings', async (t) => {
  const gw = await fixture(t, { model: { contextWindows: { 'requested-model': 200000, 'reported-model': 1000000 } } });
  const response = await gw.post({ messages: Array.from({ length: 265 }, (_, i) => ({
    role: i % 2 ? 'assistant' : 'user', content: i ? 'history' : 'x'.repeat(1260000),
  })) });
  assert.equal(response.status, 200);
  assert.ok(gw.requests[0].bytes > 1000000);
  const logs = await gw.logs();
  assert.equal(capacityWarnings(logs).length, 0);
  assert.equal(logs.filter((entry) => entry.level === 'warn' && /请求体/.test(entry.msg)).length, 0);
  const end = logs.find((entry) => entry.msg === '← 流结束 completed');
  assert.equal(end.upstreamModel, 'reported-model');
  assert.equal(end.contextWindow, 1000000);
  assert.equal(end.ctxTokens, 345526);
  assert.equal(end.contextPercent, 34.6);
  assert.equal(gw.requests[0].body.output_config.effort, 'medium');
});

test('upstream model metadata drives limits and warnings survive rotations without repetition', async (t) => {
  const gw = await fixture(t, { model: { contextWindows: { 'requested-model': 1000000 } },
    retry: { anthropicRotateOnUnavailable: true } });
  gw.state.model = 'small-model';
  gw.state.usage = { input_tokens: 180000, output_tokens: 4 };
  await gw.get('/v1/models');
  assert.equal((await gw.post()).status, 200);
  gw.state.failure = true;
  assert.equal((await gw.post()).status, 200);
  let warnings = capacityWarnings(await gw.logs());
  assert.equal(warnings.length, 1);
  assert.equal(warnings[0].upstreamModel, 'small-model');
  assert.equal(warnings[0].contextWindowSource, 'upstream-models');
  assert.equal(warnings[0].contextPercent, 90);
  assert.ok(gw.output().includes('已切换上游会话'));
  await gw.post({ metadata: { user_id: JSON.stringify({ session_id: 'other-chat' }) } });
  assert.equal(capacityWarnings(await gw.logs()).length, 2);
  gw.state.usage.input_tokens = 195000;
  await gw.post();
  warnings = capacityWarnings(await gw.logs());
  assert.equal(warnings.length, 3);
  assert.equal(warnings[2].contextPercent, 97.5);
  assert.ok(gw.requests.filter((r) => r.path === '/v1/messages').every((r) => r.body.model === 'requested-model'));
  assert.ok((await gw.get('/__gateway/health')).contextWindows.some((entry) => entry.model === 'small-model' && entry.contextWindow === 200000));
});

test('unknown reported models do not inherit an alias limit or infer a [1M] window', async (t) => {
  const gw = await fixture(t, { model: { contextWindows: { 'requested-model': 200000 } } });
  gw.state.model = 'unknown[1M]';
  await gw.post();
  await gw.post();
  const logs = await gw.logs();
  assert.equal(capacityWarnings(logs).length, 0);
  const unknown = logs.filter((entry) => entry.msg.startsWith('模型上下文窗口未确认'));
  assert.equal(unknown.length, 1);
  assert.equal(unknown[0].contextWindow, 'unknown');
  assert.equal(unknown[0].contextWindowSource, 'unknown');
  assert.equal(unknown[0].ctxTokens, 345526);
  assert.ok(!gw.output().includes('CLAUDE_AUTOCOMPACT_PCT_OVERRIDE'));
});

test('stop_sequence short summaries are diagnosed and compaction effects use subsequent real input', async (t) => {
  const gw = await fixture(t, { model: { contextWindows: { 'small-model': 200000 } } });
  gw.state.model = 'small-model';
  gw.state.usage = { input_tokens: 180000, output_tokens: 4 };
  await gw.post();
  const compact = { stream: false, tools: [], stop_sequences: ['<END>'], messages: [{ role: 'user',
    content: 'Your task is to create a detailed summary of the conversation so far' }] };
  gw.state.text = 'Too short';
  gw.state.stopReason = 'stop_sequence';
  gw.state.usage = { input_tokens: 195000, output_tokens: 104 };
  const response = await gw.post(compact);
  assert.equal(response.status, 200);
  assert.equal(JSON.parse(response.text).content[0].text.length, 9);
  let logs = await gw.logs();
  assert.equal(capacityWarnings(logs).length, 1);
  const short = logs.find((entry) => entry.msg.startsWith('压缩摘要过短'));
  assert.equal(short.summaryChars, 9);
  assert.match(short.do, /stop_sequence/);
  assert.ok(!short.do.includes('16384'));
  assert.deepEqual(gw.requests.at(-1).body.stop_sequences, ['<END>']);
  assert.equal(gw.requests.at(-1).body.max_tokens, 8192);
  assert.ok(logs.some((entry) => entry.compactReason === 'summary-instruction'));
  gw.state.usage = { input_tokens: 180000, output_tokens: 4 };
  gw.state.text = 'hello';
  gw.state.stopReason = 'end_turn';
  await gw.post();
  logs = await gw.logs();
  const unchanged = logs.find((entry) => entry.msg.startsWith('压缩后上下文未明显下降'));
  assert.equal(unchanged.beforeTokens, 180000);
  assert.equal(unchanged.afterTokens, 180000);
  gw.state.text = 'summary '.repeat(100);
  await gw.post(compact);
  gw.state.usage = { input_tokens: 40000, output_tokens: 4 };
  await gw.post();
  const confirmed = (await gw.logs()).find((entry) => entry.msg.startsWith('压缩效果已确认'));
  assert.equal(confirmed.beforeTokens, 180000);
  assert.equal(confirmed.afterTokens, 40000);
});

test('non-streaming JSON reports model and usage with the same capacity rules', async (t) => {
  const gw = await fixture(t, { upstream: { streamify: false }, model: { contextWindows: { 'reported-model': 200000 } } });
  gw.state.usage = { input_tokens: 180000, output_tokens: 4 };
  const response = await gw.post({ stream: false });
  assert.equal(response.status, 200);
  assert.equal(JSON.parse(response.text).model, 'reported-model');
  const logs = await gw.logs();
  assert.equal(capacityWarnings(logs).length, 1);
  const end = logs.find((entry) => entry.msg === '← 200 完成');
  assert.equal(end.ctxTokens, 180000);
  assert.equal(end.contextWindow, 200000);
  assert.equal(end.modelSource, 'upstream-response');
  assert.equal(end.transportPhase, 'completed');
});

test('Claude streams without message_stop receive a standard Anthropic failure event', async (t) => {
  const gw = await fixture(t);
  gw.state.truncate = true;
  const response = await gw.post();
  assert.equal(response.status, 200);
  assert.ok(response.text.includes('hello'));
  assert.match(response.text, /event: error\ndata: \{"type":"error","error":\{"type":"api_error"/);
  assert.ok(!response.text.includes('event: response.failed'));
  const stats = await gw.get('/__gateway/stats');
  assert.equal(stats.truncated, 1);
  assert.equal(stats.ok, 0);
  const diagnostic = (await gw.logs()).find((entry) => entry.streamEndReason === 'upstream-ended' && entry.level === 'error');
  assert.ok(diagnostic);
  assert.match(diagnostic.cause, /无法确认限流或渠道故障/);
  assert.equal((await gw.logs()).find((entry) => entry.msg === '← 流结束 truncated').transportPhase, 'stream-failed');
});

test('background network retries do not inherit main-chat latency or overwrite its usage', async (t) => {
  const gw = await fixture(t, { retry: { maxElapsedMs: 500, anthropicMinAttemptMs: 50 },
    timeout: { anthropicHeadersMs: 2000, anthropicFirstEventMs: 2000 } });
  gw.state.delayMs = 700;
  gw.state.usage = { input_tokens: 2, cache_creation_input_tokens: 499998, output_tokens: 4 };
  assert.equal((await gw.post()).status, 200);
  gw.state.delayMs = 0;
  gw.state.usage = { input_tokens: 123000, output_tokens: 4 };
  gw.state.disconnectNext = true;
  const auxiliary = { stream: false, tools: [], messages: [{ role: 'user', content: 'classify this' }] };
  assert.equal((await gw.post(auxiliary)).status, 200);
  assert.equal(gw.requests.length, 3, 'background TLS/socket failure gets its own retry budget');
  gw.state.failure = true;
  assert.equal((await gw.post()).status, 200);
  assert.equal(gw.requests.length, 5, 'one slow main-chat sample no longer blocks recovery');
  const logs = await gw.logs();
  const failure = logs.findLast((entry) => entry.attempt && entry.kind === 'status' && entry.status === 429);
  assert.equal(failure.previousContextTokens, 500000);
  assert.ok(logs.some((entry) => entry.requestKind === 'auxiliary'));
});

test('auxiliary calls cannot consume a pending compaction or become its before-usage', async (t) => {
  const gw = await fixture(t);
  gw.state.usage = { input_tokens: 500000, output_tokens: 4 };
  await gw.post();
  const auxiliary = { stream: false, tools: [], messages: [{ role: 'user', content: 'classify this' }] };
  gw.state.usage = { input_tokens: 120000, output_tokens: 4 };
  await gw.post(auxiliary);
  gw.state.text = 'summary '.repeat(100);
  await gw.post({ stream: false, tools: [], messages: [{ role: 'user',
    content: 'Your task is to create a detailed summary of the conversation so far' }] });
  gw.state.usage = { input_tokens: 1000, output_tokens: 4 };
  await gw.post(auxiliary);
  assert.ok(!(await gw.logs()).some((entry) => entry.msg.startsWith('压缩效果已确认')));
  gw.state.usage = { input_tokens: 40000, output_tokens: 4 };
  await gw.post();
  const confirmed = (await gw.logs()).find((entry) => entry.msg.startsWith('压缩效果已确认'));
  assert.equal(confirmed.beforeTokens, 500000);
  assert.equal(confirmed.afterTokens, 40000);
});

test('Claude unavailable responses preserve the actual route across retries and client requests', async (t) => {
  const gw = await fixture(t, { retry: { maxAttempts: 1 } });
  await gw.post();
  for (let i = 0; i < 3; i++) {
    gw.state.failure = true;
    const response = await gw.post();
    assert.equal(response.status, 429);
    const envelope = JSON.parse(response.text);
    const error = envelope.error;
    assert.match(error.message, /^Service Unavailable(?:\n|$)/);
    if (i === 0) assert.equal(error.message, 'Service Unavailable');
    else {
      assert.equal(envelope.gateway.upstreamFailureCount, i + 1);
      assert.equal(envelope.gateway.lastUpstreamHttpStatus, 429);
      assert.equal(envelope.gateway.lastUpstreamError, 'Service Unavailable');
    }
  }
  assert.ok(gw.requests.every((req) => anthropicSessionId(req.body) === 'original'));
  assert.ok(gw.requests.every((req) => req.headers.authorization === gw.requests[0].headers.authorization));
  const stats = await gw.get('/__gateway/stats');
  assert.equal(stats.sessions.rotations, 0);
  assert.ok(stats.keys.every((key) => !key.cooling));
});

test('Nov 22: pause only the unchanged large conversation after three unavailable POSTs', async (t) => {
  const gw = await fixture(t, { retry: { maxAttempts: 1 } });
  const large = { messages: [{ role: 'user', content: 'x'.repeat(1400000) }] };
  gw.state.usage = { input_tokens: 2, cache_read_input_tokens: 367640, output_tokens: 4 };
  assert.equal((await gw.post(large)).status, 200);
  let retryAt;
  for (let post = 1; post <= 4; post++) {
    gw.state.failure = post <= 3;
    const response = await gw.post(large);
    assert.equal(response.status, 429);
    assert.equal(response.headers.get('x-should-retry'), post < 3 ? null : 'false');
    if (post < 3) continue;
    const envelope = JSON.parse(response.text);
    const { message } = envelope.error;
    const gateway = envelope.gateway;
    assert.equal(message, 'Service Unavailable');
    assert.equal(gateway.previousContextTokens, 367642);
    assert.equal(gateway.protectionOrigin, 'gateway-config');
    assert.equal(gateway.upstreamFailureCount, 3);
    assert.equal(gateway.unavailablePosts, 3);
    assert.equal(gateway.lastUpstreamHttpStatus, 429);
    assert.equal(gateway.upstreamHttpReceived, post === 3);
    assert.equal(gateway.errorOrigin, post === 3 ? 'upstream' : 'gateway');
    assert.equal(response.headers.get('x-gateway-attempts'), post === 3 ? '1' : '0');
    assert.equal(response.headers.get('retry-after'), null);
    if (post === 3) retryAt = gateway.retryAvailableAt;
    assert.equal(response.headers.get('x-gateway-retry-at'), retryAt);
  }
  assert.equal(gw.requests.length, 4);
  const failure = (await gw.logs()).find((row) => row.kind === 'status' && row.bodyBytes);
  assert.equal(failure.previousBodyBytes, gw.requests[0].bytes);
  assert.equal(failure.bodyBytes, gw.requests[1].bytes);
  assert.equal(failure.previousContextTokens, 367642);
  assert.ok(Number.isFinite(failure.previousFirstEventMs));
  assert.equal((await gw.post({ ...large, max_tokens: 128 })).status, 200);
  assert.equal((await gw.post({ stream: false, tools: [], messages: [...large.messages,
    { role: 'user', content: 'Please summarize the conversation so far.' }] })).status, 200);
});

test('an upstream waiting instruction breaks the large POST failure streak', async (t) => {
  const gw = await fixture(t, { retry: { maxAttempts: 1, bigBodyBytes: 1, sameRequest: { largeUnavailableMaxPosts: 2 } } });
  for (const retryAfter of [null, '2', null]) {
    gw.state.failure = true;
    gw.state.retryAfter = retryAfter;
    const response = await gw.post();
    assert.equal(response.status, 429);
    assert.equal(response.headers.get('x-should-retry'), null);
    assert.equal(response.headers.get('retry-after'), retryAfter);
  }
  assert.equal((await gw.post()).status, 200);
});

for (const format of ['legacy', 'json', 'explicit']) {
  test(`Claude ${format} metadata keeps accepted rotations on the next request and isolates chats`, async (t) => {
    const gw = await fixture(t);
    const metadata = format === 'legacy' ? { user_id: 'user_abc_account_def_session_original' }
      : format === 'json' ? { user_id: JSON.stringify({ session_id: 'original', account_uuid: 'abc' }) }
        : { session_id: 'original', user_id: 'user_abc_account_def_session_original' };
    gw.state.failure = true;
    gw.state.error = { type: 'rate_limit_error', message: 'rate limit exceeded' };
    assert.equal((await gw.post({ metadata })).status, 200);
    assert.equal(gw.requests.length, 2);
    const rotatedId = anthropicSessionId(gw.requests[1].body);
    assert.notEqual(rotatedId, 'original');
    assert.equal((await gw.post({ metadata })).status, 200);
    assert.equal(anthropicSessionId(gw.requests[2].body), rotatedId);
    if (format === 'json') {
      assert.deepEqual(JSON.parse(gw.requests[2].body.metadata.user_id), { session_id: rotatedId, account_uuid: 'abc' });
    }
    if (format === 'explicit') assert.ok(gw.requests[2].body.metadata.user_id.endsWith(`_session_${rotatedId}`));
    await gw.post({ metadata: { user_id: JSON.stringify({ session_id: 'other-chat' }) } });
    assert.equal(anthropicSessionId(gw.requests[3].body), 'other-chat');
  });
}

test('rotateSession=false also prevents implicit Claude rotation on the next client request', async (t) => {
  const gw = await fixture(t, { retry: { rotateSession: false, maxAttempts: 1 } });
  gw.state.failure = true;
  gw.state.error = { type: 'rate_limit_error', message: 'rate limit exceeded' };
  assert.equal((await gw.post()).status, 429);
  assert.equal((await gw.post()).status, 200);
  assert.ok(gw.requests.every((req) => anthropicSessionId(req.body) === 'original'));
});
