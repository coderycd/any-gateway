'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { DEFAULTS, loadConfig } = require('../lib/config');
const { sessionAdvice } = require('../lib/transform');
const { notifyDesktop } = require('../lib/notify');
const R = require('../lib/routing');
const G = require('../lib/gemini');
const { buildHeaders } = require('../lib/upstream');
const { createKeyPools } = require('../lib/keys');
const { SSEMonitor } = require('../lib/sse');
const feed = (monitor, obj) => monitor.feed(Buffer.from(`data: ${JSON.stringify(obj)}\n\n`));

test('Gemini JSON bridge is explicit, client-scoped and preserves deployment/query fields', () => {
  const cfg = { gemini: { antigravityStreamViaGenerate: true } };
  const path = '/v1beta/models/gemini-example:streamGenerateContent';
  assert.equal(G.shouldBridge(cfg, 'antigravity', 'POST', path), true);
  assert.equal(G.shouldKeepaliveStream({ gemini: { streamHeartbeatDelayMs: 15000 } }, 'antigravity', 'POST', path), true);
  assert.equal(G.shouldKeepaliveStream({ gemini: { antigravityStreamViaGenerate: true, streamHeartbeatDelayMs: 15000 } }, 'antigravity', 'POST', path), false);
  assert.equal(G.shouldKeepaliveStream({ gemini: { streamHeartbeatDelayMs: 0 } }, 'antigravity', 'POST', path), false);
  assert.equal(G.shouldKeepaliveStream({ gemini: { streamHeartbeatDelayMs: 15000 } }, '', 'POST', path), false);
  assert.equal(G.shouldBridge({}, 'antigravity', 'POST', path), false);
  assert.equal(G.shouldBridge(cfg, '', 'POST', path), false);
  assert.equal(G.shouldBridge(cfg, 'antigravity', 'GET', path), false);
  for (const other of ['/v1/messages', '/v1/chat/completions', '/v1/responses',
    '/v1beta/models', '/v1beta/models/gemini-example:generateContent']) {
    assert.equal(G.shouldBridge(cfg, 'antigravity', 'POST', other), false);
  }
  const original = new URL('https://upstream.test/proxy/v1alpha/models/m:streamGenerateContent?alt=sse&trace=1');
  const target = G.generateTarget(original);
  assert.equal(target.pathname + target.search, '/proxy/v1alpha/models/m:generateContent?trace=1');
  assert.equal(original.searchParams.get('alt'), 'sse');
  assert.equal(G.completeResponse({ candidates: [{ finishReason: 'STOP' }] }), true);
  assert.equal(G.completeResponse({ promptFeedback: { blockReason: 'SAFETY' } }), true);
  assert.equal(G.completeResponse({ candidates: [] }), true);
  assert.equal(G.completeResponse({ candidates: [{ content: { parts: [{ text: 'partial' }] } }] }), true);
  assert.equal(G.completeResponse({ candidates: [{ finishReason: 'STOP' }], error: { code: 500 } }), false);
  const error = G.errorPayload(429, '{"error":{"code":"rate_limit","message":"quota","status":"RESOURCE_EXHAUSTED"}}');
  assert.equal(error.error.code, 429);
  assert.equal(error.error.upstreamCode, 'rate_limit');
  assert.equal(error.error.message, 'quota');
  assert.equal(G.errorPayload(500, '{"error":{"code":"get_channel_failed","message":"rate limit"}}').error.status, undefined);
  assert.equal(G.errorPayload(500, '{"error":{"message":""}}').error.message, '');
});

test('missing upstream usage is unknown while explicitly supplied zero is preserved', () => {
  const missing = new SSEMonitor();
  feed(missing, { candidates: [{ finishReason: 'STOP' }] });
  const unknown = missing.summary();
  assert.equal(unknown.inputTokens, undefined);
  assert.equal(unknown.outputTokens, undefined);
  assert.equal(unknown.reasoningTokens, undefined);
  assert.equal(unknown.cachedInputTokens, undefined);
  const supplied = new SSEMonitor();
  feed(supplied, { candidates: [], usageMetadata: { promptTokenCount: 0, candidatesTokenCount: 0 } });
  assert.equal(supplied.summary().inputTokens, 0);
  assert.equal(supplied.summary().outputTokens, 0);
  assert.equal(supplied.summary().reasoningTokens, undefined);
  assert.equal(supplied.summary().cachedInputTokens, undefined);
});

test('version routing preserves deployment prefix and incoming query', () => {
  const base = 'https://upstream.test/proxy/v1';
  for (const [input, expected] of [
    ['/v1/v1/messages?beta=true', '/proxy/v1/messages?beta=true'],
    ['/v1beta/models?pageSize=10', '/proxy/v1beta/models?pageSize=10'],
    ['/v1/v1beta/models/m:streamGenerateContent?alt=sse', '/proxy/v1beta/models/m:streamGenerateContent?alt=sse'],
    ['/v1alpha/models', '/proxy/v1alpha/models'],
    ['/v1/models', '/proxy/v1/models'],
  ]) {
    const target = R.buildTarget(base, input);
    assert.equal(target.pathname + target.search, expected);
    assert.equal(target.origin, 'https://upstream.test');
  }
  assert.equal(R.buildTarget('https://upstream.test/v1beta', '/v1beta/models').pathname, '/v1beta/models');
});

test('Gemini model names remain discoverable without inventing capabilities', () => {
  const input = { models: [
    { name: 'gemini-example', supportedGenerationMethods: null, inputTokenLimit: null },
    { name: 'models/already-valid', supportedGenerationMethods: ['generateContent'] },
    { name: 'publishers/google/models/vertex-example' },
    { name: '' }, null,
  ], nextPageToken: 'next-page' };
  const output = R.normalizeGeminiModelList(input);
  const discovered = output.models.filter((m) => m?.name?.startsWith('models/'))
    .map((m) => m.name.slice(7));
  assert.deepEqual(discovered, ['gemini-example', 'already-valid']);
  assert.equal(input.models[0].name, 'gemini-example');
  assert.equal(output.models[0].supportedGenerationMethods, null);
  assert.equal(output.models[0].inputTokenLimit, null);
  assert.equal(output.nextPageToken, 'next-page');
  assert.equal(output.models[1], input.models[1]);
  assert.equal(output.models[2], input.models[2]);
  assert.equal(R.normalizeGeminiModelList(output), output);
  const openai = { data: [{ id: 'gemini-example' }] };
  assert.equal(R.normalizeGeminiModelList(openai), openai);
  assert.equal(R.normalizeGeminiModelList(null), null);
});

test('Antigravity identity is independent of model and wire protocol', () => {
  const routing = { anthropic: [1], openai: [2], antigravity: [3] };
  assert.equal(R.keyProtocol('/v1/messages', { 'user-agent': 'Antigravity/1.0' }, true, routing), 'antigravity');
  assert.equal(R.keyProtocol('/v1/chat/completions', { 'x-gateway-client': 'antigravity' }, false, routing), 'antigravity');
  assert.equal(R.keyProtocol('/v1beta/models', { 'anthropic-version': '2023-06-01' }, false, routing), 'openai');
  assert.equal(R.keyProtocol('/v1/chat/completions', { 'user-agent': 'Antigravity/1.0' }, false,
    { anthropic: [1], openai: [2] }), 'openai');
  const pools = createKeyPools(['a', 'b', 'c'], routing);
  assert.equal(pools.forProtocol('antigravity').pick('gemini-example').key, 'c');
  assert.throws(() => createKeyPools(['a', 'b', 'c'], { ...routing, antigravity: [2] }), /upstream.keyRouting/);
  assert.throws(() => createKeyPools(['a', 'b', 'c'], { ...routing, antigravity: null }), /upstream.keyRouting/);
});

test('client identification headers are preserved and local routing header is removed', () => {
  const headers = buildHeaders({ 'user-agent': 'Antigravity/1.0', 'x-goog-api-client': 'client/1.0',
    'x-gateway-client': 'antigravity' }, { upstream: {} }, 2);
  assert.equal(headers['user-agent'], 'Antigravity/1.0');
  assert.equal(headers['x-goog-api-client'], 'client/1.0');
  assert.equal(headers['x-gateway-client'], undefined);
});

test('explicit Antigravity client routes reuse the existing pool and share cooldowns', () => {
  const pools = createKeyPools(['first-key', 'second-key'], { anthropic: [1], openai: [2] }, { antigravity: 'anthropic' });
  const route = pools.routeForClient('antigravity', 'openai');
  assert.equal(route, 'anthropic');
  const selected = pools.forProtocol(route);
  assert.equal(selected, pools.forProtocol('anthropic'));
  const key = selected.pick('gemini-example');
  selected.penalize(key, 'rate-limit', 'gemini-example', 30000);
  assert.ok(pools.forProtocol('anthropic').coolingFor(key, 'gemini-example') > 0);
  assert.equal(pools.forProtocol('openai').coolingLeft('gemini-example'), 0);
  assert.equal(pools.routeForClient('', 'openai'), 'openai');
  assert.equal(pools.snapshot().length, 2);
  assert.equal(pools.resetAll(), 2);
});

test('invalid client pool mappings fail at startup instead of silently borrowing keys', () => {
  const routing = { anthropic: [1], openai: [2] };
  for (const clientRouting of [false, [], { typo: 'anthropic' }, { antigravity: 'unknown' }, { antigravity: [1] }]) {
    assert.throws(() => createKeyPools(['first-key', 'second-key'], routing, clientRouting), /upstream.clientKeyRouting/);
  }
  assert.throws(() => createKeyPools(['first-key', 'second-key'], null, { antigravity: 'anthropic' }), /upstream.clientKeyRouting/);
});

test('direct Antigravity key overrides client aliases without changing existing key positions', () => {
  const pools = createKeyPools(['first-key', 'second-key'], { anthropic: [1], openai: [2], antigravity: [] },
    { antigravity: 'anthropic' }, '  dedicated-antigravity-key  ');
  assert.equal(pools.routeForClient('antigravity', 'openai'), 'antigravity');
  assert.equal(pools.forProtocol('antigravity').pick('gemini-example').key, 'dedicated-antigravity-key');
  assert.equal(pools.forProtocol('anthropic').pick('claude-example').key, 'first-key');
  assert.equal(pools.forProtocol('openai').pick('gpt-example').key, 'second-key');
  assert.equal(pools.shared.size, 2);
  assert.deepEqual(pools.snapshot().map((entry) => entry.protocol), ['anthropic', 'openai', 'antigravity']);
  assert.equal(pools.resetAll(), 3);
  assert.throws(() => createKeyPools([], null, {}, {}), /upstream.antigravityApiKey/);
});

test('direct Antigravity key also works beside a shared pool', () => {
  const pools = createKeyPools(['shared-key'], null, {}, 'dedicated-key');
  assert.equal(pools.isolated, false);
  assert.equal(pools.routeForClient('antigravity', 'openai'), 'antigravity');
  assert.equal(pools.forProtocol('antigravity').pick('model').key, 'dedicated-key');
  assert.equal(pools.forProtocol('openai'), pools.shared);
  assert.equal(pools.routeForClient('', 'openai'), 'openai');
  assert.equal(pools.snapshot().length, 2);
});

test('Chat Completions starts on content and waits for DONE to confirm completion', () => {
  const monitor = new SSEMonitor();
  feed(monitor, { choices: [{ delta: { role: 'assistant' } }] });
  assert.equal(monitor.hasMeaningful, false);
  feed(monitor, { model: 'gemini-example', choices: [{ delta: { content: 'hello' } }] });
  assert.equal(monitor.hasMeaningful, true);
  assert.equal(monitor.textChars, 5);
  assert.ok(monitor.firstContentAt);
  assert.equal(monitor.truncated, true);
  feed(monitor, { choices: [{ delta: {}, finish_reason: 'stop' }], usage: { prompt_tokens: 8, completion_tokens: 2 } });
  assert.equal(monitor.truncated, true);
  monitor.feed(Buffer.from('data: [DONE]\n\n'));
  assert.equal(monitor.truncated, false);
  assert.equal(monitor.summary().inputTokens, 8);
});

test('Chat Completions recognizes reasoning and tool-only output', () => {
  for (const delta of [{ reasoning_content: 'think' }, { tool_calls: [{ id: 'call_1', function: { name: 'shell', arguments: '{}' } }] }]) {
    const monitor = new SSEMonitor();
    feed(monitor, { choices: [{ delta }] });
    assert.equal(monitor.hasMeaningful, true);
    assert.ok(monitor.firstContentAt);
  }
});

test('Gemini native SSE recognizes content, completion, tools, blocking and usage', () => {
  const monitor = new SSEMonitor();
  feed(monitor, { candidates: [{ content: { parts: [{ text: 'hello' }, { text: 'think', thought: true }] } }] });
  assert.equal(monitor.hasMeaningful, true);
  assert.equal(monitor.truncated, true);
  feed(monitor, { candidates: [{ finishReason: 'STOP' }], modelVersion: 'gemini-example',
    usageMetadata: { promptTokenCount: 10, candidatesTokenCount: 3, thoughtsTokenCount: 2, cachedContentTokenCount: 4 } });
  assert.equal(monitor.truncated, false);
  assert.equal(monitor.textChars, 5);
  assert.equal(monitor.reasoningChars, 5);
  assert.equal(monitor.summary().reasoningTokens, 2);
  assert.equal(monitor.summary().cachedInputTokens, 4);
  const tool = new SSEMonitor();
  feed(tool, { candidates: [{ content: { parts: [{ functionCall: { name: 'shell', args: { cmd: 'pwd' } } }] }, finishReason: 'STOP' }] });
  assert.ok(tool.hasMeaningful && !tool.truncated);
  const blocked = new SSEMonitor();
  feed(blocked, { promptFeedback: { blockReason: 'SAFETY' } });
  assert.ok(blocked.hasMeaningful && !blocked.truncated);
});

test('createKeyPools nextFailover visits in-pool, cross-pool, and extra apiKeys while respecting cooldowns', () => {
  const pools = createKeyPools(
    ['key-1', 'key-2', 'key-3', 'key-4'],
    { anthropic: [1], openai: [2], antigravity: [3] }
  );
  const openaiPool = pools.forProtocol('openai');
  const antigravityPool = pools.forProtocol('antigravity');
  const k2 = openaiPool.pick('gpt-6.1-sol');
  const k3 = antigravityPool.pick('gpt-6.1-sol');
  assert.equal(k2.key, 'key-2');
  assert.equal(k3.key, 'key-3');

  // Put key-3 on an explicit Retry-After cooldown; failover should skip it.
  antigravityPool.penalize(k3, 'rate-limit', 'gpt-6.1-sol', 30000, { rotate: false });
  assert.equal(antigravityPool.cursor, 0);

  const tried = new Set([k2.id]);
  const first = pools.nextFailover(openaiPool, 'gpt-6.1-sol', tried);
  assert.equal(first.entry.key, 'key-1');
  assert.equal(first.crossPool, true);
  tried.add(first.entry.id);

  const second = pools.nextFailover(openaiPool, 'gpt-6.1-sol', tried);
  assert.equal(second.entry.key, 'key-4');
  assert.equal(second.crossPool, true);
  tried.add(second.entry.id);

  assert.equal(pools.nextFailover(openaiPool, 'gpt-6.1-sol', tried), null);
});

test('Gemini native timeout config defaults to 600s and validates positive integers', (t) => {
  assert.equal(DEFAULTS.timeout.geminiHeadersMs, 600000);
  assert.equal(DEFAULTS.timeout.geminiFirstEventMs, 600000);
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-cfg-'));
  t.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
  const validPath = path.join(tmp, 'valid.json');
  fs.writeFileSync(validPath, JSON.stringify({ timeout: { geminiHeadersMs: 240000, geminiFirstEventMs: 180000 } }));
  const loaded = loadConfig(['--config', validPath]);
  assert.equal(loaded.timeout.geminiHeadersMs, 240000);
  assert.equal(loaded.timeout.geminiFirstEventMs, 180000);
  for (const field of ['geminiHeadersMs', 'geminiFirstEventMs']) {
    for (const bad of [0, -1, 1.5, '300000']) {
      const badPath = path.join(tmp, `bad-${field}-${String(bad)}.json`);
      fs.writeFileSync(badPath, JSON.stringify({ timeout: { [field]: bad } }));
      assert.throws(() => loadConfig(['--config', badPath]), new RegExp(`timeout\\.${field}`));
    }
  }
});

test('advise tokenWarnThreshold warns on actual upstream tokens without inventing a context window', (t) => {
  assert.equal(DEFAULTS.advise.tokenWarnThreshold, 0);
  assert.equal(DEFAULTS.advise.desktopNotify, false);

  const base = { ctxTokens: 312111, ctxSource: 'upstream', contextWindow: 0, usage: {} };
  assert.equal(sessionAdvice({ ...base, advise: { enabled: true, tokenWarnThreshold: 0 } }), null);
  assert.equal(sessionAdvice({ ...base, ctxTokens: 299999, advise: { enabled: true, tokenWarnThreshold: 300000 } }), null);

  const adv = sessionAdvice({ ...base, advise: { enabled: true, tokenWarnThreshold: 300000 } });
  assert.ok(adv);
  assert.equal(adv.kind, 'token-threshold');
  assert.equal(adv.hard, false);
  assert.equal(adv.ctxTokens, 312111);
  assert.equal(adv.tokenWarnThreshold, 300000);
  assert.equal(adv.contextWindow, undefined);
  assert.equal(adv.contextPercent, undefined);

  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-adv-'));
  t.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
  for (const [field, bad] of [['tokenWarnThreshold', -1], ['tokenWarnThreshold', 1.5], ['desktopNotify', 'true']]) {
    const p = path.join(tmp, `bad-${field}-${String(bad)}.json`);
    fs.writeFileSync(p, JSON.stringify({ advise: { [field]: bad } }));
    assert.throws(() => loadConfig(['--config', p]), new RegExp(`advise\\.${field}`));
  }
});

test('notifyDesktop invokes PowerShell with env-passed text on win32 and fails safely', () => {
  assert.equal(notifyDesktop('t', 'm', { platform: 'linux' }), false);
  const calls = [];
  const ok = notifyDesktop('Any Gateway', '312K tokens', {
    platform: 'win32',
    spawnFn: (cmd, args, opts) => {
      calls.push({ cmd, args, opts });
      return { on() {}, unref() {} };
    },
  });
  assert.equal(ok, true);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].cmd, 'powershell.exe');
  assert.equal(calls[0].opts.env.ANY_GATEWAY_NOTIFY_TITLE, 'Any Gateway');
  assert.equal(calls[0].opts.env.ANY_GATEWAY_NOTIFY_BODY, '312K tokens');
  assert.equal(notifyDesktop('t', 'm', { platform: 'win32', spawnFn: () => { throw new Error('spawn fail'); } }), false);
});

test('nextFailover prefers least-loaded inflight standby key and retry config validates bounds', (t) => {
  const pools = createKeyPools(
    ['key-1', 'key-2', 'key-3'],
    { anthropic: [1], openai: [2], antigravity: [3] }
  );
  const openaiPool = pools.forProtocol('openai');
  const k1 = pools.forProtocol('anthropic').entries[0];
  const k2 = openaiPool.entries[0];
  const k3 = pools.forProtocol('antigravity').entries[0];
  k1.inflight = 1;
  k3.inflight = 0;

  const tried = new Set([k2.id]);
  const pick1 = pools.nextFailover(openaiPool, 'gpt-6.1-sol', tried);
  assert.equal(pick1.entry.key, 'key-3');
  tried.add(pick1.entry.id);
  const pick2 = pools.nextFailover(openaiPool, 'gpt-6.1-sol', tried);
  assert.equal(pick2.entry.key, 'key-1');

  assert.equal(DEFAULTS.retry.sessionConcurrencyMaxRounds, 1);
  assert.equal(DEFAULTS.retry.encryptedContent400MaxRetries, 0);
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-retry-cfg-'));
  t.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
  for (const [field, bad] of [
    ['sessionConcurrencyMaxRounds', 0],
    ['sessionConcurrencyMaxRounds', -1],
    ['sessionConcurrencyMaxRounds', 1.5],
    ['encryptedContent400MaxRetries', -1],
    ['encryptedContent400MaxRetries', 1.5],
  ]) {
    const p = path.join(tmp, `bad-${field}-${String(bad)}.json`);
    fs.writeFileSync(p, JSON.stringify({ retry: { [field]: bad } }));
    assert.throws(() => loadConfig(['--config', p]), new RegExp(`retry\\.${field}`));
  }
});
