'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { RetryBudget, LatencyWindow } = require('../lib/retry-budget');
const { RequestBudgetStore } = require('../lib/request-budget');

test('exhausted requests recover after fixed cooldown despite repeated rejection', () => {
  let now = 0;
  const store = new RequestBudgetStore({ maxElapsedMs: 100, cooldownMs: 60, ttlMs: 100 }, () => now);
  const first = store.acquire('a'.repeat(64));
  store.failure(first, { kind: 'status', upstreamHttpStatus: 429, errorStatus: 429, errorText: 'Service Unavailable' });
  store.release(first);
  for (now = 100; now < 160; now += 10) {
    const rejected = store.acquire(first.key);
    assert.equal(rejected, first);
    store.failure(rejected, rejected.lastFailure, { recordAttempt: false });
    assert.equal(rejected.upstreamFailureCount, 1);
    assert.equal(store.recovery(rejected).cooldownRemainingMs, 160 - now);
    store.release(rejected);
  }
  const next = store.acquire(first.key);
  assert.notEqual(next, first);
  assert.equal(next.requests, 1);
  assert.equal(next.deadlineAt, 260);
  assert.equal(next.upstreamFailureCount, 0);
  assert.equal(next.lastUpstreamFailure, null);
});

test('a large POST pause expires without renewing the elapsed budget or counting late completions', () => {
  let now = 0;
  const store = new RequestBudgetStore({ maxElapsedMs: 100, cooldownMs: 20, largeUnavailableMaxPosts: 2 }, () => now);
  const entry = store.acquire('same');
  const out = { kind: 'status', status: 429, errorText: 'Service Unavailable' };
  const fail = (startedAt) => store.finishLargePost(entry, startedAt, true, out);
  assert.equal(fail(0), null);
  now = 10;
  assert.equal(fail(5).cooldownRemainingMs, 20);
  now = 30;
  assert.equal(store.largePostPause(entry), null);
  assert.equal(fail(9), null);
  assert.equal(fail(30), null);
  now = 95;
  assert.equal(fail(90).cooldownRemainingMs, 25);
  now = 100;
  assert.equal(store.largePostPause(entry), null);
  assert.equal(store.recovery(entry).cooldownRemainingMs, 20);
});

test('cooldown does not evict an active generation and stale success cannot clear its replacement', () => {
  let now = 0;
  const store = new RequestBudgetStore({ maxElapsedMs: 100, cooldownMs: 60 }, () => now);
  const first = store.acquire('a'.repeat(64));
  now = 200;
  const rejected = store.acquire(first.key);
  assert.equal(rejected, first);
  store.release(rejected);
  store.release(first);
  const next = store.acquire(first.key);
  store.success(first);
  assert.equal(store.entries.get(first.key), next);
});

test('targeted reset isolates budgets, refuses active or ambiguous fingerprints', () => {
  const store = new RequestBudgetStore({ maxElapsedMs: 100 });
  const first = store.acquire('a'.repeat(64));
  assert.equal(store.reset(first.key).status, 409);
  store.release(first);
  const other = store.acquire('b'.repeat(64));
  store.release(other);
  assert.equal(store.reset('invalid').status, 400);
  assert.equal(store.reset('c'.repeat(16)).status, 404);
  assert.equal(store.reset(first.key.slice(0, 16)).status, 200);
  assert.equal(store.entries.has(other.key), true);
  const collision = store.acquire('b'.repeat(16) + 'c'.repeat(48));
  store.release(collision);
  assert.equal(store.reset('b'.repeat(16)).status, 409);
});

test('retained failure preserves HTTP identity and transport diagnostics', () => {
  const store = new RequestBudgetStore({ maxElapsedMs: 100 });
  const entry = store.acquire('a');
  store.failure(entry, { kind: 'status', upstreamHttpStatus: 502, errorStatus: 502, errorOrigin: 'upstream',
    code: 'example', transport: { transportPhase: 'reading-body', requestSentMs: 10 } });
  assert.equal(entry.lastFailure.upstreamHttpStatus, 502);
  assert.equal(entry.lastFailure.code, 'example');
  assert.equal(entry.lastFailure.transport.requestSentMs, 10);
});

test('later local failures preserve the latest real upstream HTTP error without recounting it', () => {
  const store = new RequestBudgetStore({ maxElapsedMs: 100 });
  const entry = store.acquire('a');
  store.failure(entry, { kind: 'status', status: 502, upstreamHttpStatus: 502, errorText: 'Bad Gateway' });
  const transport = { transportPhase: 'reading-body', requestSentMs: 12 };
  const upstream = { kind: 'status', status: 429, errorStatus: 429, upstreamHttpStatus: 429,
    errorOrigin: 'upstream', errorText: 'Service Unavailable', transport };
  store.failure(entry, upstream);
  store.failure(entry, upstream, { recordAttempt: false });
  transport.requestSentMs = 100;
  assert.equal(entry.upstreamFailureCount, 2);
  assert.equal(entry.lastUpstreamFailure.transport.requestSentMs, 12);
  for (const failure of [
    { kind: 'stream-timeout', errorStatus: 504, errorOrigin: 'gateway', upstreamHttpStatus: null },
    { kind: 'network', errorStatus: 502, errorOrigin: 'transport', upstreamHttpStatus: null },
  ]) {
    store.failure(entry, failure);
    store.failure(entry, failure, { recordAttempt: false });
    assert.equal(entry.lastFailure.kind, failure.kind);
    assert.equal(entry.upstreamFailureCount, 2);
    assert.equal(entry.lastUpstreamFailure.upstreamHttpStatus, 429);
    assert.equal(entry.lastUpstreamFailure.errorText, 'Service Unavailable');
  }
});

test('HTTP error history uses received status, excludes HTTP 200 timeouts and bounds retained text', () => {
  const store = new RequestBudgetStore({ maxElapsedMs: 100 });
  const entry = store.acquire('a');
  for (const upstreamHttpStatus of [null, undefined, 200, 399, 600, 429.5, '429']) {
    store.failure(entry, { kind: 'stream-timeout', errorStatus: 504, status: 429,
      errorOrigin: 'gateway', upstreamHttpStatus });
    assert.equal(entry.upstreamFailureCount, 0);
    assert.equal(entry.lastUpstreamFailure, null);
  }
  store.failure(entry, { kind: 'status', upstreamHttpStatus: 429, errorText: 'x'.repeat(5000),
    body: 'private request', headers: { authorization: 'private credential' } });
  assert.equal(entry.upstreamFailureCount, 1);
  assert.equal(entry.lastUpstreamFailure.errorText.length, 4000);
  assert.equal(JSON.stringify(entry).includes('private'), false);
});

test('successful completion clears failure history for the next identical request only', () => {
  const store = new RequestBudgetStore({ maxElapsedMs: 100 });
  const entry = store.acquire('a');
  const other = store.acquire('b');
  for (const current of [entry, other]) {
    store.failure(current, { kind: 'status', upstreamHttpStatus: 429, errorText: 'Service Unavailable' });
    store.release(current);
  }
  store.success(entry);
  const next = store.acquire('a');
  assert.equal(next.lastFailure, null);
  assert.equal(next.upstreamFailureCount, 0);
  assert.equal(next.lastUpstreamFailure, null);
  assert.equal(other.upstreamFailureCount, 1);
  assert.equal(other.lastUpstreamFailure.upstreamHttpStatus, 429);
});

test('155s initial transport failure gets one 60s recovery window, never renewed', () => {
  const b = new RetryBudget({ startedAt: 0, maxElapsedMs: 60000, networkRecoveryMs: 60000, deadlineAt: 600000 });
  b.noteFailure('network', 1, 155000);
  assert.equal(b.remaining(155000), 60000);
  b.noteFailure('network', 2, 200000);
  assert.equal(b.remaining(200000), 15000);
  assert.equal(b.remaining(215000), 0);
  assert.equal(b.fields(200000).retryBudgetScope, 'network-recovery');
});

test('HTTP errors, gateway timeouts and later network failures do not open recovery', () => {
  for (const [kind, attempt] of [['status', 1], ['stream-timeout', 1], ['network', 2]]) {
    const b = new RetryBudget({ startedAt: 0, maxElapsedMs: 60000, networkRecoveryMs: 60000 });
    b.noteFailure(kind, attempt, 155000);
    assert.equal(b.remaining(155000), 0);
  }
});

test('recovery obeys hard deadlines, can be disabled, and preserves unlimited setting', () => {
  for (const [maxElapsedMs, networkRecoveryMs, deadlineAt, expected] of [
    [60000, 60000, 160000, 5000], [60000, 0, Infinity, 0], [0, 60000, Infinity, Infinity],
  ]) {
    const b = new RetryBudget({ startedAt: 0, maxElapsedMs, networkRecoveryMs, deadlineAt });
    b.noteFailure('network', 1, 155000);
    assert.equal(b.remaining(155000), expected);
  }
});

test('concurrency recovery is fixed, independent of later failures and bounded by the client deadline', () => {
  const b = new RetryBudget({ startedAt: 0, maxElapsedMs: 60000, networkRecoveryMs: 60000,
    sessionConcurrencyRecoveryMs: 120000, deadlineAt: 200000 });
  assert.equal(b.noteConcurrencyFailure(32000), true);
  assert.equal(b.remaining(32000), 120000);
  assert.equal(b.fields(32000).retryBudgetScope, 'session-concurrency-recovery');
  assert.equal(b.noteConcurrencyFailure(100000), false);
  assert.equal(b.remaining(100000), 52000);
  assert.equal(b.remaining(152000), 0);
  const capped = new RetryBudget({ startedAt: 0, maxElapsedMs: 60000, sessionConcurrencyRecoveryMs: 120000, deadlineAt: 70000 });
  capped.noteConcurrencyFailure(32000);
  assert.equal(capped.remaining(32000), 38000);
  const disabled = new RetryBudget({ startedAt: 0, maxElapsedMs: 60000, sessionConcurrencyRecoveryMs: 0 });
  assert.equal(disabled.noteConcurrencyFailure(32000), false);
  assert.equal(disabled.remaining(32000), 28000);
});

test('latency requires three samples, resists one outlier and caps estimates', () => {
  const w = new LatencyWindow();
  w.observe('chat', 77441, 0);
  assert.equal(w.minimum('chat', 30000, 300000, 60000, 1), 30000);
  w.observe('chat', 13000, 1);
  w.observe('chat', 16000, 2);
  assert.equal(w.minimum('chat', 30000, 300000, 60000, 3), 30000);
  for (let i = 0; i < 9; i++) w.observe('chat', 200000, i + 3);
  assert.equal(w.minimum('chat', 30000, 300000, 120000, 20), 60000);
  assert.equal(w.minimum('chat', 30000, 300000, 60000, 20), 30000);
});

test('latency samples expire and remain isolated and bounded', () => {
  const w = new LatencyWindow({ ttlMs: 100, maxEntries: 2 });
  for (let i = 0; i < 3; i++) w.observe('chat', 80, i);
  assert.equal(w.minimum('chat', 10, 1000, 200, 3), 80);
  assert.equal(w.minimum('auxiliary', 10, 1000, 200, 3), 10);
  assert.equal(w.minimum('other-model', 10, 1000, 200, 3), 10);
  assert.equal(w.minimum('chat', 10, 1000, 200, 102), 10);
  w.observe('auxiliary', 20, 103);
  w.observe('other-model', 20, 104);
  assert.equal(w.entries.size, 2);
  assert.equal(w.entries.has('chat'), false);
});
