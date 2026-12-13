'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { classifyFailure } = require('../lib/errors');

test('mixed Vertex/channel errors preserve each actual upstream HTTP status', () => {
  const error = { code: 'get_channel_failed', type: 'new_api_error',
    message: 'invalid_grant: account not found | aiplatform.endpoints.predict denied | This channel has reached its request rate limit | token rate limit in a nested retry' };
  for (const status of [400, 403, 429, 500, 503]) {
    const result = classifyFailure({ kind: 'status', status, errorText: JSON.stringify({ error }) });
    assert.equal(result.status, status);
    assert.equal(result.statusOrigin, 'upstream-http');
    assert.deepEqual(result.error, error);
    assert.equal(result.channelAggregate, true);
    assert.equal(result.tokenRateLimited, false);
    assert.equal(result.quotaExhausted, false);
    assert.deepEqual(result.limits, {});
    assert.equal(result.retryAfterMs, null);
  }
});

test('model and authentication fields do not rewrite an existing HTTP error', () => {
  for (const code of ['model_not_found', 'authentication_error', 'permission_denied', 'invalid_request_error']) {
    const result = classifyFailure({ kind: 'status', status: 503, errorText: JSON.stringify({ error: { code } }) });
    assert.equal(result.status, 503);
    assert.equal(result.statusOrigin, 'upstream-http');
  }
});

test('only supplied limit headers and waiting instructions appear in extracted metadata', () => {
  const result = classifyFailure({ kind: 'status', status: 429,
    headers: { 'retry-after': '12', 'x-ratelimit-limit-tokens': '1234' },
    errorText: '{"error":{"message":"rate limit"}}' });
  assert.equal(result.retryAfterMs, 12000);
  assert.deepEqual(result.limits, { tpmLimit: 1234 });
  assert.equal(result.limits.rpmLimit, undefined);
  assert.equal(result.quotaExhausted, false);
});

test('numeric API errors in HTTP 200 are distinguished from local protocol adaptation', () => {
  const supplied = classifyFailure({ kind: 'json-error', status: 200,
    errorText: '{"error":{"code":403,"message":"permission"}}' });
  assert.equal(supplied.status, 403);
  assert.equal(supplied.statusOrigin, 'upstream-error-code');
  const adapted = classifyFailure({ kind: 'stream-error', status: 200,
    errorText: '{"error":{"code":"rate_limit_exceeded","message":"token rate limit"}}' });
  assert.equal(adapted.status, 429);
  assert.equal(adapted.statusOrigin, 'gateway-protocol-adaptation');
});

test('session_concurrency_limit is classified separately from channel aggregates', () => {
  const concurrent = classifyFailure({ kind: 'status', status: 429,
    errorText: '{"error":{"code":"session_concurrency_limit","type":"new_api_error","message":"Channel concurrent session limit reached"}}' });
  assert.equal(concurrent.rateLimited, true);
  assert.equal(concurrent.sessionConcurrencyLimit, true);
  assert.equal(concurrent.tokenRateLimited, false);
  const aggregate = classifyFailure({ kind: 'status', status: 429,
    errorText: '{"error":{"code":"get_channel_failed","type":"new_api_error","message":"Channel concurrent session limit reached"}}' });
  assert.equal(aggregate.channelAggregate, true);
  assert.equal(aggregate.sessionConcurrencyLimit, false);
});
