'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { ModelCooldown } = require('../lib/model-cooldown');

function fixture(options = {}) {
  let now = 1000;
  const cooldown = new ModelCooldown({ baseMs: 20, maxMs: 80, now: () => now, ...options });
  return { cooldown, at: (value) => { now = value; } };
}

test('overlapping failures cannot multiply or renew a cooldown, including after expiry', () => {
  const { cooldown, at } = fixture();
  const requests = Array.from({ length: 4 }, () => cooldown.begin('claude'));
  assert.equal(cooldown.fail('claude', requests[0]), 20);
  at(1005);
  assert.equal(cooldown.fail('claude', requests[1]), 15);
  assert.equal(cooldown.snapshot('claude').retryAt, new Date(1020).toISOString());
  assert.equal(cooldown.snapshot('claude').strikes, 1);
  at(1021);
  assert.equal(cooldown.fail('claude', requests[2]), 0);
  at(1040);
  assert.equal(cooldown.fail('claude', requests[3]), 0);
  assert.equal(cooldown.snapshot('claude'), null);
  assert.equal(cooldown.size, 0);
});

test('new generations after expiry back off once each and stop at the cap', () => {
  const { cooldown, at } = fixture();
  assert.equal(cooldown.fail('claude', cooldown.begin('claude')), 20);
  at(1020);
  const next = cooldown.begin('claude');
  const concurrent = cooldown.begin('claude');
  assert.equal(cooldown.fail('claude', next), 40);
  at(1030);
  assert.equal(cooldown.fail('claude', concurrent), 30);
  assert.equal(cooldown.snapshot('claude').strikes, 2);
  at(1060);
  assert.equal(cooldown.fail('claude', cooldown.begin('claude')), 80);
  at(1140);
  assert.equal(cooldown.fail('claude', cooldown.begin('claude')), 80);
});

test('requests arriving while cooling cannot create another failure generation', () => {
  const { cooldown, at } = fixture();
  cooldown.fail('claude', cooldown.begin('claude'));
  const rejected = cooldown.begin('claude');
  assert.equal(rejected, null);
  assert.equal(cooldown.fail('claude', rejected), 20);
  at(1021);
  assert.equal(cooldown.fail('claude', rejected), 0);
  assert.equal(cooldown.size, 0);
});

test('a successful peer clears its own failure generation and invalidates late failures', () => {
  const { cooldown, at } = fixture();
  const first = cooldown.begin('claude');
  const successful = cooldown.begin('claude');
  const slowFailure = cooldown.begin('claude');
  cooldown.fail('claude', first);
  at(1005);
  assert.equal(cooldown.success('claude', successful), true);
  assert.equal(cooldown.remaining('claude'), 0);
  assert.equal(cooldown.fail('claude', slowFailure), 0);
  assert.equal(cooldown.fail('claude', cooldown.begin('claude')), 20);
});

test('success before any failure prevents late peers from opening a cooldown', () => {
  const { cooldown } = fixture();
  const first = cooldown.begin('claude');
  const slowFailure = cooldown.begin('claude');
  assert.equal(cooldown.success('claude', first), true);
  assert.equal(cooldown.fail('claude', slowFailure), 0);
  assert.equal(cooldown.snapshot('claude'), null);
});

test('an old success cannot clear the cooldown opened by a newer generation', () => {
  const { cooldown, at } = fixture();
  const oldSuccess = cooldown.begin('claude');
  cooldown.fail('claude', oldSuccess);
  at(1021);
  const newFailure = cooldown.begin('claude');
  cooldown.fail('claude', newFailure);
  assert.equal(cooldown.success('claude', oldSuccess), false);
  assert.equal(cooldown.remaining('claude'), 40);
  assert.equal(cooldown.snapshot('claude').strikes, 2);
});

test('cooldown evidence retains actual upstream status without sharing mutable records', () => {
  const { cooldown, at } = fixture();
  const evidence = { errorOrigin: 'upstream', upstreamHttpStatus: 429, message: 'Service Unavailable',
    unrelated: 'not retained' };
  cooldown.fail('claude', cooldown.begin('claude'), evidence);
  evidence.upstreamHttpStatus = 503;
  at(1005);
  const snapshot = cooldown.snapshot('claude');
  assert.deepEqual(snapshot, { remainingMs: 15, retryAt: new Date(1020).toISOString(), strikes: 1,
    errorOrigin: 'upstream', upstreamHttpStatus: 429, message: 'Service Unavailable' });
  snapshot.message = 'changed';
  assert.equal(cooldown.snapshot('claude').message, 'Service Unavailable');
});

test('models are isolated and administrative clear invalidates in-flight tokens', () => {
  const { cooldown } = fixture();
  const oldClaude = cooldown.begin('claude');
  const other = cooldown.begin('other');
  cooldown.fail('claude', oldClaude);
  assert.equal(cooldown.remaining('other'), 0);
  assert.equal(cooldown.success('other', other), true);
  assert.equal(cooldown.size, 1);
  assert.equal(cooldown.clear(), 1);
  assert.equal(cooldown.size, 0);
  const newClaude = cooldown.begin('claude');
  assert.notEqual(newClaude, oldClaude);
  assert.equal(cooldown.fail('claude', oldClaude), 0);
  cooldown.fail('claude', newClaude);
  assert.equal(cooldown.success('claude', oldClaude), false);
  assert.equal(cooldown.remaining('claude'), 20);
});

test('missing model and disabled cooldown do not block requests', () => {
  const { cooldown } = fixture({ baseMs: 0 });
  assert.equal(cooldown.begin(''), null);
  assert.equal(cooldown.fail('', null), 0);
  assert.equal(cooldown.success('', null), false);
  assert.equal(cooldown.fail('claude', cooldown.begin('claude')), 0);
  assert.equal(cooldown.snapshot('claude'), null);
  assert.equal(cooldown.size, 0);
});
