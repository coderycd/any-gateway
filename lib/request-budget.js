'use strict';

const crypto = require('crypto');

// Stainless sends seconds, including fractional values, rather than milliseconds.
function clientTimeoutMs(headers) {
  const raw = headers && headers['x-stainless-timeout'];
  if (typeof raw !== 'string' || !/^\d+(?:\.\d+)?$/.test(raw.trim())) return null;
  const ms = Number(raw) * 1000;
  return Number.isFinite(ms) && ms > 0 && ms <= 2147483647 ? ms : null;
}

function requestDeadline(startedAt, timeoutMs, graceMs = 1000) {
  if (!timeoutMs) return Infinity;
  return startedAt + timeoutMs - Math.min(Math.max(0, graceMs), timeoutMs * 0.1);
}

// Exact request bytes and identity only. Never coalesce responses or execute a
// tool again on behalf of a client. Keep hashes, not prompts or credentials.
class RequestBudgetStore {
  constructor(config = {}, now = Date.now) {
    this.maxElapsedMs = Math.max(0, Number(config.maxElapsedMs) || 0);
    const cooldown = Number(config.cooldownMs ?? 60000);
    this.cooldownMs = Number.isFinite(cooldown) ? Math.max(0, cooldown) : 60000;
    this.ttlMs = Math.max(this.maxElapsedMs, Number(config.ttlMs) || 1800000);
    this.maxEntries = Math.max(1, Number(config.maxEntries) || 1000);
    this.entries = new Map();
    this.now = now;
  }

  fingerprint(scope, body) {
    return crypto.createHash('sha256').update(JSON.stringify(scope)).update('\0').update(body).digest('hex');
  }

  acquire(key) {
    if (!this.maxElapsedMs || !key) return null;
    const now = this.now();
    for (const [k, e] of this.entries) {
      // A rejected retry must never push recovery further into the future.
      // Keep active generations intact even when their prefill budget expired.
      if (!e.active && (now >= e.retryAvailableAt ||
          (now < e.deadlineAt && now - e.lastSeen >= this.ttlMs))) this.entries.delete(k);
    }
    let entry = this.entries.get(key);
    if (!entry) {
      if (this.entries.size >= this.maxEntries) {
        const oldest = [...this.entries].find(([, e]) => !e.active);
        if (oldest) this.entries.delete(oldest[0]);
        else return null;
      }
      entry = { key, startedAt: now, deadlineAt: now + this.maxElapsedMs,
        retryAvailableAt: now + this.maxElapsedMs + this.cooldownMs,
        lastSeen: now, requests: 0, active: 0, lastFailure: null };
      this.entries.set(key, entry);
    }
    entry.requests++;
    entry.active++;
    entry.lastSeen = now;
    return entry;
  }

  release(entry) {
    if (entry) { entry.active = Math.max(0, entry.active - 1); entry.lastSeen = this.now(); }
  }

  success(entry) {
    if (entry && this.entries.get(entry.key) === entry) this.entries.delete(entry.key);
  }

  failure(entry, out) {
    if (!entry) return;
    entry.lastFailure = {
      kind: out.kind, status: out.status, errorStatus: out.errorStatus,
      errorText: String(out.errorText || '').slice(0, 4000),
      errorOrigin: out.errorOrigin, timeoutPhase: out.timeoutPhase,
      upstreamHttpStatus: out.upstreamHttpStatus, code: out.code,
      transport: out.transport,
    };
  }

  recovery(entry) {
    if (!entry || this.now() < entry.deadlineAt) return {};
    return { requestBudgetExhausted: true, retryAvailableAt: new Date(entry.retryAvailableAt).toISOString(),
      cooldownRemainingMs: Math.max(0, entry.retryAvailableAt - this.now()) };
  }

  reset(fingerprint) {
    if (!/^(?:[a-f0-9]{16}|[a-f0-9]{64})$/.test(fingerprint || '')) return { status: 400, error: '需要 16 或 64 位请求指纹' };
    const matches = [...this.entries.values()].filter((entry) => entry.key.startsWith(fingerprint));
    if (!matches.length) return { status: 404, error: '未找到该请求预算' };
    if (matches.length !== 1) return { status: 409, error: '指纹前缀不唯一，请使用完整指纹' };
    if (matches[0].active) return { status: 409, error: '该请求仍在执行，请等待结束后重置' };
    this.entries.delete(matches[0].key);
    return { status: 200, ok: true, requestFingerprint: fingerprint, clearedRequestBudgets: 1 };
  }

  clear() { this.entries.clear(); }
}

module.exports = { clientTimeoutMs, requestDeadline, RequestBudgetStore };
