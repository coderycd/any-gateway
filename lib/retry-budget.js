'use strict';

// The initial attempt keeps its normal prefill timeout. Transport recovery and
// concurrency failover can each open one fixed window; neither is renewed by
// later failures. The request/client deadline remains an independent hard cap.
class RetryBudget {
  constructor({ startedAt, maxElapsedMs, networkRecoveryMs, sessionConcurrencyRecoveryMs = 0, deadlineAt = Infinity }) {
    this.startedAt = startedAt;
    this.maxElapsedMs = Math.max(0, Number(maxElapsedMs) || 0);
    this.networkRecoveryMs = Math.max(0, Number(networkRecoveryMs) || 0);
    this.sessionConcurrencyRecoveryMs = Math.max(0, Number(sessionConcurrencyRecoveryMs) || 0);
    this.deadlineAt = deadlineAt;
    this.recoveryStartedAt = null;
    this.concurrencyStartedAt = null;
  }

  noteFailure(kind, attempt, now = Date.now()) {
    if (kind === 'network' && attempt === 1 && this.recoveryStartedAt === null && this.networkRecoveryMs > 0) {
      this.recoveryStartedAt = now;
    }
  }

  noteConcurrencyFailure(now = Date.now()) {
    if (this.concurrencyStartedAt !== null || this.sessionConcurrencyRecoveryMs <= 0) return false;
    this.concurrencyStartedAt = now;
    return true;
  }

  get retryDeadlineAt() {
    const ordinary = this.maxElapsedMs > 0 ? this.startedAt + this.maxElapsedMs : Infinity;
    return Math.max(ordinary,
      this.recoveryStartedAt === null ? 0 : this.recoveryStartedAt + this.networkRecoveryMs,
      this.concurrencyStartedAt === null ? 0 : this.concurrencyStartedAt + this.sessionConcurrencyRecoveryMs);
  }

  remaining(now = Date.now()) {
    return Math.max(0, Math.min(this.deadlineAt, this.retryDeadlineAt) - now);
  }

  fields(now = Date.now()) {
    let start = this.startedAt;
    let budgetMs = this.maxElapsedMs;
    let scope = 'request-elapsed';
    let deadline = this.maxElapsedMs > 0 ? this.startedAt + this.maxElapsedMs : Infinity;
    for (const [at, ms, name] of [
      [this.recoveryStartedAt, this.networkRecoveryMs, 'network-recovery'],
      [this.concurrencyStartedAt, this.sessionConcurrencyRecoveryMs, 'session-concurrency-recovery'],
    ]) {
      if (at !== null && at + ms > deadline) {
        start = at;
        budgetMs = ms;
        scope = name;
        deadline = at + ms;
      }
    }
    return {
      retryBudgetOrigin: 'gateway-config',
      requestBudgetOrigin: Number.isFinite(this.deadlineAt) ? 'client-or-gateway-config' : undefined,
      retryBudgetScope: scope,
      retryBudgetMs: budgetMs,
      retryBudgetElapsedMs: Math.max(0, now - start),
      retryRemainingMs: Number.isFinite(this.remaining(now)) ? Math.round(this.remaining(now)) : 'unlimited',
      requestRemainingMs: Number.isFinite(this.deadlineAt) ? Math.max(0, this.deadlineAt - now) : 'unlimited',
    };
  }
}

class LatencyWindow {
  constructor({ ttlMs = 1800000, maxEntries = 512 } = {}) {
    this.ttlMs = ttlMs;
    this.maxEntries = maxEntries;
    this.entries = new Map();
  }

  observe(key, ms, now = Date.now()) {
    if (!key || !Number.isFinite(ms) || ms < 0) return;
    const samples = (this.entries.get(key) || []).filter((s) => now - s.at < this.ttlMs);
    samples.push({ ms, at: now });
    this.entries.delete(key);
    this.entries.set(key, samples.slice(-9));
    if (this.entries.size > this.maxEntries) this.entries.delete(this.entries.keys().next().value);
  }

  minimum(key, floorMs, timeoutMs, budgetMs, now = Date.now()) {
    const samples = (this.entries.get(key) || []).filter((s) => now - s.at < this.ttlMs).map((s) => s.ms).sort((a, b) => a - b);
    // Sparse observations are not a reliable reason to reject recovery. Once
    // warm, use the median, bounded to half the configured retry window.
    const median = samples.length >= 3 ? samples[Math.floor((samples.length - 1) / 2)] : 0;
    const cap = budgetMs > 0 ? Math.max(floorMs, budgetMs / 2) : timeoutMs;
    return Math.min(timeoutMs, Math.max(floorMs, Math.min(median, cap)));
  }
}

module.exports = { RetryBudget, LatencyWindow };
