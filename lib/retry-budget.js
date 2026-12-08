'use strict';

// The initial attempt keeps its normal prefill timeout. Only a first-attempt
// transport failure can open one recovery window; subsequent failures never
// renew it. The request/client deadline is always an independent hard cap.
class RetryBudget {
  constructor({ startedAt, maxElapsedMs, networkRecoveryMs, deadlineAt = Infinity }) {
    this.startedAt = startedAt;
    this.maxElapsedMs = Math.max(0, Number(maxElapsedMs) || 0);
    this.networkRecoveryMs = Math.max(0, Number(networkRecoveryMs) || 0);
    this.deadlineAt = deadlineAt;
    this.recoveryStartedAt = null;
  }

  noteFailure(kind, attempt, now = Date.now()) {
    if (kind === 'network' && attempt === 1 && this.recoveryStartedAt === null && this.networkRecoveryMs > 0) {
      this.recoveryStartedAt = now;
    }
  }

  get retryDeadlineAt() {
    const ordinary = this.maxElapsedMs > 0 ? this.startedAt + this.maxElapsedMs : Infinity;
    return this.recoveryStartedAt === null ? ordinary
      : Math.max(ordinary, this.recoveryStartedAt + this.networkRecoveryMs);
  }

  remaining(now = Date.now()) {
    return Math.max(0, Math.min(this.deadlineAt, this.retryDeadlineAt) - now);
  }

  fields(now = Date.now()) {
    const recovery = this.recoveryStartedAt !== null && this.recoveryStartedAt + this.networkRecoveryMs >
      (this.maxElapsedMs > 0 ? this.startedAt + this.maxElapsedMs : Infinity);
    const start = recovery ? this.recoveryStartedAt : this.startedAt;
    return {
      retryBudgetOrigin: 'gateway-config',
      requestBudgetOrigin: Number.isFinite(this.deadlineAt) ? 'client-or-gateway-config' : undefined,
      retryBudgetScope: recovery ? 'network-recovery' : 'request-elapsed',
      retryBudgetMs: recovery ? this.networkRecoveryMs : this.maxElapsedMs,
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
