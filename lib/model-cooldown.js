'use strict';

// A token belongs to requests admitted in the same availability generation.
// Only one of their failures may open a cooldown, even if the other requests
// finish after it expires. A later successful request can retire that failure.
class ModelCooldown {
  constructor({ baseMs = 0, maxMs = 0, now = Date.now } = {}) {
    this.baseMs = Math.max(0, Number(baseMs) || 0);
    this.maxMs = Math.max(this.baseMs, Number(maxMs) || this.baseMs);
    this.now = now;
    this.states = new Map();
    this.nextToken = 0;
  }

  begin(model) {
    if (!model || this.remaining(model) > 0) return null;
    let state = this.states.get(model);
    if (!state) {
      state = { token: ++this.nextToken, failureToken: null, strikes: 0, until: 0, evidence: null };
      this.states.set(model, state);
    }
    return state.token;
  }

  fail(model, token, evidence = {}) {
    const state = this.states.get(model);
    if (!state || token == null || state.token !== token) return this.remaining(model);
    if (this.baseMs <= 0) return 0;
    state.failureToken = token;
    state.token = ++this.nextToken;
    state.strikes++;
    const ms = Math.min(this.baseMs * Math.pow(2, state.strikes - 1), this.maxMs);
    state.until = this.now() + ms;
    state.evidence = {
      errorOrigin: typeof evidence.errorOrigin === 'string' ? evidence.errorOrigin : undefined,
      upstreamHttpStatus: Number.isInteger(evidence.upstreamHttpStatus) ? evidence.upstreamHttpStatus : undefined,
      message: typeof evidence.message === 'string' ? evidence.message.slice(0, 4000) : undefined,
    };
    return ms;
  }

  success(model, token) {
    const state = this.states.get(model);
    if (!state || token == null || (token !== state.token && token !== state.failureToken)) return false;
    state.token = ++this.nextToken;
    state.failureToken = null;
    state.strikes = 0;
    state.until = 0;
    state.evidence = null;
    return true;
  }

  remaining(model) {
    const state = this.states.get(model);
    return state ? Math.max(0, state.until - this.now()) : 0;
  }

  snapshot(model) {
    const state = this.states.get(model);
    const remainingMs = this.remaining(model);
    if (!state || remainingMs <= 0) return null;
    return { remainingMs, retryAt: new Date(state.until).toISOString(), strikes: state.strikes, ...state.evidence };
  }

  get size() {
    const now = this.now();
    let active = 0;
    for (const state of this.states.values()) if (state.until > now) active++;
    return active;
  }

  clear() {
    const count = this.size;
    // Tokens stay globally unique, so requests admitted before this reset
    // cannot modify states created after it.
    this.states.clear();
    return count;
  }
}

module.exports = { ModelCooldown };
