'use strict';

// Go GenAI parses every nonempty line as JSON data or an error. SSE comments
// are not safe heartbeats for that client. Empty JSON carries no assertions
// about upstream candidates, model state, generated text or token usage.
const HEARTBEAT = 'data: {}\n\n';

function shouldBridge(cfg, client, method, pathname) {
  return cfg.gemini?.antigravityStreamViaGenerate === true && client === 'antigravity' && method === 'POST' &&
    /\/(?:v1beta|v1alpha)\/models\/[^/]+:streamGenerateContent$/.test(pathname);
}

function shouldKeepaliveStream(cfg, client, method, pathname) {
  return !shouldBridge(cfg, client, method, pathname) &&
    Number(cfg.gemini?.streamHeartbeatDelayMs) > 0 &&
    client === 'antigravity' && method === 'POST' &&
    /\/(?:v1beta|v1alpha)\/models\/[^/]+:streamGenerateContent$/.test(pathname);
}

function generateTarget(target) {
  const next = new URL(target.href);
  next.pathname = next.pathname.replace(/:streamGenerateContent$/, ':generateContent');
  next.searchParams.delete('alt');
  return next;
}

function completeResponse(json) {
  // Accept the upstream JSON as supplied. A missing finishReason or empty
  // candidate list must not become an additional gateway admission rule.
  return !!json && typeof json === 'object' && !Array.isArray(json) && !json.error;
}

function errorPayload(status, body, evidence = {}) {
  let parsed;
  try { parsed = JSON.parse(String(body)); } catch { /* Preserve plain upstream errors as messages. */ }
  const error = parsed?.error && typeof parsed.error === 'object' ? parsed.error : {};
  const payload = { ...(evidence.upstreamHttpStatus >= 400 && parsed && typeof parsed === 'object' ? parsed : {}),
    error: { ...error, code: status,
    message: error.message ?? String(body || 'Gemini generation failed'),
    ...(typeof error.code === 'string' ? { upstreamCode: error.code } : {}) } };
  // Numeric code is required by Go GenAI's APIError. Keep the original error
  // beside this wire adaptation, and never manufacture an upstream status.
  if (evidence.upstreamHttpStatus >= 400 && parsed?.error) {
    payload.upstreamError = parsed.error;
    payload.upstreamResponse = parsed;
  }
  payload.error.gateway = { ...error.gateway, ...evidence,
    statusOrigin: evidence.statusOrigin || (evidence.upstreamHttpStatus >= 400 ? 'upstream-http' : 'gateway-protocol-adaptation') };
  return payload;
}

class GeminiSSEBridge {
  constructor(res, heartbeatMs, mode = 'generate-content') {
    this.res = res;
    this.heartbeatMs = heartbeatMs;
    this.mode = mode;
    this.heartbeats = 0;
    this.timer = null;
    this.closed = false;
    this.onClose = () => this.dispose();
  }

  start() {
    if (this.res.destroyed || this.res.writableEnded) return false;
    this.res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache', 'x-accel-buffering': 'no', 'x-gateway-gemini-mode': this.mode });
    this.res.flushHeaders();
    this.res.once('close', this.onClose);
    this.res.once('finish', this.onClose);
    this.heartbeat();
    this.timer = setInterval(() => this.heartbeat(), this.heartbeatMs);
    this.timer.unref();
    return true;
  }

  heartbeat() {
    if (this.closed || this.res.destroyed || this.res.writableEnded) return this.dispose();
    if (this.res.writableNeedDrain) return;
    this.res.write(HEARTBEAT);
    this.heartbeats++;
  }

  /** Stop heartbeats without closing res so native SSE chunks can stream directly. */
  handoff() {
    this.dispose();
  }

  finish(json) {
    if (this.closed || this.res.destroyed || this.res.writableEnded) return;
    this.dispose();
    // One native response preserves part boundaries and thought signatures.
    // Do not add OpenAI [DONE] or invent a Gemini finishReason.
    this.res.end(`data: ${JSON.stringify(json)}\n\n`);
  }

  fail(status, body, evidence) {
    this.finish(errorPayload(status, body, evidence));
  }

  dispose() {
    clearInterval(this.timer);
    this.timer = null;
    this.closed = true;
    this.res.removeListener('close', this.onClose);
    this.res.removeListener('finish', this.onClose);
  }
}

module.exports = { shouldBridge, shouldKeepaliveStream, generateTarget, completeResponse, errorPayload, GeminiSSEBridge };
