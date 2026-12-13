'use strict';

// Some upstreams report API failures inside an HTTP 200 JSON body or SSE event.
// Keep the HTTP status for diagnostics and classify the API error separately.
const QUOTA_RE = /insufficient_quota|billing_hard_limit|quota_exceeded|exceeded your current quota|insufficient.{0,12}(balance|credit)|余额不足|额度耗尽/i;

function errorObject(value) {
  if (!value || typeof value !== 'object') return null;
  if (value.error && typeof value.error === 'object') return errorObject(value.error);
  if (value.response && value.response.error) return errorObject(value.response.error);
  return value;
}

function parseRetryAfter(value, now = Date.now()) {
  if (value === undefined || value === null || value === '') return null;
  const v = String(value).trim();
  if (/^\d+(?:\.\d+)?$/.test(v)) {
    const ms = Number(v) * 1000;
    return Number.isFinite(ms) ? ms : null;
  }
  const when = Date.parse(v);
  return Number.isFinite(when) ? Math.max(0, when - now) : null;
}

function durationMs(value) {
  const s = String(value || '').trim();
  if (!s || !/^(?:\d+(?:\.\d+)?(?:ms|s|m|h))+$/.test(s)) return null;
  let total = 0;
  for (const m of s.matchAll(/(\d+(?:\.\d+)?)(ms|s|m|h)/g)) {
    total += Number(m[1]) * { ms: 1, s: 1000, m: 60000, h: 3600000 }[m[2]];
  }
  return Number.isFinite(total) ? total : null;
}

function rateLimitInfo(...sources) {
  const info = {};
  const numeric = {
    'x-ratelimit-limit-tokens': 'tpmLimit',
    'x-ratelimit-remaining-tokens': 'tpmRemaining',
    'x-ratelimit-limit-requests': 'rpmLimit',
    'x-ratelimit-remaining-requests': 'rpmRemaining',
    'x-ratelimit-limit-project-tokens': 'projectTpmLimit',
    'x-ratelimit-remaining-project-tokens': 'projectTpmRemaining',
  };
  const resets = {
    'x-ratelimit-reset-tokens': 'tpmReset',
    'x-ratelimit-reset-requests': 'rpmReset',
    'x-ratelimit-reset-project-tokens': 'projectTpmReset',
  };
  for (const source of sources) {
    const headers = {};
    for (const [name, value] of Object.entries(source || {})) headers[name.toLowerCase()] = value;
    for (const [name, field] of Object.entries(numeric)) {
      const value = String(headers[name] ?? '').trim();
      if (/^-?\d+(?:\.\d+)?$/.test(value) && Number.isFinite(Number(value))) info[field] = Number(value);
    }
    for (const [name, field] of Object.entries(resets)) {
      const value = String(headers[name] || '');
      if (durationMs(value) !== null) info[field] = value;
    }
  }
  return info;
}

function retryAfterMs(headers, rateLimited = false) {
  const h = {};
  for (const [key, value] of Object.entries(headers || {})) h[key.toLowerCase()] = value;
  const delays = [parseRetryAfter(h['retry-after'])];
  for (const name of ['retry-after-ms', 'x-ms-retry-after-ms']) {
    if (/^\d+(?:\.\d+)?$/.test(String(h[name] || ''))) delays.push(Number(h[name]));
  }
  if (rateLimited) {
    for (const scope of ['tokens', 'requests', 'project-tokens']) {
      const remaining = h[`x-ratelimit-remaining-${scope}`];
      // A reset for a limit that still has capacity is not a retry instruction.
      if (remaining !== undefined && Number(remaining) > 0) continue;
      delays.push(durationMs(h[`x-ratelimit-reset-${scope}`]));
    }
  }
  const valid = delays.filter((v) => v !== null && Number.isFinite(v) && v >= 0);
  return valid.length ? Math.max(...valid) : null;
}

function classifyFailure(out) {
  let parsed = null;
  try { parsed = JSON.parse(out.errorText || ''); } catch { /* text or HTML error */ }
  const error = errorObject(out.json || (out.monitor && (out.monitor.error || (out.monitor.failedEvent && out.monitor.failedEvent.error))) || parsed);
  // Headers such as x-ratelimit-reset-tokens appear on ordinary failures too.
  // Classify by the error fields, not by names inside its metadata/headers.
  const text = error
    ? [error.code, error.type, error.message, typeof error.error === 'string' ? error.error : ''].filter(Boolean).join(' ')
    : String(out.errorText || '');
  const code = String(error && error.code || '').toLowerCase();
  const type = String(error && error.type || '').toLowerCase();
  // A channel aggregate may quote several unrelated backend errors. It is
  // not evidence of this caller's quota or of a model-wide capacity limit.
  const channelAggregate = /^(get_channel_failed|channel_failed|channel_error)$/.test(code);
  const quotaExhausted = QUOTA_RE.test(`${code} ${type}`);
  const rateLimited = out.status === 429 || /^(rate_limit_exceeded|too_many_requests|rate_limit_error|session_concurrency_limit)$/.test(code) ||
    /^(rate_limit_error|too_many_requests)$/.test(type);
  const sessionConcurrencyLimit = !channelAggregate && !quotaExhausted && rateLimited &&
    (code === 'session_concurrency_limit' || /concurrent\s+session\s+limit/i.test(text));
  let status = out.status >= 400 ? out.status : out.kind === 'stream-timeout' ? 504 : 502;
  let statusOrigin = out.status >= 400 ? 'upstream-http' : 'gateway-protocol-adaptation';
  // Existing HTTP errors are authoritative. Only adapt an error embedded in
  // HTTP 200, and identify that adaptation separately from the upstream HTTP.
  if (!(out.status >= 400)) {
    if (Number.isInteger(error?.code) && error.code >= 400 && error.code <= 599) {
      status = error.code;
      statusOrigin = 'upstream-error-code';
    } else if (quotaExhausted || rateLimited) status = 429;
    else if (/invalid_api_key|authentication_error/.test(`${code} ${type}`)) status = 401;
    else if (/permission_denied|permission_error/.test(`${code} ${type}`)) status = 403;
    else if (/model_not_found|unsupported_model|not_found_error/.test(`${code} ${type}`)) status = 404;
    else if (/invalid_request_error|context_length_exceeded|invalid_encrypted_content/.test(`${code} ${type}`)) status = 400;
    else if (/overloaded_error|get_channel_failed/.test(`${code} ${type}`)) status = 503;
  }

  const serverDelays = [out.retryAfterMs, retryAfterMs(out.headers, rateLimited), retryAfterMs(error && error.headers, rateLimited)]
    .filter((v) => v !== undefined && v !== null && Number.isFinite(v) && v >= 0);
  return {
    error,
    text,
    status,
    statusOrigin,
    channelAggregate,
    rateLimited,
    sessionConcurrencyLimit,
    quotaExhausted,
    tokenRateLimited: !channelAggregate && !quotaExhausted && rateLimited && /token\s+rate\s+limit|tokens?\s+per\s+min|\btpm\b/i.test(text),
    region: !channelAggregate && rateLimited
      ? (/in\s+([a-z][a-z0-9-]*)\s+have exceeded token rate limit/i.exec(text) || [])[1] : undefined,
    limits: rateLimitInfo(out.headers, error && error.headers),
    permanent: quotaExhausted || (status >= 400 && status < 500 && ![408, 409, 429].includes(status)),
    retryAfterMs: serverDelays.length ? Math.max(...serverDelays) : null,
  };
}

module.exports = { classifyFailure, parseRetryAfter, retryAfterMs, rateLimitInfo };
