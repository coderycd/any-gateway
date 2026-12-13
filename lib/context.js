'use strict';

// Context limits must come from explicit configuration or upstream metadata.
// A model name (including aliases and [1M] suffixes) alone is not a limit.
function positiveTokens(value) {
  if (typeof value !== 'number' && typeof value !== 'string') return 0;
  const n = Number(value);
  return Number.isSafeInteger(n) && n > 0 ? n : 0;
}

function metadataWindow(model) {
  if (!model || typeof model !== 'object') return 0;
  const scopes = [model, model.limits, model.metadata];
  // max_tokens/max_output_tokens/outputTokenLimit describe generation, not the input window.
  for (const name of ['max_input_tokens', 'input_token_limit', 'inputTokenLimit', 'context_window', 'context_length', 'max_context_tokens']) {
    for (const scope of scopes) {
      const tokens = positiveTokens(scope && scope[name]);
      if (tokens) return tokens;
    }
  }
  return 0;
}

class ModelContextCatalog {
  constructor(windows = {}) {
    this.configured = windows && typeof windows === 'object' && !Array.isArray(windows) ? windows : {};
    this.upstream = new Map();
    this.geminiUpstream = new Map();
  }

  ingest(payload) {
    if (!payload || typeof payload !== 'object') return;
    if (Array.isArray(payload.data)) {
      this.upstream.clear();
      for (const entry of payload.data.slice(0, 1024)) {
        if (!entry || typeof entry.id !== 'string') continue;
        const tokens = metadataWindow(entry);
        if (tokens) this.upstream.set(entry.id, tokens);
      }
    }
    if (Array.isArray(payload.models)) {
      this.geminiUpstream.clear();
      for (const entry of payload.models.slice(0, 1024)) {
        if (!entry || typeof entry.name !== 'string' || !entry.name) continue;
        const tokens = metadataWindow(entry);
        if (!tokens) continue;
        const id = entry.name.startsWith('models/') ? entry.name.slice(7) : entry.name;
        if (id) this.geminiUpstream.set(id, tokens);
      }
    }
  }

  resolve(forwardedModel, responseModel) {
    const actual = typeof responseModel === 'string' ? responseModel.trim() : '';
    const model = actual || String(forwardedModel || '').trim();
    const configured = Object.prototype.hasOwnProperty.call(this.configured, model)
      ? positiveTokens(this.configured[model]) : 0;
    const reported = this.upstream.get(model) || this.geminiUpstream.get(model) || 0;
    return {
      model,
      modelSource: actual ? 'upstream-response' : 'forwarded-request',
      contextWindow: configured || reported || 0,
      contextWindowSource: configured ? 'config' : reported ? 'upstream-models' : 'unknown',
    };
  }

  snapshot() {
    const models = new Set([...Object.keys(this.configured), ...this.upstream.keys(), ...this.geminiUpstream.keys()]);
    return [...models].map((model) => this.resolve(model)).filter((entry) => entry.contextWindow);
  }
}

// Use the client's conversation for diagnostics; retries may change the
// upstream session ID. user_id without a session is only a user identity.
function anthropicSessionId(body) {
  const metadata = body && body.metadata;
  if (!metadata || typeof metadata !== 'object') return '';
  if (typeof metadata.session_id === 'string') return metadata.session_id;
  const uid = typeof metadata.user_id === 'string' ? metadata.user_id : '';
  try {
    const parsed = JSON.parse(uid);
    if (parsed && typeof parsed.session_id === 'string') return parsed.session_id;
  } catch { /* Legacy Claude Code user_id. */ }
  const match = /^user_.+_account_.*_session_([^_]+)$/.exec(uid);
  return match ? match[1] : '';
}

module.exports = { ModelContextCatalog, metadataWindow, anthropicSessionId };
