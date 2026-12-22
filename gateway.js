#!/usr/bin/env node
'use strict';

/**
 * Any Gateway —— Codex / ChatGPT 客户端 与 AT 之间的本地转发器
 *
 *   Codex ──> 本地网关 ──> AT
 *   Codex <── 本地网关 <── AT
 *
 * 解决：
 *   1. 上游错误细节被客户端吞掉
 *   2. 思维强度被悄悄降级（low 降智）
 *   3. 持续性 429（换会话 ID 强制切号）
 *   4. compaction 400 加密块不兼容（剥离后重试一次）
 *   5. 单次请求图片过大
 *   6. 僵尸请求（迟迟没有首字）自动掐断重试
 */

const http = require('http');
const crypto = require('crypto');

const { loadConfig } = require('./lib/config');
const { AT_BASE, publicBase, publicText, publicBytes, streamAlias } = require('./lib/upstream-name');
const { Logger } = require('./lib/logger');
const { SessionStore, short } = require('./lib/session');
const T = require('./lib/transform');
const A = require('./lib/assemble');
const { createKeyPools } = require('./lib/keys');
const { attempt, buildHeaders, channelInfo, releaseUpstream } = require('./lib/upstream');
const { classifyFailure, rateLimitInfo } = require('./lib/errors');
const { ModelContextCatalog, anthropicSessionId } = require('./lib/context');
const { clientTimeoutMs, requestDeadline, RequestBudgetStore } = require('./lib/request-budget');
const { RetryBudget, LatencyWindow } = require('./lib/retry-budget');
const { ModelCooldown } = require('./lib/model-cooldown');
const R = require('./lib/routing');
const G = require('./lib/gemini');
const { SSEMonitor } = require('./lib/sse');
const { notifyDesktop } = require('./lib/notify');

const cfg = loadConfig();
const log = new Logger(cfg);
const sessions = new SessionStore(cfg, log);
const requestBudgets = new RequestBudgetStore(cfg.retry.sameRequest);
const retryLatency = new LatencyWindow({ ttlMs: cfg.session.stickyMs });
const requestPolicies = new WeakMap();
const geminiStreams = new WeakMap();
// 多 key 池：429 / 渠道不可用时换 key 再试
const keyPools = createKeyPools(cfg.upstream.keyList, cfg.upstream.keyRouting, cfg.upstream.clientKeyRouting, cfg.upstream.antigravityApiKey);
const keys = keyPools.shared;

const MAX_BODY_BYTES = 200 * 1024 * 1024;
const RECENT_LIMIT = 60;

const stats = {
  startedAt: Date.now(),
  total: 0,
  ok: 0,
  failed: 0,
  attempts: 0,
  retries: 0,
  retry429: 0,
  stripRetries: 0,
  zombieRetries: 0,
  clientClosed: 0,
  // 上游没给终止事件就断流：客户端会拿到半截内容当成功，这类必须单独计数
  truncated: 0,
  keySwitches: 0,
  fallbacks: 0,
  statuses: Object.create(null),
  ttftMs: [],
};

const recent = [];

// 按客户端会话保存实测用量/首字时间，重试切换上游 ID 不影响诊断。
// 上一轮用量只用于延迟诊断，不拿来冒充本次请求的上下文。
const lastUsage = new Map();
const requestUsage = new Map();
const modelContexts = new ModelContextCatalog(cfg.model.contextWindows);
const unknownWindows = new Set();
const pendingCompactions = new Map();

// 可选探针结果缓存：model -> { ok, status, at }。
// 探针与真实请求的路由可能不同，缓存仅用于日志，不阻止真实请求。
const probeCache = new Map();

// 熔断：连续网络失败说明是链路/域名问题，继续重试只会让客户端干等
const breaker = { failures: 0, openUntil: 0 };
// 默认不根据上游不可用自行封锁模型；显式开启冷却时，同轮迟到失败不续期。
const modelCooldown = new ModelCooldown({
  baseMs: cfg.model.cooldownMs ?? 0,
  maxMs: cfg.model.maxCooldownMs ?? cfg.model.cooldownMs ?? 0,
});
// 最近一次域名级故障的结论，会带进 503 响应体，客户端能直接看到原因
let lastDiagnosis = '';

function modelCoolingLeft(model) {
  return modelCooldown.remaining(model);
}

function breakerOpen() {
  return breaker.openUntil > Date.now();
}

function breakerRecordFail() {
  breaker.failures++;
  const conf = cfg.retry.circuitBreaker;
  if (conf && conf.threshold > 0 && breaker.failures >= conf.threshold) {
    breaker.openUntil = Date.now() + conf.cooldownMs;
    breaker.failures = 0;
    log.error('-', '上游连续连接失败，熔断中', {
      cooldown: `${conf.cooldownMs}ms`,
      upstream: publicBase(cfg.upstream.baseUrl),
    });
  }
}

function breakerRecordOk() {
  breaker.failures = 0;
  lastDiagnosis = '';
}

// 启动自检发现的是"域名级"致命故障：直接熔断，让第一个请求就不用等
function breakerOpenNow(ms) {
  breaker.failures = 0;
  breaker.openUntil = Date.now() + (ms || (cfg.retry.circuitBreaker && cfg.retry.circuitBreaker.cooldownMs) || 15000);
}

// ---------------------------------------------------------------- 工具函数

function reqId() {
  return crypto.randomBytes(4).toString('hex');
}

function readBody(req, limit = MAX_BODY_BYTES) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > limit) {
        reject(new Error(`请求体超过上限 ${limit} 字节`));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function buildTarget(rawUrl) {
  return R.buildTarget(cfg.upstream.baseUrl, rawUrl);
}

const DROP_RESP_HEADERS = new Set([
  'content-length',
  'transfer-encoding',
  'connection',
  'keep-alive',
  'proxy-connection',
  'te',
  'trailer',
  'upgrade',
]);

function respHeaders(headers) {
  const out = {};
  for (const [k, v] of Object.entries(headers || {})) {
    if (DROP_RESP_HEADERS.has(k.toLowerCase())) continue;
    out[k] = Array.isArray(v) ? v.map(publicText) : publicText(String(v));
  }
  return out;
}

/** 合并客户端的 anthropic-beta 与配置里补的，去重保序 */
function mergeBeta(clientBeta, extraBeta) {
  const parts = [];
  const push = (v) => {
    if (!v) return;
    for (const s of String(v).split(',')) {
      const t = s.trim();
      if (t && !parts.includes(t)) parts.push(t);
    }
  };
  push(clientBeta);
  push(extraBeta);
  return parts.join(',');
}

function backoffMs(attemptNo, retryAfterMs) {
  if (cfg.retry.respectRetryAfter && retryAfterMs != null) {
    // Retry-After is a minimum, not a hint that maxDelayMs may shorten.
    return Math.max(0, retryAfterMs);
  }
  const base = cfg.retry.baseDelayMs * Math.pow(2, attemptNo - 1);
  const jitter = base * cfg.retry.jitterRatio * Math.random();
  return Math.min(cfg.retry.maxDelayMs, Math.round(base + jitter));
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function waitForRetry(ms, res) {
  return new Promise((resolve) => {
    if (res.destroyed || res.writableEnded) return resolve(false);
    const finish = (retry) => {
      clearTimeout(timer);
      res.removeListener('close', onClose);
      resolve(retry);
    };
    const onClose = () => finish(false);
    const timer = setTimeout(() => finish(true), ms);
    res.once('close', onClose);
  });
}

function shouldRetry(out) {
  if (out.permanentError) return false;
  // An explicit missing-model response cannot be repaired by replaying the
  // same model/key. Return its real HTTP status; later requests remain allowed.
  if (out.modelNotFound) return false;
  if (['stream-error', 'json-error', 'stream-ended'].includes(out.kind) && !cfg.retry.retryOnStreamError) return false;
  if (isRateLimit(out)) return cfg.retry.statuses.includes(429);
  switch (out.kind) {
    // 客户端自己走了，重试只会白烧额度、把上游压得更慢
    case 'client-closed':
      return false;
    case 'network':
    case 'stream-timeout':
    case 'stream-aborted':
      return true;
    case 'stream-error':
    case 'json-error':
    case 'stream-ended':
      return cfg.retry.retryOnStreamError;
    case 'status':
      return cfg.retry.statuses.includes(out.status);
    default:
      return false;
  }
}

function isRateLimit(out) {
  return out.rateLimited === true || (out.kind === 'status' && out.status === 429);
}

// These markers report a failure for this request. They do not establish
// whether another key, model, session or backend channel is available.
const CHANNEL_FAIL_RE =
  /get_channel_failed|channel[\s_-]?fail|service\s*unavailable|no available channel|no available channels|无可用渠道|渠道.*(失败|不可用)|负载(已经)?达到上限|当前分组.*(饱和|上限)/i;

function isChannelFailure(out) {
  if (!['status', 'json-error', 'stream-error'].includes(out.kind)) return false;
  if (out.modelNotFound) return false;
  // A TPM failure is not evidence that the entire model has no channels.
  if (isRateLimit(out) && !isNoChannel(out)) return false;
  if (out.status === 503) return true;
  return CHANNEL_FAIL_RE.test(out.semanticErrorText || out.errorText || '');
}

// Only describes this failed request; never infer model-wide capacity.
const NO_CHANNEL_RE =
  /service\s*unavailable|no\s+available\s+channel|get_channel_failed|无可用渠道|渠道.{0,6}(不可用|失败|饱和)|模型.{0,6}(不可用|无渠道)/i;
function isNoChannel(out) {
  if (!['status', 'json-error', 'stream-error'].includes(out.kind)) return false;
  const text = out.semanticErrorText || out.errorText || '';
  if (out.channelAggregate) return true;
  if (out.rateLimited && !NO_CHANNEL_RE.test(text)) return false;
  if (out.tokenRateLimited) return false;
  if (out.status === 503) return true;
  return NO_CHANNEL_RE.test(text);
}

// 网络层故障单独计数：换号救不了 DNS/TLS 问题，只按"网络尝试次数"限次
function networkAttemptLimit() {
  return Math.min(cfg.retry.maxAttempts, Math.max(1, cfg.retry.networkMaxAttempts));
}

const PRE_SEND_PHASES = new Set(['agent-queue', 'connecting', 'proxy-connect', 'tls-handshake']);

// 连接/代理隧道/TLS 握手阶段失败时，尚未向远端发送任何 HTTP 请求字节。
function isPreSendNetworkFailure(out) {
  return out?.kind === 'network' &&
    out.upstreamHttpStatus == null &&
    out.transport?.requestSentMs == null &&
    PRE_SEND_PHASES.has(out.transport?.transportPhase);
}

function claimKeyInflight(entry) {
  if (!entry) return () => {};
  entry.inflight = (entry.inflight || 0) + 1;
  let released = false;
  return () => {
    if (released) return;
    released = true;
    entry.inflight = Math.max(0, (entry.inflight || 0) - 1);
  };
}

function isTLSFailure(text) {
  return /SSL alert|sslv3 alert|EPROTO|handshake failure|CERT_|UNABLE_TO_VERIFY/i.test(text || '');
}

function upstreamHint(out) {
  const text = out.errorText || '';
  // Cloudflare 52x：源站没给出有效响应，跟本地配置无关
  if (/^52[0-4]$/.test(String(out.status || ''))) {
    return `上游返回 HTTP ${out.status}，具体原因以上游响应正文及请求 ID 为准`;
  }
  if (!isTLSFailure(text)) return '';
  return 'TLS 握手被拒绝：常见于域名已停用（如 Cloudflare 1001）、需要走代理、或本地网络拦截。用 --check 看 proxy 是否为空，必要时在 config.json 填 upstream.proxy';
}

function summarizeErrorText(text) {
  if (!text) return '';
  const flat = String(text).replace(/\s+/g, ' ').trim();
  return flat.length > 600 ? `${flat.slice(0, 600)}…` : flat;
}

function record(rec) {
  recent.push(rec);
  if (recent.length > RECENT_LIMIT) recent.shift();
}

// ---------------------------------------------------------------- 会话体检

// 同一会话的提醒节流：长会话里每个请求都体检，不节流会刷屏
const adviseSeen = new Map();

function adviseSessionSize(id, info) {
  const a = cfg.advise || {};
  if (a.enabled === false) return;
  const adv = T.sessionAdvice(Object.assign({ advise: a }, info));
  if (!adv) return;

  const now = Date.now();
  const repeatMs = a.repeatMs === undefined ? 120000 : Number(a.repeatMs) || 0;
  const key = `${info.adviceKey}:${info.model}`;
  const last = adviseSeen.get(key);
  if (last && now - last.at < repeatMs && !(adv.hard && !last.hard)) return;
  adviseSeen.set(key, { at: now, hard: adv.hard });
  if (adviseSeen.size > 512) adviseSeen.delete(adviseSeen.keys().next().value);

  log.warn(id, `${adv.head} → ${adv.hard ? '建议先 /compact 或新建会话' : '可按需 /compact 或新建会话'}`, {
    upstreamModel: info.model,
    modelSource: info.modelSource,
    contextWindow: adv.contextWindow || 'unknown',
    contextWindowSource: info.contextWindowSource,
    contextPercent: adv.contextPercent,
    tokenWarnThreshold: adv.tokenWarnThreshold,
    ctxSource: 'upstream',
    why: adv.reasons.join(' / '),
    messages: adv.messages || undefined,
    ctxTokens: adv.ctxTokens || undefined,
    do: '可按需 /compact 或新建会话；不压缩将继续正常转发',
    cause: adv.cacheNote || undefined,
  });
  if (a.desktopNotify === true) {
    const modelLabel = info.model || '当前模型';
    notifyDesktop('Any Gateway 长会话提醒', `${modelLabel}：${adv.head}，可按需 /compact 或新建会话（不压缩将继续正常转发）`);
  }
}

function priorUsage(adviceKey, model, store = lastUsage) {
  const prior = store.get(adviceKey);
  return prior && prior.requestModel === model && Date.now() - prior.at < cfg.session.stickyMs ? prior : null;
}

function observeUsage(ctx, usage, ttftMs) {
  const totalCtx = T.contextTokensOf(usage);
  const context = modelContexts.resolve(ctx.forwardedModel, usage && usage.model);
  const fields = {
    upstreamModel: context.model || undefined,
    modelSource: context.modelSource,
    ctxTokens: totalCtx || undefined,
    ctxSource: totalCtx ? 'upstream' : undefined,
    contextWindow: context.contextWindow || 'unknown',
    contextWindowSource: context.contextWindowSource,
    contextPercent: totalCtx && context.contextWindow ? Number((totalCtx / context.contextWindow * 100).toFixed(1)) : undefined,
  };
  if (!totalCtx) return fields;

  // Background calls share Claude Code's session, but have different inputs
  // and latency. They must neither overwrite main-history usage nor consume
  // its pending compaction check. Record each request kind independently.
  if (ctx.hasConversation) {
    const prior = requestUsage.get(ctx.usageKey);
    if (!prior || prior.startedAt <= ctx.startedAt) {
      requestUsage.delete(ctx.usageKey);
      requestUsage.set(ctx.usageKey, { usage, model: context.model, requestModel: ctx.forwardedModel,
        bodyBytes: ctx.bodyBytes, ttftMs, startedAt: ctx.startedAt, at: Date.now() });
      if (requestUsage.size > 512) requestUsage.delete(requestUsage.keys().next().value);
    }
  }
  if (ctx.requestKind !== 'conversation') return fields;

  const pending = pendingCompactions.get(ctx.adviceKey);
  if (pending && ctx.startedAt >= pending.at) {
    pendingCompactions.delete(ctx.adviceKey);
    if (pending.model === context.model && Date.now() - pending.at < cfg.session.stickyMs) {
      const reduction = Number(((1 - totalCtx / pending.beforeTokens) * 100).toFixed(1));
      const shrunk = reduction >= 5;
      log[shrunk ? 'info' : 'warn'](ctx.id, shrunk ? '压缩效果已确认，上游实际输入已下降' : '压缩后上下文未明显下降，请核对摘要是否被客户端采用', {
        upstreamModel: context.model,
        beforeTokens: pending.beforeTokens,
        afterTokens: totalCtx,
        reductionPercent: reduction,
        summaryChars: pending.summaryChars,
      });
    }
  }
  const previousConversation = lastUsage.get(ctx.adviceKey);
  if (ctx.hasConversation && (!previousConversation || previousConversation.startedAt <= ctx.startedAt)) {
    lastUsage.delete(ctx.adviceKey);
    lastUsage.set(ctx.adviceKey, { usage, model: context.model, requestModel: ctx.forwardedModel,
      ttftMs, startedAt: ctx.startedAt, at: Date.now() });
    if (lastUsage.size > 512) lastUsage.delete(lastUsage.keys().next().value);
  }

  if (cfg.advise.enabled !== false && context.model && !context.contextWindow && !unknownWindows.has(context.model)) {
    unknownWindows.add(context.model);
    if (unknownWindows.size > 512) unknownWindows.delete(unknownWindows.values().next().value);
    log.info(ctx.id, '模型上下文窗口未确认，仅记录实际用量，不按固定 token/字节阈值预警', fields);
  }
  adviseSessionSize(ctx.id, {
    ...context, ctxTokens: totalCtx, ctxSource: 'upstream', usage,
    adviceKey: ctx.adviceKey, messages: ctx.summary.messages,
  });
  return fields;
}

function logCompaction(ctx, summary) {
  const chars = summary.textChars || 0;
  const minSummary = cfg.compact.minSummaryChars || 200;
  const stopReason = summary.stopReason;
  const fields = { summaryChars: chars, outputTokens: summary.outputTokens, stopReason,
    dur: `${((Date.now() - ctx.startedAt) / 1000).toFixed(1)}s` };
  if (chars >= minSummary) {
    log.info(ctx.id, '压缩摘要已返回，缩小效果以随后请求的实际输入用量为准', fields);
  } else {
    fields.do = stopReason === 'stop_sequence'
      ? '上游报告命中 stop_sequence；是否符合摘要预期需核对客户端任务，增大 max_tokens 未必有效'
      : stopReason === 'max_tokens'
        ? '输出预算已用尽，可调高 compact.minMaxTokens 后重试 /compact'
        : '检查上游压缩返回；随后输入未下降时再 /compact 或新建会话';
    log.warn(ctx.id, chars ? `压缩摘要过短（${chars} 字符），压缩效果待确认` : '压缩返回空正文，未获得可用摘要', fields);
  }
  const prior = priorUsage(ctx.adviceKey, ctx.forwardedModel);
  if (prior) {
    pendingCompactions.set(ctx.adviceKey, { model: prior.model, beforeTokens: T.contextTokensOf(prior.usage), summaryChars: chars, at: Date.now() });
    if (pendingCompactions.size > 512) pendingCompactions.delete(pendingCompactions.keys().next().value);
  }
}

// ---------------------------------------------------------------- 通道预检

/**
 * 可选的小包探针，只提供诊断信息。
 * 同一个模型可能出现探针 503、真实流式请求 200，任何探针结果都不能拦截真实请求。
 */
async function preflightChannel({ id, modelName, modelKey, target, req, isAnth, keyPool }) {
  const p = cfg.preflight || {};
  const ttlMs = p.ttlMs === undefined ? 15000 : Number(p.ttlMs) || 0;
  const now = Date.now();
  const cached = probeCache.get(modelName);
  if (cached && now - cached.at < ttlMs) {
    return { ok: cached.ok, cached: true, status: cached.status, ms: 0 };
  }

  const keyEntry = keyPool.pick(modelKey);
  const overrides = {
    'content-type': 'application/json',
    accept: 'application/json',
    'anthropic-version': req.headers['anthropic-version'] || '2023-06-01',
    // 别把客户端会话头带给上游，探测不该污染会话
    session_id: null,
    conversation_id: null,
    'x-codex-turn-state': null,
  };
  if (keyEntry) {
    overrides['authorization'] = `Bearer ${keyEntry.key}`;
    if (isAnth) overrides['x-api-key'] = keyEntry.key;
  }

  const probeBody = Buffer.from(
    JSON.stringify({
      model: modelName,
      max_tokens: p.maxTokens || 1,
      messages: [{ role: 'user', content: [{ type: 'text', text: 'ping' }] }],
    })
  );
  const headers = buildHeaders(req.headers, cfg, probeBody.length, overrides);
  const sentAt = Date.now();
  const timeout = Number(p.timeoutMs) || 20000;

  let out;
  try {
    out = await attempt({
      cfg,
      target,
      method: 'POST',
      headers,
      body: probeBody,
      expectStream: false,
      sentAt,
      log,
      firstEventMs: timeout,
      headersMs: timeout,
    });
  } catch (err) {
    return { ok: true, status: 0, ms: Date.now() - sentAt, error: err && err.message };
  }

  // 探针只要"有没有渠道"这个结论，不需要内容。上游若回了 SSE，这条连接必须主动关掉，
  // 否则套接字一直挂着（长连接不释放，测试里连 mock.close() 都会被它卡住）。
  if (out && out.upstreamRes && typeof out.upstreamRes.destroy === 'function') {
    try {
      out.upstreamRes.destroy();
    } catch {
      /* ignore */
    }
  }

  const ms = Date.now() - sentAt;
  const status = out.status || 0;
  const text = String(out.errorText || '');
  const noChannel =
    status === 429 ||
    status === 503 ||
    status === 502 ||
    status === 504 ||
    /Service Unavailable|无可用渠道|get_channel_failed|负载已经达到上限/i.test(text);

  const ok = !noChannel;
  probeCache.set(modelName, { ok, status: status || 0, at: Date.now() });
  if (probeCache.size > 64) probeCache.delete(probeCache.keys().next().value);
  return { ok, status, ms };
}

// ---------------------------------------------------------------- 核心转发

async function proxy(req, res, url) {
  const id = reqId();
  const startedAt = Date.now();
  let target = buildTarget(req.url);
  const isAnth = T.isAnthropicPath(url.pathname);
  // 协议决定请求体/认证头的处理；客户端身份独立决定是否使用 Antigravity 专用 Key 池。
  const isGemini = R.isGeminiPath(url.pathname);
  const client = R.clientKind(req.headers);
  const sessionTransport = isAnth || (!isGemini && client !== 'antigravity');
  const geminiBridge = G.shouldBridge(cfg, client, req.method, url.pathname);
  const geminiStreamKeepalive = G.shouldKeepaliveStream(cfg, client, req.method, url.pathname);
  if (geminiBridge) target = G.generateTarget(target);
  const keyProtocol = keyPools.routeForClient(client, R.keyProtocol(url.pathname, req.headers, isAnth, cfg.upstream.keyRouting));
  const keys = keyPools.forProtocol(keyProtocol);
  const recordsResponseRoute = req.method === 'POST' && /\/responses(?:\/compact)?\/?$/.test(url.pathname);
  const forcedModel = isGemini ? '' : T.forcedModel(cfg, isAnth);
  // 已配置网关 Key 时，每轮在请求头注入选中的凭据，避免 URL 中的旧 key 与它冲突。
  if (isGemini && keys.size) target.searchParams.delete('key');

  let bodyBuf = await readBody(req);
  const originalBodyBuf = bodyBuf;
  let json = T.parseJSON(bodyBuf);
  if (keyPools.isolated && !keys.size) {
    stats.total++;
    stats.failed++;
    log.error(id, '当前客户端未分配独立 API Key，拒绝借用其他客户端的 key', { protocol: keyProtocol });
    return sendSynthetic(res, 503, keyProtocol === 'antigravity'
      ? 'Antigravity 未填写 API Key，请配置 upstream.antigravityApiKey。'
      : `${keyProtocol} 未分配独立 API Key，请配置 upstream.keyRouting。`,
      { attempts: 0, id, code: 'client_key_pool_empty' }, isAnth);
  }

  // 1) 模型兜底 / 别名 / 强制改写
  // Gemini 原生模型位于 URL 中，保留 contents / generationConfig，不向请求体注入 model。
  const requestedModel = json && json.model ? String(json.model) : '';
  if (json && !isGemini) {
    T.applyModel(json, cfg, isAnth);
    // 改了模型就必须重建 bodyBuf —— 否则只改了内存里的 json，发出去的还是原模型名
    if (String(json.model || '') !== requestedModel) bodyBuf = Buffer.from(JSON.stringify(json));
  }
  // 仅为支持 service_tier 的 OpenAI 生成接口补默认值；显式字段（含 null）保持原样。
  let serviceTierDefaulted = false;
  if (req.method === 'POST' && !isAnth && !isGemini &&
      /\/(?:responses|chat\/completions)\/?$/.test(url.pathname) &&
      json && typeof json === 'object' && !Array.isArray(json) &&
      !Object.hasOwn(json, 'service_tier') && cfg.model.defaultServiceTier) {
    json.service_tier = cfg.model.defaultServiceTier;
    serviceTierDefaulted = true;
    bodyBuf = Buffer.from(JSON.stringify(json));
  }
  // 原生模型只从路径读取用于诊断和重试统计；这里不按 OpenAI 别名或强制模型改写 URL。
  const nativeModel = isGemini ? R.geminiModel(url.pathname) : '';
  const upstreamRequestedModel = isGemini ? R.geminiModel(target.pathname) : '';
  const modelRoute = nativeModel ? {
    clientModel: nativeModel, upstreamRequestedModel, requestModelSource: 'client-url',
    modelRewritten: upstreamRequestedModel !== nativeModel, clientPath: url.pathname,
    bodyModel: requestedModel || undefined,
    contents: Array.isArray(json?.contents) ? json.contents.length : undefined,
  } : {};
  const modelName0 = nativeModel || (json && json.model ? String(json.model) : '');
  let modelName = modelName0;

  // 仅对识别到明确压缩信号的请求补输出预算；正文长度和无 tools 都不能证明是压缩。
  // 注意：默认**不压 effort**（摘要也是模型写的，压档位=摘要变粗=后续持续降智）。
  let compactTune = null;
  const compactReason = isAnth ? T.compactionReason(url.pathname, json)
    : /\/compact(?:\/|$)/.test(url.pathname) ? 'compact-path' : null;
  if (isAnth && json && compactReason) {
    const r = T.tuneCompactionRequest(json, cfg);
    if (r.changed) {
      compactTune = r;
      bodyBuf = Buffer.from(JSON.stringify(json));
      log.info(
        id,
        r.effort || r.budget ? '压缩请求：补足 max_tokens 预算并压低思考档位（compact.tuneEffort=true）' : '压缩请求：补足 max_tokens 预算（不动 effort）',
        {
          maxTokens: r.maxTokens ? `${r.maxTokensFrom}→${r.maxTokens}` : undefined,
          effort: r.effort,
          budget: r.budget,
          compactReason,
        }
      );
    }
  }

  // Claude 的非流式请求改走上游流式再拼回 JSON：
  // 非流式必须等全部生成完才回包，中转首字 60~120s 很容易被 Cloudflare 判源站超时（520）
  const isCountTokens = /\/count_tokens(\/|$)/.test(url.pathname);
  const clientStream = !!(json && json.stream === true);
  const streamify =
    isAnth && !isCountTokens && !!json && json.stream !== true && cfg.upstream.streamify !== false;
  if (streamify) {
    json.stream = true;
    bodyBuf = Buffer.from(JSON.stringify(json));
  }

  // This compatibility result is a local estimate, not observed upstream
  // usage or a declaration that the upstream lacks the count_tokens endpoint.
  if (isCountTokens) {
    const est = T.estimateInputTokens(json || {});
    stats.total++;
    log.info(id, '← count_tokens 本地估算（上游无此端点）', {
      body: `${(bodyBuf.length / 1024).toFixed(1)}KB`,
      inputTokens: est,
      model: modelName0,
    });
    const payload = Buffer.from(JSON.stringify({ input_tokens: est }));
    res.writeHead(200, {
      'content-type': 'application/json',
      'content-length': String(payload.length),
      'x-gateway-data-origin': 'gateway-estimate',
    });
    res.end(payload);
    return;
  }

  // 模型冷却表按协议分开：Claude 模型挂了不该影响 gpt 模型，反之亦然
  const mkey = (m) => (isAnth ? `anthropic:${m}` : m);

  // 2) 图片压缩（按请求体大小触发；Claude 的 base64 图片阈值单独算）
  const imgThreshold = isAnth
    ? cfg.image.anthropicThresholdBytes || cfg.image.thresholdBytes
    : cfg.image.thresholdBytes;
  const imageCount = json ? T.countImages(json) : 0;
  let imageInfo = null;
  if (json && !isGemini && cfg.image.enabled && (cfg.image.always || bodyBuf.length >= imgThreshold)) {
    const r = await T.compressImages(json, cfg, log);
    if (r.changed) {
      imageInfo = r;
      bodyBuf = Buffer.from(JSON.stringify(json));
    }
  }

  // 历史 thinking 块（签名 / redacted data 都是 base64）经常是请求体里最大的部分。
  // 但它们是模型自己的推理链，剥掉会掉质量，所以默认关闭 —— 只在这里提示体积构成，
  // 由你决定 /compact 还是新开会话（见 adviseSessionSize）。
  let stripInfo = null;
  const stripThreshold = cfg.compact.stripHistoryThresholdBytes || 2000000;
  if (isAnth && json && cfg.compact.stripHistoryThinking && bodyBuf.length >= stripThreshold) {
    const r = T.stripAnthropicHistoryThinking(json);
    if (r.removed > 0) {
      bodyBuf = Buffer.from(JSON.stringify(json));
      stripInfo = r;
      log.warn(id, '已剥离历史 thinking 块（compact.stripHistoryThinking=true，模型会丢失部分推理链）', {
        blocks: r.removed,
        saved: T.fmtKB(r.savedChars),
        body: `${(bodyBuf.length / 1024).toFixed(1)}KB`,
        keep: '最后一条 assistant 保留（tool_use 回传要求）',
      });
    }
  }

  const bd = json && Array.isArray(json.messages) ? T.bodyBreakdown(json) : null;
  const summary = T.summarizeRequest(json, bd);
  if (!isAnth && !isGemini && req.method === 'POST') {
    summary.requestedServiceTier = typeof json?.service_tier === 'string' && json.service_tier
      ? json.service_tier : 'unspecified';
    summary.serviceTierSource = serviceTierDefaulted ? 'gateway-default'
      : json && Object.hasOwn(json, 'service_tier') ? 'client' : 'unspecified';
  }
  if (nativeModel) summary.model = nativeModel;
  summary.path = url.pathname;
  // A compaction item in ordinary history is not a new compact operation.
  const isCompact = !!compactReason;
  // Gemini 用路径选择流式接口，不需要也不应在原生请求体中增加 stream 字段。
  const expectStream = !geminiBridge && (
    (isGemini && /:streamGenerateContent$/.test(url.pathname)) ||
    (req.headers['accept'] && String(req.headers['accept']).includes('text/event-stream')) ||
    !!(json && json.stream === true));

  // 3) 会话 ID
  const clientSession = (isAnth ? anthropicSessionId(json) : '') || T.getHeaderSession(req.headers);
  const historyState = T.responseState(json);
  const preserveRoute = !isAnth && cfg.retry.preserveEncryptedHistory && historyState.required;
  const binding = preserveRoute ? sessions.binding(clientSession) : null;
  const callerKey = String(req.headers.authorization || req.headers['x-api-key'] || '').replace(/^Bearer\s+/i, '').trim();
  const callerKeyId = callerKey ? crypto.createHash('sha256').update(callerKey).digest('hex') : '';
  const adviceSession = clientSession || (isAnth ? anthropicSessionId(json) : '');
  const adviceKey = `${isAnth ? 'anthropic' : 'openai'}:${adviceSession || `anonymous:${callerKeyId}`}`;
  const requestKind = isCompact ? 'compact' : isAnth && !clientStream && !(json && json.tools && json.tools.length)
    ? 'auxiliary' : 'conversation';
  const usageKeyFor = (model) => JSON.stringify([adviceKey, requestKind, model]);
  const clientTimeout = clientTimeoutMs(req.headers);
  const clientDeadline = requestDeadline(startedAt, clientTimeout, cfg.timeout.clientGraceMs);
  const auxiliaryDeadline = requestKind === 'auxiliary' && cfg.timeout.auxiliaryMs > 0
    ? startedAt + cfg.timeout.auxiliaryMs : Infinity;
  const fingerprint = isAnth && clientSession ? requestBudgets.fingerprint([
    callerKeyId, clientSession, req.method, req.url, requestKind,
    req.headers['anthropic-version'] || '', req.headers['anthropic-beta'] || '',
  ], crypto.createHash('sha256').update(originalBodyBuf).digest('hex')) : null;
  const budgetEntry = requestBudgets.acquire(fingerprint);
  const bigBodyBytes = cfg.retry.bigBodyBytes || 1000000;
  const deadlineAt = Math.min(clientDeadline, auxiliaryDeadline, budgetEntry ? budgetEntry.deadlineAt : Infinity,
    geminiBridge ? startedAt + cfg.gemini.timeoutMs : Infinity);
  const policy = { entry: budgetEntry, deadlineAt, clientTimeoutMs: clientTimeout,
    largeConversation: !!budgetEntry && req.method === 'POST' && requestKind === 'conversation' && bodyBuf.length >= bigBodyBytes,
    clientRetryCount: /^\d+$/.test(String(req.headers['x-stainless-retry-count'] || ''))
      ? Number(req.headers['x-stainless-retry-count']) : undefined,
    fields: () => ({ requestFingerprint: budgetEntry ? budgetEntry.key.slice(0, 16) : undefined,
      sameRequestCount: budgetEntry ? budgetEntry.requests : undefined,
      sameRequestElapsedMs: budgetEntry ? Date.now() - budgetEntry.startedAt : undefined,
      sameRequestRemainingMs: budgetEntry ? Math.max(0, budgetEntry.deadlineAt - Date.now()) : undefined,
      ...requestBudgets.recovery(budgetEntry) }) };
  requestPolicies.set(res, policy);
  res.once('close', () => requestBudgets.release(budgetEntry));
  // Prefer the last accepted key (or the historical primary for an unknown session).
  // If it left this pool, pin a replacement for this request and let the upstream validate the history.
  const originalKeyId = binding?.keyId || keyPools.shared.entries[0]?.id || callerKeyId;
  let protectedKey = preserveRoute ? keys.byId(originalKeyId) : null;
  const replacementRoute = preserveRoute && !protectedKey && (keys.size > 0 || originalKeyId !== callerKeyId);
  if (replacementRoute) protectedKey = keys.peekNext(null, mkey(modelName)) || keys.entries[0];
  let sessionId = sessionTransport ? sessions.resolve(clientSession, { preserve: preserveRoute }) : clientSession;
  if (isAnth && json && sessionId !== clientSession) {
    if (T.rotateAnthropicSession(json, sessionId)) bodyBuf = Buffer.from(JSON.stringify(json));
  }
  if (sessionTransport && !isAnth && sessionId !== clientSession && cfg.retry.rotatePromptCacheKey && json) {
    if (T.rotateSessionInBody(json, sessionId, clientSession)) bodyBuf = Buffer.from(JSON.stringify(json));
  }
  const clientConversationId = req.headers['conversation_id'];

  const logFields = Object.assign({}, summary, {
    ...modelRoute,
    ...policy.fields(),
    clientRetryCount: policy.clientRetryCount,
    clientTimeoutMs: clientTimeout ?? undefined,
    requestBudgetRemainingMs: Number.isFinite(deadlineAt) ? Math.max(0, deadlineAt - Date.now()) : undefined,
    body: `${(bodyBuf.length / 1024).toFixed(1)}KB`,
    // 客户端要的模型 != 真正发出去的模型时标出来（model.aliases / model.force）
    alias: requestedModel && summary.model !== requestedModel ? `${requestedModel} → ${summary.model}` : undefined,
    proto: isAnth ? 'anthropic' : undefined,
    session: short(sessionId),
    encryptedItems: historyState.encryptedItems || undefined,
    affinity: preserveRoute ? (replacementRoute ? 'replacement-unconfirmed' : binding ? 'last-accepted' : 'original-unconfirmed') : undefined,
    maxOutputTokens: json && json.max_output_tokens !== undefined ? json.max_output_tokens : undefined,
    clientSession: clientSession && clientSession !== sessionId ? short(clientSession) : undefined,
    compact: isCompact || undefined,
    compactReason: compactReason || undefined,
    requestKind: isAnth ? requestKind : undefined,
    keyPool: keyPools.isolated || keyProtocol === 'antigravity' ? keyProtocol : undefined,
    keyCandidates: client ? keys.labels().join(',') : undefined,
    keyRoutingSource: client === 'antigravity' && cfg.upstream.antigravityApiKey ? 'antigravityApiKey'
      : cfg.upstream.clientKeyRouting?.[client] ? 'clientKeyRouting' : undefined,
    client: client || undefined,
    upstreamPath: target.pathname,
    geminiMode: geminiBridge ? 'generate-content' : undefined,
    // 仅记录响应格式参数，不输出包含 API Key 的完整查询串。
    upstreamAlt: isGemini ? target.searchParams.get('alt') || 'default' : undefined,
    streamify: streamify || undefined,
    images: imageCount || undefined,
    img: imageInfo ? `${imageInfo.count}张/-${(imageInfo.saved / 1024).toFixed(0)}KB` : undefined,
    stripThink: stripInfo ? `${stripInfo.removed}块/-${T.fmtKB(stripInfo.savedChars)}` : undefined,
  });
  delete logFields.path;
  log.info(id, `→ ${req.method} ${url.pathname}`, logFields);
  log.debug(id, '请求头', { headers: Object.keys(req.headers).join(',') });
  if (req.headers['x-stainless-timeout']) {
    log.debug(id, '客户端超时设置', { rawTimeoutSeconds: req.headers['x-stainless-timeout'], timeoutMs: clientTimeout });
  }
  if (json) log.debug(id, '请求内容预览', { preview: T.previewText(json) });
  // 顶层字段清单：客户端把 effort 放哪、有没有塞新字段，一眼就能看出来
  if (json) log.debug(id, '请求体顶层字段', { keys: Object.keys(json).join(',') });
  // 容量提醒等本次上游用量和模型返回后再判断，避免沿用压缩前/上一轮的 token。

  const dumpReq = log.dump(`${id}-request.json`, bodyBuf);

  const pause = requestBudgets.largePostPause(budgetEntry);
  if (pause) {
    stats.total++;
    stats.failed++;
    return finishFail(res, { ...budgetEntry.pausedFailure, pause, errorOrigin: 'gateway', failureFromPreviousRequest: true },
      { id, attempts: 0, attemptLog: [], startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
  }

  // 熔断期内直接拒绝，别让客户端再等 20 多秒
  if (breakerOpen()) {
    const waitSec = Math.ceil((breaker.openUntil - Date.now()) / 1000);
    stats.total++;
    stats.failed++;
    log.error(id, '熔断中，立即返回错误', { wait: `${waitSec}s`, upstream: publicBase(cfg.upstream.baseUrl) });
    if (!res.headersSent) res.setHeader('retry-after', String(waitSec));
    return sendSynthetic(
      res,
      503,
      `上游连续连接失败，网关已熔断，${waitSec} 秒后自动恢复`,
      {
        attempts: 0,
        id,
      },
      isAnth
    );
  }

  // ---- 模型降级链：主模型整体无渠道时，换备用模型顶上，而不是干等
  // 两种协议的降级链必须分开：把 gpt-* 塞进 Claude 请求会被上游 404
  // 现有降级逻辑改写 body.model，不能直接用于模型在 URL 中的 Gemini 原生请求。
  const fallbackList = isGemini || forcedModel || preserveRoute ? [] : isAnth ? cfg.model.anthropicFallback : cfg.model.fallback;
  const triedModels = new Set();
  if (modelName) triedModels.add(modelName);

  const fallbackCandidates = (from) => {
    const list = Array.isArray(fallbackList) ? fallbackList : [];
    return list
      .map((m) => String(m || '').trim())
      // A model prefix is not evidence of supported wire protocols. Only use
      // explicitly configured IDs and keep the original endpoint/protocol.
      .filter(Boolean)
      .filter((m) => m !== from && !triedModels.has(m) && modelCoolingLeft(mkey(m)) <= 0);
  };

  const setModel = (alt) => {
    modelName = alt;
    triedModels.add(alt);
    if (json) {
      json.model = alt;
      bodyBuf = Buffer.from(JSON.stringify(json));
    }
  };

  // 进请求时主模型就在冷却期：有备用模型就顶上，没有才快速失败
  // 固定模型时，每个新请求都直接尝试该模型，不用先前失败推断它仍不可用。
  const cooling = forcedModel ? 0 : modelCoolingLeft(mkey(modelName));
  if (cooling > 0) {
    const alt = fallbackCandidates(modelName)[0];
    if (alt) {
      log.warn(id, '主模型冷却中，改用备用模型', {
        from: modelName,
        to: alt,
        wait: `${Math.ceil(cooling / 1000)}s`,
      });
      setModel(alt);
    } else {
      const waitSec = Math.ceil(cooling / 1000);
      const cooldown = modelCooldown.snapshot(mkey(modelName));
      const upstreamStatus = cooldown && cooldown.upstreamHttpStatus;
      const upstreamMessage = cooldown && cooldown.message;
      stats.total++;
      stats.failed++;
      log.warn(id, '模型处于网关冷却，当前请求未转发', {
        model: modelName,
        wait: `${waitSec}s`,
        errorOrigin: 'gateway',
        upstreamHttpStatus: upstreamStatus,
        lastUpstreamError: upstreamMessage,
        retryAt: cooldown && cooldown.retryAt,
        hint: '冷却基于近期失败；当前上游是否恢复尚未验证，换会话不会清除同模型冷却',
      });
      res.setHeader('retry-after', String(waitSec));
      res.setHeader('x-gateway-error-origin', 'gateway');
      return sendSynthetic(
        res,
        503,
        `模型 ${modelName} 因近期上游失败处于网关冷却，${waitSec} 秒后可重试。` +
          (upstreamStatus ? `最近上游返回 HTTP ${upstreamStatus}${upstreamMessage ? `: ${upstreamMessage}` : ''}。` : '') +
          '当前请求未转发，尚未确认上游是否恢复。',
        {
          attempts: 0,
          id,
          model: modelName,
          code: 'model_cooldown',
          errorOrigin: 'gateway',
          upstreamHttpStatus: upstreamStatus,
          lastUpstreamError: upstreamMessage,
          cooldownRemainingMs: cooling,
          retryAt: cooldown && cooldown.retryAt,
        },
        isAnth
      );
    }
  }

  // 重试沿用入场时的轮次；不能让旧请求在冷却过期后获得新轮次再加罚。
  const modelAttemptTokens = new Map();
  const modelAttemptToken = (model) => {
    const key = mkey(model);
    if (!modelAttemptTokens.has(key)) modelAttemptTokens.set(key, modelCooldown.begin(key));
    return modelAttemptTokens.get(key);
  };
  modelAttemptToken(modelName);

  const keyCoolingLeft = () => preserveRoute ? keys.coolingFor(protectedKey, mkey(modelName)) : keys.coolingLeft(mkey(modelName));
  function rejectCoolingKey(attempts) {
    const keyCooling = keyCoolingLeft();
    if (keyCooling <= 0) return false;
    const waitSec = Math.ceil(keyCooling / 1000);
    stats.total++;
    stats.failed++;
    log.warn(id, preserveRoute ? '加密历史绑定的 API Key 正在冷却，保持原会话并快速失败' : '所有 API Key 都在冷却，快速失败', {
      keys: keys.labels().join(','),
      model: modelName,
      key: protectedKey ? protectedKey.label : undefined,
      wait: `${waitSec}s`,
    });
    if (!res.headersSent) res.setHeader('retry-after', String(waitSec));
    sendSynthetic(
      res,
      429,
      preserveRoute
        ? `会话的原 API Key 在 ${modelName} 上被上游限流，至少等待 ${waitSec} 秒。加密历史保持原 key/会话绑定。`
        : `所有 API Key 在 ${modelName} 上都被上游限流，至少等待 ${waitSec} 秒。不同 key 不一定拥有独立的上游额度。`,
      { attempts, id, keys: keys.labels(), model: modelName },
      isAnth
    );
    return true;
  }

  // 可选探针仅作诊断。固定模型时直接转发完整请求，不另外发小包探测。
  const pfCfg = cfg.preflight || {};
  // Repeated failures already describe the real route. An optional probe must
  // not run ahead of the shared-budget guard on a client retry.
  if (isAnth && !forcedModel && !isCountTokens && !budgetEntry?.lastFailure && Date.now() < deadlineAt &&
      pfCfg.enabled === true && bodyBuf.length >= (pfCfg.minBodyBytes || 200000)) {
    if (rejectCoolingKey(0)) return;
    const pf = await preflightChannel({
      id,
      modelName,
      modelKey: mkey(modelName),
      target,
      req,
      isAnth,
      sessionId,
      keyPool: keys,
    });
    if (!pf.ok) {
      log[pf.cached ? 'debug' : 'info'](id, '通道预检失败，继续转发真实请求', {
        model: modelName,
        probe: `${pf.status || 'error'}/${pf.ms}ms`,
        body: `${(bodyBuf.length / 1024).toFixed(0)}KB`,
        cached: pf.cached || undefined,
        hint: '探针响应不代表真实请求的路由与可用性，以真实请求结果为准',
      });
    } else {
      log[pf.cached ? 'debug' : 'info'](id, '通道预检通过，放行真实请求', {
        model: modelName,
        probe: `${pf.status}/${pf.ms}ms`,
        cached: pf.cached || undefined,
      });
    }
  }

  let attempts = 0;
  let maxAttempts = cfg.retry.maxAttempts;

  // Request size is not evidence of a model or upstream retry limit. Use the
  // configured local attempt count without silently reducing it for big bodies.

  let rotated = false;
  let rotateReason = '';
  let stripUsed = 0;
  let encrypted400Retries = 0;
  let lastFail = null;
  let upstreamRequestSent = false;
  let networkFails = 0;
  let channelFails = 0;
  let rateLimitFails = 0;
  let zombieFails = 0;
  let lastAttemptKeyId = null;
  const triedKeyIds = new Set();
  let concurrencyRound = 1;
  let failoverCandidate = null;
  let releaseReservedKey = null;
  let releaseAttemptKey = null;
  const attemptLog = [];
  const firstEventTimeoutMs = geminiBridge ? cfg.gemini.timeoutMs
    : isAnth ? cfg.timeout.anthropicFirstEventMs
    : isGemini ? cfg.timeout.geminiFirstEventMs
    : cfg.timeout.firstEventMs;
  const headersTimeoutMs = geminiBridge ? cfg.gemini.timeoutMs
    : isAnth ? cfg.timeout.anthropicHeadersMs
    : isGemini ? cfg.timeout.geminiHeadersMs
    : cfg.timeout.headersMs;
  // A unary generation can take longer than the ordinary 60 s retry window.
  // This mode uses its bounded total deadline for both waiting and retries.
  const retryBudgetMs = geminiBridge ? cfg.gemini.timeoutMs : Math.max(0, Number(cfg.retry.maxElapsedMs) || 0);
  const retryBudget = new RetryBudget({ startedAt, maxElapsedMs: retryBudgetMs,
    networkRecoveryMs: cfg.retry.networkRecoveryMs,
    sessionConcurrencyRecoveryMs: cfg.retry.sessionConcurrencyRecoveryMs, deadlineAt });
  policy.retryBudget = retryBudget;
  const minimumRetryMsFor = (model) => {
    if (!isAnth) return 0;
    const windowMs = retryBudget.fields().retryBudgetMs;
    return retryLatency.minimum(adviceSession ? usageKeyFor(model) : null,
      Math.max(0, Number(cfg.retry.anthropicMinAttemptMs) || 0), cfg.timeout.anthropicFirstEventMs, windowMs);
  };

  let keepaliveTimer = null;
  const cancelKeepaliveTimer = () => {
    if (keepaliveTimer) {
      clearTimeout(keepaliveTimer);
      keepaliveTimer = null;
    }
  };
  res.once('close', cancelKeepaliveTimer);
  if (geminiStreamKeepalive && !geminiStreams.has(res)) {
    const delayMs = cfg.gemini.streamHeartbeatDelayMs;
    keepaliveTimer = setTimeout(() => {
      keepaliveTimer = null;
      if (res.headersSent || res.destroyed || res.writableEnded || geminiStreams.has(res)) return;
      const bridge = new G.GeminiSSEBridge(res, cfg.gemini.heartbeatMs, 'stream-keepalive');
      if (!bridge.start()) return;
      geminiStreams.set(res, bridge);
      log.info(id, 'Gemini 原生流首字较慢，已启动 SSE 心跳保活', {
        ...modelRoute,
        upstreamPath: target.pathname,
        delayMs,
        heartbeatMs: cfg.gemini.heartbeatMs,
      });
    }, delayMs);
    keepaliveTimer.unref();
  }

  // 用 for 而不是 while：剥离加密块的重试也会消耗一次尝试，
  // 用 for 可以保证次数用尽后一定落到循环外的兜底分支。
  try {
  for (let attemptNo = 1; attemptNo <= maxAttempts; attemptNo++) {
    // The client can leave during backoff, when attempt() has no close listener.
    if (res.destroyed || res.writableEnded) {
      stats.clientClosed++;
      return;
    }
    if (Date.now() >= deadlineAt) {
      const failure = lastFail || (budgetEntry && budgetEntry.lastFailure) || {
        kind: 'stream-timeout', errorStatus: 504, errorOrigin: 'gateway',
        timeoutPhase: 'request-budget', errorText: '请求等待预算已用尽',
      };
      stats.total++;
      stats.failed++;
      finishFail(res, { ...failure, noRetry: true, failureFromPreviousRequest: !lastFail && !!budgetEntry?.lastFailure },
        { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }
    // Recheck after backoff, including retries entered via stripping/fallback.
    // Do not replace the last real error with a new attempt that cannot prefill.
    const minimumMs = minimumRetryMsFor(modelName);
    const previousFailure = attemptNo === 1 && budgetEntry?.lastFailure;
    const requestTimeLeftMs = Math.max(0, deadlineAt - Date.now());
    // A new client POST is still a retry of the same failed request. Its first
    // attempt uses the hard deadline, not this POST's internal retry window.
    if (previousFailure && requestTimeLeftMs < minimumMs) {
      const requestBudgetInsufficient = budgetEntry.deadlineAt - Date.now() < minimumMs;
      log.warn(id, '相同请求剩余时间不足以等待 Claude 首字，保留此前失败并停止自动重试', {
        ...policy.fields(), ...retryBudget.fields(), ...failureFields(previousFailure),
        ...upstreamFailureHistory(budgetEntry),
        remainingMs: requestTimeLeftMs, minimumMs: Math.round(minimumMs), attempts,
        failureFromPreviousRequest: true, requestBudgetInsufficient,
      });
      stats.total++;
      stats.failed++;
      finishFail(res, { ...previousFailure, noRetry: true, failureFromPreviousRequest: true,
        insufficientAttemptBudget: true, requestBudgetInsufficient },
        { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }
    const retryTimeLeftMs = retryBudget.remaining();
    if (attemptNo > 1 && lastFail && (retryTimeLeftMs <= 0 || (upstreamRequestSent && retryTimeLeftMs < minimumMs))) {
      log.warn(id, '剩余重试时间不足以等待 Claude 首字，返回当前上游错误', {
        ...retryBudget.fields(), ...failureFields(lastFail),
        remainingMs: Math.max(0, Math.round(retryTimeLeftMs)), minimumMs: Math.round(minimumMs), errorStatus: lastFail.errorStatus, attempts,
      });
      stats.total++;
      stats.failed++;
      finishFail(res, lastFail, { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }
    // Another in-flight response can set a server deadline during preflight or backoff.
    if (!failoverCandidate && rejectCoolingKey(attempts)) return;
    attempts = attemptNo;
    const cooldownToken = modelAttemptToken(modelName);

    // 重试前换会话（切号）
    if (attempts > 1 && rotated) {
      const previousSessionId = sessionId;
      sessionId = sessions.candidate();
      if (json && !isGemini) {
        const changed = isAnth
          ? T.rotateAnthropicSession(json, sessionId)
          : cfg.retry.rotatePromptCacheKey && T.rotateSessionInBody(json, sessionId, previousSessionId);
        if (changed) bodyBuf = Buffer.from(JSON.stringify(json));
      }
      log.info(id, '已切换上游会话', { session: short(sessionId), reason: rotateReason });
      rotated = false;
    }

    // 本轮用哪把 key：命中 session_concurrency_limit 跨池兜底或原样重试时优先用候选，否则按主池策略选择
    const activeFailover = failoverCandidate;
    failoverCandidate = null;
    const keyPoolForAttempt = activeFailover ? activeFailover.pool : keys;
    const keyEntry = activeFailover ? activeFailover.entry : keys.pick(mkey(modelName), protectedKey?.id);
    const isCrossPoolAttempt = !!(activeFailover && activeFailover.crossPool);
    if (releaseReservedKey) {
      releaseAttemptKey = releaseReservedKey;
      releaseReservedKey = null;
    } else {
      releaseAttemptKey = claimKeyInflight(keyEntry);
    }
    if (activeFailover && keyEntry) {
      keyEntry.uses++;
      keyEntry.lastUsedAt = Date.now();
    }
    if (keyEntry) triedKeyIds.add(keyEntry.id);
    if (keyEntry && lastAttemptKeyId && keyEntry.id !== lastAttemptKeyId) stats.keySwitches++;
    lastAttemptKeyId = keyEntry?.id || null;

    const overrides = {};
    if (geminiBridge) overrides.accept = 'application/json';
    if (keyEntry) {
      // 统一注入本轮选中的 Bearer Key；各协议的额外认证头也必须使用同一把凭据。
      overrides['authorization'] = `Bearer ${keyEntry.key}`;
      if (isGemini || req.headers['x-goog-api-key']) overrides['x-goog-api-key'] = keyEntry.key;
      if (isAnth) overrides['x-api-key'] = keyEntry.key;
      else if (keyPools.isolated || keyProtocol === 'antigravity') overrides['x-api-key'] = null;
    }
    // 会话头的合成/轮换只用于原有客户端路由；Antigravity 和 Gemini 原生请求不额外补
    // Codex 的 session_id / conversation_id，其客户端原有请求头仍由 buildHeaders 透传。
    if (isAnth) {
      if (!req.headers['anthropic-version']) overrides['anthropic-version'] = '2023-06-01';
      const beta = mergeBeta(req.headers['anthropic-beta'], cfg.upstream.anthropicBeta);
      if (beta) overrides['anthropic-beta'] = beta;
      // 别把 Codex 的会话头带给 Anthropic 上游
      overrides['session_id'] = null;
      overrides['conversation_id'] = null;
      overrides['x-codex-turn-state'] = null;
    } else if (!isGemini && client !== 'antigravity') {
      const sessionHeaders = ['session_id', 'session-id', 'x-session-id'];
      const hasSessionHeader = sessionHeaders.some((name) => req.headers[name]);
      if (!hasSessionHeader && !clientConversationId && sessionId) overrides['session_id'] = sessionId;
      if (sessionId !== clientSession) {
        for (const name of [...sessionHeaders, 'conversation_id', 'thread-id']) {
          if (req.headers[name] === clientSession) overrides[name] = sessionId;
        }
      }
      if (!preserveRoute && attempts > 1 && rotateReason && cfg.retry.dropTurnStateOnRotate) {
        overrides['x-codex-turn-state'] = null;
      }
    }

    const hasBodyMethod = req.method === 'POST' || req.method === 'PUT' || req.method === 'PATCH';
    const headers = buildHeaders(
      req.headers,
      cfg,
      hasBodyMethod ? bodyBuf.length : null,
      overrides
    );
    const sentAt = Date.now();
    if (geminiBridge && !geminiStreams.has(res)) {
      const bridge = new G.GeminiSSEBridge(res, cfg.gemini.heartbeatMs);
      geminiStreams.set(res, bridge);
      if (!bridge.start()) {
        stats.clientClosed++;
        return;
      }
      log.info(id, 'Gemini 非流式上游兼容：已建立 SSE，等待完整生成结果', {
        upstreamPath: target.pathname, heartbeatMs: cfg.gemini.heartbeatMs, timeoutMs: cfg.gemini.timeoutMs,
      });
    }
    stats.attempts++;
    // Once an HTTP request has been transmitted upstream, later attempts must fit
    // the remaining retry budget. If earlier attempts failed before sending any
    // request bytes (e.g. proxy/TLS handshake reset), the next attempt is still
    // the first real transmission and retains its normal prefill timeout
    // (still bounded by deadlineAt).
    const remainingMs = Math.max(1, upstreamRequestSent ? retryBudget.remaining(sentAt) : deadlineAt - sentAt);

    const out = await attempt({
      cfg: geminiBridge ? { ...cfg, timeout: { ...cfg.timeout, collectMs: cfg.gemini.timeoutMs } } : cfg,
      target,
      method: req.method,
      headers,
      body: bodyBuf,
      expectStream,
      sentAt,
      log,
      clientRes: res,
      firstEventMs: Math.min(remainingMs, firstEventTimeoutMs),
      headersMs: Math.min(remainingMs, headersTimeoutMs),
      deadlineAt,
    });
    out.rateLimitInfo = rateLimitInfo(out.headers);

    if (geminiBridge && out.action === 'ready') {
      out.upstreamRes.destroy();
      out.action = 'fail';
      out.kind = 'stream-error';
      out.errorOrigin = 'upstream';
      out.errorText = 'Gemini generateContent 返回了流式正文，未收到完整原生 JSON 响应';
    }
    if (geminiBridge && out.action === 'response' && !out.hasError && !G.completeResponse(out.json)) {
      out.action = 'fail';
      out.kind = 'stream-error';
      out.errorOrigin = 'upstream';
      out.errorText = 'Gemini generateContent 响应无法解析为原生 JSON 对象';
    }

    // ---- 非流式请求：上游是流，先收完再拼回 JSON（此时还没给客户端写任何字节，失败仍可重试）
    if (out.action === 'ready' && streamify) {
      out.transport.transportPhase = 'collecting-stream';
      const asm = await A.collectAnthropicMessage(out.upstreamRes, out.prefix, modelName, {
        clientRes: res, idleMs: cfg.timeout.idleMs,
        keepAliveDrainMs: cfg.http.keepAliveDrainMs,
        deadlineAt: Math.min(deadlineAt, startedAt + (cfg.timeout.collectMs || 600000)),
      });
      out.elapsedMs = Math.max(0, Date.now() - sentAt);
      if (asm.ok) {
        out.transport.transportPhase = 'completed';
        out.action = 'response';
        out.status = 200;
        out.json = asm.message;
        out.body = Buffer.from(JSON.stringify(asm.message));
        out.headers = { 'content-type': 'application/json' };
        out.hasError = false;
        out.firstContentAt = asm.firstContentAt;
        out.terminalAt = asm.terminalAt;
      } else {
        out.action = 'fail';
        out.kind = asm.kind || 'stream-error';
        out.errorOrigin = asm.errorOrigin || 'upstream';
        out.timeoutPhase = asm.timeoutPhase;
        out.status = 200;
        out.errorText = `流式组装失败: ${asm.error}`;
      }
    }

    // HTTP 200 + JSON error must enter the same failure path as an SSE error,
    // including on the last attempt or when retries are disabled.
    if (out.action === 'response' && out.hasError) {
      out.action = 'fail';
      out.kind = 'json-error';
      out.errorText = JSON.stringify(out.json).slice(0, 4000);
    }
    if (out.action === 'fail') {
      out.modelRoute = modelRoute;
      out.modelKey = mkey(modelName);
      out.keyProtocol = keyProtocol;
      out.keyId = keyEntry ? keyEntry.id : callerKeyId;
      out.keyLabel = keyEntry?.label;
      out.preserveRoute = preserveRoute;
      const failure = classifyFailure(out);
      out.errorStatus = failure.status;
      out.statusOrigin = failure.statusOrigin;
      out.channelAggregate = failure.channelAggregate;
      out.upstreamError = failure.error;
      out.semanticErrorText = failure.text;
      // 有些上游用 HTTP 503 携带 model_not_found；按语义区分模型/渠道路由错误与暂时过载。
      out.modelNotFound = /^(model_not_found|unsupported_model|not_found_error)$/.test(String(failure.error?.code || failure.error?.type || ''));
      if (out.modelNotFound) {
        out.routingHint = '上游报告了模型/渠道错误；可用范围、权限和所需请求头需由上游确认。';
        log.warn(id, '本次上游返回模型/渠道错误', {
          ...modelRoute,
          model: modelName, keyPool: keyProtocol, key: keyEntry?.label,
          client: client || 'unknown', upstreamPath: target.pathname, hint: out.routingHint,
        });
      }
      out.rateLimited = failure.rateLimited;
      out.sessionConcurrencyLimit = failure.sessionConcurrencyLimit;
      out.tokenRateLimited = failure.tokenRateLimited;
      out.quotaRegion = failure.region;
      out.rateLimitInfo = failure.limits;
      const prior = priorUsage(usageKeyFor(modelName), modelName, requestUsage);
      out.previousContextTokens = prior ? T.contextTokensOf(prior.usage) : undefined;
      out.previousCachedInputTokens = prior ? prior.usage.cachedInputTokens : undefined;
      if (policy.largeConversation) {
        out.bodyBytes = bodyBuf.length;
        out.previousBodyBytes = prior?.bodyBytes;
        out.previousFirstEventMs = prior?.ttftMs;
      }
      out.noRetry = Date.now() >= deadlineAt;
      out.permanentError = failure.permanent || out.noRetry;
      out.retryAfterMs = failure.retryAfterMs;
      if (out.errorOrigin === 'upstream' && out.errorStatus >= 400) {
        policy.lastUpstreamFailure = {
          previousUpstreamHttpStatus: out.upstreamHttpStatus,
          previousUpstreamErrorStatus: out.errorStatus,
          previousUpstreamErrorCode: out.upstreamError?.code,
          previousUpstreamError: summarizeErrorText(out.upstreamError?.message || out.errorText),
        };
      } else if (policy.lastUpstreamFailure) {
        Object.assign(out, policy.lastUpstreamFailure);
      }
    }

    const responseContext = { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession,
      modelRoute,
      isAnth, isGemini, isCompact, adviceKey, requestKind, usageKey: usageKeyFor(modelName),
      hasConversation: !!adviceSession, forwardedModel: modelName, bodyBytes: bodyBuf.length };

    // ---- 成功且是流式：开始向客户端推流
    if (out.action === 'ready') {
      cancelKeepaliveTimer();
      const keepaliveBridge = geminiStreams.get(res);
      let keepaliveHeartbeats;
      if (keepaliveBridge) {
        keepaliveHeartbeats = keepaliveBridge.heartbeats;
        keepaliveBridge.handoff();
        geminiStreams.delete(res);
      }
      if (isAnth && adviceSession) retryLatency.observe(usageKeyFor(modelName), out.ttftMs);
      breakerRecordOk();
      modelCooldown.success(mkey(modelName), cooldownToken);
      keyPoolForAttempt.reward(keyEntry, mkey(modelName));
      // 跨池临时借用成功后不覆盖该会话的默认主 Key 绑定，下一轮仍优先回到各自的主 Key
      if (!isCrossPoolAttempt) {
        if (recordsResponseRoute) sessions.remember(clientSession, sessionId, keyEntry ? keyEntry.id : callerKeyId);
        if (isAnth) sessions.remember(clientSession, sessionId, keyEntry ? keyEntry.id : callerKeyId);
      }
      if (modelName !== modelName0) {
        log.warn(id, '本次请求由备用模型完成', { requested: modelName0, actual: modelName, attempts });
      }
      stats.ok++;
      stats.total++;
      attemptLog.push({ n: attempts, status: out.status, ok: true, ttftMs: out.ttftMs });
      const usageFields = observeUsage(responseContext, out.monitor.summary(), out.ttftMs);
      // 首字到达就打一行：客户端"卡住"时能立刻分清是还在排队，还是已经在吐内容
      log.info(id, '首个有效事件到达，开始推流', {
        ...modelRoute,
        ...serviceTierFields(responseContext, out.monitor.serviceTier),
        ...out.transport,
        gatewayPrepareMs: sentAt - startedAt,
        ttft: out.ttftMs != null ? `${(out.ttftMs / 1000).toFixed(2)}s` : '-',
        attempt: `${attempts}/${maxAttempts}`,
        // 上游真正回给我们的模型名：中转经常把请求的模型映射到别的实体
        realModel: out.monitor && out.monitor.model ? out.monitor.model : undefined,
        think: summary.think,
        key: keyEntry ? keyEntry.label : undefined,
        crossPoolFailover: isCrossPoolAttempt || undefined,
        firstMeaningful: out.monitor && out.monitor.firstMeaningfulType,
        keepaliveHeartbeats,
        upstreamHeadersMs: out.upstreamHeadersMs,
        afterHeadersMs: out.ttftMs != null && out.upstreamHeadersMs != null ? Math.max(0, out.ttftMs - out.upstreamHeadersMs) : undefined,
        ...out.rateLimitInfo,
        ...channelInfo(out.headers),
        ...usageFields,
      });
      const releaseStreamKey = releaseAttemptKey;
      releaseAttemptKey = null;
      pipeStream(res, out, { ...responseContext, releaseKey: releaseStreamKey });
      return;
    }

    // ---- 非流式完整响应
    if (out.action === 'response') {
      if (releaseAttemptKey) { releaseAttemptKey(); releaseAttemptKey = null; }
      cancelKeepaliveTimer();
      if (isAnth && adviceSession) retryLatency.observe(usageKeyFor(modelName), out.ttftMs);
      stats.total++;
      stats.ok++;
      breakerRecordOk();
      modelCooldown.success(mkey(modelName), cooldownToken);
      keyPoolForAttempt.reward(keyEntry, mkey(modelName));
      // 跨池临时借用成功后不覆盖该会话的默认主 Key 绑定，下一轮仍优先回到各自的主 Key
      if (!isCrossPoolAttempt) {
        if (recordsResponseRoute) sessions.remember(clientSession, sessionId, keyEntry ? keyEntry.id : callerKeyId);
        if (isAnth) sessions.remember(clientSession, sessionId, keyEntry ? keyEntry.id : callerKeyId);
      }
      if (modelName !== modelName0) {
        log.warn(id, '本次请求由备用模型完成', { requested: modelName0, actual: modelName, attempts });
      }
      attemptLog.push({ n: attempts, status: out.status, ok: true });
      if (geminiBridge || (geminiStreams.has(res) && out.json)) {
        finishGemini(res, out, { ...responseContext, dumpReq });
        return;
      }
      if (geminiStreams.has(res)) {
        const bridge = geminiStreams.get(res);
        bridge.fail(502, 'Gemini 上游返回非 JSON 响应，无法写入已开启的 SSE 流', {
          errorOrigin: 'upstream', upstreamHttpStatus: out.status || 200, statusOrigin: 'gateway-protocol-adaptation',
        });
        return;
      }
      if (req.method === 'GET' && /\/models\/?$/.test(url.pathname)) {
        modelContexts.ingest(out.json);
        if (isGemini) {
          const normalized = R.normalizeGeminiModelList(out.json);
          if (normalized !== out.json) {
            out.json = normalized;
            out.body = Buffer.from(JSON.stringify(normalized));
            log.info(id, 'Gemini 模型列表补全 models/ 资源名前缀', { models: normalized.models.length });
          }
        }
      }
      finishJson(res, out, { ...responseContext, dumpReq });
      return;
    }

    // ---- 客户端已经断开：上游这条也不要了，不重试、不计失败、不换号
    if (out.kind === 'client-closed') {
      if (releaseAttemptKey) { releaseAttemptKey(); releaseAttemptKey = null; }
      stats.clientClosed++;
      log.info(id, '客户端已断开，本次请求不再重试', {
        attempt: `${attempts}/${maxAttempts}`,
        dur: `${((Date.now() - startedAt) / 1000).toFixed(1)}s`,
      });
      if (!res.writableEnded) res.end();
      return;
    }

    if (releaseAttemptKey) { releaseAttemptKey(); releaseAttemptKey = null; }
    // ---- 失败：先看能不能走 400 加密块剥离
    lastFail = out;
    if (!isPreSendNetworkFailure(out)) upstreamRequestSent = true;
    retryBudget.noteFailure(out.kind, attempts);
    requestBudgets.failure(budgetEntry, out);
    const errText = out.errorText || '';
    attemptLog.push({
      n: attempts,
      status: out.status,
      errorStatus: out.errorStatus !== out.status ? out.errorStatus : undefined,
      ok: false,
      kind: out.kind,
      key: keyEntry ? keyEntry.label : undefined,
      elapsedMs: out.elapsedMs,
      upstreamHeadersMs: out.upstreamHeadersMs,
      quotaRegion: out.quotaRegion,
      rateLimitInfo: out.rateLimited ? out.rateLimitInfo : undefined,
      previousContextTokens: out.previousContextTokens,
      msg: summarizeErrorText(errText),
    });

    logAttemptFailure(id, attempts, out, maxAttempts);

    // 网络层故障先记熔断，再判断是否还值得重试
    if (out.kind === 'network') {
      networkFails++;
      breakerRecordFail();
    }

    // Categorize the actual failure without deriving session validity from it.
    const channelFail = isChannelFailure(out);
    const rateLimited = isRateLimit(out) || channelFail;
    const noChannel = isNoChannel(out);
    const keepUnavailableRoute = isAnth && noChannel && !cfg.retry.anthropicRotateOnUnavailable;
    if (channelFail) {
      channelFails++;
    }
    // An upstream quota/channel failure does not declare a session cooldown.
    if (keepUnavailableRoute) {
      log.warn(id, 'Claude 上游暂不可用，保留当前会话和 key', {
        status: out.errorStatus, session: short(sessionId),
        reason: '未发现配额限流证据，换会话不能保证恢复容量',
      });
    }
    if (isRateLimit(out) && !noChannel) rateLimitFails++;

    // Honor a server-specified wait even on the final upstream attempt.
    if (rateLimited && keyEntry && !noChannel) {
      if (isCrossPoolAttempt) {
        keyPoolForAttempt.penalize(keyEntry, channelFail ? 'channel' : 'rate-limit', mkey(modelName), out.retryAfterMs, { rotate: false });
      } else {
        keys.penalize(keyEntry, channelFail ? 'channel' : 'rate-limit', mkey(modelName), out.retryAfterMs);
      }
    }

    const encrypted400 =
      out.kind === 'status' &&
      out.status === 400 &&
      !!json &&
      (isAnth ? T.looksLikeThinkingError(errText) : T.looksLikeEncryptedError(errText));
    if (encrypted400) {
      // 上游多后端偶发路由漂移会导致有效密文一时无法解密；若显式配置了原样重试，
      // 严格保持原 key、原会话且绝不剥离密文，短暂退避后原样重发以等待落回原后端。
      const maxEncRetries = Number(cfg.retry.encryptedContent400MaxRetries) || 0;
      const canVerbatimRetry =
        !isAnth &&
        maxEncRetries > 0 &&
        encrypted400Retries < maxEncRetries &&
        attempts < maxAttempts &&
        Date.now() < deadlineAt &&
        retryBudget.remaining() > 0;
      if (canVerbatimRetry) {
        const encDelay = backoffMs(encrypted400Retries + 1);
        if (encDelay < retryBudget.remaining() && Date.now() + encDelay < deadlineAt) {
          encrypted400Retries++;
          stats.retries++;
          const retryEntry = (isCrossPoolAttempt && protectedKey) ? protectedKey : keyEntry;
          const retryPool = (isCrossPoolAttempt && protectedKey) ? keys : keyPoolForAttempt;
          if (retryEntry) {
            failoverCandidate = { pool: retryPool, entry: retryEntry, crossPool: retryEntry === protectedKey ? false : isCrossPoolAttempt };
            releaseReservedKey = claimKeyInflight(retryEntry);
          }
          rotated = false;
          log.warn(id, '上游拒绝加密历史（疑似路由漂移），保持原 key/会话和密文重试', {
            ...retryBudget.fields(), ...failureFields(out),
            model: modelName,
            key: retryEntry ? retryEntry.label : undefined,
            session: short(sessionId),
            retry: `${encrypted400Retries}/${maxEncRetries}`,
            delayMs: encDelay,
            preserveRoute: true,
            strip: false,
          });
          if (!await waitForRetry(encDelay, res)) {
            stats.clientClosed++;
            return;
          }
          continue;
        }
      }
      const canStrip =
        cfg.compact.stripEncryptedOn400 &&
        !replacementRoute &&
        (!preserveRoute || historyState.encryptedSummaries === 0) &&
        stripUsed < cfg.compact.maxStripRetries &&
        (!cfg.compact.onlyCompaction || isCompact);
      if (canStrip) {
        const r = isAnth ? T.stripAnthropicThinking(json) : T.stripEncryptedContent(json);
        if (r.removed > 0) {
          stripUsed++;
          stats.stripRetries++;
          bodyBuf = Buffer.from(JSON.stringify(json));
          log.warn(id, isAnth ? 'thinking 块被判无效，剥离后重试' : '检测到加密块不兼容，剥离后重试', {
            removed: r.removed,
            compact: isCompact,
          });
          continue;
        }
        log.warn(id, '400 看起来是加密块问题，但请求里没有可剥离的加密块', { compact: isCompact });
      } else {
        // Preserve the upstream rejection without guessing its cause or
        // deleting opaque history to manufacture a successful response.
        log.warn(id, isAnth ? '上游拒绝 thinking 块，保留原请求并返回上游错误'
          : '上游拒绝加密历史，保留原请求并返回上游错误', {
          errorOrigin: 'upstream',
          upstreamHttpStatus: out.upstreamHttpStatus,
          upstreamErrorCode: out.upstreamError?.code,
          statusOrigin: out.statusOrigin,
          model: modelName,
          requested: modelName0,
          key: keyEntry ? keyEntry.label : undefined,
          session: short(sessionId),
          compact: isCompact,
          why: replacementRoute ? '替代 key 尚未验证，保留原加密历史' : preserveRoute && historyState.encryptedSummaries > 0
            ? '加密压缩摘要承载了先前历史，不能自动删除'
            : !cfg.compact.stripEncryptedOn400
            ? 'compact.stripEncryptedOn400=false'
            : cfg.compact.onlyCompaction && !isCompact
              ? 'compact.onlyCompaction=true，只在压缩请求上自动剥离'
              : '已剥离过一次，仍被拒',
          hint: '错误原因以上游诊断为准；网关无法验证或重新生成客户端历史中的加密内容',
        });
      }
    }

    if (out.kind === 'stream-timeout') zombieFails++;
    const netExhausted = out.kind === 'network' && networkFails >= networkAttemptLimit();
    // Claude 的大上下文重试一次就是 1~2 分钟，僵尸请求只给一次机会
    const zombieCap = isAnth ? Math.max(1, Number(cfg.retry.anthropicZombieMaxAttempts) || 1) : Infinity;
    const zombieExhausted = zombieFails >= zombieCap;
    // 渠道失败达到上限后停止本次重试；Claude 默认保持路由，不据此宣称已试遍账号。
    const channelExhausted = channelFail && channelFails >= cfg.retry.channelMaxAttempts;
    const canSessionConcurrencyFailover =
      !!out.sessionConcurrencyLimit &&
      cfg.retry.sessionConcurrencyCrossPoolFailover === true;
    const maxConcurrencyRounds = Math.max(1, Number(cfg.retry.sessionConcurrencyMaxRounds) || 1);
    let nextFailover = canSessionConcurrencyFailover
      ? keyPools.nextFailover(keys, mkey(modelName), triedKeyIds)
      : null;
    let startingNewConcurrencyRound = false;
    if (canSessionConcurrencyFailover && !nextFailover && concurrencyRound < maxConcurrencyRounds && retryBudget.remaining() > 0) {
      concurrencyRound++;
      triedKeyIds.clear();
      nextFailover = keyPools.nextFailover(keys, mkey(modelName), triedKeyIds);
      if (nextFailover) startingNewConcurrencyRound = true;
    }
    if (nextFailover && retryBudget.noteConcurrencyFailure()) {
      log.warn(id, '渠道并发受限，为备用 Key 开启一次固定恢复窗口', {
        ...retryBudget.fields(), from: keyEntry?.label, to: nextFailover.entry.label,
      });
    }
    if (nextFailover && attempts >= maxAttempts) maxAttempts = attempts + 1;
    const rateCap = Math.max(1, Number(cfg.retry.rateLimitMaxAttempts) || 2);
    const rateExhausted = !nextFailover && rateLimitFails >= rateCap;
    const timeExhausted = retryBudget.remaining() <= 0;
    const keysExhausted = !preserveRoute && !nextFailover && rateLimited && !noChannel && keys.rotatable && keys.coolingLeft(mkey(modelName)) > 0;
    if (channelExhausted && modelName) {
      const cdMs = forcedModel || preserveRoute ? 0 : modelCooldown.fail(mkey(modelName), cooldownToken, {
        errorOrigin: out.errorOrigin,
        upstreamHttpStatus: out.upstreamHttpStatus,
        message: summarizeErrorText(out.upstreamError?.message || out.semanticErrorText || out.errorText),
      });
      const alt = fallbackCandidates(modelName)[0];
      if (alt && !timeExhausted && retryBudget.remaining() >= minimumRetryMsFor(alt)) {
        log.warn(id, '本次渠道尝试失败，按配置尝试备用模型', {
          from: modelName,
          to: alt,
          tries: channelFails,
          cooldown: `${Math.round(cdMs / 1000)}s`,
        });
        setModel(alt);
        channelFails = 0;
        maxAttempts += cfg.retry.channelMaxAttempts; // 备用模型给一份独立预算
        rotated = true;
        rotateReason = 'fallback';
        stats.fallbacks++;
        continue;
      }
      log.warn(id, preserveRoute ? '绑定路由不可用，保留加密历史的原 key 和会话' : forcedModel ? '固定模型本次尝试均失败，后续请求仍尝试同一模型' : modelCooldown.baseMs <= 0 ? '本次上游重试结束，未设置模型冷却' : cdMs > 0 ? '上游连续不可用，当前模型冷却中' : '上游请求失败，旧轮次结果不再延长模型冷却', {
        model: modelName,
        tries: channelFails,
        cooldown: cdMs ? `${Math.round(cdMs / 1000)}s` : undefined,
        retryAt: modelCooldown.snapshot(mkey(modelName))?.retryAt,
        fallback: Array.isArray(fallbackList) && fallbackList.length ? '已用尽' : '未配置',
        hint: forcedModel
          ? `保持 ${forcedModel}，等上游恢复后重试；不会尝试其他模型`
          : '本次上游未能提供服务；不能据此确定配额耗尽或所有渠道掉线',
      });
    }
    const retryable = shouldRetry(out);
    if (attempts >= maxAttempts || netExhausted || zombieExhausted || channelExhausted || rateExhausted || timeExhausted || keysExhausted || !retryable || breakerOpen()) {
      log.warn(id, '停止重试，向客户端返回本次失败', {
        ...retryBudget.fields(), ...failureFields(out),
        reason: out.noRetry ? '请求总等待预算已用尽'
          : !retryable ? '本次错误不重试'
          : timeExhausted ? (Date.now() >= deadlineAt ? '请求总等待预算已用尽' : '内部重试预算已用尽')
          : netExhausted ? '网络故障尝试次数已用尽' : zombieExhausted ? '首事件超时尝试次数已用尽'
          : keysExhausted ? '可用 key 已用尽' : rateExhausted ? '限流尝试次数已用尽'
          : attempts >= maxAttempts ? '尝试次数已用尽' : channelExhausted ? '渠道尝试次数已用尽'
          : '网络熔断已开启',
        attempts,
        errorStatus: out.errorStatus,
      });
      stats.total++;
      stats.failed++;
      finishFail(res, out, { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }

    const switchingToFreshKey = !!nextFailover && !startingNewConcurrencyRound;
    const minimumRetryMs = Math.max(minimumRetryMsFor(modelName), nextFailover
      ? Math.min(cfg.retry.sessionConcurrencyMinAttemptMs, firstEventTimeoutMs) : 0);
    const baseBackoff = switchingToFreshKey
      ? Math.min(backoffMs(attempts), cfg.retry.channelDelayMs || 400)
      : channelFail && !keepUnavailableRoute && !preserveRoute && out.retryAfterMs == null
        ? Math.min(backoffMs(attempts), cfg.retry.channelDelayMs || 400)
        : backoffMs(startingNewConcurrencyRound ? concurrencyRound : attempts, out.retryAfterMs);
    // 渠道并发会话上限时略拉长退避，等待并行请求释放槽位；同轮切到全新备用 Key 时直接短等重试；
    // 全部 Key 试完一轮进入新一轮时，随轮次拉长退避（如 2.1s → 4.2s）等待上游槽位释放。
    const concurrencyFloor = out.sessionConcurrencyLimit && !switchingToFreshKey && out.retryAfterMs == null
      ? Math.min(cfg.retry.maxDelayMs, Math.round(cfg.retry.baseDelayMs * 3 * (startingNewConcurrencyRound ? concurrencyRound - 1 : 1)))
      : 0;
    const candidateCooling = nextFailover
      ? nextFailover.pool.coolingFor(nextFailover.entry, mkey(modelName))
      : keyCoolingLeft();
    const delay = Math.max(baseBackoff, concurrencyFloor, switchingToFreshKey ? 0 : candidateCooling);
    if (Date.now() + delay + minimumRetryMs >= deadlineAt) {
      log.warn(id, '请求剩余时间不足以完成等待和重试，返回本次失败', {
        ...retryBudget.fields(), ...failureFields(out), waitMs: delay, minimumMs: minimumRetryMs, attempts,
      });
      stats.total++;
      stats.failed++;
      finishFail(res, { ...out, noRetry: true }, { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }
    if (delay >= retryBudget.remaining()) {
      log.warn(id, '上游要求的等待超出重试预算，立即返回错误并保留 Retry-After', {
        ...retryBudget.fields(), ...failureFields(out),
        waitMs: delay,
        budgetMs: retryBudgetMs,
      });
      stats.total++;
      stats.failed++;
      finishFail(res, out, { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }
    const remainingRetryMs = retryBudget.remaining() - delay;
    if (upstreamRequestSent && remainingRetryMs < minimumRetryMs) {
      log.warn(id, nextFailover ? '剩余重试时间不足以等待备用 Key 首字，保留当前上游错误'
        : '剩余重试时间不足以等待 Claude 首字，返回当前上游错误', {
        ...retryBudget.fields(), ...failureFields(out),
        remainingMs: Math.max(0, Math.round(remainingRetryMs)),
        minimumMs: Math.round(minimumRetryMs),
        errorStatus: out.errorStatus,
        attempts,
      });
      stats.total++;
      stats.failed++;
      finishFail(res, out, { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth });
      return;
    }

    // 决定重试方式
    // Record this failure without extrapolating account or model availability.
    // 记录真实失败仅用于诊断，不作为后续请求的预检拦截依据。
    if (noChannel) probeCache.set(modelName, { ok: false, status: out.status || 0, at: Date.now() });
    if (rateLimited) {
      if (out.errorStatus === 429 && isRateLimit(out)) stats.retry429++;
      const label = keepUnavailableRoute ? 'Claude 上游暂不可用，保持路由重试' : preserveRoute && !nextFailover
        ? '加密或引用历史绑定上游，保持原 key 和会话等待恢复'
        : noChannel
        ? '本次上游渠道请求失败，按网关配置重试'
        : channelFail && !isRateLimit(out)
          ? '本次渠道请求失败，准备重试'
          : '上游限流，准备重试';
      log.warn(id, label, {
        session: short(sessionId),
        key: keyEntry ? keyEntry.label : undefined,
        model: modelName,
      });
    }

    // 仅在 session_concurrency_limit 且开启跨池兜底时，按序切到尚未尝试（且负载最低）的备用 Key，保持原会话不变。
    if (nextFailover) {
      failoverCandidate = nextFailover;
      releaseReservedKey = claimKeyInflight(nextFailover.entry);
      log.warn(id, startingNewConcurrencyRound
        ? '所有候选 Key 均遇渠道并发受限，等待槽位释放后开启新一轮重试'
        : nextFailover.crossPool
          ? '渠道并发会话受限，临时跨池切换 API Key 重试'
          : '渠道并发会话受限，切换同池备用 API Key 重试', {
        from: keyEntry ? keyEntry.label : undefined,
        to: nextFailover.entry.label,
        fromPool: keyProtocol,
        crossPoolFailover: nextFailover.crossPool || undefined,
        round: maxConcurrencyRounds > 1 ? `${concurrencyRound}/${maxConcurrencyRounds}` : undefined,
        model: modelName,
        session: short(sessionId),
        preserveRoute: preserveRoute || undefined,
      });
    } else if (!preserveRoute && !keepUnavailableRoute && rateLimited && keyEntry) {
      const modelKey = mkey(modelName);
      if (noChannel) {
        const next = keys.rotateAway(keyEntry);
        log.warn(id, next ? '按配置选择下一把 Key，恢复效果尚未确认' : '保留当前 Key 重试，未设置推断性冷却', {
          from: keyEntry.label,
          to: next ? next.label : '(无其它 key)',
          model: modelName,
          status: out.status,
        });
      } else {
        const cooldownMs = keys.coolingFor(keyEntry, modelKey);
        const next = keys.peekNext(keyEntry, modelKey);
        if (next) {
          log.warn(id, '准备使用下一把 API Key 候选', {
            from: keyEntry.label,
            to: next.label,
            model: modelName,
            cooldown: cooldownMs > 0 ? `${Math.ceil(cooldownMs / 1000)}s` : undefined,
          });
        } else if (cooldownMs > 0 && keys.size > 1) {
          log.warn(id, '所有 API Key 在该模型上都在冷却', {
            keys: keys.labels().join(','),
            model: modelName,
            wait: `${Math.ceil(keys.coolingLeft(modelKey) / 1000)}s`,
          });
        } else if (cooldownMs > 0) {
          log.warn(id, '按上游等待时间冷却 API Key', {
            key: keyEntry.label,
            model: modelName,
            cooldown: `${Math.ceil(cooldownMs / 1000)}s`,
          });
        }
      }
    }
    if (out.kind === 'stream-timeout') stats.zombieRetries++;

    // 只有"换号可能有用"的失败才换会话；纯网络/TLS 故障换号没用，只会拖慢。
    // Claude 大上下文换号 = 缓存全失效、重新 prefill，只会更慢，所以僵尸不换号。
    // 同 key 遇到 session_concurrency_limit 或启用并发限流切 Key 时保持原会话 ID，避免新建槽位并保护续聊上下文。
    const willSwitchKey = !preserveRoute && !keepUnavailableRoute && keys.rotatable &&
      !!keyEntry && keys.entries[keys.cursor]?.id !== keyEntry.id;
    const rotateUseful = (rateLimited && !(out.sessionConcurrencyLimit && (!willSwitchKey || !!nextFailover))) ||
      (out.kind === 'stream-timeout' && !isAnth);
    rotated =
      sessionTransport && !preserveRoute && !keepUnavailableRoute && cfg.retry.rotateSession && (rotateUseful || (out.kind === 'network' && cfg.retry.rotateOnNetworkError));
    rotateReason = channelFail ? 'channel' : out.kind === 'stream-timeout' ? 'zombie' : out.kind;

    // 换路由时可短等；保持原路由则指数退避，有 Retry-After 时遵守上游等待时间。
    stats.retries++;
    log.warn(id, `第 ${attempts} 次尝试失败，${delay}ms 后重试`, {
      ...retryBudget.fields(), ...failureFields(out),
      kind: out.kind,
      status: out.status,
      next: `${attempts + 1}/${maxAttempts}`,
      rotate: rotated ? 'yes' : 'no',
      preserveRoute: preserveRoute || undefined,
    });
    if (!await waitForRetry(delay, res)) {
      stats.clientClosed++;
      return;
    }
  }

  // 次数用尽（含剥离重试吃掉次数的情况）
  stats.total++;
  stats.failed++;
  finishFail(
    res,
    lastFail || { kind: 'exhausted', status: 502, errorText: '重试次数已用尽' },
    { id, attempts, attemptLog, startedAt, summary, sessionId, clientSession, dumpReq, isAnth }
  );
  } finally {
    if (releaseAttemptKey) { releaseAttemptKey(); releaseAttemptKey = null; }
    if (releaseReservedKey) { releaseReservedKey(); releaseReservedKey = null; }
    cancelKeepaliveTimer();
    res.removeListener('close', cancelKeepaliveTimer);
  }
}

function failureFields(out) {
  return {
    ...out.modelRoute,
    ...out.transport,
    failureFromPreviousRequest: out.failureFromPreviousRequest || undefined,
    errorOrigin: out.errorOrigin || (out.kind === 'network' ? 'transport' : 'upstream'),
    upstreamHttpStatus: out.upstreamHttpStatus ?? null,
    upstreamHttpReceived: out.upstreamHttpStatus != null,
    gatewayStatus: out.errorStatus || (out.status >= 400 ? out.status : out.kind === 'stream-timeout' ? 504 : 502),
    statusOrigin: out.statusOrigin || (out.status >= 400 ? 'upstream-http' : 'gateway-protocol-adaptation'),
    attemptLimitOrigin: 'gateway-config',
    transportCode: out.code,
    keyPool: out.keyProtocol,
    key: out.keyLabel,
    upstreamErrorCode: out.upstreamError?.code,
    previousUpstreamHttpStatus: out.previousUpstreamHttpStatus,
    previousUpstreamErrorStatus: out.previousUpstreamErrorStatus,
    previousUpstreamErrorCode: out.previousUpstreamErrorCode,
    previousUpstreamError: out.previousUpstreamError,
    routingHint: out.routingHint,
    upstreamBodyBytes: out.upstreamBodyBytes,
    upstreamContentType: out.upstreamContentType,
    upstreamContentEncoding: out.upstreamContentEncoding,
    emptyStream: out.emptyStream,
  };
}

function upstreamFailureHistory(entry) {
  const last = entry?.lastUpstreamFailure;
  if (!last || !entry.upstreamFailureCount) return {};
  let detail = last.errorText;
  try {
    const parsed = JSON.parse(detail);
    detail = parsed?.error?.message || parsed?.message || detail;
  } catch { /* Keep the bounded original text for non-JSON upstream errors. */ }
  return { upstreamFailureCount: entry.upstreamFailureCount,
    lastUpstreamHttpStatus: last.upstreamHttpStatus, lastUpstreamError: summarizeErrorText(detail) };
}

function logAttemptFailure(id, attemptNo, out, maxAttempts) {
  const cap = maxAttempts || cfg.retry.maxAttempts;
  const head = {
    ...failureFields(out),
    errorOrigin: out.errorOrigin || (out.kind === 'network' ? 'transport' : 'upstream'),
    timeoutPhase: out.timeoutPhase,
    attempt: `${attemptNo}/${cap}`,
    kind: out.kind,
    status: out.status,
    errorStatus: out.errorStatus !== out.status ? out.errorStatus : undefined,
    attemptMs: out.elapsedMs,
    upstreamHeadersMs: out.upstreamHeadersMs,
    bodyBytes: out.bodyBytes,
    previousBodyBytes: out.previousBodyBytes,
    previousFirstEventMs: out.previousFirstEventMs,
    previousContextTokens: out.previousContextTokens,
  };
  if (out.rateLimited) {
    Object.assign(head, out.rateLimitInfo || {});
    head.quotaRegion = out.quotaRegion;
    head.retryAfterMs = out.retryAfterMs;
    head.previousCachedInputTokens = out.previousCachedInputTokens;
    if (out.tokenRateLimited && !(out.rateLimitInfo && out.rateLimitInfo.tpmLimit !== undefined)) head.tpmLimit = 'not-provided';
  }
  // 还会重试的用 warn，最终失败的才用 error
  const level = attemptNo < cap && shouldRetry(out) ? 'warn' : 'error';
  if (out.headers) Object.assign(head, channelInfo(out.headers));
  log[level](id, head.errorOrigin === 'gateway' ? '网关主动终止请求' : head.errorOrigin === 'transport' ? '上游连接异常，网关映射错误状态' : '上游请求失败', Object.assign(head, { msg: summarizeErrorText(out.errorText) }));
  if (out.errorText && out.errorText.length > 200) {
    log.block(id, `上游错误详情 (${out.kind} ${out.status || ''})`, out.errorText);
  }
}

// ---------------------------------------------------------------- 响应写出

function serviceTierFields(ctx, serviceTier) {
  if (ctx.summary.requestedServiceTier === undefined) return {};
  return {
    requestedServiceTier: ctx.summary.requestedServiceTier,
    serviceTierSource: ctx.summary.serviceTierSource,
    upstreamServiceTier: typeof serviceTier === 'string' && serviceTier ? serviceTier : 'unknown',
  };
}

function pipeStream(res, out, ctx) {
  const up = out.upstreamRes;
  const monitor = out.monitor;
  const alias = streamAlias();
  const forward = (chunk) => {
    const data = alias.push(chunk);
    if (data.length && !res.write(data)) up.pause();
  };
  const resume = () => up.resume();
  res.on('drain', resume);
  if (!res.headersSent) res.writeHead(out.status || 200, respHeaders(out.headers));
  for (const chunk of out.prefix || []) forward(chunk);
  let idleTimer = null;
  let postTerminalTimer = null;
  let postTerminalFired = false;
  let finished = false;
  // 已经开始向客户端推字节之后，上游才报的错（例如 japaneast 的 token 限额）
  let midStreamError = null;
  let errorGraceTimer = null;
  let transportError = null;
  let lastUpstreamDataAt = Date.now();

  /**
   * 上游没给终止事件就断开时，必须让客户端"知道这轮失败了"。
   * 直接 res.end() 的话，客户端只看到流停了 —— Codex 会把这半截输出当成完整回答，
   * 还会把残缺的 reasoning 条目写进会话历史，下一轮再发上来就变成 400 invalid_encrypted_content。
   */
  const notifyFailure = (detail, upstreamError, errorStatus = 502) => {
    if (res.writableEnded) return;
    const path = String((ctx.summary && ctx.summary.path) || '');
    try {
      if (ctx.isAnth) {
        res.write(
          `event: error\ndata: ${JSON.stringify({ type: 'error', error: upstreamError || { type: 'api_error', message: detail } })}\n\n`
        );
      } else if (/\/responses(\/|$)/.test(path)) {
        res.write(
          `event: response.failed\ndata: ${JSON.stringify({
            type: 'response.failed',
            response: {
              id: (monitor && monitor.responseId) || 'resp_gateway_truncated',
              status: 'failed',
              error: upstreamError || { code: 'stream_truncated', message: detail },
            },
          })}\n\n`
        );
      } else if (ctx.isGemini) {
        res.write(
          `data: ${JSON.stringify(G.errorPayload(errorStatus, upstreamError ? JSON.stringify({ error: upstreamError }) : detail, {
            errorOrigin: 'upstream',
            upstreamHttpStatus: out.status || 200,
            statusOrigin: 'gateway-protocol-adaptation',
          }))}\n\n`
        );
      } else {
        res.write(`data: ${JSON.stringify({ error: upstreamError || { type: 'stream_truncated', message: detail } })}\n\n`);
      }
    } catch {
      /* 客户端已经走了就算了 */
    }
    res.end();
  };

  const finish = (reason) => {
    if (finished) return;
    const streamEndReason = reason;
    finished = true;
    if (typeof ctx.releaseKey === 'function') ctx.releaseKey();
    if (idleTimer) clearTimeout(idleTimer);
    if (postTerminalTimer) clearTimeout(postTerminalTimer);
    if (errorGraceTimer) clearTimeout(errorGraceTimer);
    const s = monitor.summary();
    const dur = Date.now() - ctx.startedAt;

    // 断流：连接结束了，但上游始终没发终止事件（response.completed / message_stop）。
    // 这跟"正常结束"是两回事，不能混着记 —— 之前一律记成 completed，所以日志看起来一切正常，
    // 而 Codex 那边是"输出一半就断了"。
    const upstreamFailed = !!(monitor.error || monitor.failedEvent);
    const upstreamFailure = upstreamFailed ? classifyFailure({ status: out.status || 200, headers: out.headers, monitor }) : null;
    const failed = reason !== 'client-closed' && (upstreamFailed || monitor.truncated);
    const truncated = failed && !upstreamFailed && monitor.truncated;
    const streamFailureFields = failed ? {
      failed: true,
      errorOrigin: upstreamFailed ? 'upstream' : streamEndReason === 'idle-timeout' ? 'gateway' : transportError ? 'transport' : 'upstream',
      upstreamHttpStatus: out.status || 200,
      errorStatus: upstreamFailure?.status || 502,
      statusOrigin: upstreamFailure?.statusOrigin || 'gateway-protocol-adaptation',
      upstreamError: upstreamFailure?.error || undefined,
      upstreamErrorCode: upstreamFailure?.error?.code,
      error: upstreamFailure ? summarizeErrorText(upstreamFailure.text) : '上游流结束但没有终止事件',
    } : {};
    if (reason !== 'client-closed' && !failed) {
      requestBudgets.success(requestPolicies.get(res)?.entry);
    }
    if (failed) {
      reason = upstreamFailed ? 'failed' : 'truncated';
      if (truncated) stats.truncated++;
      // 这条流在推流前已经算过 ok，这里纠正过来
      if (stats.ok > 0) stats.ok--;
      stats.failed++;
    }
    if (out.ttftMs != null) {
      stats.ttftMs.push(out.ttftMs);
      if (stats.ttftMs.length > 200) stats.ttftMs.shift();
    }

    // 这一轮是不是"只调工具、没写话"？这是最常见的情况，不是异常。
    // Anthropic 用 stop_reason=tool_use，OpenAI 用 tool_calls；两种都可能一个正文字符都没有。
    // Codex 的自定义工具（freeform）走 custom_tool_call_input，也算工具调用。
    const toolTurn =
      /tool_use|tool_calls/.test(String(s.stopReason || '')) ||
      s.toolJsonChars > 0 ||
      s.customToolChars > 0 ||
      /tool_use|tool_call/.test(String(s.blocks || ''));

    // 断流优先判：这种情况下"没有正文/没有工具"都是结果，不是原因，
    // 落到下面的压缩/思考分支只会把原因说偏。
    if (failed && upstreamFailed) {
      log.error(ctx.id, '上游明确返回失败事件，保留原错误', {
        ...streamFailureFields, terminal: monitor.terminalType, events: s.events,
        streamEndReason: 'upstream-error-event', dur: `${(dur / 1000).toFixed(1)}s`,
      });
    } else if (truncated) {
      log.error(ctx.id, '上游中途断流：没发终止事件就关连接，客户端看到的就是"输出一半就断了"', {
        events: s.events,
        lastEvent: s.lastEvent,
        textChars: s.textChars,
        reasoningChars: s.reasoningChars,
        toolChars: s.toolJsonChars + (s.customToolChars || 0),
        outputTokens: s.outputTokens,
        dur: `${(dur / 1000).toFixed(1)}s`,
        upstreamError: midStreamError ? summarizeErrorText(JSON.stringify(midStreamError)) : undefined,
        streamEndReason,
        transportError: transportError || undefined,
        lastUpstreamDataAgoMs: Date.now() - lastUpstreamDataAt,
        streamIdleTimeoutMs: cfg.timeout.idleMs,
        cause: midStreamError
          ? '上游在推流途中发送了错误事件，详见 upstreamError；已推送内容无法自动重放'
          : streamEndReason === 'idle-timeout'
            ? '网关检测到推流空闲超过 timeout.idleMs，主动结束连接'
            : '未收到终止事件且传输已结束；仅凭断流无法确认限流或渠道故障',
        do: '已向客户端补发失败事件（response.failed / error）；若重试仍在相近时长断流，应检查代理、中转和模型后端的时限',
      });
    } else if (ctx.isCompact) {
      logCompaction(ctx, s);
    } else if (s.textChars === 0 && s.reasoningChars > 2000 && !toolTurn) {
      // 整条流只有 thinking、没有正文：不是网关的问题，是模型的思考预算被拉满了
      log.warn(ctx.id, '整条流只有思考没有正文（思考预算过大，客户端会一直显示"思考中"）', {
        reasoningChars: s.reasoningChars,
        dur: `${(dur / 1000).toFixed(1)}s`,
        stopReason: s.stopReason,
        types: monitor.topTypes(),
      });
    } else if (s.textChars === 0 && toolTurn) {
      // 正常路径：模型直接发起工具调用。打 debug 就行，不然每次工具调用都刷一行
      log.debug(ctx.id, '本轮只有工具调用，无正文（正常）', {
        toolJson: `${Math.round(s.toolJsonChars / 1024)}KB`,
        stopReason: s.stopReason,
        blocks: s.blocks,
        outputTokens: s.outputTokens,
      });
    } else if (s.textChars === 0 && s.outputTokens > 0) {
      // 有输出 token 却一个正文字符都没统计到，而且既不是思考也不是工具 ——
      // 说明上游的 SSE 结构我们还没认出来，打一行直方图留证
      log.warn(ctx.id, '未统计到正文字符（上游 SSE 结构非标准，需要对照直方图）', {
        outputTokens: s.outputTokens,
        stopReason: s.stopReason,
        blocks: s.blocks,
        toolJsonChars: s.toolJsonChars,
        types: monitor.topTypes(),
      });
    }
    // 缓存未命中是延迟线索，不能据此排除上游排队/路由问题。
    if (s.cacheWrite && !s.cacheRead) {
      log.debug(ctx.id, '本次缓存未命中', { cacheWrite: s.cacheWrite });
    }
    const usageFields = observeUsage(ctx, s, out.ttftMs);
    log.info(ctx.id, `← 流结束 ${reason}`, Object.assign({}, s, {
      ...ctx.modelRoute,
      ...serviceTierFields(ctx, s.serviceTier),
      ...streamFailureFields,
      ...out.transport,
      transportPhase: reason === 'client-closed' ? 'client-closed'
        : failed ? 'stream-failed' : 'completed',
      firstContentMs: monitor.firstContentAt ? monitor.firstContentAt - out.sentAt : undefined,
      terminalMs: monitor.terminalAt ? monitor.terminalAt - out.sentAt : undefined,
      terminalToFinishMs: monitor.terminalAt ? Date.now() - monitor.terminalAt : undefined,
      attempt: `${ctx.attempts}`,
      dur: `${(dur / 1000).toFixed(1)}s`,
      ttft: out.ttftMs != null ? `${(out.ttftMs / 1000).toFixed(2)}s` : '-',
      session: short(ctx.sessionId),
      streamEndReason: failed ? upstreamFailed ? 'upstream-error-event' : streamEndReason : undefined,
      lastUpstreamDataAgoMs: Date.now() - lastUpstreamDataAt,
      streamIdleTimeoutMs: cfg.timeout.idleMs,
      ...usageFields,
    }));
    checkReasoning(ctx.id, ctx.summary.effort, s.effort, s.reasoningTokens);
    record({
      ...ctx.modelRoute,
      ...serviceTierFields(ctx, s.serviceTier),
      ...streamFailureFields,
      id: ctx.id,
      at: new Date().toISOString(),
      path: ctx.summary.path,
      model: ctx.summary.model,
      stream: true,
      attempts: ctx.attempts,
      attemptLog: ctx.attemptLog,
      status: out.status,
      ttftMs: out.ttftMs,
      upstreamHeadersMs: out.upstreamHeadersMs,
      rateLimitInfo: out.rateLimitInfo,
      durationMs: dur,
      usage: s,
      ...usageFields,
      session: ctx.sessionId,
    });

    res.removeListener('drain', resume);
    res.removeListener('close', onResClose);
    up.removeListener('data', onUpData);
    up.removeListener('end', onUpEnd);
    up.removeListener('error', onUpError);
    const tail = alias.finish();
    if (tail.length && !res.destroyed && !res.writableEnded) res.write(tail);
    // 收尾：断流要明确告诉客户端这轮失败了，否则半截内容会被当成完整回答
    if (truncated) {
      const detail = midStreamError
        ? `上游在输出途中报错：${summarizeErrorText(JSON.stringify(midStreamError))}`
        : `上游在输出途中断开（已收到 ${s.events} 个事件，没有终止事件）`;
      notifyFailure(publicText(detail));
    } else if (failed && monitor.terminalType !== 'response.failed' &&
        !(ctx.isAnth && monitor.failedEvent?.type === 'error')) {
      notifyFailure(publicText(upstreamFailure?.error?.message || '上游在输出途中返回失败事件'),
        upstreamFailure?.error, upstreamFailure?.status || 502);
    } else if (!res.writableEnded) {
      res.end();
    }
    if (reason === 'completed') {
      releaseUpstream(up, postTerminalFired ? 0 : cfg.http.keepAliveDrainMs);
    } else {
      up.destroy();
    }
  };

  const onIdle = () => {
    log.error(ctx.id, '推流空闲超时，断开连接', { idleMs: cfg.timeout.idleMs });
    up.destroy(new Error('idle timeout'));
    finish('idle-timeout');
  };

  const arm = () => {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = null;
    // 0 disables the idle limit, consistent with response collection/body reads.
    if (cfg.timeout.idleMs > 0) idleTimer = setTimeout(onIdle, cfg.timeout.idleMs);
  };
  const armPostTerminal = () => {
    if (postTerminalTimer || finished) return;
    const waitMs = cfg.http.keepAliveDrainMs > 0 ? cfg.http.keepAliveDrainMs : 1500;
    postTerminalTimer = setTimeout(() => {
      postTerminalTimer = null;
      postTerminalFired = true;
      finish('completed');
    }, waitMs);
    postTerminalTimer.unref();
  };
  arm();

  const onUpData = (chunk) => {
    if (finished) return;
    forward(chunk);
    lastUpstreamDataAt = Date.now();
    monitor.feed(chunk); // 前缀已解析过，这里继续喂后续数据，用于统计
    arm();
    if (monitor.done) {
      queueMicrotask(() => finish('completed'));
    } else if (monitor.terminalType) {
      // 例如 Gemini finishReason 后可能还有后续 usageMetadata 块，等待自然 EOF 或短暂宽限
      armPostTerminal();
    }
    // 已经开始推流之后上游才报错（例如 japaneast 的 token 限额）：
    // 这时内容已经发了一半，整包重试会让客户端看到重复内容，只能把这轮判为失败。
    if (!midStreamError && monitor.error) {
      midStreamError = monitor.error;
      log.warn(ctx.id, '上游在推流途中返回失败事件', {
        msg: summarizeErrorText(JSON.stringify(midStreamError)),
      });
      // 上游已经明确报错；若不关连接，结束这条失败的流。
      if (monitor.terminalType !== 'response.failed') errorGraceTimer = setTimeout(() => {
        log.warn(ctx.id, '上游报错后连接仍未关闭，主动断开', { grace: '2s' });
        try {
          up.destroy();
        } catch {
          /* ignore */
        }
        finish('upstream-error-event');
      }, 2000);
    }
  };

  // 在响应结束前标记断流。
  const onUpEnd = () => finish(monitor.terminalType ? 'completed' : 'upstream-ended');
  const onUpError = (err) => {
    transportError = { message: err.message, code: err.code };
    if (finished) return;
    log.error(ctx.id, '上游流异常', { err: err.message, code: err.code });
    finish('upstream-error');
  };
  const onResClose = () => {
    if (!finished) {
      up.destroy();
      finish('client-closed');
    }
  };
  up.on('data', onUpData);
  up.on('end', onUpEnd);
  up.on('error', onUpError);
  res.on('close', onResClose);
  // The complete message can already be in the buffered prefix.
  if (monitor.done) finish('completed');
  else if (up.readableEnded) finish(monitor.terminalType ? 'completed' : 'upstream-ended');
  else if (res.destroyed || res.writableEnded) finish('client-closed');
  else {
    if (monitor.terminalType) armPostTerminal();
    if (!res.writableNeedDrain) up.resume();
  }
}

function finishGemini(res, out, ctx) {
  requestBudgets.success(requestPolicies.get(res)?.entry);
  const bridge = geminiStreams.get(res);
  geminiStreams.delete(res);
  const json = JSON.parse(publicBytes(out.body).toString('utf8'));
  const monitor = new SSEMonitor();
  monitor.feed(Buffer.from(`data: ${JSON.stringify(json)}\n\n`));
  const ttftMs = Date.now() - out.sentAt;
  const usage = monitor.summary();
  const usageFields = observeUsage(ctx, usage, ttftMs);
  log.info(ctx.id, '← Gemini 上游 JSON 已转为原生 SSE', {
    ...out.transport, attempt: ctx.attempts, upstreamPath: bridge.mode === 'generate-content' ? 'generateContent' : undefined,
    heartbeatCount: bridge.heartbeats, bytes: out.body.length,
    dur: `${((Date.now() - ctx.startedAt) / 1000).toFixed(1)}s`,
    ...usageFields, finishReason: json.candidates?.[0]?.finishReason || json.promptFeedback?.blockReason,
  });
  record({ ...ctx.modelRoute, id: ctx.id, at: new Date().toISOString(), path: ctx.summary.path,
    model: ctx.summary.model, stream: true, geminiMode: bridge.mode,
    attempts: ctx.attempts, attemptLog: ctx.attemptLog, status: out.status,
    durationMs: Date.now() - ctx.startedAt, upstreamHeadersMs: out.upstreamHeadersMs,
    usage, ...usageFields, session: ctx.sessionId });
  bridge.finish(json);
}

function finishJson(res, out, ctx) {
  requestBudgets.success(requestPolicies.get(res)?.entry);
  const raw = out.body || Buffer.alloc(0);
  const contentType = String(out.headers?.['content-type'] || '');
  const body = out.json || /text\/|json|xml|javascript/i.test(contentType) ? publicBytes(raw) : raw;
  const s = out.json && out.json.usage ? out.json.usage : {};
  const details = s.output_tokens_details || {};
  const dur = Date.now() - ctx.startedAt;
  const cacheFields = {};
  if (s.cache_read_input_tokens) cacheFields.cacheRead = s.cache_read_input_tokens;
  if (s.cache_creation_input_tokens) cacheFields.cacheWrite = s.cache_creation_input_tokens;
  const usageFields = observeUsage(ctx, { ...s, model: out.json && out.json.model }, out.ttftMs);
  log.info(
    ctx.id,
    '← 200 完成',
    Object.assign(
      {
        ...out.transport,
        ...serviceTierFields(ctx, out.json?.service_tier),
        attempt: `${ctx.attempts}`,
        bytes: body.length,
        firstContentMs: out.firstContentAt ? out.firstContentAt - out.sentAt : undefined,
        terminalMs: out.terminalAt ? out.terminalAt - out.sentAt : undefined,
        terminalToFinishMs: out.terminalAt ? Date.now() - out.terminalAt : undefined,
        dur: `${(dur / 1000).toFixed(1)}s`,
        input: s.input_tokens,
        output: s.output_tokens,
        requestKind: ctx.requestKind,
        stopReason: out.json && out.json.stop_reason,
        textChars: Array.isArray(out.json && out.json.content)
          ? out.json.content.reduce((n, b) => n + (b && b.type === 'text' && typeof b.text === 'string' ? b.text.length : 0), 0)
          : undefined,
        reasoning: details.reasoning_tokens,
        session: short(ctx.sessionId),
      },
      cacheFields,
      usageFields
    )
  );
  // 压缩请求是 streamify 拼回来的，走的是这条非流式路径 —— 这里同样要把"压没压成"说清楚
  if (ctx.isCompact) {
    let chars = 0;
    if (out.json && Array.isArray(out.json.content)) {
      for (const b of out.json.content) {
        if (b && b.type === 'text' && typeof b.text === 'string') chars += b.text.length;
      }
    }
    logCompaction(ctx, { textChars: chars, outputTokens: s.output_tokens,
      stopReason: out.json && out.json.stop_reason });
  }
  const effort = out.json && out.json.reasoning ? out.json.reasoning.effort : null;
  checkReasoning(ctx.id, ctx.summary.effort, effort, details.reasoning_tokens);
  record({
    ...ctx.modelRoute,
    ...serviceTierFields(ctx, out.json?.service_tier),
    id: ctx.id,
    at: new Date().toISOString(),
    path: ctx.summary.path,
    model: ctx.summary.model,
    stream: false,
    attempts: ctx.attempts,
    attemptLog: ctx.attemptLog,
    status: out.status,
    durationMs: dur,
    upstreamHeadersMs: out.upstreamHeadersMs,
    rateLimitInfo: out.rateLimitInfo,
    usage: s,
    ...usageFields,
    session: ctx.sessionId,
  });

  if (res.headersSent) return;
  const headers = respHeaders(out.headers);
  headers['content-length'] = String(body.length);
  headers['x-gateway-attempts'] = String(ctx.attempts);
  res.writeHead(out.status, headers);
  res.end(body);
}

function finishFail(res, out, ctx) {
  const policy = requestPolicies.get(res);
  let pause = out.pause;
  if (policy?.largeConversation && ctx.attempts > 0 && !out.failureFromPreviousRequest && !out.noRetry) {
    const unavailable = out.kind === 'status' && [429, 503].includes(out.upstreamHttpStatus) &&
      out.retryAfterMs == null && NO_CHANNEL_RE.test(out.semanticErrorText || out.errorText) && isNoChannel(out);
    pause = requestBudgets.finishLargePost(policy.entry, ctx.startedAt, unavailable, out);
  }
  const noRetry = !!pause || out.noRetry || (policy && Date.now() >= policy.deadlineAt);
  const recovery = requestBudgets.recovery(policy?.entry);
  if (out.requestBudgetInsufficient && policy?.entry && !recovery.requestBudgetExhausted) {
    Object.assign(recovery, { requestBudgetInsufficient: true, requestBudgetExhausted: false,
      retryAvailableAt: new Date(policy.entry.retryAvailableAt).toISOString(),
      cooldownRemainingMs: Math.max(0, policy.entry.retryAvailableAt - Date.now()) });
  }
  // Actual attempts are counted in the retry loop. Formatting or replaying a
  // stored failure must not count another upstream response.
  if (!out.failureFromPreviousRequest) requestBudgets.failure(policy?.entry, out, { recordAttempt: false });
  const history = upstreamFailureHistory(policy?.entry);
  const keys = keyPools.forProtocol(out.keyProtocol || (ctx.isAnth ? 'anthropic' : 'openai'));
  let status = out.errorStatus || out.status || 502;
  // 上游先回了 200 再断流，不能把 200 透给客户端
  if (status < 400) status = out.kind === 'stream-timeout' ? 504 : 502;
  stats.statuses[status] = (stats.statuses[status] || 0) + 1;

  let body;
  const headers = respHeaders(out.headers);
  headers['x-gateway-attempts'] = String(ctx.attempts);
  headers['x-gateway-error-origin'] = out.errorOrigin || (out.kind === 'network' ? 'transport' : 'upstream');
  headers['x-gateway-status-origin'] = out.statusOrigin || (out.status >= 400 ? 'upstream-http' : 'gateway-protocol-adaptation');
  if (noRetry) headers['x-should-retry'] = 'false';
  const wait = recovery.retryAvailableAt ? recovery : pause;
  if (wait) {
    headers['x-gateway-retry-at'] = wait.retryAvailableAt;
    headers['x-gateway-cooldown-ms'] = String(wait.cooldownRemainingMs);
  }
  if (policy?.entry) headers['x-gateway-request-fingerprint'] = policy.entry.key.slice(0, 16);
  if (status === 429 || status === 503) {
    const waitMs = Math.max(out.retryAfterMs || 0, modelCoolingLeft(out.modelKey), status === 429
      ? out.preserveRoute ? keys.coolingFor(keys.byId(out.keyId), out.modelKey) : keys.coolingLeft(out.modelKey)
      : 0);
    if (headers['retry-after'] !== undefined) {
      headers['x-gateway-retry-after-origin'] = 'upstream-response';
    } else if (waitMs > 0) {
      headers['retry-after'] = String(Math.ceil(waitMs / 1000));
      headers['x-gateway-retry-after-origin'] = waitMs === out.retryAfterMs ? 'upstream-response' : 'gateway-policy';
    }
  }

  let upstreamAnthError = null;
  if (ctx.isAnth && out.errorText) {
    try {
      const parsed = JSON.parse(out.errorText);
      if (parsed.type === 'error' && parsed.error && typeof parsed.error === 'object' && !Array.isArray(parsed.error)) {
        upstreamAnthError = parsed;
      }
    } catch { /* Malformed upstream bodies use the gateway error envelope. */ }
  }
  // 503 只能证明本次上游未能提供服务，不能证明整个分组无渠道。
  const anthNoChannel = !!ctx.isAnth && status === 503;
  const recoveryMessage = wait ? `请在 ${Math.ceil(wait.cooldownRemainingMs / 1000)} 秒后手动重试，重复请求不会延长冷却。` : '';
  const pauseMessage = pause ? `\n同一大请求连续 ${pause.unavailablePosts} 次 POST 遇到上游暂不可用。${recoveryMessage}` +
    (out.previousContextTokens ? ` 上一轮同类请求实测输入 ${out.previousContextTokens} tokens。` : '') +
    '也可用 /compact 缩短历史后再试。上下文是否超限仍待确认。' : '';
  const stopMessage = recovery.requestBudgetExhausted
    ? `\n同一请求的 ${Math.round(requestBudgets.maxElapsedMs / 1000)} 秒总等待预算已耗尽，本次自动重试已停止。${recoveryMessage}`
    : out.insufficientAttemptBudget
      ? `\n剩余时间不足以完成下一次尝试，本次自动重试已停止。${recoveryMessage}`
      : pause ? pauseMessage : noRetry ? '\n剩余时间不足以继续等待或重试，本次自动重试已停止。' : '';
  const historyMessage = history.upstreamFailureCount
    ? `\n同一请求已收到 ${history.upstreamFailureCount} 次上游 HTTP 错误，最近一次为 HTTP ${history.lastUpstreamHttpStatus}: ${history.lastUpstreamError}` : '';
  const failureContext = `${out.failureFromPreviousRequest ? '\n当前请求未转发，以上为此前失败原因。' : ''}${historyMessage}${stopMessage}`;
  const gatewayDetails = { code: out.kind, attempts: ctx.attempts, upstream: publicBase(cfg.upstream.baseUrl),
    ...failureFields(out), ...history, ...pause, ...recovery,
    errorOrigin: headers['x-gateway-error-origin'], timeoutPhase: out.timeoutPhase,
    insufficientAttemptBudget: out.insufficientAttemptBudget || undefined,
    retryable: noRetry ? false : undefined, protectionOrigin: 'gateway-config',
    previousContextTokens: out.previousContextTokens,
    previousCachedInputTokens: out.previousCachedInputTokens };

  const originalEnvelope = T.parseJSON(Buffer.from(out.errorText || ''));
  if (out.kind === 'status' && originalEnvelope && typeof originalEnvelope === 'object' && !Array.isArray(originalEnvelope)) {
    // An actual HTTP error must retain its complete upstream envelope. Do not
    // drop status/details or add defaults such as param:null or overloaded_error.
    body = Buffer.from(out.errorText);
    if (noRetry || pause || history.upstreamFailureCount || out.failureFromPreviousRequest) {
      const field = Object.hasOwn(originalEnvelope, 'gateway') ? 'gatewayDiagnostics' : 'gateway';
      body = Buffer.from(JSON.stringify({ ...originalEnvelope, [field]: gatewayDetails }));
    }
    headers['content-type'] = out.headers?.['content-type'] || 'application/json';
  } else if (out.upstreamError && !ctx.isAnth) {
    const err = out.upstreamError;
    body = Buffer.from(JSON.stringify(out.json || { error: err }));
    headers['content-type'] = 'application/json';
  } else if (out.errorText && out.kind === 'status' && (!anthNoChannel || pause) && (!ctx.isAnth || upstreamAnthError)) {
    if (ctx.isAnth && (noRetry || out.failureFromPreviousRequest || history.upstreamFailureCount > 1)) {
      // Preserve the upstream schema and error type while making the stop
      // reason visible in CLI clients that only display error.message.
      body = Buffer.from(JSON.stringify({ ...upstreamAnthError, error: { ...upstreamAnthError.error,
        message: `${upstreamAnthError.error.message || summarizeErrorText(out.errorText)}\n[any-gateway] ${failureContext.trimStart()}`,
        gateway: gatewayDetails } }));
      headers['content-type'] = 'application/json';
    } else {
      body = Buffer.from(out.errorText);
      headers['content-type'] = headers['content-type'] || 'application/json';
    }
  } else {
    const hint = anthNoChannel
      ? '本次上游返回 HTTP 503，暂时无法提供服务；仅凭该响应不能确定配额耗尽、分组配置错误或所有渠道掉线。'
      : upstreamHint(out);
    const detail = summarizeErrorText(out.errorText);
    const cause = pause && out.failureFromPreviousRequest ? '同一大请求处于重试冷却期' : out.errorOrigin === 'gateway'
      ? out.kind !== 'stream-timeout' ? '网关响应校验失败'
        : ['first-event', 'headers'].includes(out.timeoutPhase)
          ? out.upstreamHttpStatus == null ? '等待超时，未收到上游 HTTP 响应头' : '已收到上游响应头，但等待首个有效事件超时'
          : '网关等待响应超时'
      : out.kind === 'network' ? '上游连接失败' : '上游未能返回有效响应';
    const message = `[any-gateway] ${cause}: ${detail}${hint ? `\n提示: ${hint}` : ''}${failureContext}`;
    body = ctx.isAnth
      ? Buffer.from(
          JSON.stringify({
            type: 'error',
            error: {
              type: anthropicErrorType(status),
              message,
              gateway: gatewayDetails,
            },
          })
        )
      : Buffer.from(
          JSON.stringify({
            error: {
              message,
              type: 'gateway_error',
              code: out.kind,
              attempts: ctx.attempts,
              upstream: publicBase(cfg.upstream.baseUrl),
              gateway: gatewayDetails,
            },
          })
        );
    headers['content-type'] = 'application/json';
  }
  body = publicBytes(body);
  headers['content-length'] = String(body.length);
  delete headers['content-encoding'];

  log.error(ctx.id, '请求最终失败', {
    ...serviceTierFields(ctx, out.monitor?.serviceTier ?? out.json?.service_tier),
    ...policy?.fields(),
    ...history, ...pause, ...recovery,
    ...policy?.retryBudget?.fields(), ...failureFields(out), gatewayStatus: status,
    insufficientAttemptBudget: out.insufficientAttemptBudget || undefined,
    errorOrigin: headers['x-gateway-error-origin'], timeoutPhase: out.timeoutPhase,
    clientRetryCount: policy?.clientRetryCount, retryable: noRetry ? false : undefined,
    status,
    attempts: ctx.attempts,
    dur: `${((Date.now() - ctx.startedAt) / 1000).toFixed(1)}s`,
    session: short(ctx.sessionId),
    // Claude Code 拿到 overloaded_error 会显示成 "Repeated 529 Overloaded errors"，
    // 用户容易以为是本地配置错了。日志里点明一下，免得白折腾配置。
    clientSees: ctx.isAnth && status === 503 ? '529 Overloaded（overloaded_error）' : undefined,
  });

  record({
    ...out.modelRoute,
    ...serviceTierFields(ctx, out.monitor?.serviceTier ?? out.json?.service_tier),
    id: ctx.id,
    at: new Date().toISOString(),
    path: ctx.summary.path,
    model: ctx.summary.model,
    attempts: ctx.attempts,
    attemptLog: ctx.attemptLog,
    status,
    failed: true,
    error: summarizeErrorText(out.errorText),
    upstreamHttpStatus: out.upstreamHttpStatus ?? null,
    upstreamError: out.upstreamError || undefined,
    previousUpstreamHttpStatus: out.previousUpstreamHttpStatus,
    previousUpstreamErrorStatus: out.previousUpstreamErrorStatus,
    previousUpstreamErrorCode: out.previousUpstreamErrorCode,
    previousUpstreamError: out.previousUpstreamError,
    statusOrigin: headers['x-gateway-status-origin'],
    ...history,
    session: ctx.sessionId,
  });

  if (res.headersSent) {
    const bridge = geminiStreams.get(res);
    if (bridge) {
      bridge.fail(status, body.toString('utf8'), { errorOrigin: out.errorOrigin,
        upstreamHttpStatus: out.upstreamHttpStatus, upstreamErrorCode: out.upstreamError?.code,
        statusOrigin: out.statusOrigin, retryAfterMs: out.retryAfterMs,
        upstreamRetryHeaders: Object.fromEntries(Object.entries(out.headers || {}).filter(([name]) =>
          /^(retry-after(?:-ms)?|x-ms-retry-after-ms|x-ratelimit-.+|x-oneapi-request-id|x-request-id)$/i.test(name))) });
      return;
    }
    res.end();
    return;
  }
  res.writeHead(status, headers);
  res.end(body);
}

function anthropicErrorType(status) {
  if (status === 429) return 'rate_limit_error';
  if (status === 503 || status === 529) return 'overloaded_error';
  if (status === 401 || status === 403) return 'authentication_error';
  if (status === 404) return 'not_found_error';
  if (status >= 500) return 'api_error';
  return 'invalid_request_error';
}

function sendSynthetic(res, status, message, extra, isAnth) {
  if (res.headersSent) {
    const bridge = geminiStreams.get(res);
    if (bridge) {
      bridge.fail(status, publicText(JSON.stringify({ error: { message: `[any-gateway] ${message}`, ...extra } })),
        { errorOrigin: 'gateway', upstreamHttpStatus: null });
      return;
    }
    res.end();
    return;
  }
  const full = lastDiagnosis ? `${message}；${lastDiagnosis}` : message;
  if (extra && extra.attempts !== undefined) res.setHeader('x-gateway-attempts', String(extra.attempts));
  const payload = isAnth
    ? {
        type: 'error',
        error: Object.assign(
          { type: anthropicErrorType(status), message: `[any-gateway] ${full}` },
          extra || {}
        ),
      }
    : { error: Object.assign({ message: `[any-gateway] ${full}`, type: 'gateway_error' }, extra || {}) };
  const body = Buffer.from(publicText(JSON.stringify(payload)));
  res.writeHead(status, {
    'content-type': 'application/json',
    'content-length': String(body.length),
  });
  res.end(body);
}

function checkReasoning(id, requested, actual, reasoningTokens) {
  if (!cfg.reasoning.log) return;
  if (!requested && !actual) return;
  const reqTier = T.tierOf(requested);
  const actTier = T.tierOf(actual);
  if (cfg.reasoning.warnOnDowngrade && reqTier > 0 && actTier > 0 && actTier < reqTier) {
    log.warn(id, '思维强度被降级（疑似降智）', {
      requested: `${requested}(${T.tierName(reqTier)})`,
      actual: `${actual}(${T.tierName(actTier)})`,
      reasoningTokens,
    });
  } else if (actual) {
    log.info(id, '思维强度', { requested: requested || '-', actual, reasoningTokens });
  }
}

// ---------------------------------------------------------------- 客户端探测

// Claude Desktop / Claude Code（cc switch 那类工具）会用 HEAD /api/hello 探一下
// "这个地址到底是不是一个能用的服务"。转发到上游只会换回一个 404 ——
// 既刷日志，也可能让客户端把地址判定为不可用。本地直接答。
const HELLO_PATHS = new Set(['/api/hello', '/hello']);

function answerHello(req, res, url) {
  if (req.method === 'HEAD') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end();
  } else {
    const body = Buffer.from(
      JSON.stringify({ ok: true, service: 'any-gateway', upstream: publicBase(cfg.upstream.baseUrl) })
    );
    res.writeHead(200, { 'content-type': 'application/json', 'content-length': String(body.length) });
    res.end(body);
  }
  log.debug('hello', '客户端连通性探测，本地应答', { method: req.method, path: url.pathname });
}

// ---------------------------------------------------------------- 管理接口

function admin(req, res, url) {
  const send = (code, obj) => {
    const body = Buffer.from(publicText(JSON.stringify(obj, null, 2)));
    res.writeHead(code, { 'content-type': 'application/json', 'content-length': String(body.length) });
    res.end(body);
  };

  if (url.pathname === '/__gateway/health') {
    return send(200, {
      ok: !breakerOpen(),
      upstream: publicBase(cfg.upstream.baseUrl),
      model: cfg.model.force || cfg.model.default,
      defaultServiceTier: cfg.model.defaultServiceTier || 'unspecified',
      anthropicModel: T.forcedModel(cfg, true) || cfg.model.anthropicDefault,
      anthropicModelLocked: !!T.forcedModel(cfg, true),
      anthropicFallback: T.forcedModel(cfg, true) ? [] : cfg.model.anthropicFallback || [],
      anthropicPreflightEnabled: !T.forcedModel(cfg, true) && cfg.preflight.enabled === true,
      contextAdvice: { contextRatio: cfg.advise.contextRatio, hardContextRatio: cfg.advise.hardContextRatio,
        tokenWarnThreshold: cfg.advise.tokenWarnThreshold, desktopNotify: cfg.advise.desktopNotify,
        unknownWindow: 'no-capacity-warning', usageSource: 'current-upstream-response' },
      contextWindows: modelContexts.snapshot(),
      uptimeSec: Math.round((Date.now() - stats.startedAt) / 1000),
      sessions: sessions.snapshot(),
      keys: keyPools.snapshot(),
      keyRouting: cfg.upstream.keyRouting,
      clientKeyRouting: cfg.upstream.clientKeyRouting,
      antigravityKeyConfigured: !!cfg.upstream.antigravityApiKey,
      gemini: cfg.gemini,
      upstreamMetadataPolicy: 'reported-only',
      localProtectionOrigin: 'gateway-config',
      breaker: { open: breakerOpen(), until: breaker.openUntil || null },
      proxy: cfg.upstream.resolvedProxy || 'direct',
      streamIdleTimeoutMs: cfg.timeout.idleMs,
      keepAliveDrainMs: cfg.http.keepAliveDrainMs,
      modelCooldownMs: modelCooldown.baseMs,
      respectRetryAfter: cfg.retry.respectRetryAfter,
    });
  }
  if (url.pathname === '/__gateway/stats') {
    const ttft = stats.ttftMs;
    return send(200, {
      total: stats.total,
      ok: stats.ok,
      failed: stats.failed,
      attempts: stats.attempts,
      retries: stats.retries,
      retry429: stats.retry429,
      stripRetries: stats.stripRetries,
      zombieRetries: stats.zombieRetries,
      clientClosed: stats.clientClosed,
      truncated: stats.truncated,
      keySwitches: stats.keySwitches,
      fallbacks: stats.fallbacks,
      statuses: stats.statuses,
      avgTtftMs: ttft.length ? Math.round(ttft.reduce((a, b) => a + b, 0) / ttft.length) : null,
      sessions: sessions.snapshot(),
      keys: keyPools.snapshot(),
      keyRouting: cfg.upstream.keyRouting,
      clientKeyRouting: cfg.upstream.clientKeyRouting,
      antigravityKeyConfigured: !!cfg.upstream.antigravityApiKey,
      config: {
        gemini: cfg.gemini,
        upstream: publicBase(cfg.upstream.baseUrl),
        maxAttempts: cfg.retry.maxAttempts,
        rateLimitMaxAttempts: cfg.retry.rateLimitMaxAttempts,
        maxElapsedMs: cfg.retry.maxElapsedMs,
        networkRecoveryMs: cfg.retry.networkRecoveryMs,
        sameRequest: cfg.retry.sameRequest,
        collectMs: cfg.timeout.collectMs,
        auxiliaryMs: cfg.timeout.auxiliaryMs,
        clientGraceMs: cfg.timeout.clientGraceMs,
        sessionConcurrencyRecoveryMs: cfg.retry.sessionConcurrencyRecoveryMs,
        sessionConcurrencyMaxRounds: cfg.retry.sessionConcurrencyMaxRounds,
        encryptedContent400MaxRetries: cfg.retry.encryptedContent400MaxRetries,
        anthropicMinAttemptMs: cfg.retry.anthropicMinAttemptMs,
        anthropicRotateOnUnavailable: cfg.retry.anthropicRotateOnUnavailable,
        modelCooldownMs: modelCooldown.baseMs,
        respectRetryAfter: cfg.retry.respectRetryAfter,
        preserveEncryptedHistory: cfg.retry.preserveEncryptedHistory,
        rotateSession: cfg.retry.rotateSession,
        firstEventMs: cfg.timeout.firstEventMs,
        anthropicFirstEventMs: cfg.timeout.anthropicFirstEventMs,
        anthropicHeadersMs: cfg.timeout.anthropicHeadersMs,
        geminiFirstEventMs: cfg.timeout.geminiFirstEventMs,
        geminiHeadersMs: cfg.timeout.geminiHeadersMs,
        idleMs: cfg.timeout.idleMs,
        keepAliveDrainMs: cfg.http.keepAliveDrainMs,
        stripEncryptedOn400: cfg.compact.stripEncryptedOn400,
      },
    });
  }
  if (url.pathname === '/__gateway/recent') {
    const n = Number(url.searchParams.get('n') || 20);
    return send(200, recent.slice(-n));
  }
  if (url.pathname === '/__gateway/rotate') {
    const s = url.searchParams.get('session') || '';
    const next = sessions.rotate(s, 'manual');
    return send(200, { ok: true, session: next });
  }
  if (url.pathname === '/__gateway/requests/reset') {
    if (req.method !== 'POST') return send(405, { error: '请使用 POST 重置指定请求预算' });
    const result = requestBudgets.reset(url.searchParams.get('fingerprint'));
    const { status, ...body } = result;
    if (result.ok) log.warn('admin', '手动重置单个请求预算', body);
    return send(status, body);
  }
  // 上游恢复了但网关还在"短期冷却"里快速失败时，手动解除，不用干等 5 分钟
  if (url.pathname === '/__gateway/reset') {
    const budgets = requestBudgets.entries.size;
    requestBudgets.clear();
    retryLatency.entries.clear();
    const models = modelCooldown.size;
    modelCooldown.clear();
    breaker.failures = 0;
    breaker.openUntil = 0;
    const keyCount = keyPools.resetAll();
    log.warn('admin', '手动清除冷却和请求预算（模型 / key / 熔断）', { models, keys: keyCount, budgets });
    return send(200, { ok: true, clearedModels: models, keys: keyCount, clearedRequestBudgets: budgets });
  }
  return send(404, { error: 'not found' });
}

// ---------------------------------------------------------------- 启动自检

function httpProbe(url, timeoutMs = 8000) {
  return new Promise((resolve, reject) => {
    const mod = url.startsWith('https:') ? require('https') : http;
    const req = mod.get(url, { agent: false, timeout: timeoutMs }, (res) => {
      const chunks = [];
      let size = 0;
      res.on('data', (c) => {
        if (size < 4096) {
          chunks.push(c);
          size += c.length;
        }
      });
      res.on('end', () =>
        resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString('utf8') })
      );
    });
    req.on('timeout', () => req.destroy(new Error('probe timeout')));
    req.on('error', reject);
  });
}

// 握手失败时探一下 80 端口，能识别出 Cloudflare 1001 这类"域名本身没了"的故障
function tcpCheck(port, timeoutMs = 500) {
  return new Promise((resolve) => {
    const socket = require('net').connect({ host: '127.0.0.1', port });
    const done = (ok) => {
      socket.destroy();
      resolve(ok);
    };
    socket.setTimeout(timeoutMs, () => done(false));
    socket.once('connect', () => done(true));
    socket.once('error', () => done(false));
  });
}

// 常见本地代理端口，用来在直连失败时给个"你机器上其实有代理"的提示
async function findLocalProxy() {
  for (const port of [7897, 7890, 10809, 10808, 1080, 8889, 8080]) {
    if (await tcpCheck(port)) return port;
  }
  return null;
}

async function diagnoseDomain() {
  const host = new URL(cfg.upstream.baseUrl).hostname;

  // 已经配了代理还失败：问题在代理链路，不要再去直连探测（结论会误导）
  if (cfg.upstream.resolvedProxy) {
    lastDiagnosis = `经代理 ${cfg.upstream.resolvedProxy} 仍连不上 ${host}，请检查 Clash 的规则/节点是否正常`;
    log.error('-', '代理链路不通', { proxy: cfg.upstream.resolvedProxy, host });
    return false;
  }

  try {
    const r = await httpProbe(`http://${host}/`);
    const m = /error code: (\d{3,4})/i.exec(r.body || '');
    if (m) {
      lastDiagnosis = `直连时 ${host} 在 CDN 侧不可用（Cloudflare error ${m[1]}），本地 DNS 解析结果可能是错的`;
      log.error('-', `直连上游域名在 CDN 侧不可用（Cloudflare error ${m[1]}）`, {
        host,
        http: r.status,
        server: r.headers && r.headers.server,
      });
      const port = await findLocalProxy();
      if (port) {
        lastDiagnosis += `；检测到本地 ${port} 端口有代理在跑，设置 "proxy": "http://127.0.0.1:${port}" 即可`;
        log.error('-', `检测到本地代理 127.0.0.1:${port}，直连不通时请走代理`, {
          配置: `"proxy": "http://127.0.0.1:${port}"`,
        });
      } else {
        log.error('-', '这是域名/源站侧的问题，去 AT 的公告/群里确认域名是否已更换');
      }
      return true;
    }
    if (r.status) {
      lastDiagnosis = `直连 ${host} 的 80 端口可访问，但 443 握手失败，通常需要走代理`;
      log.warn('-', '80 端口可访问但 443 握手失败，通常是需要走代理或被网络拦截', { host, http: r.status });
    }
  } catch (err) {
    log.debug('-', '域名诊断未能完成', { err: err.message });
  }
  return false;
}

async function preflight() {
  const startedAt = Date.now();
  const target = new URL(`${cfg.upstream.baseUrl}/models`);
  const headers = { accept: 'application/json', 'accept-encoding': 'identity' };
  if (cfg.upstream.apiKey) headers.authorization = `Bearer ${cfg.upstream.apiKey}`;
  const probeCfg = Object.assign({}, cfg, {
    timeout: Object.assign({}, cfg.timeout, { headersMs: 10000, firstEventMs: 10000 }),
  });

  const out = await attempt({
    cfg: probeCfg,
    target,
    method: 'GET',
    headers,
    body: null,
    expectStream: false,
    sentAt: startedAt,
    log,
    clientRes: null,
  });

  if (out.action === 'response' || out.action === 'ready') {
    if (out.action === 'response') modelContexts.ingest(out.json);
    log.info('-', '上游连通性检查通过', { status: out.status, ms: Date.now() - startedAt });
    breakerRecordOk();
    return true;
  }
  log.error('-', '上游连通性检查失败', {
    kind: out.kind,
    status: out.status,
    msg: summarizeErrorText(out.errorText),
  });
  if (cfg.startup.diagnose && isTLSFailure(out.errorText)) {
    const fatal = await diagnoseDomain();
    // 域名级故障不是等一会儿就能好的，直接熔断，别让第一个请求再白等
    if (fatal) breakerOpenNow();
  }
  return false;
}

// ---------------------------------------------------------------- 启动

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, 'http://127.0.0.1');
  } catch {
    res.writeHead(400).end('bad url');
    return;
  }
  if (url.pathname.startsWith('/__gateway/')) {
    admin(req, res, url);
    return;
  }
  if (HELLO_PATHS.has(url.pathname)) {
    answerHello(req, res, url);
    return;
  }
  proxy(req, res, url).catch((err) => {
    log.error('-', '未捕获异常', { err: err.message, stack: (err.stack || '').split('\n')[1] });
    if (!res.headersSent) {
      const body = Buffer.from(JSON.stringify({ error: { message: publicText(err.message), type: 'gateway_error' } }));
      res.writeHead(500, { 'content-type': 'application/json', 'content-length': String(body.length) });
      res.end(body);
    } else if (!res.writableEnded) {
      const bridge = geminiStreams.get(res);
      if (bridge) bridge.fail(500, publicText(err.message), { errorOrigin: 'gateway', upstreamHttpStatus: null });
      else res.end();
    }
  });
});

if (cfg._meta.args.probe) {
  cfg.upstream.baseUrl = cfg._meta.args.probe === 'AT' ? AT_BASE : String(cfg._meta.args.probe).replace(/\/+$/, '');
  process.stdout.write(`探测上游: ${publicBase(cfg.upstream.baseUrl)}\n`);
  preflight().then((ok) => {
    process.stdout.write(ok ? '结果: 可用\n' : '结果: 不可用\n');
    log.close();
    process.exit(ok ? 0 : 1);
  });
  return;
}

// 长连接：Codex 的流可能跑很久
server.requestTimeout = 0;
server.headersTimeout = 120000;
server.keepAliveTimeout = 65000;

if (cfg._meta.args.help) {
  process.stdout.write(
    [
      'Any Gateway —— Codex/ChatGPT 客户端 与 AT 之间的本地转发器',
      '',
      '用法: node gateway.js [选项]',
      '',
      '  -p, --port <n>           本地监听端口（默认 8787）',
      '      --host <addr>        监听地址（默认 127.0.0.1）',
      '  -u, --upstream <url>     上游 base（默认 AT）',
      '  -k, --key <key>          上游 API Key（默认读 config.json）',
      '  -m, --model <name>       兜底模型（默认 gpt-6-astra）',
      '      --log-dir <dir>      日志目录（默认 ./logs）',
      '      --max-attempts <n>   单次请求最多尝试次数（默认 6）',
      '      --first-event-ms <n> 首字超时（默认 120000）',
      '      --dump               把完整请求体落盘到 logs/dump',
      '      --no-retry           关闭重试',
      '      --debug              debug 级别日志',
      '  -c, --config <file>      指定配置文件',
      '      --probe <url>        探一下指定上游是否可用后退出（换域名时先试）',
      '      --check              只打印生效配置后退出',
      '',
      '环境变量: ANY_GATEWAY_UPSTREAM / ANY_GATEWAY_API_KEY / ANY_GATEWAY_PORT /',
      '          ANY_GATEWAY_PROXY / ANY_GATEWAY_LOG_DIR / ANY_GATEWAY_MODEL',
      '',
    ].join('\n')
  );
  process.exit(0);
}

if (cfg._meta.args.check) {
  process.stdout.write(
    JSON.stringify(
      {
        config: cfg._meta.configPath || '(默认值)',
        listen: `${cfg.listen.host}:${cfg.listen.port}`,
        upstream: publicBase(cfg.upstream.baseUrl),
        model: cfg.model.force || cfg.model.default,
        fallback: (cfg.model.fallback && cfg.model.fallback.length) ? cfg.model.fallback.join(' -> ') : '(未配置)',
        anthropicModel: T.forcedModel(cfg, true) || cfg.model.anthropicDefault,
        anthropicModelLocked: !!T.forcedModel(cfg, true),
        anthropicPreflightEnabled: !T.forcedModel(cfg, true) && cfg.preflight.enabled === true,
        anthropicFallback: (!T.forcedModel(cfg, true) && cfg.model.anthropicFallback && cfg.model.anthropicFallback.length)
          ? cfg.model.anthropicFallback.join(' -> ')
          : '(未配置)',
        apiKey: cfg.upstream.apiKey ? '已配置' : '未配置（透传客户端 Authorization）',
        keyPool: keys.size ? `${keys.size} 把 (${keys.labels().join(', ')})` : '(空)',
        keyRouting: cfg.upstream.keyRouting,
        clientKeyRouting: cfg.upstream.clientKeyRouting,
        sessionConcurrencyCrossPoolFailover: cfg.retry.sessionConcurrencyCrossPoolFailover,
        antigravityApiKey: cfg.upstream.antigravityApiKey ? keyPools.forProtocol('antigravity').labels()[0] : '(未填写)',
        proxy: cfg.upstream.resolvedProxy || '直连',
        geminiHeadersMs: cfg.timeout.geminiHeadersMs,
        geminiFirstEventMs: cfg.timeout.geminiFirstEventMs,
        streamIdleTimeoutMs: cfg.timeout.idleMs,
        modelCooldownMs: modelCooldown.baseMs,
        respectRetryAfter: cfg.retry.respectRetryAfter,
        logDir: cfg.log.dir,
      },
      null,
      2
    ) + '\n'
  );
  process.exit(0);
}

server.listen(cfg.listen.port, cfg.listen.host, () => {
  const addr = `${cfg.listen.host}:${cfg.listen.port}`;
  log.info('-', '网关已启动', {
    listen: addr,
    upstream: publicBase(cfg.upstream.baseUrl),
    model: cfg.model.force || cfg.model.default,
    defaultServiceTier: cfg.model.defaultServiceTier || 'unspecified',
    fallback: (cfg.model.fallback && cfg.model.fallback.length) ? cfg.model.fallback.join(' -> ') : '无',
    anthropicModel: T.forcedModel(cfg, true) || cfg.model.anthropicDefault,
    anthropicModelLocked: !!T.forcedModel(cfg, true),
    anthropicPreflightEnabled: !T.forcedModel(cfg, true) && cfg.preflight.enabled === true,
    anthropicFallback: (!T.forcedModel(cfg, true) && cfg.model.anthropicFallback && cfg.model.anthropicFallback.length)
      ? cfg.model.anthropicFallback.join(' -> ')
      : '无',
    attempts: cfg.retry.maxAttempts,
    rateLimitAttempts: cfg.retry.rateLimitMaxAttempts,
    retryBudget: `${cfg.retry.maxElapsedMs}ms`,
    localProtectionOrigin: 'gateway-config',
    networkRecovery: `${cfg.retry.networkRecoveryMs}ms`,
    sessionConcurrencyRecovery: `${cfg.retry.sessionConcurrencyRecoveryMs}ms`,
    sessionConcurrencyMaxRounds: cfg.retry.sessionConcurrencyMaxRounds,
    encryptedContent400MaxRetries: cfg.retry.encryptedContent400MaxRetries,
    preserveEncryptedHistory: cfg.retry.preserveEncryptedHistory,
    firstEvent: `${cfg.timeout.firstEventMs}ms`,
    anthropicFirstEvent: `${cfg.timeout.anthropicFirstEventMs}ms`,
    geminiFirstEvent: `${cfg.timeout.geminiFirstEventMs}ms`,
    streamIdleTimeout: cfg.timeout.idleMs > 0 ? `${cfg.timeout.idleMs}ms` : 'disabled',
    keys: keys.size > 1 ? `${keys.size} 把 (${keys.labels().join(', ')})` : keys.labels()[0] || '透传客户端',
    keyRouting: cfg.upstream.keyRouting,
    clientKeyRouting: cfg.upstream.clientKeyRouting,
    antigravityApiKey: cfg.upstream.antigravityApiKey ? keyPools.forProtocol('antigravity').labels()[0] : '未填写',
    proxy: cfg.upstream.resolvedProxy || '直连',
  });
  process.stdout.write(
    `\n  Codex / ChatGPT 客户端 base_url 请填:  http://${addr}/v1\n` +
      `  Claude Code / Claude CLI 环境变量:\n` +
      `    ANTHROPIC_BASE_URL   = http://${addr}\n` +
      `    ANTHROPIC_AUTH_TOKEN = ${cfg.upstream.apiKey ? '<同上游 key，由网关注入>' : '<上游 key>'}\n` +
      `    ANTHROPIC_MODEL      = ${T.forcedModel(cfg, true) || cfg.model.anthropicDefault}\n` +
      `  API Key: ${
        keyPools.isolated
          ? `按路由隔离：Claude ${cfg.upstream.keyRouting.anthropic.join(',') || '(未分配)'} 号，OpenAI ${cfg.upstream.keyRouting.openai.join(',') || '(未分配)'} 号` +
            (cfg.upstream.keyRouting.antigravity ? `，Antigravity ${cfg.upstream.keyRouting.antigravity.join(',') || '(未分配)'} 号` : '') +
            (cfg.retry.sessionConcurrencyCrossPoolFailover ? '；仅在 session_concurrency_limit 时允许临时跨池借用' : '；不跨池借用')
          : keys.size > 1
          ? `${keys.size} 把轮换 (${keys.labels().join(', ')})，纯文本 429 可换 key，加密历史保持原绑定`
          : cfg.upstream.apiKey
            ? `由网关注入 (${keys.labels()[0]})`
            : '使用客户端自带的'
      }\n` +
      (cfg.upstream.antigravityApiKey
        ? `  Antigravity API Key: 独立配置 (${keyPools.forProtocol('antigravity').labels().join(', ')})\n`
        : cfg.upstream.clientKeyRouting?.antigravity
        ? `  Antigravity API Key: 复用 ${cfg.upstream.clientKeyRouting.antigravity} 池 (${keyPools.forProtocol(cfg.upstream.clientKeyRouting.antigravity).labels().join(', ') || '未分配'})\n`
        : '') +
      `  健康检查: http://${addr}/__gateway/health\n\n`
  );
  if (cfg.startup.check) {
    preflight().catch((err) => log.debug('-', '启动自检异常', { err: err.message }));
  }
});

function shutdown(signal) {
  log.info('-', `收到 ${signal}，正在退出`);
  server.close(() => {
    log.close();
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('uncaughtException', (err) => {
  log.error('-', 'uncaughtException', { err: err.message });
});
process.on('unhandledRejection', (err) => {
  log.error('-', 'unhandledRejection', { err: err && err.message ? err.message : String(err) });
});
