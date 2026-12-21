'use strict';

/**
 * 请求体加工：
 *  - 模型兜底 / 强制改写
 *  - compaction 请求识别
 *  - 加密块剥离（参考 sub2api 的 sanitizeEncryptedReasoningInputItem）
 *  - 图片微损压缩
 *  - 思维强度解析与档位映射
 *  - 会话 ID 改写
 */

const crypto = require('crypto');

// 思维强度档位：AT 的映射规则 low->low，mid/high->high，xhigh/max->max
const TIER = { low: 1, minimal: 1, medium: 2, mid: 2, high: 2, xhigh: 3, max: 3 };

function tierOf(effort) {
  if (!effort) return 0;
  return TIER[String(effort).toLowerCase()] || 0;
}

function tierName(t) {
  return { 0: '-', 1: 'low', 2: 'high', 3: 'max' }[t] || '-';
}

function parseJSON(buf) {
  if (!buf || !buf.length) return null;
  try {
    return JSON.parse(buf.toString('utf8'));
  } catch {
    return null;
  }
}

function forcedModel(cfg, isAnthropic) {
  const model = cfg.model || {};
  return String((isAnthropic && model.anthropicForce) || model.force || '').trim();
}

function applyModel(body, cfg, isAnthropic) {
  if (!body || typeof body !== 'object') return body;
  const force = forcedModel(cfg, isAnthropic);
  if (force) {
    body.model = force;
    return body;
  }
  if (!body.model) {
    // 两种协议不能互相兜底：Claude 请求绝不能兜成 gpt-*
    const def = isAnthropic ? cfg.model.anthropicDefault : cfg.model.default;
    if (def) body.model = def;
    return body;
  }
  // 客户端硬编码的模型名（cc switch / Claude Desktop 常发 claude-opus-5 这种中转根本没有的名字），
  // 映射到上游真实存在的模型。只在 model.aliases 里显式配了才改写，绝不猜。
  const aliases = cfg.model && cfg.model.aliases;
  if (aliases && typeof aliases === 'object') {
    const target = aliases[body.model];
    if (target) body.model = String(target);
  }
  return body;
}

// ---------- 协议判定 ----------

/** Opaque Responses history cannot safely move to another account/route. */
function responseState(body) {
  const state = { encryptedItems: 0, encryptedSummaries: 0, reference: '', required: false };
  if (!body || typeof body !== 'object') return state;
  if (body.previous_response_id) state.reference = 'previous_response_id';
  else if (typeof body.conversation === 'string' || (body.conversation && body.conversation.id)) state.reference = 'conversation';
  const pending = [body.input];
  while (pending.length) {
    const item = pending.pop();
    if (!item || typeof item !== 'object') continue;
    if (typeof item.encrypted_content === 'string' && item.encrypted_content.length > 0) {
      state.encryptedItems++;
      if (item.type === 'compaction' || item.type === 'compaction_summary') state.encryptedSummaries++;
    }
    for (const value of Object.values(item)) if (value && typeof value === 'object') pending.push(value);
  }
  state.required = state.encryptedItems > 0 || !!state.reference;
  return state;
}

/** /v1/messages、/v1/messages/count_tokens 是 Anthropic 原生协议 */
function isAnthropicPath(pathname) {
  const p = String(pathname || '');
  if (/\/responses(\/|$)/.test(p)) return false;
  if (/\/chat\/completions(\/|$)/.test(p)) return false;
  return /\/messages(\/|$)/.test(p);
}

/** 请求体形态兜底：messages[] + max_tokens 基本就是 Anthropic */
function isAnthropicBody(body) {
  if (!body || typeof body !== 'object') return false;
  if (Array.isArray(body.input)) return false;
  return Array.isArray(body.messages) && (body.max_tokens != null || body.system != null);
}

/**
 * compaction 判定：
 *  1) 路径命中 /compact
 *  2) input 里出现 type=compaction / compaction_summary 的条目
 *  3) 模型名带 compact 后缀
 *  4) 最近用户消息以明确的对话摘要指令开头；不根据消息长度猜测
 */
function compactionReason(pathname, body) {
  if (pathname && /\/compact(\/|$|\?)/.test(pathname)) return 'compact-path';
  if (body && typeof body === 'object') {
    if (typeof body.model === 'string' && /compact/i.test(body.model)) return 'compact-model';
    const input = body.input;
    if (Array.isArray(input)) {
      for (const item of input) {
        if (item && typeof item === 'object') {
          const t = String(item.type || '');
          if (t === 'compaction' || t === 'compaction_summary') return 'compaction-item';
        }
      }
    }
    // Claude Code 的压缩是普通 /v1/messages，靠最后一条用户消息里的固定文案识别
    if (Array.isArray(body.messages)) {
      for (let i = body.messages.length - 1; i >= 0 && i > body.messages.length - 4; i--) {
        const m = body.messages[i];
        if (!m || m.role !== 'user') continue;
        const text = messageText(m);
        // Only recognize an explicit instruction at the start of the latest
        // user text. Quoted history and generic references to a conversation
        // are not evidence that the caller is compacting its context.
        if (/^\s*(?:your task is to (?:create|write|provide)|(?:please\s+)?(?:create|write|provide|generate))\s+(?:a\s+)?(?:detailed\s+)?summary of (?:the|this|our) conversation\b/i.test(text) ||
            /^\s*(?:please\s+)?summarize (?:the|this|our) conversation so far\b/i.test(text)) return 'summary-instruction';
        break;
      }
    }
  }
  return null;
}

function isCompactionRequest(pathname, body) {
  return compactionReason(pathname, body) !== null;
}

function messageText(msg) {
  if (!msg || typeof msg !== 'object') return '';
  if (typeof msg.content === 'string') return msg.content;
  if (!Array.isArray(msg.content)) return '';
  return msg.content
    .filter((p) => p && (p.type === 'text' || typeof p.text === 'string'))
    .map((p) => p.text || '')
    .join(' ');
}

// 上游 400 里出现这些字样，基本可以判定是加密块不兼容
const ENCRYPTED_ERROR_RE = [
  /encrypted[\s_-]?content/i,
  /invalid_encrypted_content/i,
  /could not (be )?decrypt/i,
  /unable to decrypt/i,
  /failed to decrypt/i,
  /加密(内容|块)/,
  /无法解密/,
];

function looksLikeEncryptedError(text) {
  if (!text) return false;
  return ENCRYPTED_ERROR_RE.some((re) => re.test(text));
}

/**
 * 剥离 input 里的加密推理块。
 * 与 sub2api 保持一致的处理：
 *  - type=reasoning：删掉 encrypted_content（保留 summary 等其余字段）
 *  - type=compaction / compaction_summary：条目本身只是加密块载体，整条删掉
 * 返回被改动的位置数量。
 */
function stripEncryptedContent(body) {
  if (!body || typeof body !== 'object') return { body, removed: 0 };
  const input = body.input;
  if (!Array.isArray(input)) return { body, removed: 0 };

  let removed = 0;
  const next = [];
  for (const item of input) {
    if (!item || typeof item !== 'object') {
      next.push(item);
      continue;
    }
    const type = String(item.type || '');
    if (type === 'compaction' || type === 'compaction_summary') {
      if ('encrypted_content' in item) {
        removed++;
        continue; // 整条丢弃
      }
      next.push(item);
      continue;
    }
    if (type === 'reasoning' && 'encrypted_content' in item) {
      delete item.encrypted_content;
      removed++;
      // content:null 会被某些上游拒绝
      if ('content' in item && item.content === null) delete item.content;
      // 只剩 type 字段就没有意义了
      const keys = Object.keys(item);
      if (keys.length <= 1) {
        continue;
      }
      next.push(item);
      continue;
    }
    next.push(item);
  }
  body.input = next;
  return { body, removed };
}

function rotateSessionInBody(body, newId, previousId) {
  if (!body || typeof body !== 'object' || !previousId || newId === previousId) return false;
  // A cache key may identify a prompt independently of the transport session.
  // Only carry forward a key that was explicitly equal to the previous session.
  if (body.prompt_cache_key === previousId) {
    body.prompt_cache_key = newId;
    return true;
  }
  return false;
}

// ---------- Anthropic 原生协议 ----------

/**
 * Claude Code 的 user_id 形如 user_<hash>_account_<uuid>_session_<uuid>，
 * 中转按它做会话粘性。换号就是换掉最后那段 session uuid。
 */
function rotateAnthropicSession(body, newId) {
  if (!body || typeof body !== 'object') return false;
  if (!body.metadata || typeof body.metadata !== 'object') body.metadata = {};
  const uid = typeof body.metadata.user_id === 'string' ? body.metadata.user_id : '';
  if (typeof body.metadata.session_id === 'string') body.metadata.session_id = newId;
  // Newer clients encode metadata.user_id as JSON. Preserve its structure and
  // identity fields instead of appending a legacy suffix to the JSON string.
  try {
    const identity = JSON.parse(uid);
    if (identity && typeof identity === 'object' && !Array.isArray(identity)) {
      identity.session_id = newId;
      body.metadata.user_id = JSON.stringify(identity);
      return true;
    }
  } catch { /* Legacy user_id. */ }
  if (!uid) {
    body.metadata.user_id = `user_gateway_account_default_session_${newId}`;
    return true;
  }
  body.metadata.user_id = /_session_/.test(uid)
    ? uid.replace(/_session_[^_]*$/, `_session_${newId}`)
    : `${uid}_session_${newId}`;
  return true;
}

// thinking 块（带 signature）是 Anthropic 侧的"加密块"：换模型/换账号后常被判无效
const THINKING_ERROR_RE = [
  /thinking/i,
  /signature/i,
  /redacted_thinking/i,
  /encrypted[\s_-]?content/i,
  /无法解密/,
];

function looksLikeThinkingError(text) {
  if (!text) return false;
  if (looksLikeEncryptedError(text)) return true;
  return THINKING_ERROR_RE.some((re) => re.test(text));
}

/** 删掉 messages 里的 thinking / redacted_thinking 块，返回删除数量 */
function stripAnthropicThinking(body) {
  if (!body || typeof body !== 'object' || !Array.isArray(body.messages)) return { removed: 0 };
  let removed = 0;
  for (const msg of body.messages) {
    if (!msg || !Array.isArray(msg.content)) continue;
    const next = [];
    for (const part of msg.content) {
      const t = part && typeof part === 'object' ? String(part.type || '') : '';
      if (t === 'thinking' || t === 'redacted_thinking') {
        removed++;
        continue;
      }
      next.push(part);
    }
    if (next.length !== msg.content.length) {
      // Anthropic 不接受空 content
      msg.content = next.length ? next : [{ type: 'text', text: '(thinking omitted)' }];
    }
  }
  return { removed };
}

/**
 * 剥掉「历史」里的 thinking / redacted_thinking，但保留最后一条 assistant 消息。
 *
 * 为什么要保留最后一条：Anthropic 要求带 tool_result 回传时，紧邻的那条 assistant
 * 消息里的 thinking 块必须原样带回，否则会 400。更早的思考块对当前这一轮几乎没有
 * 价值，却是请求体里最重的部分 —— redacted_thinking.data 单块就几十 KB，
 * 一条长会话能堆到几 MB，中转吃这么大的包首字必然慢到超时。
 */
function stripAnthropicHistoryThinking(body) {
  if (!body || typeof body !== 'object' || !Array.isArray(body.messages)) {
    return { removed: 0, savedChars: 0 };
  }
  let lastAssistant = -1;
  for (let i = body.messages.length - 1; i >= 0; i--) {
    const m = body.messages[i];
    if (m && m.role === 'assistant') {
      lastAssistant = i;
      break;
    }
  }
  let removed = 0;
  let savedChars = 0;
  for (let i = 0; i < body.messages.length; i++) {
    if (i === lastAssistant) continue;
    const msg = body.messages[i];
    if (!msg || !Array.isArray(msg.content)) continue;
    const next = [];
    for (const part of msg.content) {
      const t = part && typeof part === 'object' ? String(part.type || '') : '';
      if (t === 'thinking' || t === 'redacted_thinking') {
        removed++;
        if (typeof part.thinking === 'string') savedChars += part.thinking.length;
        if (typeof part.signature === 'string') savedChars += part.signature.length;
        if (typeof part.data === 'string') savedChars += part.data.length;
        continue;
      }
      next.push(part);
    }
    if (next.length !== msg.content.length) {
      msg.content = next.length ? next : [{ type: 'text', text: '(thinking omitted)' }];
    }
  }
  return { removed, savedChars };
}

/** thinking.budget_tokens 是我们能看到的唯一"思维强度"线索 */
function anthropicThinkingBudget(body) {
  if (!body || typeof body !== 'object') return 0;
  const t = body.thinking;
  if (!t || typeof t !== 'object') return 0;
  if (t.type === 'disabled') return 0;
  return Number(t.budget_tokens) || 0;
}

/**
 * 思维强度全貌。
 *
 * 两套机制不能混：
 *  - 老机制：`thinking.budget_tokens` 硬上限（Opus 4.5 及更早）
 *  - 新机制：`output_config.effort` 档位（low/medium/high/xhigh/max），
 *    Fable 5.x / Opus 5.x / Sonnet 5.x 上 adaptive thinking 常开，关不掉，
 *    effort 才是唯一旋钮
 *
 * mode：
 *  - budget   带了 budget_tokens
 *  - disabled 显式 thinking.type=disabled
 *  - auto     没带 thinking 字段 —— 新一代模型是自适应思考，默认就开着，
 *             标 auto 而不是 off，否则会误以为"这次没思考"
 */
function anthropicThinkingInfo(body) {
  if (!body || typeof body !== 'object') return { mode: 'auto', on: false, budget: 0, effort: '' };
  const t = body.thinking;
  const oc = body.output_config;
  const meta = body.metadata;
  const effort =
    (oc && typeof oc === 'object' && oc.effort && String(oc.effort)) ||
    (t && typeof t === 'object' && t.effort && String(t.effort)) ||
    (body.effort && String(body.effort)) ||
    (meta && typeof meta === 'object' && meta.effort && String(meta.effort)) ||
    '';
  if (t && typeof t === 'object') {
    if (t.type === 'disabled') return { mode: 'disabled', on: false, budget: 0, effort };
    const b = Number(t.budget_tokens) || 0;
    if (b > 0) return { mode: 'budget', on: true, budget: b, effort };
    return { mode: 'on', on: true, budget: 0, effort };
  }
  if (t === true) return { mode: 'on', on: true, budget: 0, effort };
  return { mode: 'auto', on: false, budget: 0, effort };
}

function newSessionId() {
  return crypto.randomUUID();
}

function getHeaderSession(headers) {
  const h = headers || {};
  const v = h['session_id'] || h['session-id'] || h['x-session-id'] || h['conversation_id'];
  if (Array.isArray(v)) return String(v[0] || '');
  return v ? String(v) : '';
}

// ---------- 图片压缩 ----------

let sharp = null;
let sharpTried = false;

function getSharp() {
  if (sharpTried) return sharp;
  sharpTried = true;
  try {
    // 可选依赖：没装就跳过压缩，不影响主链路
    // eslint-disable-next-line global-require
    sharp = require('sharp');
  } catch {
    sharp = null;
  }
  return sharp;
}

const DATA_URL_RE = /^data:image\/([a-zA-Z0-9.+-]+);base64,(.+)$/s;

const DATA_URL_FULL_RE = /^data:(image\/[a-zA-Z0-9.+-]+);base64,([\s\S]*)$/;

/**
 * 收集所有图片节点，统一成 data URL 读写接口：
 *   - OpenAI Responses: input[].type=input_image → image_url
 *   - OpenAI Chat:      messages[].content[].type=image_url → image_url.url
 *   - Anthropic 原生:   messages[].content[].type=image → source{media_type,data}
 */
function collectImageNodes(body) {
  const nodes = [];
  if (!body || typeof body !== 'object') return nodes;

  const pushItem = (container, key) => {
    const v = container && container[key];
    if (typeof v === 'string' && v.startsWith('data:image/')) {
      nodes.push({
        get: () => container[key],
        set: (v2) => {
          container[key] = v2;
        },
      });
    }
  };

  if (Array.isArray(body.input)) {
    for (const item of body.input) {
      if (!item || typeof item !== 'object') continue;
      if (item.type === 'input_image') pushItem(item, 'image_url');
    }
  }
  // 递归一层：tool_result.content 里可以嵌 image 块（Claude Code 传截图走的就是这里），
  // 只扫顶层会漏掉，导致"图片一直是原图直发"。
  const walk = (parts, depth) => {
    if (!Array.isArray(parts) || depth > 3) return;
    for (const part of parts) {
      if (!part || typeof part !== 'object') continue;
      if (part.type === 'image_url' && part.image_url && typeof part.image_url === 'object') {
        pushItem(part.image_url, 'url');
      } else if (part.type === 'image_url') {
        pushItem(part, 'url');
      } else if (
        part.type === 'image' &&
        part.source &&
        part.source.type === 'base64' &&
        typeof part.source.data === 'string'
      ) {
        const src = part.source;
        nodes.push({
          get: () => `data:${src.media_type || 'image/png'};base64,${src.data}`,
          set: (v2) => {
            const m = DATA_URL_FULL_RE.exec(v2);
            if (!m) return;
            src.media_type = m[1].toLowerCase();
            src.data = m[2];
          },
        });
      }
      // tool_result 的 content 可能是数组
      if (Array.isArray(part.content)) walk(part.content, depth + 1);
      // content 也可能是单个对象
      else if (part.content && typeof part.content === 'object' && part.content.type) {
        walk([part.content], depth + 1);
      }
    }
  };

  if (Array.isArray(body.messages)) {
    for (const msg of body.messages) {
      if (!msg || !Array.isArray(msg.content)) continue;
      walk(msg.content, 0);
    }
  }
  return nodes;
}

/** 统计请求里的图片数量（不压缩，只用于日志） */
function countImages(body) {
  if (!body || typeof body !== 'object') return 0;
  let n = 0;
  if (Array.isArray(body.input)) {
    for (const item of body.input) {
      if (item && item.type === 'input_image') n++;
    }
  }
  const walk = (parts, depth) => {
    if (!Array.isArray(parts) || depth > 3) return;
    for (const part of parts) {
      if (!part || typeof part !== 'object') continue;
      if (part.type === 'image' || part.type === 'image_url' || part.type === 'input_image') n++;
      if (Array.isArray(part.content)) walk(part.content, depth + 1);
    }
  };
  if (Array.isArray(body.messages)) {
    for (const msg of body.messages) {
      if (!msg || !Array.isArray(msg.content)) continue;
      walk(msg.content, 0);
    }
  }
  return n;
}

/**
 * 请求体构成分析：把"为什么 2.8MB"讲清楚。
 * 只统计文本 chars 会把 tool_use 的 input、tool_result 的内容、图片 base64 全漏掉，
 * 结果就是日志显示 12 万字符、实际请求体 2.8MB，无从下手。
 */
function bodyBreakdown(body) {
  const out = {
    textChars: 0,
    toolUseChars: 0,
    toolResultChars: 0,
    thinkingChars: 0,
    redactedChars: 0,
    systemChars: 0,
    toolsChars: 0,
    imageBytes: 0,
    blocks: 0,
  };
  if (!body || typeof body !== 'object') return out;

  const walk = (parts, depth) => {
    if (!Array.isArray(parts) || depth > 3) return;
    for (const p of parts) {
      if (!p || typeof p !== 'object') continue;
      out.blocks++;
      if (typeof p.text === 'string') out.textChars += p.text.length;
      if (p.type === 'thinking') {
        // 思考正文 + 签名（签名是 base64，往往比正文还大）
        if (typeof p.thinking === 'string') out.thinkingChars += p.thinking.length;
        if (typeof p.signature === 'string') out.thinkingChars += p.signature.length;
      }
      if (p.type === 'redacted_thinking' && typeof p.data === 'string') {
        out.redactedChars += p.data.length;
      }
      if (p.type === 'tool_use' && p.input) {
        try {
          out.toolUseChars += JSON.stringify(p.input).length;
        } catch {
          /* ignore */
        }
      }
      if (p.type === 'tool_result') {
        // tool_result 的内容单独归类，统计完就跳过通用递归，避免同一张图算两遍
        if (typeof p.content === 'string') out.toolResultChars += p.content.length;
        else if (Array.isArray(p.content)) {
          for (const q of p.content) {
            if (!q || typeof q !== 'object') continue;
            if (typeof q.text === 'string') out.toolResultChars += q.text.length;
            if (q.type === 'image' && q.source && typeof q.source.data === 'string') {
              out.imageBytes += Math.round((q.source.data.length * 3) / 4);
            }
          }
        }
        continue;
      }
      if (p.type === 'image' && p.source && typeof p.source.data === 'string') {
        out.imageBytes += Math.round((p.source.data.length * 3) / 4);
      }
      if (Array.isArray(p.content)) walk(p.content, depth + 1);
    }
  };

  if (Array.isArray(body.messages)) {
    for (const m of body.messages) {
      if (typeof m.content === 'string') out.textChars += m.content.length;
      else if (Array.isArray(m.content)) walk(m.content, 0);
    }
  }
  if (Array.isArray(body.input)) {
    for (const it of body.input) {
      if (!it || typeof it !== 'object') continue;
      if (typeof it.content === 'string') out.textChars += it.content.length;
      if (Array.isArray(it.content)) walk(it.content, 0);
      if (it.type === 'input_image' && typeof it.image_url === 'string') {
        out.imageBytes += Math.round((it.image_url.length * 3) / 4);
      }
    }
  }
  // system / tools 也是请求体的固定成本：Claude Code 的 system prompt + 十几个
  // 工具定义本身就有几十 KB，不算进来会让人以为"内容才 10 万字符怎么 5MB"
  if (typeof body.system === 'string') out.systemChars = body.system.length;
  else if (Array.isArray(body.system)) {
    try {
      out.systemChars = JSON.stringify(body.system).length;
    } catch {
      /* ignore */
    }
  }
  if (Array.isArray(body.tools) && body.tools.length) {
    try {
      out.toolsChars = JSON.stringify(body.tools).length;
    } catch {
      /* ignore */
    }
  }
  return out;
}

/**
 * 压缩请求的预算补足。
 *
 * Claude Code 的 auto-compact / `/compact` 只需要模型把对话总结一遍，但 Fable 5.x 的
 * adaptive thinking 是常开的，思考会把 max_tokens 预算吃光，正文只剩几十个 token，
 * 摘要等于空 → 客户端认为压缩没成功 → 保留原上下文 → 下一轮又触发压缩。
 *
 * 所以这里**只补 max_tokens 预算**（纯加余量，不改模型怎么想）。
 * 压低 effort / budget_tokens 那种"降智式"调整默认不做：摘要本身也是模型写的，
 * 档位压下去，摘要变粗，后面每一轮都在吃这份粗摘要 —— 属于持续性降智。
 * 需要救急时才用 compact.tuneEffort=true 打开。
 */
function tuneCompactionRequest(body, cfg) {
  const out = { changed: false };
  if (!body || typeof body !== 'object') return out;

  const minMax = (cfg && cfg.compact && cfg.compact.minMaxTokens) || 8192;
  if (!(Number(body.max_tokens) >= minMax)) {
    out.maxTokensFrom = body.max_tokens;
    body.max_tokens = minMax;
    out.maxTokens = minMax;
    out.changed = true;
  }

  if (!(cfg && cfg.compact && cfg.compact.tuneEffort)) return out;

  // 老机制（Opus 4.5 及更早）：把 thinking 预算压到下限
  if (body.thinking && typeof body.thinking === 'object' && body.thinking.type !== 'disabled') {
    const b = Number(body.thinking.budget_tokens) || 0;
    if (b > 1024) {
      body.thinking.budget_tokens = 1024;
      out.budget = 1024;
      out.changed = true;
    }
  }

  // 新机制（5.x）：effort 档位
  const oc = body.output_config && typeof body.output_config === 'object' ? body.output_config : null;
  if (!oc || oc.effort !== 'low') {
    body.output_config = Object.assign({}, oc || {}, { effort: 'low' });
    out.effort = 'low';
    out.changed = true;
  }
  return out;
}

/**
 * 一次请求真正吃了多少上下文 token。
 *
 * 只取 cache_read_input_tokens 是错的：缓存未命中时它是 0 或很小，而
 * cache_creation_input_tokens 才是这一轮真正 prefill 的量。实测同一会话两轮：
 *   read=14087  write=202190  → 真实 216K，只取 read 会显示 14K
 *   read=216277 write=5642    → 真实 222K，只取 read 显示 216K
 * 两个数字来回跳，提示就变成"上下文 216K"和"上下文 14K"随机出现。
 */
function contextTokensOf(usage) {
  if (!usage || typeof usage !== 'object') return 0;
  const n = (v) => (Number.isFinite(Number(v)) && Number(v) > 0 ? Number(v) : 0);
  return (
    n(usage.cacheRead ?? usage.cache_read_input_tokens) +
    n(usage.cacheWrite ?? usage.cache_creation_input_tokens) +
    n(usage.inputTokens ?? usage.input_tokens ?? usage.prompt_tokens)
  );
}

/**
 * 缓存命中情况是延迟线索，不能仅凭用量认定排队/首字慢的原因。
 */
function cacheNote(usage) {
  const u = usage || {};
  const read = Number(u.cacheRead || u.cache_read_input_tokens) || 0;
  const write = Number(u.cacheWrite || u.cache_creation_input_tokens) || 0;
  if (!read && !write) return null;
  const total = read + write;
  // 低命中率只提示本次新写入部分，不把已读缓存也算成全量 prefill。
  if (write > read) {
    return `本次 cacheRead=${fmtTokens(read)} / cacheWrite=${fmtTokens(write)} tokens（缓存命中率 ${(read / total * 100).toFixed(1)}%，新写入部分需要 prefill；首字也受上游排队和路由影响）`;
  }
  return null;
}

function sessionAdvice(info) {
  const a = (info && info.advise) || {};
  if (!info || a.enabled === false || info.isCompact || info.ctxSource !== 'upstream') return null;
  const contextWindow = Number(info.contextWindow) || 0;
  const ctxTokens = Number(info.ctxTokens) || 0;
  if (ctxTokens <= 0) return null;
  const ratioSetting = (value, fallback) => Number(value) > 0 && Number(value) <= 1 ? Number(value) : fallback;
  const soft = ratioSetting(a.contextRatio, 0.8);
  const hardRatio = Math.max(soft, ratioSetting(a.hardContextRatio, 0.95));
  const ratio = contextWindow > 0 ? ctxTokens / contextWindow : 0;
  const tokenWarnThreshold = Number(a.tokenWarnThreshold) || 0;
  const windowTriggered = contextWindow > 0 && ratio >= soft;
  const thresholdTriggered = !windowTriggered && tokenWarnThreshold > 0 && ctxTokens >= tokenWarnThreshold;
  if (!windowTriggered && !thresholdTriggered) return null;
  const bodyBytes = (info && info.bodyBytes) || 0;
  const bd = (info && info.bd) || {};
  const messages = (info && info.messages) || 0;
  const thinkChars = bd.thinkingChars || 0;
  const toolOutChars = bd.toolResultChars || 0;

  const reasons = windowTriggered
    ? [`本次上游输入 ${fmtTokens(ctxTokens)} / 模型窗口 ${fmtTokens(contextWindow)} tokens（${(ratio * 100).toFixed(1)}%）`]
    : [`本次上游实测输入 ${fmtTokens(ctxTokens)} tokens，已达配置的提醒阈值 ${fmtTokens(tokenWarnThreshold)} tokens`];
  const hard = windowTriggered && ratio >= hardRatio;
  const sizeText = fmtKB(bodyBytes);
  const head = windowTriggered
    ? `${ratio >= 1 ? '上下文达到已确认模型窗口' : '上下文接近模型窗口'}（${fmtTokens(ctxTokens)}/${fmtTokens(contextWindow)} tokens，${(ratio * 100).toFixed(1)}%）`
    : `长会话提醒：实测输入已达 ${fmtTokens(ctxTokens)} tokens`;

  return {
    // 严重程度来自窗口占用比例，与传输字节数无关；显式 token 阈值仅作温和提醒。
    hard,
    kind: windowTriggered ? 'context-window' : 'token-threshold',
    head,
    sizeText,
    reasons,
    bodyBytes,
    messages,
    ctxTokens,
    tokenWarnThreshold: thresholdTriggered ? tokenWarnThreshold : undefined,
    contextWindow: contextWindow > 0 ? contextWindow : undefined,
    contextPercent: contextWindow > 0 ? Number((ratio * 100).toFixed(1)) : undefined,
    thinkChars,
    toolOutChars,
    cacheNote: cacheNote(info.usage),
  };
}

function fmtTokens(tokens) {
  if (tokens >= 1000000) return `${Number((tokens / 1000000).toFixed(2))}M`;
  if (tokens >= 1000) return `${Number((tokens / 1000).toFixed(1))}K`;
  return String(tokens);
}

function fmtKB(bytes) {
  if (!bytes) return '0';
  if (bytes < 1024) return `${bytes}B`;
  if (bytes < 1024 * 1024) return `${Math.round(bytes / 1024)}K`;
  return `${(bytes / 1024 / 1024).toFixed(2)}M`;
}

/**
 * 本地估算 input_tokens，替代上游的 /v1/messages/count_tokens。
 *
 * AT 没实现这个端点（直接回 404 Invalid URL），而 Claude Code 靠它判断
 * "上下文还剩多少、该不该压缩"。端点 404 时客户端只能退回更粗的本地估算，
 * 压缩时机就会失准 —— 这正是长会话一路涨到 1.7MB 还没压缩的原因之一。
 *
 * 估算刻意**偏高**（宁可早压缩，也不要低估导致爆窗口）：
 *  - 正文/工具输出/思考：2.5 字符/token（中文约 1~1.5，代码约 3~4，取中间偏保守）
 *  - redacted_thinking 的 data 是 base64：4 字符/token
 *  - 图片：按 Anthropic 口径约 750 字节 base64 → 1 token
 */
function estimateInputTokens(body) {
  const bd = bodyBreakdown(body);
  const textish =
    bd.textChars +
    bd.toolUseChars +
    bd.toolResultChars +
    bd.thinkingChars +
    bd.systemChars +
    bd.toolsChars;
  let tokens = Math.ceil(textish / 2.5);
  if (bd.redactedChars) tokens += Math.ceil(bd.redactedChars / 4);
  if (bd.imageBytes) tokens += Math.ceil(bd.imageBytes / 750);
  // 每条消息有固定的结构开销
  const msgCount = body && Array.isArray(body.messages) ? body.messages.length : 0;
  tokens += msgCount * 4;
  return Math.max(tokens, 1);
}

async function compressImages(body, cfg, log) {
  const nodes = collectImageNodes(body);
  if (!nodes.length) return { changed: false, saved: 0, count: 0 };

  const lib = getSharp();
  if (!lib) {
    log && log.debug('img', '未安装 sharp，跳过图片压缩（可选执行: npm i sharp）');
    return { changed: false, saved: 0, count: 0, skipped: 'no-sharp' };
  }

  let saved = 0;
  let changed = 0;
  for (const node of nodes) {
    const raw = node.get();
    const m = DATA_URL_RE.exec(raw);
    if (!m) continue;
    const mime = `image/${m[1].toLowerCase()}`;
    if (!/^image\/(png|jpe?g|webp|bmp|tiff)$/.test(mime)) continue;
    try {
      const buf = Buffer.from(m[2], 'base64');
      const meta = await lib(buf).metadata();
      let pipe = lib(buf).rotate();
      const w = meta.width || 0;
      const h = meta.height || 0;
      const longest = Math.max(w, h);
      if (longest > cfg.image.maxDimension) {
        pipe = pipe.resize({
          width: cfg.image.maxDimension,
          height: cfg.image.maxDimension,
          fit: 'inside',
          withoutEnlargement: true,
        });
      }
      const out = await pipe.jpeg({ quality: cfg.image.quality, mozjpeg: true }).toBuffer();
      if (out.length < buf.length) {
        node.set(`data:image/jpeg;base64,${out.toString('base64')}`);
        saved += buf.length - out.length;
        changed++;
        log &&
          log.info('img', '图片已压缩', {
            from: buf.length,
            to: out.length,
            size: `${w}x${h}`,
          });
      }
    } catch (err) {
      log && log.debug('img', '图片压缩失败，保留原图', { err: err.message });
    }
  }
  return { changed: changed > 0, saved, count: changed };
}

// ---------- 请求摘要 ----------

function summarizeRequest(body, precomputed) {
  if (!body || typeof body !== 'object') return {};
  const out = {};
  if (body.model) out.model = body.model;
  if (typeof body.stream === 'boolean') out.stream = body.stream;
  if (body.reasoning && body.reasoning.effort) out.effort = body.reasoning.effort;
  else if (body.reasoning_effort) out.effort = body.reasoning_effort;
  // 思维强度：Anthropic 有 budget_tokens（老）和 effort（新）两套，别混。
  // 没带 thinking 就标 auto —— 新一代模型自适应思考默认开着，写 off 会误导。
  if (body.max_tokens != null || body.system != null || body.thinking != null || body.output_config != null) {
    const ti = anthropicThinkingInfo(body);
    out.think = ti.mode === 'budget' ? ti.budget : ti.mode === 'disabled' ? 'off' : ti.mode === 'on' ? 'on' : 'auto';
    if (ti.effort) out.effort = ti.effort;
    // 客户端没显式指定档位时，真正生效的是模型默认档，标 auto 比留空诚实
    else if (!out.effort) out.effort = 'auto';
  }
  if (Array.isArray(body.tools)) out.tools = body.tools.length;
  if (Array.isArray(body.input)) {
    out.inputItems = body.input.length;
    let chars = 0;
    let images = 0;
    for (const it of body.input) {
      if (!it || typeof it !== 'object') continue;
      if (it.type === 'input_image') images++;
      const content = it.content;
      if (typeof content === 'string') chars += content.length;
      else if (Array.isArray(content)) {
        for (const p of content) {
          if (p && typeof p.text === 'string') chars += p.text.length;
        }
      }
    }
    out.inputChars = chars;
    if (images) out.images = images;
  }
  if (Array.isArray(body.messages)) {
    out.messages = body.messages.length;
    // 体检也要用同一份构成数据，别为了一次统计把 1.7MB 的请求走两遍
    const bd = precomputed || bodyBreakdown(body);
    if (bd.textChars) out.inputChars = bd.textChars;
    // 请求体大但 inputChars 小的时候，把真正的重量级来源写出来
    if (bd.toolUseChars > 20000) out.toolIn = fmtKB(bd.toolUseChars);
    if (bd.toolResultChars > 20000) out.toolOut = fmtKB(bd.toolResultChars);
    if (bd.imageBytes > 20000) out.imgMB = fmtKB(bd.imageBytes);
    // 历史 thinking 块是最容易被忽略的胖子：签名和 redacted data 都是 base64
    if (bd.thinkingChars > 20000) out.thinkHist = fmtKB(bd.thinkingChars);
    if (bd.redactedChars > 20000) out.redact = fmtKB(bd.redactedChars);
    if (bd.systemChars > 40000) out.sys = fmtKB(bd.systemChars);
    if (bd.toolsChars > 40000) out.toolDefs = fmtKB(bd.toolsChars);
  }
  if (body.previous_response_id) out.prevResponse = String(body.previous_response_id).slice(0, 24);
  return out;
}

/** 取最后一条用户输入的前 N 个字符，方便在 debug 日志里认出是哪个对话 */
function previewText(body, max = 200) {
  if (!body || typeof body !== 'object') return '';
  let text = '';
  if (Array.isArray(body.input)) {
    for (let i = body.input.length - 1; i >= 0; i--) {
      const it = body.input[i];
      if (!it || typeof it !== 'object') continue;
      const c = it.content;
      if (typeof c === 'string') {
        text = c;
        break;
      }
      if (Array.isArray(c)) {
        const parts = c.filter((p) => p && typeof p.text === 'string').map((p) => p.text);
        if (parts.length) {
          text = parts.join(' ');
          break;
        }
      }
    }
  }
  if (!text && Array.isArray(body.messages)) {
    for (let i = body.messages.length - 1; i >= 0; i--) {
      const m = body.messages[i];
      if (m && typeof m.content === 'string') {
        text = m.content;
        break;
      }
    }
  }
  text = String(text).replace(/\s+/g, ' ').trim();
  return text.length > max ? `${text.slice(0, max)}…` : text;
}

module.exports = {
  forcedModel,
  TIER,
  tierOf,
  tierName,
  parseJSON,
  applyModel,
  isAnthropicPath,
  isAnthropicBody,
  responseState,
  isCompactionRequest,
  compactionReason,
  looksLikeEncryptedError,
  looksLikeThinkingError,
  stripEncryptedContent,
  stripAnthropicThinking,
  stripAnthropicHistoryThinking,
  anthropicThinkingBudget,
  anthropicThinkingInfo,
  rotateSessionInBody,
  rotateAnthropicSession,
  newSessionId,
  getHeaderSession,
  compressImages,
  countImages,
  bodyBreakdown,
  fmtKB,
  estimateInputTokens,
  sessionAdvice,
  contextTokensOf,
  cacheNote,
  tuneCompactionRequest,
  summarizeRequest,
  previewText,
};
