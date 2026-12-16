'use strict';

/**
 * SSE 监控：只负责"看"，不改写字节流。
 * 作用：
 *  1) 判断第一个"有意义的 token 事件"是否到达（用于掐僵尸请求）
 *  2) 提前发现 200 里夹带的 error / response.failed（可安全重试）
 *  3) 从流里解析上游实际思维强度、reasoning token 数、token 用量
 */

const { StringDecoder } = require('string_decoder');

// Responses 的空 item/part 元数据不代表已经产出内容；有实际载荷时单独判断。
const MEANINGFUL = new Set([
  'response.output_text.delta',
  'response.reasoning_summary_text.delta',
  'response.reasoning_text.delta',
  'response.function_call_arguments.delta',
  'response.custom_tool_call_input.delta',
  'response.completed',
  'response.incomplete',
  'response.failed',
  'response.refusal.delta',
  'error',
  'message_start',
  'content_block_start',
  'content_block_delta',
  'message_delta',
  'message_stop',
]);

// 这些事件说明请求失败了（可以重试）
const FAILURE = new Set(['response.failed', 'error']);

// 终止事件：只有见到其中一个，这条流才算"完整结束"。
// 上游被限流/被网关掐断时经常是**直接把连接关掉**，既不报错也不给终止事件，
// 客户端于是拿着半截输出当成功 —— 这是"输出一半就断"的根源。
const TERMINAL = new Set(['response.completed', 'response.incomplete', 'response.failed', 'message_stop']);

class SSEMonitor {
  constructor() {
    this.decoder = new StringDecoder('utf8');
    this.pending = '';
    this.eventCount = 0;
    this.firstMeaningfulAt = null;
    this.firstContentAt = null;
    this.terminalAt = null;
    this.firstEventType = null;
    this.error = null;
    this.failedEvent = null;
    this.effort = null;
    this.serviceTier = null;
    this.usage = null;
    this.usageStart = null;
    this.textChars = 0;
    this.reasoningChars = 0;
    // 工具调用的入参 JSON（Anthropic 的 input_json_delta / OpenAI 的 function_call_arguments.delta）。
    // 这类流"没有正文字符"是正常的：模型这一轮直接调工具，压根没写话。
    this.toolJsonChars = 0;
    // Codex 的"自定义工具"（freeform，如 apply_patch / shell 的裸文本入参）走的是
    // response.custom_tool_call_input.delta，既不是正文也不是 function_call 的 JSON。
    // 不单独计数的话，这类回合会被误判成"上游 SSE 结构非标准、一个正文字符都没有"。
    this.customToolChars = 0;
    // index → content_block.type，用来判断这一轮到底产出了什么（text / thinking / tool_use）
    this.blocks = new Map();
    this.model = null;
    this.responseId = null;
    this.stopReason = null;
    // 见到的终止事件类型；为空 = 上游没说完就断了
    this.terminalType = null;
    // 最后一个事件类型：断流时用来看"断在哪一步"
    this.lastEventType = null;
    this.sawSSE = false;
    this.done = false;
    // 事件类型直方图：中转的 SSE 结构千奇百怪，出问题时靠它一眼看出"到底发了什么"
    this.types = new Map();
  }

  /** 传入原始 Buffer，内部按行解析 */
  feed(chunk) {
    if (this.done) return;
    const text = this.decoder.write(chunk);
    if (!text) return;
    if (!this.sawSSE && /^(event:|data:)/.test(text.trimStart())) this.sawSSE = true;
    this.pending = (this.pending + text).replace(/\r\n/g, '\n');

    let idx;
    while ((idx = this.pending.indexOf('\n\n')) >= 0) {
      const block = this.pending.slice(0, idx);
      this.pending = this.pending.slice(idx + 2);
      this._handleBlock(block);
      if (this.done) return;
    }
    // 防御：没有分隔符但已经很大了，按有意义处理，避免无限缓冲
    if (this.pending.length > 262144) {
      this.pending = '';
      this.markMeaningful('oversize-prefix');
    }
  }

  _handleBlock(block) {
    if (!block.trim()) return;
    let event = '';
    const dataLines = [];
    for (const line of block.split('\n')) {
      if (line.startsWith(':')) continue; // 注释 / keepalive
      if (line.startsWith('event:')) event = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).replace(/^ /, ''));
    }
    if (!dataLines.length) {
      // 纯 event 行或心跳
      if (event) this._classify(event, null);
      return;
    }
    const data = dataLines.join('\n');
    if (data === '[DONE]') {
      this.done = true;
      this.terminalType = '[DONE]';
      this.terminalAt = Date.now();
      this.markMeaningful('done');
      return;
    }
    let obj = null;
    try {
      obj = JSON.parse(data);
    } catch {
      return;
    }
    this._classify(event || (obj && obj.type) || '', obj);
  }

  _classify(event, obj) {
    this.eventCount++;
    // 兼容只有 data 行的流；推断的类型仅用于监控/统计，不修改转发给客户端的字节。
    const type = (obj && obj.type) || event ||
      (Array.isArray(obj && obj.choices) ? 'chat.completion.chunk' :
        Array.isArray(obj && obj.candidates) || (obj && obj.promptFeedback) ? 'gemini.content' : '');
    if (!this.firstEventType && type) this.firstEventType = type;
    if (type) {
      this.types.set(type, (this.types.get(type) || 0) + 1);
      this.lastEventType = type;
    }
    if (TERMINAL.has(type)) { this.terminalType = type; this.terminalAt = Date.now(); }
    if (!this.firstContentAt && obj && (
      (type === 'content_block_delta' && Object.entries(obj.delta || {}).some(([k, v]) =>
        k !== 'type' && typeof v === 'string' && v.length > 0)) ||
      (type === 'content_block_start' && obj.content_block &&
        (obj.content_block.text || obj.content_block.thinking || obj.content_block.type === 'tool_use')) ||
      (/^response\..*\.delta$/.test(type) && typeof obj.delta === 'string' && obj.delta.length > 0))) {
      this.firstContentAt = Date.now();
    }

    if (obj && typeof obj === 'object') {
      // 仅记录上游明确返回的档位；后续事件可覆盖 created 中的初始值。
      const serviceTier = obj.response?.service_tier ?? obj.service_tier;
      if (typeof serviceTier === 'string' && serviceTier) this.serviceTier = serviceTier;
      // Chat Completions 的 role-only 分片不算实际输出，正文、思考或工具分片到达才开始推流。
      if (type === 'chat.completion.chunk') {
        let content = false;
        for (const choice of obj.choices || []) {
          const delta = choice.delta || {};
          if (typeof delta.content === 'string' && delta.content) {
            this.textChars += delta.content.length;
            content = true;
          }
          const reasoning = delta.reasoning_content || delta.reasoning;
          if (typeof reasoning === 'string' && reasoning) {
            this.reasoningChars += reasoning.length;
            content = true;
          }
          for (const tool of delta.tool_calls || (delta.function_call ? [{ function: delta.function_call }] : [])) {
            const fn = tool.function || {};
            if (typeof fn.arguments === 'string') this.toolJsonChars += fn.arguments.length;
            if (tool.id || fn.name || fn.arguments) content = true;
          }
          if (delta.refusal) content = true;
          // 空正文或拒绝也可能正常结束；这里标记有效事件，完整结束仍等待 [DONE]。
          // finish_reason 后还可能有用量块，不能提前设置 done 或终止事件。
          if (choice.finish_reason != null) {
            this.stopReason = String(choice.finish_reason);
            this.markMeaningful(type);
          }
        }
        if (content) {
          if (!this.firstContentAt) this.firstContentAt = Date.now();
          this.markMeaningful(type);
        }
      }
      // Gemini 原生流使用 candidates/parts，不能套用 OpenAI 的事件类型或 [DONE] 判定。
      if (type === 'gemini.content') {
        let content = false;
        for (const candidate of obj.candidates || []) {
          for (const part of candidate.content?.parts || []) {
            if (typeof part.text === 'string' && part.text) {
              if (part.thought) this.reasoningChars += part.text.length;
              else this.textChars += part.text.length;
              content = true;
            }
            if (part.functionCall) {
              this.toolJsonChars += JSON.stringify(part.functionCall.args || {}).length;
              content = true;
            }
          }
        }
        if (content) {
          if (!this.firstContentAt) this.firstContentAt = Date.now();
          this.markMeaningful(type);
        }
        // 本块候选均给出 finishReason，或提示被拦截时，记录原生终止信号。
        // 不提前设置 done，以继续采集后续可能出现的用量块。
        if ((obj.candidates?.length && obj.candidates.every((c) => c.finishReason)) || obj.promptFeedback?.blockReason) {
          this.terminalType = 'gemini.finish';
          this.terminalAt = Date.now();
          this.stopReason = obj.candidates?.[0]?.finishReason || obj.promptFeedback.blockReason;
          this.markMeaningful(type);
        }
        if (obj.modelVersion && !this.model) this.model = obj.modelVersion;
        if (obj.responseId && !this.responseId) this.responseId = obj.responseId;
      }
      if (obj.usageMetadata) {
        // 映射到网关统一的用量结构；缓存属于输入的一部分，思考单独记录，避免重复累计。
        const u = obj.usageMetadata;
        this.usage = { input_tokens: u.promptTokenCount, output_tokens: u.candidatesTokenCount,
          input_tokens_details: { cached_tokens: u.cachedContentTokenCount },
          output_tokens_details: { reasoning_tokens: u.thoughtsTokenCount } };
      }
      // 用量 / 模型 / response id
      if (obj.response && typeof obj.response === 'object') {
        const r = obj.response;
        if (r.model && !this.model) this.model = r.model;
        if (r.id && !this.responseId) this.responseId = r.id;
        if (r.usage) this.usage = r.usage;
        if (r.reasoning && typeof r.reasoning === 'object' && r.reasoning.effort) {
          this.effort = String(r.reasoning.effort);
        }
        if (r.status === 'failed' || r.error) {
          this.failedEvent = { type: type || 'response.failed', error: r.error || r.incomplete_details || null };
        }
      }
      if (obj.usage) this.usage = obj.usage;
      if (obj.model && !this.model) this.model = obj.model;
      if (obj.effort && !this.effort) this.effort = String(obj.effort);

      if (FAILURE.has(type) || (obj.error && !obj.response)) {
        this.error = obj.error || obj.response?.error || this.failedEvent?.error || obj;
        this.failedEvent = this.failedEvent || { type: type || 'error', error: this.error };
      }
      if (type === 'response.output_text.delta' && typeof obj.delta === 'string') {
        this.textChars += obj.delta.length;
      }
      // OpenAI Responses 协议里的工具入参分片
      if (type === 'response.function_call_arguments.delta' && typeof obj.delta === 'string') {
        this.toolJsonChars += obj.delta.length;
      }
      // Codex 自定义工具（freeform）的入参分片：是工具入参，不是正文
      if (type === 'response.custom_tool_call_input.delta' && typeof obj.delta === 'string') {
        this.customToolChars += obj.delta.length;
      }
      if (
        (type === 'response.reasoning_summary_text.delta' || type === 'response.reasoning_text.delta') &&
        typeof obj.delta === 'string'
      ) {
        this.reasoningChars += obj.delta.length;
      }
      if (type === 'response.completed' || type === 'response.incomplete' || type === 'response.failed') this.done = true;

      if (type === 'response.output_item.added' || type === 'response.output_item.done') {
        const item = obj.item || {};
        const parts = [...(Array.isArray(item.content) ? item.content : []), ...(Array.isArray(item.summary) ? item.summary : [])];
        const text = parts.some((part) => part && (part.text || part.refusal));
        const tool = /_call$/.test(item.type || '') && (item.id || item.name || item.arguments || item.input || item.action);
        if (text || tool || item.encrypted_content) this.markContent(type);
      }
      if ((type === 'response.content_part.added' || type === 'response.reasoning_summary_part.added') &&
          (obj.part?.text || obj.part?.refusal)) this.markContent(type);
      if (type === 'response.output_text.done' && obj.text) this.markContent(type);

      // ---- Anthropic Messages 协议：message_start / content_block_delta / message_delta / message_stop
      if (type === 'message_start' && obj.message && typeof obj.message === 'object') {
        const m = obj.message;
        if (m.model && !this.model) this.model = m.model;
        if (m.id && !this.responseId) this.responseId = m.id;
        if (m.usage) {
          this.usage = m.usage;
          // 缓存命中数只在 message_start 里，后面 message_delta 会把它覆盖掉，先存一份
          this.usageStart = m.usage;
        }
      }
      if (type === 'content_block_start' && obj.content_block && typeof obj.content_block === 'object') {
        // 有些中转不打 delta，直接把整块文本塞在 content_block_start 里
        const cb = obj.content_block;
        if (typeof cb.type === 'string') this.blocks.set(obj.index != null ? obj.index : this.blocks.size, cb.type);
        if (typeof cb.text === 'string') this.textChars += cb.text.length;
        if (typeof cb.thinking === 'string') this.reasoningChars += cb.thinking.length;
        // tool_use 块在 start 里会带一个（通常是空的）input 对象，非空时也要算进去
        if (cb.type === 'tool_use' && cb.input && typeof cb.input === 'object') {
          try {
            const s = JSON.stringify(cb.input);
            if (s && s !== '{}') this.toolJsonChars += s.length;
          } catch {
            /* ignore */
          }
        }
      }
      if (type === 'content_block_delta') {
        // 不能只看 delta.type：标准 Anthropic 是 text_delta / thinking_delta，
        // 但中转在协议转换后经常直接发 {"type":"text"}，甚至不带 type。
        // 这里只统计字符数，宽松一点才不会把"有正文"误报成"只有思考"。
        const d = obj.delta && typeof obj.delta === 'object' ? obj.delta : obj;
        if (typeof d.text === 'string') this.textChars += d.text.length;
        else if (typeof d.thinking === 'string') this.reasoningChars += d.thinking.length;
        // input_json_delta：工具入参的分片，跟正文是两回事，单独计数
        else if (typeof d.partial_json === 'string') this.toolJsonChars += d.partial_json.length;
      }
      if (type === 'message_delta') {
        // input_tokens / 缓存命中在 message_start 里，output_tokens 在 message_delta 里，要合并而不是覆盖
        if (obj.usage) this.usage = Object.assign({}, this.usageStart || this.usage || {}, obj.usage);
        if (obj.delta && typeof obj.delta === 'object' && obj.delta.stop_reason) {
          this.stopReason = String(obj.delta.stop_reason);
        }
      }
      if (type === 'message_stop') this.done = true;
    }

    if (MEANINGFUL.has(type) && (!type.startsWith('response.') || TERMINAL.has(type) ||
        FAILURE.has(type) || (typeof obj?.delta === 'string' && obj.delta.length > 0))) this.markMeaningful(type);
  }

  markContent(type) {
    if (!this.firstContentAt) this.firstContentAt = Date.now();
    this.markMeaningful(type);
  }

  markMeaningful(type) {
    if (!this.firstMeaningfulAt) {
      this.firstMeaningfulAt = Date.now();
      this.firstMeaningfulType = type;
    }
  }

  get hasMeaningful() {
    return this.firstMeaningfulAt !== null;
  }

  /** 流结束了但没见到终止事件 = 上游中途断流 */
  get truncated() {
    return !this.terminalType;
  }

  /** 上游"看起来"是 SSE，但一个事件都没解析出来 */
  get looksBroken() {
    return this.eventCount === 0;
  }

  /** 事件类型直方图，形如 "ping:6,content_block_delta:120"，按次数倒序 */
  topTypes(limit = 6) {
    return [...this.types.entries()]
      .sort((a, b) => b[1] - a[1])
      .slice(0, limit)
      .map(([k, v]) => `${k}:${v}`)
      .join(',');
  }

  summary() {
    const u = this.usage || {};
    const details = u.output_tokens_details || u.completion_tokens_details || {};
    const out = {
      events: this.eventCount,
      firstEvent: this.firstEventType,
      firstMeaningful: this.firstMeaningfulType || null,
      model: this.model,
      effort: this.effort,
      serviceTier: this.serviceTier,
      reasoningTokens: details.reasoning_tokens ?? details.reasoningTokens,
      inputTokens: u.input_tokens ?? u.prompt_tokens,
      outputTokens: u.output_tokens ?? u.completion_tokens,
      textChars: this.textChars,
      reasoningChars: this.reasoningChars,
      toolJsonChars: this.toolJsonChars,
      customToolChars: this.customToolChars,
    };
    // 流有没有说完：没见到终止事件就是断流，客户端会拿到半截内容当成功
    out.terminal = this.terminalType || null;
    if (!this.terminalType && this.lastEventType) out.lastEvent = this.lastEventType;
    // 这一轮到底产出了什么：text:0,thinking:1,tool_use:1 这种，一眼看出是"没写话"还是"在调工具"
    if (this.blocks.size) {
      const counts = new Map();
      for (const t of this.blocks.values()) counts.set(t, (counts.get(t) || 0) + 1);
      out.blocks = [...counts.entries()].map(([k, v]) => `${k}:${v}`).join(',');
    }
    if (this.stopReason) out.stopReason = this.stopReason;
    // Anthropic 的缓存命中情况：这两个字段能直接判断"上下文缓存还在不在"
    const cacheRead = u.cache_read_input_tokens || 0;
    const cacheWrite = u.cache_creation_input_tokens || 0;
    if (cacheRead) out.cacheRead = cacheRead;
    if (cacheWrite) out.cacheWrite = cacheWrite;
    // OpenAI input_tokens already includes cached tokens. Keep the split
    // separate from Anthropic cache_read_input_tokens to avoid double-counting.
    const inputDetails = u.input_tokens_details || u.prompt_tokens_details;
    if (inputDetails && typeof inputDetails.cached_tokens === 'number' && inputDetails.cached_tokens >= 0) {
      out.cachedInputTokens = inputDetails.cached_tokens;
      if (Number.isFinite(out.inputTokens)) out.uncachedInputTokens = Math.max(0, out.inputTokens - inputDetails.cached_tokens);
    }
    return out;
  }
}

module.exports = { SSEMonitor, MEANINGFUL, FAILURE, TERMINAL };
