'use strict';

/**
 * 把 Anthropic 的 SSE 流重新拼成一条非流式 message。
 *
 * 为什么需要：中转对「非流式」请求必须等模型全部生成完才回包，
 * 而这个中转首字就要 60~120s，很容易撞上 Cloudflare 的源站超时 → 520。
 * 改成上游走流式（立刻回 200 + ping，连接不会被打断）、网关收完再拼回 JSON，
 * 就能把这类请求救回来。
 *
 * 另外还有个副作用：拼装期间客户端一个字节都还没收到，
 * 所以流中途失败仍然可以安全重试（非流式请求天然可重试）。
 */

const MAX_BYTES = 32 * 1024 * 1024;
const { SSEMonitor } = require('./sse');
const { releaseUpstream } = require('./upstream');

/** 收完整个上游流，返回 { ok, message } 或 { ok:false, error } */
function collectAnthropicMessage(upRes, prefixChunks, fallbackModel, options = {}) {
  return new Promise((resolve) => {
    const chunks = (prefixChunks || []).slice();
    let size = chunks.reduce((n, c) => n + c.length, 0);
    let settled = false;
    let idleTimer;
    let deadlineTimer;
    const monitor = new SSEMonitor();
    const clientRes = options.clientRes;
    const idleMs = options.idleMs ?? 300000;
    const deadlineAt = options.deadlineAt ?? Date.now() + 600000;

    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(idleTimer);
      clearTimeout(deadlineTimer);
      upRes.removeListener('data', onData);
      upRes.removeListener('end', onEnd);
      upRes.removeListener('error', onErr);
      upRes.removeListener('aborted', onErr);
      upRes.removeListener('close', onClose);
      if (clientRes) clientRes.removeListener('close', onClientClose);
      // A protocol terminal is sufficient; do not wait for a lingering HTTP EOF.
      // Allow a brief drain window so a trailing chunked EOF (0\r\n\r\n) returns
      // the socket to the keep-alive pool instead of forcing a fresh TLS handshake.
      if (result.ok) queueMicrotask(() => releaseUpstream(upRes, options.keepAliveDrainMs));
      else upRes.destroy();
      resolve({ ...result, firstContentAt: monitor.firstContentAt, terminalAt: monitor.terminalAt });
    };
    const timeout = (phase) => finish({ ok: false, kind: 'stream-timeout',
      errorOrigin: 'gateway', timeoutPhase: phase, error: `流收集超时（${phase}）` });
    const armIdle = () => {
      clearTimeout(idleTimer);
      if (idleMs > 0) idleTimer = setTimeout(() => timeout('collect-idle'), idleMs);
    };
    const inspect = (c) => {
      monitor.feed(c);
      if (monitor.error || monitor.terminalType) {
        finish(assemble(Buffer.concat(chunks).toString('utf8'), fallbackModel));
      }
    };

    const onData = (c) => {
      size += c.length;
      if (size > MAX_BYTES) {
        finish({ ok: false, errorOrigin: 'gateway', error: `流超过 ${MAX_BYTES} 字节，放弃组装` });
        return;
      }
      chunks.push(c);
      armIdle();
      inspect(c);
    };
    const onEnd = () => finish(assemble(Buffer.concat(chunks).toString('utf8'), fallbackModel));
    const onErr = (err) => finish({ ok: false, kind: 'stream-aborted', errorOrigin: 'transport',
      error: err && err.message ? err.message : '上游流异常' });
    const onClose = () => onErr(new Error('上游流在完整消息前关闭'));
    const onClientClose = () => finish({ ok: false, kind: 'client-closed', errorOrigin: 'client', error: '客户端已断开' });

    if (clientRes) clientRes.once('close', onClientClose);
    if (clientRes && (clientRes.destroyed || clientRes.writableEnded)) return onClientClose();
    if (deadlineAt <= Date.now()) return timeout('collect-total');
    if (Number.isFinite(deadlineAt)) deadlineTimer = setTimeout(() => timeout('collect-total'), deadlineAt - Date.now());
    if (size > MAX_BYTES) return finish({ ok: false, errorOrigin: 'gateway', error: `流超过 ${MAX_BYTES} 字节，放弃组装` });
    for (const c of chunks) { inspect(c); if (settled) return; }
    upRes.on('data', onData);
    upRes.on('end', onEnd);
    upRes.on('error', onErr);
    upRes.on('aborted', onErr);
    upRes.on('close', onClose);
    if (upRes.readableEnded) return onEnd();
    if (upRes.destroyed) return onClose();
    armIdle();
    if (upRes.isPaused && upRes.isPaused()) upRes.resume();
  });
}

function assemble(text, fallbackModel) {
  const msg = {
    id: '',
    type: 'message',
    role: 'assistant',
    model: fallbackModel || '',
    content: [],
    stop_reason: null,
    stop_sequence: null,
    usage: {},
  };
  const blocks = [];
  const partialJson = new Map();
  const openBlocks = new Set();
  let sawStart = false;
  let sawStop = false;

  for (const rawBlock of String(text).replace(/\r\n/g, '\n').split('\n\n')) {
    if (!rawBlock.trim()) continue;
    const dataLines = [];
    for (const line of rawBlock.split('\n')) {
      if (line.startsWith(':')) continue;
      if (line.startsWith('data:')) dataLines.push(line.slice(5).replace(/^ /, ''));
    }
    const data = dataLines.join('\n');
    if (!data || data === '[DONE]') continue;

    let ev;
    try {
      ev = JSON.parse(data);
    } catch {
      return { ok: false, error: 'SSE 事件包含无效 JSON' };
    }
    const t = ev && ev.type;

    if (t === 'error') {
      return { ok: false, error: JSON.stringify(ev.error || ev).slice(0, 2000) };
    }
    if (t === 'message_start' && ev.message) {
      if (sawStart) return { ok: false, error: '重复的 message_start' };
      sawStart = true;
      if (ev.message.id) msg.id = ev.message.id;
      if (ev.message.model) msg.model = ev.message.model;
      if (ev.message.role) msg.role = ev.message.role;
      if (ev.message.usage) msg.usage = Object.assign({}, msg.usage, ev.message.usage);
      continue;
    }
    if (t === 'content_block_start') {
      if (!sawStart || !Number.isInteger(ev.index) || ev.index < 0 || ev.index > 10000 || blocks[ev.index]) {
        return { ok: false, error: '无效的 content_block_start 顺序或索引' };
      }
      const cb = Object.assign({}, ev.content_block || {});
      if (cb.type === 'text' && typeof cb.text !== 'string') cb.text = '';
      if (cb.type === 'thinking' && typeof cb.thinking !== 'string') cb.thinking = '';
      if (cb.type === 'tool_use') partialJson.set(ev.index, '');
      blocks[ev.index] = cb;
      openBlocks.add(ev.index);
      continue;
    }
    if (t === 'content_block_delta') {
      if (!openBlocks.has(ev.index)) return { ok: false, error: 'content_block_delta 缺少已打开的内容块' };
      const b = blocks[ev.index];
      const d = ev.delta || {};
      if (d.type === 'text_delta') b.text = (b.text || '') + (d.text || '');
      else if (d.type === 'thinking_delta') b.thinking = (b.thinking || '') + (d.thinking || '');
      else if (d.type === 'signature_delta') b.signature = (b.signature || '') + (d.signature || '');
      else if (d.type === 'input_json_delta') {
        partialJson.set(ev.index, (partialJson.get(ev.index) || '') + (d.partial_json || ''));
      }
      continue;
    }
    if (t === 'content_block_stop') {
      if (!openBlocks.delete(ev.index)) return { ok: false, error: 'content_block_stop 缺少已打开的内容块' };
      const b = blocks[ev.index];
      if (b && b.type === 'tool_use') {
        const raw = partialJson.get(ev.index) || '';
        try {
          b.input = raw ? JSON.parse(raw) : (b.input || {});
          if (!b.input || typeof b.input !== 'object' || Array.isArray(b.input)) throw new Error('not an object');
        } catch {
          return { ok: false, error: '工具参数 JSON 不完整或无效' };
        }
      }
      continue;
    }
    if (t === 'message_delta') {
      if (ev.delta) {
        if (ev.delta.stop_reason) msg.stop_reason = ev.delta.stop_reason;
        if (ev.delta.stop_sequence) msg.stop_sequence = ev.delta.stop_sequence;
      }
      if (ev.usage) msg.usage = Object.assign({}, msg.usage, ev.usage);
      continue;
    }
    if (t === 'message_stop') { sawStop = true; break; }
  }

  if (!sawStart || !sawStop || openBlocks.size || !msg.stop_reason) {
    return { ok: false, error: '上游消息不完整：缺少 message_start、content_block_stop、stop_reason 或 message_stop' };
  }

  msg.content = blocks.filter(Boolean).map((b) => {
    if (b.type === 'thinking') {
      return { type: 'thinking', thinking: b.thinking || '', signature: b.signature || '' };
    }
    if (b.type === 'text') return { type: 'text', text: b.text || '' };
    if (b.type === 'tool_use') return { type: 'tool_use', id: b.id, name: b.name, input: b.input || {} };
    return b;
  });

  // 一个块都没拼出来，说明上游没真给内容，交给上层重试
  if (!msg.content.length) {
    return { ok: false, error: `流里没有可组装的内容（stop=${sawStop}）` };
  }
  return { ok: true, message: msg };
}

module.exports = { collectAnthropicMessage, assemble };
