'use strict';

/**
 * 本地 mock 上游，用来验证网关的各个故障分支：
 *   429 重试 / 僵尸请求 / compaction 400 加密块 / 200 里藏 error / 思维强度解析
 * 通过请求头 x-test-scenario 选择场景，网关会原样透传这个头。
 */

const http = require('http');

const SCENARIOS = [
  'ok',
  '429-once',
  'zombie',
  'compact400',
  '200-error',
  'reasoning-low',
  'truncated',
  'truncated-err',
  'custom-tool',
];

function sseHead(res) {
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache',
    connection: 'keep-alive',
  });
}

function sseEvent(res, type, payload) {
  res.write(`event: ${type}\ndata: ${JSON.stringify(Object.assign({ type }, payload))}\n\n`);
}

function sendJson(res, status, obj) {
  const body = Buffer.from(JSON.stringify(obj));
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': String(body.length) });
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks)));
  });
}

function streamOk(res, opts = {}) {
  const effort = opts.effort || 'high';
  const created = opts.createdEffort || effort;
  sseHead(res);
  sseEvent(res, 'response.created', {
    response: { id: 'resp_mock', model: 'gpt-6-astra', status: 'in_progress', reasoning: { effort: created } },
  });
  sseEvent(res, 'response.in_progress', {
    response: { id: 'resp_mock', model: 'gpt-6-astra', status: 'in_progress' },
  });
  sseEvent(res, 'response.output_item.added', { item: { type: 'message', role: 'assistant' } });
  sseEvent(res, 'response.output_text.delta', { delta: 'hello from mock' });
  sseEvent(res, 'response.output_text.delta', { delta: ' upstream' });
  sseEvent(res, 'response.completed', {
    response: {
      id: 'resp_mock',
      model: 'gpt-6-astra',
      status: 'completed',
      reasoning: { effort },
      usage: { input_tokens: 123, output_tokens: 45, output_tokens_details: { reasoning_tokens: 12 } },
    },
  });
  res.end();
}

function streamAnthropic(res, model) {
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache',
    connection: 'keep-alive',
  });
  const ev = (t, d) => res.write(`event: ${t}\ndata: ${JSON.stringify(Object.assign({ type: t }, d))}\n\n`);
  ev('message_start', {
    message: {
      id: 'msg_mock',
      type: 'message',
      role: 'assistant',
      model,
      content: [],
      // 模拟 prompt cache 命中：input_tokens 只算未缓存部分
      usage: {
        input_tokens: 2,
        output_tokens: 1,
        cache_read_input_tokens: 120000,
        cache_creation_input_tokens: 0,
      },
    },
  });
  ev('content_block_start', { index: 0, content_block: { type: 'text', text: '' } });
  ev('content_block_delta', { index: 0, delta: { type: 'text_delta', text: 'hello from anthropic mock' } });
  ev('content_block_stop', { index: 0 });
  ev('message_delta', { delta: { stop_reason: 'end_turn', stop_sequence: null }, usage: { output_tokens: 9 } });
  ev('message_stop', {});
  res.end();
}

function startMock(port = 0) {
  const state = {
    counts: Object.create(null),
    requests: [],
    zombieDelayed: 0,
  };

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1');
    const scenario = String(req.headers['x-test-scenario'] || 'ok');
    const session = String(req.headers['session_id'] || '');
    const body = await readBody(req);

    state.requests.push({
      at: Date.now(),
      path: url.pathname,
      scenario,
      session,
      body: body.toString('utf8'),
      headers: req.headers,
    });

    if (url.pathname === '/mock/reset') {
      state.counts = Object.create(null);
      state.requests = [];
      state.zombieDelayed = 0;
      return sendJson(res, 200, { ok: true });
    }

    if (url.pathname === '/mock/state') {
      return sendJson(res, 200, {
        counts: state.counts,
        sessions: state.requests.map((r) => r.session),
        requests: state.requests.length,
      });
    }

    if (url.pathname === '/v1/models') {
      return sendJson(res, 200, { object: 'list', data: [{ id: 'gpt-6-astra', object: 'model' }] });
    }

    state.counts[scenario] = (state.counts[scenario] || 0) + 1;
    const n = state.counts[scenario];

    // ---- Anthropic 原生协议（Claude Code / Claude CLI）
    if (/\/messages(\/|$)/.test(url.pathname)) {
      let b = {};
      try {
        b = JSON.parse(body.toString('utf8'));
      } catch {
        /* ignore */
      }
      if (url.pathname.endsWith('/count_tokens')) return sendJson(res, 200, { input_tokens: 42 });
      if (scenario === 'anth-tool') {
        // 流式吐一个 tool_use 块，用来验证网关把 SSE 拼回非流式 JSON 时 input 没丢
        res.writeHead(200, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache',
          connection: 'keep-alive',
        });
        const ev = (t, d) => res.write(`event: ${t}\ndata: ${JSON.stringify(Object.assign({ type: t }, d))}\n\n`);
        ev('message_start', {
          message: { id: 'msg_tool', type: 'message', role: 'assistant', model: 'claude-fable-5-2', content: [], usage: { input_tokens: 5, output_tokens: 1 } },
        });
        ev('content_block_start', { index: 0, content_block: { type: 'tool_use', id: 'toolu_1', name: 'Bash', input: {} } });
        ev('content_block_delta', { index: 0, delta: { type: 'input_json_delta', partial_json: '{"command":' } });
        ev('content_block_delta', { index: 0, delta: { type: 'input_json_delta', partial_json: '"ls -la"}' } });
        ev('content_block_stop', { index: 0 });
        ev('message_delta', { delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 12 } });
        ev('message_stop', {});
        res.end();
        return;
      }
      if (scenario === 'anth-compact-short') {
        // 复现真实故障：压缩请求只回 9 个字符（output=8），客户端却当成功，
        // 上下文一点没变小，下一轮又触发压缩（日志里 messages 一路涨）。
        res.writeHead(200, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache',
          connection: 'keep-alive',
        });
        const ev = (t, d) => res.write(`event: ${t}\ndata: ${JSON.stringify(Object.assign({ type: t }, d))}\n\n`);
        ev('message_start', {
          message: {
            id: 'msg_compact',
            type: 'message',
            role: 'assistant',
            model: b.model || 'claude-fable-5-2',
            content: [],
            usage: { input_tokens: 2, output_tokens: 1, cache_read_input_tokens: 67584 },
          },
        });
        ev('content_block_start', { index: 0, content_block: { type: 'text', text: '' } });
        ev('content_block_delta', { index: 0, delta: { type: 'text_delta', text: 'Summary:.' } });
        ev('content_block_stop', { index: 0 });
        ev('message_delta', { delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 8 } });
        ev('message_stop', {});
        res.end();
        return;
      }
      if (scenario === 'anth-hang') {
        // 完全不回响应，模拟上游排队；用来验证客户端断开后网关是否还会重试
        const timer = setTimeout(() => {
          if (!res.destroyed) streamAnthropic(res, b.model || 'claude-fable-5-2');
        }, 15000);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      if (scenario === 'anth-429-by-key') {
        // 只有某一把 key 被限流，换另一把就能通：用来验证 key 轮换
        const used = String(req.headers['x-api-key'] || req.headers.authorization || '').replace(/^Bearer\s+/i, '');
        if (used === 'sk-bad-key') {
          return sendJson(res, 429, {
            type: 'error',
            error: { type: 'rate_limit_error', message: 'mock 429 for sk-bad-key' },
          });
        }
        return streamAnthropic(res, b.model || 'claude-fable-5-2');
      }
      if (scenario === 'anth-503') {
        return sendJson(res, 503, { error: { message: 'Service Unavailable', type: 'error' }, type: 'error' });
      }
      // 复现同一个模型的小包探针 503、真实流式请求成功。
      if (scenario === 'anth-probe-503' && b.max_tokens === 1) {
        return sendJson(res, 503, { error: { message: 'Service Unavailable', type: 'error' }, type: 'error' });
      }
      // 中转把"模型整体没容量"塞进 429，body 是 Service Unavailable（真实抓包就是这样）
      if (scenario === 'anth-429-no-channel') {
        return sendJson(res, 429, { error: { message: 'Service Unavailable', type: 'error' }, type: 'error' });
      }
      if (scenario === 'anth-model-dead' && b.model !== 'claude-opus-4-5-20251101') {
        return sendJson(res, 503, { error: { message: 'Service Unavailable', type: 'error' }, type: 'error' });
      }
      if (scenario === 'anth-429-once' && n === 1) {
        return sendJson(res, 429, {
          type: 'error',
          error: { type: 'rate_limit_error', message: 'mock 429 (anthropic)' },
        });
      }
      if (scenario === 'anth-thinking-400' && body.toString('utf8').includes('signature')) {
        return sendJson(res, 400, {
          type: 'error',
          error: {
            type: 'invalid_request_error',
            message: 'messages.1.content.0: thinking block signature is invalid (mock 400)',
          },
        });
      }
      return streamAnthropic(res, b.model || 'claude-fable-5-2');
    }

    // 场景 1：第一次 429，之后成功（验证重试 + 切号）
    if (scenario === '429-once' && n === 1) {
      return sendJson(res, 429, {
        error: {
          message: '当前分组上游负载已饱和，请稍后再试 (mock 429)',
          type: 'rate_limit_error',
          code: 'rate_limit_exceeded',
        },
      });
    }

    // 场景 1b：渠道打爆（Any 的真实文案），验证按限流处理并切号
    if (scenario === 'channel-fail' && n === 1) {
      return sendJson(res, 500, {
        error: {
          message: '当前模型 gpt-6-astra 负载已经达到上限，请稍后重试 (mock channel-fail)',
          type: 'new_api_error',
          code: 'get_channel_failed',
        },
      });
    }

    // 场景 1c：模型整体无容量（怎么换号都一样）
    if (scenario === 'channel-fail-always') {
      return sendJson(res, 500, {
        error: {
          message: '当前模型 负载已经达到上限，请稍后重试 (mock channel-fail-always)',
          type: 'new_api_error',
          code: 'get_channel_failed',
        },
      });
    }

    // 场景 1d：指定模型整体无渠道，换别的模型才有（验证模型降级）
    if (scenario === 'model-dead') {
      let model = '';
      try {
        model = JSON.parse(body.toString('utf8')).model || '';
      } catch {
        /* ignore */
      }
      if (model !== 'gpt-6.1-sol') {
        return sendJson(res, 500, {
          error: {
            message: `当前模型 ${model} 负载已经达到上限，请稍后重试 (mock model-dead)`,
            type: 'new_api_error',
            code: 'get_channel_failed',
          },
        });
      }
      return streamOk(res);
    }

    // 场景 2：第一次请求完全不吐字节（僵尸请求）
    if (scenario === 'zombie' && n === 1) {
      state.zombieDelayed++;
      const timer = setTimeout(() => {
        if (!res.destroyed) streamOk(res);
      }, 5000);
      res.on('close', () => clearTimeout(timer));
      return;
    }

    // 场景 3b：普通 /responses 请求里带加密块也 400（用来验证 onlyCompaction 不误伤）
    if (scenario === 'compact400' && !url.pathname.includes('/compact')) {
      if (body.toString('utf8').includes('encrypted_content')) {
        return sendJson(res, 400, {
          error: {
            message: 'Invalid value for input: encrypted content could not be decrypted (mock 400)',
            type: 'invalid_request_error',
            param: 'input',
          },
        });
      }
    }

    // 场景 3：compaction 遇到加密块就 400
    if (url.pathname.includes('/compact')) {
      const text = body.toString('utf8');
      if (scenario === 'compact400' && text.includes('encrypted_content')) {
        return sendJson(res, 400, {
          error: {
            message: 'Invalid value for input: encrypted content could not be decrypted (mock 400)',
            type: 'invalid_request_error',
            param: 'input',
          },
        });
      }
      return sendJson(res, 200, { id: 'cmp_mock', object: 'response.compaction', output: [] });
    }

    // 场景 4：200 但 body 是 error 对象
    if (scenario === '200-error' && n === 1) {
      return sendJson(res, 200, { error: { message: 'upstream overloaded (mock 200-error)', type: 'server_error' } });
    }

    // 场景 5：请求 high，实际只给 low（降智）
    if (scenario === 'reasoning-low') {
      return streamOk(res, { effort: 'low', createdEffort: 'low' });
    }

    // 场景 6：吐了一半就关连接，没有 response.completed
    // 复现线上"输出一半就断"：上游被区域 token 限额打断时就是这种行为
    if (scenario === 'truncated') {
      sseHead(res);
      sseEvent(res, 'response.created', {
        response: { id: 'resp_cut', model: 'gpt-6-astra', status: 'in_progress', reasoning: { effort: 'high' } },
      });
      sseEvent(res, 'response.in_progress', { response: { id: 'resp_cut', status: 'in_progress' } });
      sseEvent(res, 'response.output_item.added', { item: { type: 'message', role: 'assistant' } });
      sseEvent(res, 'response.output_text.delta', { delta: '写到一半' });
      res.end(); // 关键：没有终止事件
      return;
    }

    // 场景 7：推流途中回错误事件（japaneast token 限额），然后断流
    if (scenario === 'truncated-err') {
      sseHead(res);
      sseEvent(res, 'response.created', {
        response: { id: 'resp_cut2', model: 'gpt-6.1-sol', status: 'in_progress', reasoning: { effort: 'max' } },
      });
      sseEvent(res, 'response.output_item.added', { item: { type: 'message', role: 'assistant' } });
      sseEvent(res, 'response.output_text.delta', { delta: '写到一半' });
      sseEvent(res, 'error', {
        error: {
          type: 'too_many_requests',
          code: 'rate_limit_exceeded',
          message: 'Your requests to gpt-6.1-sol for gpt-6.1-sol in japaneast have exceeded token rate limit.',
        },
      });
      res.end();
      return;
    }

    // 场景 8：Codex 自定义工具（freeform），只有 custom_tool_call_input.delta，没有正文
    if (scenario === 'custom-tool') {
      sseHead(res);
      sseEvent(res, 'response.created', {
        response: { id: 'resp_tool', model: 'gpt-6-astra', status: 'in_progress', reasoning: { effort: 'high' } },
      });
      sseEvent(res, 'response.output_item.added', { item: { type: 'custom_tool_call', id: 'ct_1' } });
      sseEvent(res, 'response.custom_tool_call_input.delta', { delta: '*** Begin Patch\n' });
      sseEvent(res, 'response.custom_tool_call_input.delta', { delta: '*** End Patch\n' });
      sseEvent(res, 'response.custom_tool_call_input.done', { input: '*** Begin Patch\n*** End Patch\n' });
      sseEvent(res, 'response.output_item.done', { item: { type: 'custom_tool_call', id: 'ct_1' } });
      sseEvent(res, 'response.completed', {
        response: {
          id: 'resp_tool',
          model: 'gpt-6-astra',
          status: 'completed',
          reasoning: { effort: 'high' },
          usage: { input_tokens: 100, output_tokens: 60 },
        },
      });
      res.end();
      return;
    }

    return streamOk(res);
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => {
      const actual = server.address().port;
      resolve({
        port: actual,
        baseUrl: `http://127.0.0.1:${actual}/v1`,
        state,
        close: () => new Promise((r) => server.close(r)),
      });
    });
  });
}

module.exports = { startMock, SCENARIOS };

if (require.main === module) {
  startMock(Number(process.argv[2] || 8899)).then((m) => {
    process.stdout.write(`mock upstream on ${m.baseUrl}\n`);
  });
}
