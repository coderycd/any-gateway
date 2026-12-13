'use strict';

/**
 * 端到端冒烟测试：起一个 mock 上游 + 真实网关进程，逐条验证故障分支。
 *   node test/smoke.js
 */

const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const http = require('http');

const { startMock } = require('./mock-upstream');

const GATEWAY = path.join(__dirname, '..', 'gateway.js');
const C = {
  reset: '\x1b[0m',
  green: '\x1b[32m',
  red: '\x1b[31m',
  yellow: '\x1b[33m',
  gray: '\x1b[90m',
  cyan: '\x1b[36m',
};

let passed = 0;
let failed = 0;

function ok(name, detail) {
  passed++;
  process.stdout.write(`  ${C.green}PASS${C.reset} ${name}${detail ? ` ${C.gray}(${detail})${C.reset}` : ''}\n`);
}

function bad(name, detail) {
  failed++;
  process.stdout.write(`  ${C.red}FAIL${C.reset} ${name}${detail ? ` ${C.gray}(${detail})${C.reset}` : ''}\n`);
}

function assert(name, cond, detail) {
  if (cond) ok(name, detail);
  else bad(name, detail);
}

function freePort() {
  return new Promise((resolve) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      srv.close(() => resolve(p));
    });
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitHealth(base, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`${base}/__gateway/health`);
      if (r.ok) return true;
    } catch {
      /* 还没起来 */
    }
    await sleep(120);
  }
  return false;
}

function sseBody(text = 'hi', effort = 'high') {
  return {
    model: 'gpt-6-astra',
    stream: true,
    reasoning: { effort, summary: 'auto' },
    input: [{ type: 'message', role: 'user', content: [{ type: 'input_text', text }] }],
  };
}

async function post(base, pathname, body, headers = {}, signal) {
  return fetch(`${base}${pathname}`, {
    method: 'POST',
    headers: Object.assign({ 'content-type': 'application/json', accept: 'text/event-stream' }, headers),
    body: JSON.stringify(body),
    signal,
  });
}

function anthBody(extra) {
  return Object.assign(
    {
      model: 'claude-fable-5-2',
      max_tokens: 64,
      stream: true,
      messages: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }],
      metadata: { user_id: 'user_abc_account_1111_session_2222' },
    },
    extra || {}
  );
}

/** 起一个网关实例，返回句柄（新测试用，避免和上面的老用例互相污染） */
async function startGateway(cfgObj, mockBaseUrl, key, tmp) {
  const port = await freePort();
  const cfgFile = path.join(tmp, `config-${port}.json`);
  fs.writeFileSync(cfgFile, JSON.stringify(cfgObj, null, 2));
  const child = spawn(
    process.execPath,
    [GATEWAY, '--config', cfgFile, '--port', String(port), '--upstream', mockBaseUrl, '--key', key],
    { stdio: ['ignore', 'pipe', 'pipe'] }
  );
  let out = '';
  child.stdout.on('data', (d) => (out += d.toString()));
  child.stderr.on('data', (d) => (out += d.toString()));
  const base = `http://127.0.0.1:${port}`;
  const ready = await waitHealth(base);
  return { child, base, out: () => out, ready };
}

async function main() {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-'));
  const mock = await startMock(0);
  const port = await freePort();

  const cfgFile = path.join(tmp, 'config.json');
  fs.writeFileSync(
    cfgFile,
    JSON.stringify(
      {
        retry: { baseDelayMs: 60, maxDelayMs: 400, maxAttempts: 3, channelMaxAttempts: 2 },
        model: { cooldownMs: 2000 },
        compact: { stripEncryptedOn400: true },
        timeout: { firstEventMs: 700, idleMs: 10000 },
        log: { dir: path.join(tmp, 'logs'), level: 'debug', color: false },
      },
      null,
      2
    )
  );

  const child = spawn(
    process.execPath,
    [
      GATEWAY,
      '--config',
      cfgFile,
      '--port',
      String(port),
      '--upstream',
      mock.baseUrl,
      '--key',
      'sk-test-0000000000',
    ],
    { stdio: ['ignore', 'pipe', 'pipe'] }
  );

  let out = '';
  child.stdout.on('data', (d) => {
    out += d.toString();
    if (process.env.VERBOSE) process.stdout.write(d);
  });
  child.stderr.on('data', (d) => {
    out += d.toString();
    if (process.env.VERBOSE) process.stderr.write(d);
  });

  const base = `http://127.0.0.1:${port}`;
  const ready = await waitHealth(base);
  if (!ready) {
    process.stderr.write(out);
    throw new Error('网关启动失败');
  }

  process.stdout.write(`\n${C.cyan}Any Gateway 冒烟测试${C.reset}  网关=${base}  mock=${mock.baseUrl}\n\n`);

  try {
    // ---- 1. 429 重试 + 切号
    {
      const t0 = Date.now();
      const r = await post(base, '/v1/responses', sseBody(), {
        session_id: 'client-sess-1',
        'x-test-scenario': '429-once',
      });
      const text = await r.text();
      const ms = Date.now() - t0;
      assert('429 后自动重试成功', r.status === 200 && text.includes('hello from mock'), `status=${r.status} ${ms}ms`);

      const reqs = mock.state.requests.filter((x) => x.path === '/v1/responses');
      assert('首次请求被 429', reqs.length >= 2, `mock 收到 ${reqs.length} 次`);
      const s1 = reqs[0].session;
      const s2 = reqs[1].session;
      assert('重试时更换了上游会话 ID', s1 && s2 && s1 !== s2, `${s1.slice(0, 8)} -> ${s2.slice(0, 8)}`);
      assert('首次透传客户端会话 ID', s1 === 'client-sess-1', s1);

      const st = await (await fetch(`${base}/__gateway/stats`)).json();
      assert('统计里记录了 429', st.retry429 >= 1, `retry429=${st.retry429} retries=${st.retries}`);
    }

    // ---- 1b. 渠道失败（500 + get_channel_failed）也要切号
    {
      mock.state.counts['channel-fail'] = 0;
      const before = mock.state.requests.length;
      const r = await post(base, '/v1/responses', sseBody(), {
        session_id: 'client-channel-1',
        'x-test-scenario': 'channel-fail',
      });
      const text = await r.text();
      assert('渠道失败后切号重试成功', r.status === 200 && text.includes('hello from mock'), `status=${r.status}`);
      const reqs = mock.state.requests.slice(before);
      assert('渠道失败重试了 2 次', reqs.length === 2, `${reqs.length} 次`);
      assert(
        '渠道失败时更换了会话 ID',
        reqs.length === 2 && reqs[0].session !== reqs[1].session,
        `${(reqs[0] || {}).session} -> ${(reqs[1] || {}).session}`
      );
    }

    // ---- 2. 僵尸请求：上游不吐字节，网关掐断重试
    {
      mock.state.counts.zombie = 0;
      const t0 = Date.now();
      const r = await post(base, '/v1/responses', sseBody(), {
        session_id: 'client-zombie',
        'x-test-scenario': 'zombie',
      });
      const text = await r.text();
      const ms = Date.now() - t0;
      assert('无首字请求被掐断并重试成功', r.status === 200 && text.includes('hello from mock'), `${ms}ms`);
      assert('没有傻等上游 5 秒', ms < 4500, `${ms}ms`);
      const st = await (await fetch(`${base}/__gateway/stats`)).json();
      assert('统计里记录了僵尸重试', st.zombieRetries >= 1, `zombie=${st.zombieRetries}`);
    }

    // ---- 2b. 模型整体无容量：切号无效时提前放弃 + 短期快速失败
    {
      mock.state.counts['channel-fail-always'] = 0;
      const before = mock.state.requests.length;
      const body = Object.assign(sseBody(), { model: 'gpt-test-saturated' });
      const t0 = Date.now();
      const r = await post(base, '/v1/responses', body, { 'x-test-scenario': 'channel-fail-always' });
      await r.text();
      const ms = Date.now() - t0;
      const reqs = mock.state.requests.slice(before);
      assert(
        '模型无容量时提前放弃（不等满 6 次）',
        r.status === 500 && reqs.length === 2,
        `status=${r.status} tries=${reqs.length} ${ms}ms`
      );
      assert('每次尝试都换了会话 ID', new Set(reqs.map((x) => x.session)).size === reqs.length, `${reqs.length} 个不同会话`);

      const t1 = Date.now();
      const r2 = await post(base, '/v1/responses', body, { 'x-test-scenario': 'channel-fail-always' });
      await r2.text();
      const ms2 = Date.now() - t1;
      assert('冷却期内后续请求快速失败', r2.status === 503 && ms2 < 500, `status=${r2.status} ${ms2}ms`);
    }

    // ---- 3. compaction 400：剥离加密块后重试
    {
      const body = {
        model: 'gpt-6-astra',
        input: [
          { type: 'reasoning', id: 'rs_1', encrypted_content: 'ZmFrZS1lbmNyeXB0ZWQ=' },
          { type: 'message', role: 'user', content: [{ type: 'input_text', text: 'compress please' }] },
        ],
      };
      const r = await post(base, '/v1/responses/compact', body, {
        accept: 'application/json',
        'x-test-scenario': 'compact400',
      });
      const text = await r.text();
      assert('compaction 400 后剥离重试成功', r.status === 200 && text.includes('cmp_mock'), `status=${r.status}`);

      const compactReqs = mock.state.requests.filter((x) => x.path.includes('/compact'));
      const last = compactReqs[compactReqs.length - 1];
      assert('重试请求已剔除 encrypted_content', last && !last.body.includes('encrypted_content'));
      assert('重试请求保留了可见对话文本', last && last.body.includes('compress please'));

      const st = await (await fetch(`${base}/__gateway/stats`)).json();
      assert('统计里记录了剥离重试', st.stripRetries >= 1, `strip=${st.stripRetries}`);
    }

    // ---- 4. 普通请求 400：默认不剥离（避免持续 0 缓存）
    {
      const before = mock.state.requests.length;
      const body = {
        model: 'gpt-6-astra',
        stream: true,
        input: [{ type: 'reasoning', id: 'rs_2', encrypted_content: 'ZmFrZQ==' }],
      };
      const r = await post(base, '/v1/responses', body, { 'x-test-scenario': 'compact400' });
      await r.text();
      assert('非 compaction 的 400 不做剥离', r.status === 400, `status=${r.status}`);
      const reqs = mock.state.requests.slice(before);
      assert('非 compaction 只请求了一次', reqs.length === 1, `${reqs.length} 次`);
      assert('原始加密块被原样保留', reqs[0] && reqs[0].body.includes('encrypted_content'));
    }

    // ---- 4b. 上游输出一半就断流：必须让客户端看到"失败"，不能当成功收下
    {
      const r = await post(base, '/v1/responses', sseBody('cut me'), {
        session_id: 'client-truncated',
        'x-test-scenario': 'truncated',
      });
      const text = await r.text();
      assert('断流时客户端能拿到已经输出的内容', text.includes('写到一半'), `${text.length} 字节`);
      assert(
        '断流时补发 response.failed，客户端不会把半截当完整回答',
        /event: response\.failed/.test(text) && /stream_truncated/.test(text),
        text.slice(-160).replace(/\n/g, ' ')
      );
      assert('断流不会重试（重试会重复输出）', mock.state.counts.truncated === 1, `${mock.state.counts.truncated} 次`);
      const st = await (await fetch(`${base}/__gateway/stats`)).json();
      assert('统计里记录了断流', st.truncated >= 1, `truncated=${st.truncated}`);
    }

    // ---- 4c. 推流途中上游报错（japaneast token 限额）
    {
      const r = await post(base, '/v1/responses', sseBody('err mid'), {
        session_id: 'client-truncated-err',
        'x-test-scenario': 'truncated-err',
      });
      const text = await r.text();
      assert('中途报错也补发失败事件', /event: response\.failed/.test(text), text.slice(-160).replace(/\n/g, ' '));
    }

    // ---- 4d. Codex 自定义工具：只有 custom_tool_call_input.delta，正常完成
    {
      const r = await post(base, '/v1/responses', sseBody('patch it'), {
        session_id: 'client-custom-tool',
        'x-test-scenario': 'custom-tool',
      });
      const text = await r.text();
      assert('自定义工具调用正常完成', r.status === 200 && /response\.completed/.test(text), `status=${r.status}`);
    }

    // ---- 5. 200 里藏 error 对象
    {
      mock.state.counts['200-error'] = 0;
      const r = await post(
        base,
        '/v1/responses',
        sseBody('retry me'),
        { accept: 'application/json', 'x-test-scenario': '200-error' }
      );
      const text = await r.text();
      assert('200+error 被识别并重试', r.status === 200 && text.includes('hello from mock'), `status=${r.status}`);
    }

    // ---- 6. 思维强度解析 / 降级告警
    {
      const r = await post(base, '/v1/responses', sseBody('think', 'high'), { 'x-test-scenario': 'reasoning-low' });
      await r.text();
      await sleep(120);
      assert('解析出实际思维强度 low', /actual=low|"actual":"low"/.test(out) || out.includes('思维强度'), '');
      assert('检测到降级并告警', out.includes('思维强度被降级'), '');
    }

    // ---- 7. 图片压缩（需要 sharp，没装就跳过）
    {
      let sharp = null;
      try {
        sharp = require('sharp');
      } catch {
        sharp = null;
      }
      if (!sharp) {
        process.stdout.write(`  ${C.yellow}SKIP${C.reset} 图片压缩（未安装 sharp，可 npm install）\n`);
      } else {
        const w = 2600;
        const h = 1800;
        const raw = Buffer.alloc(w * h * 3);
        for (let y = 0; y < h; y++) {
          for (let x = 0; x < w; x++) {
            const o = (y * w + x) * 3;
            raw[o] = (x * 255) / w;
            raw[o + 1] = (y * 255) / h;
            raw[o + 2] = (x ^ y) & 255;
          }
        }
        const png = await sharp(raw, { raw: { width: w, height: h, channels: 3 } }).png().toBuffer();
        const dataUrl = `data:image/png;base64,${png.toString('base64')}`;
        const body = {
          model: 'gpt-6-astra',
          stream: true,
          input: [
            { type: 'message', role: 'user', content: [{ type: 'input_text', text: 'look at this' }] },
            { type: 'input_image', image_url: dataUrl },
          ],
        };
        const originalLen = JSON.stringify(body).length;
        const before = mock.state.requests.length;
        const r = await post(base, '/v1/responses', body, { 'x-test-scenario': 'ok' });
        await r.text();
        const sent = mock.state.requests.slice(before).pop();
        const sentLen = sent ? sent.body.length : 0;
        let parsed = null;
        try {
          parsed = JSON.parse(sent.body);
        } catch {
          /* ignore */
        }
        const img = parsed && parsed.input && parsed.input.find((x) => x.type === 'input_image');
        assert(
          '大图请求被压缩',
          sentLen > 0 && sentLen < originalLen * 0.5,
          `${(originalLen / 1024).toFixed(0)}KB -> ${(sentLen / 1024).toFixed(0)}KB`
        );
        assert('压缩后仍是合法 data URL', !!(img && /^data:image\/jpeg;base64,/.test(img.image_url)));
      }
    }

    // ---- 8. 健康检查 / 模型列表透传
    {
      const h = await (await fetch(`${base}/__gateway/health`)).json();
      assert('健康检查可用', h.ok === true && h.upstream === mock.baseUrl, h.upstream);
      const m = await fetch(`${base}/v1/models`);
      const mj = await m.json();
      assert('GET /v1/models 透传', m.status === 200 && mj.data && mj.data[0].id === 'gpt-6-astra');
    }

    // ---- 9. 错误详情落盘
    {
      const files = fs.readdirSync(path.join(tmp, 'logs')).filter((f) => f.endsWith('.jsonl'));
      const content = files.map((f) => fs.readFileSync(path.join(tmp, 'logs', f), 'utf8')).join('\n');
      assert('JSONL 日志已生成', files.length > 0, files.join(','));
      assert('日志里保留了上游错误原文', content.includes('encrypted content could not be decrypted'));
      assert('日志里不含明文 API Key', !content.includes('sk-test-0000000000'));
    }
  } finally {
    child.kill();
    await mock.close();
    await sleep(100);
    try {
      fs.rmSync(tmp, { recursive: true, force: true });
    } catch {
      /* ignore */
    }
  }

  // ---- 9. 网络故障：限次 + 不换号 + 熔断
  {
    process.stdout.write(`\n${C.cyan}网络故障策略${C.reset}\n`);
    const tmp2 = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-net-'));
    const cfgFile2 = path.join(tmp2, 'config.json');
    fs.writeFileSync(
      cfgFile2,
      JSON.stringify({
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 6, networkMaxAttempts: 2 },
        timeout: { firstEventMs: 2000, idleMs: 5000 },
        log: { dir: path.join(tmp2, 'logs'), level: 'debug', color: false },
        startup: { check: false },
      })
    );
    // 熔断阈值调低，便于测试
    const cfgObj = JSON.parse(fs.readFileSync(cfgFile2, 'utf8'));
    cfgObj.retry.circuitBreaker = { threshold: 2, cooldownMs: 8000 };
    fs.writeFileSync(cfgFile2, JSON.stringify(cfgObj));

    // Keep the failure endpoint reserved: a released "unused" port can be
    // claimed by another local test and accidentally return a real response.
    const failingUpstream = net.createServer((socket) => socket.destroy());
    await new Promise((resolve) => failingUpstream.listen(0, '127.0.0.1', resolve));
    const deadPort = failingUpstream.address().port;
    const gwPort = await freePort();
    const child2 = spawn(
      process.execPath,
      [GATEWAY, '--config', cfgFile2, '--port', String(gwPort), '--upstream', `http://127.0.0.1:${deadPort}/v1`, '--key', 'sk-test'],
      { stdio: ['ignore', 'pipe', 'pipe'] }
    );
    let out2 = '';
    child2.stdout.on('data', (d) => (out2 += d.toString()));
    child2.stderr.on('data', (d) => (out2 += d.toString()));

    const base2 = `http://127.0.0.1:${gwPort}`;
    const ready2 = await waitHealth(base2);
    assert('第二个网关实例启动', ready2);

    try {
      const t0 = Date.now();
      const r1 = await post(base2, '/v1/responses', sseBody(), { session_id: 'net-1', 'x-test-scenario': 'ok' });
      await r1.text();
      const ms1 = Date.now() - t0;
      assert('网络故障返回 502', r1.status === 502, `status=${r1.status}`);
      assert('网络故障不跑满 6 次', ms1 < 6000, `${ms1}ms`);

      const st = await (await fetch(`${base2}/__gateway/stats`)).json();
      assert('网络故障只尝试 2 次', st.attempts === 2, `attempts=${st.attempts}`);
      assert('网络故障不换会话', !out2.includes('已切换上游会话'));

      const t1 = Date.now();
      const r2 = await post(base2, '/v1/responses', sseBody(), { session_id: 'net-1', 'x-test-scenario': 'ok' });
      await r2.text();
      const ms2 = Date.now() - t1;
      assert('连续失败后熔断，立即返回 503', r2.status === 503 && ms2 < 800, `status=${r2.status} ${ms2}ms`);
      assert('日志里有熔断记录', out2.includes('熔断'));
    } finally {
      child2.kill();
      await new Promise((resolve) => failingUpstream.close(resolve));
      await sleep(100);
      try {
        fs.rmSync(tmp2, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ---- 10. 模型降级：主模型整体无渠道时自动换备用模型
  {
    process.stdout.write(`\n${C.cyan}模型降级${C.reset}\n`);
    const tmp3 = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-fb-'));
    const mock3 = await startMock(0);
    const cfgFile3 = path.join(tmp3, 'config.json');
    fs.writeFileSync(
      cfgFile3,
      JSON.stringify({
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 6, channelMaxAttempts: 2 },
        model: { default: 'gpt-6-astra', cooldownMs: 30000, maxCooldownMs: 60000, fallback: ['gpt-6.1-sol'] },
        timeout: { firstEventMs: 3000, idleMs: 8000 },
        log: { dir: path.join(tmp3, 'logs'), level: 'debug', color: false },
        startup: { check: false },
      })
    );
    const gwPort3 = await freePort();
    const child3 = spawn(
      process.execPath,
      [GATEWAY, '--config', cfgFile3, '--port', String(gwPort3), '--upstream', mock3.baseUrl, '--key', 'sk-test'],
      { stdio: ['ignore', 'pipe', 'pipe'] }
    );
    let out3 = '';
    child3.stdout.on('data', (d) => (out3 += d.toString()));
    child3.stderr.on('data', (d) => (out3 += d.toString()));

    const base3 = `http://127.0.0.1:${gwPort3}`;
    const ready3 = await waitHealth(base3);
    assert('降级测试网关启动', ready3);

    try {
      const before = mock3.state.requests.length;
      const r = await post(base3, '/v1/responses', Object.assign(sseBody(), { model: 'gpt-6-astra' }), {
        session_id: 'fb-1',
        'x-test-scenario': 'model-dead',
      });
      const text = await r.text();
      assert('主模型无渠道时降级后成功', r.status === 200 && text.includes('hello from mock'), `status=${r.status}`);

      const reqs = mock3.state.requests.slice(before);
      const models = reqs.map((x) => {
        try {
          return JSON.parse(x.body).model;
        } catch {
          return '';
        }
      });
      assert('先试主模型再换备用模型', models[0] === 'gpt-6-astra' && models.includes('gpt-6.1-sol'), models.join(' -> '));
      assert('降级后请求体里的 model 已改写', models[models.length - 1] === 'gpt-6.1-sol', models[models.length - 1]);
      assert('日志里记录了按配置尝试备用模型', out3.includes('按配置尝试备用模型'), '');

      // 主模型已进冷却：下一个请求应直接走备用模型
      const before2 = mock3.state.requests.length;
      const t0 = Date.now();
      const r2 = await post(base3, '/v1/responses', Object.assign(sseBody(), { model: 'gpt-6-astra' }), {
        session_id: 'fb-2',
        'x-test-scenario': 'model-dead',
      });
      await r2.text();
      const ms2 = Date.now() - t0;
      const reqs2 = mock3.state.requests.slice(before2);
      const models2 = reqs2.map((x) => {
        try {
          return JSON.parse(x.body).model;
        } catch {
          return '';
        }
      });
      assert('冷却期内直接走备用模型', r2.status === 200 && models2[0] === 'gpt-6.1-sol', `${models2.join(',')} ${ms2}ms`);
      assert('冷却期内不再白试主模型', reqs2.length === 1, `${reqs2.length} 次请求`);

      const st3 = await (await fetch(`${base3}/__gateway/stats`)).json();
      assert('统计里记录了降级次数', st3.fallbacks >= 1, `fallbacks=${st3.fallbacks}`);
    } finally {
      child3.kill();
      await mock3.close();
      await sleep(100);
      try {
        fs.rmSync(tmp3, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ Anthropic 原生协议（Claude Code / Claude CLI） ============
  {
    const tmpA = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-anth-'));
    const mockA = await startMock(0);
    const gwA = await startGateway(
      {
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 4, channelMaxAttempts: 2 },
        compact: { stripEncryptedOn400: true },
        model: {
          cooldownMs: 30000, // 本组最后一项验证管理接口清除已开启的模型冷却
          anthropicDefault: 'claude-fable-5-2',
          anthropicFallback: [],
          aliases: { 'claude-opus-5': 'claude-fable-5-2' },
        },
        timeout: { firstEventMs: 2000, idleMs: 8000 },
        log: { dir: path.join(tmpA, 'logs'), level: 'debug', color: false },
        // 体检提示默认按会话节流 120s；测试里要断言每一条，所以关掉节流
        advise: { repeatMs: 0 },
        // 通道预检单独测（会多打一次上游，影响本块按索引取请求的断言）
        preflight: { enabled: false },
        startup: { check: false },
      },
      mockA.baseUrl,
      'sk-anth-test',
      tmpA
    );
    assert('Claude 协议网关启动', gwA.ready);

    try {
      // 1) 基本流式：路径归一化、注入 key、补 anthropic-version
      const before = mockA.state.requests.length;
      const r1 = await post(gwA.base, '/v1/messages', anthBody(), {
        'x-test-scenario': 'ok',
        'x-api-key': 'sk-client-placeholder',
      });
      const t1 = await r1.text();
      assert(
        'Claude 流式请求成功',
        r1.status === 200 && t1.includes('hello from anthropic mock'),
        `status=${r1.status}`
      );
      const req1 = mockA.state.requests[before];
      assert('路径归一化为 /v1/messages', req1 && req1.path === '/v1/messages', req1 && req1.path);
      assert('网关注入了上游 x-api-key', req1 && req1.headers['x-api-key'] === 'sk-anth-test', req1 && req1.headers['x-api-key']);
      assert('补上了 anthropic-version', req1 && !!req1.headers['anthropic-version'], req1 && req1.headers['anthropic-version']);
      assert('不透传 Codex 的 session_id 头', req1 && !req1.headers['session_id'], '');
      await sleep(300); // 等流结束那行日志刷出来
      assert('日志里能看到缓存命中情况', gwA.out().includes('cacheRead=120000'), 'cacheRead');

      // 2) 429 后切号：metadata.user_id 必须换
      const before2 = mockA.state.requests.length;
      const r2 = await post(gwA.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-429-once' });
      const t2 = await r2.text();
      const reqs2 = mockA.state.requests.slice(before2);
      const uids = reqs2.map((x) => {
        try {
          return JSON.parse(x.body).metadata.user_id;
        } catch {
          return '';
        }
      });
      assert('Claude 429 后重试成功', r2.status === 200 && t2.includes('hello'), `status=${r2.status} tries=${reqs2.length}`);
      assert('重试时换了 metadata.user_id', uids.length >= 2 && uids[0] !== uids[1], uids.join(' | '));
      assert('换号保留了 user_id 前缀', /^user_abc_account_1111_session_/.test(uids[uids.length - 1] || ''), uids[uids.length - 1]);

      // 3) compaction 400 + thinking 块 → 剥离后重试
      const before3 = mockA.state.requests.length;
      const bodyThinking = anthBody({
        messages: [
          { role: 'user', content: [{ type: 'text', text: 'hi' }] },
          {
            role: 'assistant',
            content: [
              { type: 'thinking', thinking: 'let me think', signature: 'sig-abc-123' },
              { type: 'text', text: 'hello' },
            ],
          },
          {
            role: 'user',
            content: [{ type: 'text', text: 'Your task is to create a detailed summary of the conversation so far' }],
          },
        ],
      });
      const r3 = await post(gwA.base, '/v1/messages', bodyThinking, { 'x-test-scenario': 'anth-thinking-400' });
      const t3 = await r3.text();
      const reqs3 = mockA.state.requests.slice(before3);
      const last3 = reqs3[reqs3.length - 1];
      assert('thinking 块 400 后剥离重试成功', r3.status === 200 && t3.includes('hello'), `status=${r3.status}`);
      assert('重试请求里已无 thinking 块', last3 && !last3.body.includes('signature'), `${reqs3.length} 次`);

      // 3b) 非流式请求：上游改成流式，网关收完拼回 JSON
      const beforeNs = mockA.state.requests.length;
      const rNs = await post(
        gwA.base,
        '/v1/messages',
        anthBody({ stream: false }),
        { 'x-test-scenario': 'ok' }
      );
      const tNs = await rNs.text();
      let jNs = null;
      try {
        jNs = JSON.parse(tNs);
      } catch {
        /* ignore */
      }
      const upNs = mockA.state.requests[beforeNs];
      let upNsStream = null;
      try {
        upNsStream = JSON.parse(upNs.body).stream;
      } catch {
        /* ignore */
      }
      assert('非流式请求改走上游流式', upNsStream === true, `upstream.stream=${upNsStream}`);
      assert('返回的是标准 message JSON', !!(jNs && jNs.type === 'message'), tNs.slice(0, 100));
      assert('正文拼装正确', !!(jNs && jNs.content[0] && jNs.content[0].text === 'hello from anthropic mock'), '');
      assert(
        'usage 合并了 input 与 output',
        !!(jNs && jNs.usage && jNs.usage.input_tokens === 2 && jNs.usage.output_tokens === 9),
        JSON.stringify(jNs && jNs.usage)
      );
      assert('stop_reason 补全', !!(jNs && jNs.stop_reason === 'end_turn'), jNs && jNs.stop_reason);

      // 3c) 非流式 + tool_use：input 的 partial_json 要拼回对象
      const rTool = await post(gwA.base, '/v1/messages', anthBody({ stream: false }), {
        'x-test-scenario': 'anth-tool',
      });
      const tTool = await rTool.text();
      let jTool = null;
      try {
        jTool = JSON.parse(tTool);
      } catch {
        /* ignore
         */
      }
      const blk = jTool && jTool.content && jTool.content[0];
      assert('tool_use 块被拼出来', !!(blk && blk.type === 'tool_use' && blk.name === 'Bash'), JSON.stringify(blk));
      assert('tool_use 的 input 已解析成对象', !!(blk && blk.input && blk.input.command === 'ls -la'), JSON.stringify(blk && blk.input));
      assert('stop_reason=tool_use', !!(jTool && jTool.stop_reason === 'tool_use'), jTool && jTool.stop_reason);

      // 3d) 会话体检：请求体太大只提示 /compact 或新开会话，绝不偷偷改请求体
      {
        const thinking = 'x'.repeat(20000);
        const msgs = [];
        for (let i = 0; i < 54; i++) {
          msgs.push({ role: 'user', content: [{ type: 'text', text: `step ${i}` }] });
          msgs.push({
            role: 'assistant',
            content: [
              { type: 'thinking', thinking, signature: `sig-hist-${i}` },
              { type: 'text', text: 'ok' },
            ],
          });
        }
        msgs.push({ role: 'user', content: [{ type: 'text', text: 'continue' }] });
        const bigBody = anthBody({
          max_tokens: 32000,
          messages: msgs,
          metadata: { user_id: 'user_abc_account_1111_session_bigbody' },
        });
        const bigStr = JSON.stringify(bigBody);
        const beforeBig = mockA.state.requests.length;
        const rBig = await post(gwA.base, '/v1/messages', bigBody, { 'x-test-scenario': 'ok' });
        await rBig.text();
        await sleep(300);
        const upBig = mockA.state.requests[beforeBig];
        const logs = gwA.out();
        assert('大请求体照常成功', rBig.status === 200, `status=${rBig.status}`);
        assert(
          '窗口未知时不因大请求体报警',
          !/请求体(太大|偏大)/.test(logs),
          logs
            .split('\n')
            .filter((l) => /请求体|why=/.test(l))
            .slice(-2)
            .join(' || ')
            .slice(0, 400)
        );
        assert('请求日志仍保留历史体积和消息数诊断', /messages=109[^\n]*thinkHist=/.test(logs), '');
        assert(
          '响应日志明确标记窗口未知而非推荐固定压缩比例',
          /contextWindow=unknown contextWindowSource=unknown/.test(logs) && !/CLAUDE_AUTOCOMPACT_PCT_OVERRIDE=40/.test(logs),
          ''
        );
        assert(
          '网关没有偷偷剥离历史 thinking 块',
          upBig && upBig.body.includes('sig-hist-0') && upBig.body.includes('sig-hist-53'),
          upBig ? `upstream=${(upBig.body.length / 1024).toFixed(0)}KB` : 'no request'
        );
        assert(
          '转发体积与客户端一致（没有改写请求体）',
          upBig && Math.abs(upBig.body.length - bigStr.length) < 1024,
          upBig ? `${bigStr.length} -> ${upBig.body.length}` : ''
        );
        assert('请求日志里不再出现 stripThink 字段', !/stripThink=/.test(logs), '');
      }

      // 3e) 压缩只回了 9 个字符：必须报"摘要过短"，不能说"摘要已产出"
      {
        const rC = await post(
          gwA.base,
          '/v1/messages',
          {
            model: 'claude-fable-5-2',
            max_tokens: 2112,
            stream: false,
            system: 's'.repeat(139000),
            messages: [{ role: 'user', content: 'Your task is to create a detailed summary of the conversation so far.\n' + 'conversation log '.repeat(300) }],
          },
          { 'x-test-scenario': 'anth-compact-short' }
        );
        await rC.text();
        await sleep(250);
        const logsC = gwA.out();
        assert(
          '9 字符的"摘要"被判为过短',
          /压缩摘要过短（9 字符）/.test(logsC),
          logsC.split('\n').filter((l) => /压缩/.test(l)).slice(-2).join(' || ')
        );
        assert('不再谎报"摘要已产出"', !/摘要已产出[^\n]*summaryChars=9/.test(logsC), '');
        assert('压缩请求的预算仍被补足（只补预算、不降档）', /maxTokens=2112→8192/.test(logsC), '');
      }

      // 3e2) 客户端探测 HEAD /api/hello：本地应答，不打上游
      {
        const beforeHello = mockA.state.requests.length;
        const rH = await fetch(`${gwA.base}/api/hello`, { method: 'HEAD' });
        const rG = await fetch(`${gwA.base}/api/hello`);
        const jG = await rG.json();
        await sleep(100);
        assert('HEAD /api/hello 返回 200（不再转发上游换 404）', rH.status === 200, `status=${rH.status}`);
        assert('GET /api/hello 返回可用标记', rG.status === 200 && jG.ok === true, JSON.stringify(jG));
        assert(
          '探测请求没有打到上游',
          mockA.state.requests.length === beforeHello,
          `${mockA.state.requests.length - beforeHello} 次`
        );
      }

      // 3f) 模型别名：cc switch / Claude Desktop 发 claude-opus-5，上游收到真实存在的模型
      {
        const beforeAlias = mockA.state.requests.length;
        const rA = await post(gwA.base, '/v1/messages', anthBody({ model: 'claude-opus-5' }), {
          'x-test-scenario': 'ok',
        });
        await rA.text();
        await sleep(200);
        const upA = mockA.state.requests[beforeAlias];
        let upModel = '';
        try {
          upModel = JSON.parse(upA.body).model;
        } catch {
          /* ignore */
        }
        assert('别名把 claude-opus-5 映射成上游真实模型', upModel === 'claude-fable-5-2', upModel);
        assert('请求日志标出了 alias', gwA.out().includes('alias=claude-opus-5 → claude-fable-5-2'), '');

        // 没配进 aliases 的模型名必须一个字节都不改
        const beforeRaw = mockA.state.requests.length;
        const rRaw = await post(gwA.base, '/v1/messages', anthBody({ model: 'claude-haiku-5-5' }), {
          'x-test-scenario': 'ok',
        });
        await rRaw.text();
        await sleep(200);
        let rawModel = '';
        try {
          rawModel = JSON.parse(mockA.state.requests[beforeRaw].body).model;
        } catch {
          /* ignore */
        }
        assert('未命中 aliases 时模型名原样透传', rawModel === 'claude-haiku-5-5', rawModel);
      }

      // 4) 客户端主动断开：不许继续重试上游（否则客户端每超时一次就多烧一份额度）
      const beforeHang = mockA.state.requests.length;
      const ac = new AbortController();
      const hangP = post(
        gwA.base,
        '/v1/messages',
        anthBody(),
        { 'x-test-scenario': 'anth-hang' },
        ac.signal
      ).catch(() => null);
      await sleep(500);
      ac.abort();
      await hangP;
      await sleep(900);
      const hangReqs = mockA.state.requests.slice(beforeHang).filter((x) => x.scenario === 'anth-hang');
      assert('客户端断开后不再重试上游', hangReqs.length === 1, `${hangReqs.length} 次`);
      const stA = await (await fetch(`${gwA.base}/__gateway/stats`)).json();
      assert('统计里记录了 clientClosed', stA.clientClosed >= 1, `clientClosed=${stA.clientClosed}`);

      // 5) 模型整体 503：不能降级成 gpt，错误体要是 Anthropic 形状（放最后，会进冷却）
      const before503 = mockA.state.requests.length;
      const r4 = await post(gwA.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-503' });
      const t4 = await r4.text();
      let j4 = null;
      try {
        j4 = JSON.parse(t4);
      } catch {
        /* ignore */
      }
      assert('Claude 渠道全挂时返回 503', r4.status === 503, `status=${r4.status}`);
      assert('错误体是 Anthropic 形状', !!(j4 && j4.type === 'error' && j4.error), t4.slice(0, 120));
      assert('Claude 请求不会被降级成 gpt-*', !/gpt-/.test(t4), '');

      // 客户端选什么模型就发什么模型：没渠道时也不许偷偷换成别的
      const models503 = mockA.state.requests
        .slice(before503)
        .filter((x) => x.scenario === 'anth-503')
        .map((x) => {
          try {
            return JSON.parse(x.body).model;
          } catch {
            return '';
          }
        });
      assert(
        '没渠道时不会自动换成别的模型（anthropicFallback 为空）',
        models503.length >= 2 && models503.every((m) => m === 'claude-fable-5-2'),
        models503.join(',')
      );

      // 6) 手动清冷却：上游恢复后不用干等模型冷却到期
      const rReset = await fetch(`${gwA.base}/__gateway/reset`);
      const jReset = await rReset.json();
      assert(
        '管理接口能清掉模型冷却',
        rReset.status === 200 && jReset.ok === true && jReset.clearedModels >= 1,
        JSON.stringify(jReset)
      );
    } finally {
      gwA.child.kill();
      await mockA.close();
      await sleep(100);
      try {
        fs.rmSync(tmpA, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ Claude 协议的模型降级链 ============
  {
    const tmpB = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-anthfb-'));
    const mockB = await startMock(0);
    const gwB = await startGateway(
      {
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 6, channelMaxAttempts: 2 },
        model: {
          anthropicDefault: 'claude-fable-5-2',
          anthropicFallback: ['claude-opus-4-5-20251101'],
        },
        timeout: { firstEventMs: 2000, idleMs: 8000 },
        log: { dir: path.join(tmpB, 'logs'), level: 'debug', color: false },
        startup: { check: false },
      },
      mockB.baseUrl,
      'sk-anth-test',
      tmpB
    );
    assert('Claude 降级测试网关启动', gwB.ready);

    try {
      const before = mockB.state.requests.length;
      const r = await post(gwB.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-model-dead' });
      const text = await r.text();
      assert('Claude 主模型无渠道时降级后成功', r.status === 200 && text.includes('hello'), `status=${r.status}`);

      const models = mockB.state.requests.slice(before).map((x) => {
        try {
          return JSON.parse(x.body).model;
        } catch {
          return '';
        }
      });
      assert(
        '先试 fable 再降级到 opus',
        models[0] === 'claude-fable-5-2' && models[models.length - 1] === 'claude-opus-4-5-20251101',
        models.join(' -> ')
      );
      assert('降级链里没有 gpt 模型', !models.some((m) => /^gpt/.test(m)), models.join(','));
    } finally {
      gwB.child.kill();
      await mockB.close();
      await sleep(100);
      try {
        fs.rmSync(tmpB, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ 探针失败不能拦截同一模型可成功的真实请求 ============
  {
    const tmpP = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-preflight-'));
    const mockP = await startMock(0);
    const gwP = await startGateway(
      {
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 2, channelMaxAttempts: 1 },
        model: { anthropicDefault: 'claude-fable-5-2', anthropicFallback: [] },
        timeout: { firstEventMs: 3000, idleMs: 8000 },
        log: { dir: path.join(tmpP, 'logs'), level: 'debug', color: false },
        advise: { enabled: false },
        // ttlMs=0：每次都真探，便于断言"探针 + 真实请求"两次上游调用
        preflight: { enabled: true, minBodyBytes: 1000, maxTokens: 1, ttlMs: 0, timeoutMs: 3000 },
        startup: { check: false },
      },
      mockP.baseUrl,
      'sk-anth-test',
      tmpP
    );
    assert('通道预检测试网关启动', gwP.ready);

    const bigBody = () =>
      anthBody({
        max_tokens: 32000,
        messages: [{ role: 'user', content: [{ type: 'text', text: 'context '.repeat(500) }] }],
      });

    try {
      // 1) 小包探针 503，但真实请求成功：不能用探针结果给客户端伪造 503。
      const before1 = mockP.state.requests.length;
      const t0 = Date.now();
      const reqBody1 = bigBody();
      const r1 = await post(gwP.base, '/v1/messages', reqBody1, { 'x-test-scenario': 'anth-probe-503' });
      const body1 = await r1.text();
      const ms1 = Date.now() - t0;
      await sleep(200);
      const sent1 = mockP.state.requests.slice(before1);
      assert('探针 503 后真实请求仍成功', r1.status === 200 && body1.includes('hello') && body1.includes('message_stop'), `status=${r1.status}`);
      assert('探针失败不会额外等待冷却', ms1 < 3000, `${ms1}ms`);
      assert('探针失败后完整大包确实发给上游', sent1.length === 2 && sent1[0].body.length < 400 && sent1[1].body === JSON.stringify(reqBody1), sent1.map((x) => x.body.length).join(','));
      assert('探针只带 max_tokens=1', /"max_tokens":1/.test(sent1[0].body), sent1[0].body.slice(0, 200));
      assert('日志说明探针失败仍转发', /通道预检失败，继续转发真实请求/.test(gwP.out()), '');
      const st1 = await (await fetch(`${gwP.base}/__gateway/stats`)).json();
      assert('探针失败不计作真实请求失败', st1.failed === 0 && st1.ok === 1, `failed=${st1.failed} ok=${st1.ok}`);

      // 2) 有渠道：探针通过后照常转发完整请求，一个字节不改
      const before2 = mockP.state.requests.length;
      const reqBody = bigBody();
      const r2 = await post(gwP.base, '/v1/messages', reqBody, { 'x-test-scenario': 'ok' });
      const text2 = await r2.text();
      await sleep(250);
      const sent2 = mockP.state.requests.slice(before2);
      assert('预检通过后真实请求成功', r2.status === 200 && text2.includes('hello'), `status=${r2.status}`);
      assert('先探针后真实请求（两次上游调用）', sent2.length === 2, `count=${sent2.length}`);
      assert(
        '真实请求体积与客户端一致',
        Math.abs(sent2[1].body.length - JSON.stringify(reqBody).length) < 512,
        `${JSON.stringify(reqBody).length} -> ${sent2[1].body.length}`
      );
      assert('日志说明了预检通过', /通道预检通过/.test(gwP.out()), '');

      // 3) 真实请求自身也返回 503 时，照常返回上游错误，而不是假装成功。
      const before3 = mockP.state.requests.length;
      const r3 = await post(gwP.base, '/v1/messages', bigBody(), { 'x-test-scenario': 'anth-503' });
      const body3 = await r3.text();
      const sent3 = mockP.state.requests.slice(before3);
      assert('真实上游 503 仍返回失败', r3.status === 503 && body3.includes('Service Unavailable'), `status=${r3.status}`);
      assert('真实失败也会发出完整请求', sent3.length === 2 && sent3[1].body.length > 1000,
        `count=${sent3.length} bytes=${sent3.map((r) => r.body.length).join(',')}` +
          (sent3.length !== 2 ? ` ${gwP.out().split('\n').slice(-12).join(' | ')}` : ''));
    } finally {
      gwP.child.kill();
      await mockP.close();
      await sleep(100);
      try {
        fs.rmSync(tmpP, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ 固定 Claude 模型：大包、辅助请求、重试与输出都只用同一模型 ============
  {
    const tmpF = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-fixed-model-'));
    const mockF = await startMock(0);
    const gwF = await startGateway(
      {
        model: {
          anthropicForce: 'claude-fable-5-2',
          anthropicFallback: ['claude-backup-test'],
          aliases: { 'claude-fable-5-2': 'claude-other-test' },
        },
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 2, channelMaxAttempts: 2 },
        log: { dir: path.join(tmpF, 'logs'), level: 'debug', color: false },
        advise: { enabled: false },
        // 旧配置即使打开预检，固定模型也应直接发真实请求。
        preflight: { enabled: true, minBodyBytes: 200000, maxTokens: 1 },
        startup: { check: false },
      },
      mockF.baseUrl,
      'sk-fixed-test',
      tmpF
    );
    assert('固定 Claude 模型测试网关启动', gwF.ready);
    try {
      const request = anthBody({
        model: 'claude-auxiliary-test',
        max_tokens: 32000,
        thinking: { type: 'adaptive' },
        output_config: { effort: 'medium' },
        tools: [{ name: 'echo', description: 'Echo text', input_schema: { type: 'object', properties: { text: { type: 'string' } } } }],
        messages: [{ role: 'user', content: [{ type: 'text', text: 'context '.repeat(27000) }] }],
      });
      const before = mockF.state.requests.length;
      const r = await post(gwF.base, '/v1/messages', request, { 'x-test-scenario': 'anth-probe-503' });
      const text = await r.text();
      const sent = mockF.state.requests.slice(before);
      assert('超过 200KB 的固定模型请求成功输出完整 SSE', r.status === 200 && text.includes('hello') && text.includes('message_stop'), `status=${r.status}`);
      assert('固定模型只发真实大包，不发 max_tokens=1 探针', sent.length === 1 && sent[0].body.length > 200000, `count=${sent.length}`);
      const actual = JSON.parse(sent[0].body);
      assert('辅助请求也固定为 claude-fable-5-2', actual.model === 'claude-fable-5-2', actual.model);
      assert('固定模型保留上下文、工具定义和思考档位', JSON.stringify(actual) === JSON.stringify({ ...request, model: 'claude-fable-5-2' }), '');
      const health = await (await fetch(`${gwF.base}/__gateway/health`)).json();
      assert('健康检查显示模型锁定且无降级和预检', health.anthropicModelLocked && health.anthropicFallback.length === 0 && !health.anthropicPreflightEnabled, '');

      const beforeFail = mockF.state.requests.length;
      const failed = await post(gwF.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-503' });
      await failed.text();
      const attempts = mockF.state.requests.slice(beforeFail);
      assert('固定模型真实失败时按次数上限返回错误', failed.status === 503 && attempts.length === 2, `status=${failed.status} attempts=${attempts.length}`);
      assert('配置有备用模型也始终只重试 claude-fable-5-2', attempts.every((x) => JSON.parse(x.body).model === 'claude-fable-5-2'), '');

      const beforeRecovery = mockF.state.requests.length;
      const recovered = await post(gwF.base, '/v1/messages', anthBody());
      const recoveryText = await recovered.text();
      assert('上游恢复后立即尝试固定模型并完整输出', recovered.status === 200 && recoveryText.includes('message_stop') && mockF.state.requests.length === beforeRecovery + 1, `status=${recovered.status}`);

      const toolResponse = await post(
        gwF.base,
        '/v1/messages',
        anthBody({ model: 'claude-auxiliary-test', stream: false }),
        { accept: 'application/json', 'x-test-scenario': 'anth-tool' }
      );
      const toolMessage = await toolResponse.json();
      const tool = (toolMessage.content || []).find((b) => b.type === 'tool_use');
      assert('固定模型的非流式响应保留工具调用与完整入参', toolResponse.status === 200 && toolMessage.model === 'claude-fable-5-2' && tool && typeof tool.input === 'object' && Object.keys(tool.input).length > 0 && toolMessage.stop_reason === 'tool_use', JSON.stringify(toolMessage));
      const st = await (await fetch(`${gwF.base}/__gateway/stats`)).json();
      const models = new Set(mockF.state.requests.map((x) => JSON.parse(x.body).model));
      assert('全部 Claude 上游调用只有一个模型且无降级', models.size === 1 && models.has('claude-fable-5-2') && st.fallbacks === 0, [...models].join(','));
    } finally {
      gwF.child.kill();
      await mockF.close();
      await sleep(100);
      try {
        fs.rmSync(tmpF, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ 配置的模型 ID 不改变路径协议，也不因名字被丢弃 ============
  {
    const tmpX = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-xproto-'));
    const mockX = await startMock(0);
    const gwX = await startGateway(
      {
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 3, channelMaxAttempts: 1 },
        model: {
          anthropicDefault: 'claude-fable-5-2',
          // 模型名字不证明上游接口支持；测试显式配置的候选保持原路径协议。
          anthropicFallback: ['gpt-6.1-sol'],
          fallback: ['claude-opus-4-5-20251101'],
        },
        timeout: { firstEventMs: 2000, idleMs: 8000 },
        log: { dir: path.join(tmpX, 'logs'), level: 'debug', color: false },
        advise: { enabled: false },
        preflight: { enabled: false },
        startup: { check: false },
      },
      mockX.baseUrl,
      'sk-anth-test',
      tmpX
    );
    assert('协议隔离测试网关启动', gwX.ready);

    const modelsSent = (from) =>
      mockX.state.requests.slice(from).map((x) => {
        try {
          return JSON.parse(x.body).model || '';
        } catch {
          return '';
        }
      });

    try {
      // 1) Anthropic 路径按配置尝试候选，仍使用 Messages 协议。
      const before1 = mockX.state.requests.length;
      const r1 = await post(gwX.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-503' });
      await r1.text();
      await sleep(200);
      const m1 = modelsSent(before1);
      assert('Anthropic 路径允许显式配置的 gpt 前缀候选', m1.includes('gpt-6.1-sol'), m1.join(' -> '));
      assert('备用模型保持 Messages 路径', mockX.state.requests.slice(before1).every((x) => x.path === '/v1/messages'), '');

      // 2) OpenAI 路径按配置尝试候选，仍使用 Responses 协议。
      const before2 = mockX.state.requests.length;
      const r2 = await post(gwX.base, '/v1/responses', Object.assign(sseBody(), { model: 'gpt-6-astra' }), {
        session_id: 'xproto-1',
        'x-test-scenario': 'model-dead',
      });
      await r2.text();
      await sleep(200);
      const m2 = modelsSent(before2);
      assert('OpenAI 路径允许显式配置的 claude 前缀候选', m2.includes('claude-opus-4-5-20251101'), m2.join(' -> '));
      assert('备用模型保持 Responses 路径', mockX.state.requests.slice(before2).every((x) => x.path === '/v1/responses'), '');

      // 3) 不凭模型名称推断其接口支持或发出拒绝信息。
      const logsX = gwX.out();
      assert('不按 gpt 前缀拒绝 Anthropic 候选', !/anthropicFallback 里的 gpt 模型会被忽略/.test(logsX), '');
      assert('不按 claude 前缀拒绝 OpenAI 候选', !/model\.fallback 里的 claude 模型会被忽略/.test(logsX), '');
    } finally {
      gwX.child.kill();
      await mockX.close();
      await sleep(100);
      try {
        fs.rmSync(tmpX, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ 多 API Key 轮换 ============
  {
    const tmpK = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-keys-'));
    const mockK = await startMock(0);
    const gwK = await startGateway(
      {
        upstream: { apiKeys: ['sk-bad-key', 'sk-good-key'] },
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 4, channelMaxAttempts: 2 },
        model: { anthropicDefault: 'claude-fable-5-2', anthropicFallback: [] },
        timeout: { firstEventMs: 2000, idleMs: 8000 },
        log: { dir: path.join(tmpK, 'logs'), level: 'debug', color: false },
        startup: { check: false },
      },
      mockK.baseUrl,
      'sk-bad-key',
      tmpK
    );
    assert('多 key 网关启动', gwK.ready);

    try {
      const before = mockK.state.requests.length;
      const r = await post(gwK.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-429-by-key' });
      const text = await r.text();
      assert('第一把 key 429 后换 key 成功', r.status === 200 && text.includes('hello'), `status=${r.status}`);

      const used = mockK.state.requests.slice(before).map((x) => x.headers['x-api-key']);
      assert('第一次用第一把 key', used[0] === 'sk-bad-key', used[0]);
      assert('重试换成了第二把 key', used[1] === 'sk-good-key', used.join(' -> '));

      const stK = await (await fetch(`${gwK.base}/__gateway/stats`)).json();
      assert('统计里记录了换 key', stK.keySwitches >= 1, `keySwitches=${stK.keySwitches}`);
      assert('stats 暴露了 key 池状态', Array.isArray(stK.keys) && stK.keys.length === 2, JSON.stringify(stK.keys));
      assert('上游未指定等待时间，key 可立即再用', stK.keys[0].cooling === 0, JSON.stringify(stK.keys[0]));
    } finally {
      gwK.child.kill();
      await mockK.close();
      await sleep(100);
      try {
        fs.rmSync(tmpK, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ 模型级 429（Service Unavailable）不应该冷却 key ============
  // 回归：以前 429 一律按 key 限流处理，一个 haiku 分类请求就能把两把 key 全局锁 600s，
  // 之后所有模型的请求都变成"所有 API Key 都在冷却，快速失败"，整条链路死锁。
  {
    const tmpN = fs.mkdtempSync(path.join(os.tmpdir(), 'anygw-nochannel-'));
    const mockN = await startMock(0);
    const gwN = await startGateway(
      {
        upstream: { apiKeys: ['sk-a-key', 'sk-b-key'] },
        retry: { baseDelayMs: 40, maxDelayMs: 120, maxAttempts: 6, channelMaxAttempts: 2 },
        model: { anthropicDefault: 'claude-fable-5-2', anthropicFallback: [] },
        timeout: { firstEventMs: 2000, idleMs: 8000 },
        log: { dir: path.join(tmpN, 'logs'), level: 'debug', color: false },
        startup: { check: false },
      },
      mockN.baseUrl,
      'sk-a-key',
      tmpN
    );
    assert('模型级 429 测试网关启动', gwN.ready);

    try {
      const r = await post(gwN.base, '/v1/messages', anthBody(), { 'x-test-scenario': 'anth-429-no-channel' });
      await r.text();
      const stN = await (await fetch(`${gwN.base}/__gateway/stats`)).json();
      assert(
        '模型级 429 不冷却任何 key',
        Array.isArray(stN.keys) && stN.keys.every((k) => !k.cooling),
        JSON.stringify(stN.keys)
      );

      // 换一个没被冷却的模型，应该真的打到上游，而不是被 key 冷却拦住
      const beforeN = mockN.state.requests.length;
      const r2 = await post(gwN.base, '/v1/messages', anthBody({ model: 'claude-opus-4-5-20251101' }), {});
      await r2.text();
      assert(
        '另一个模型仍能打到上游（没被 key 冷却挡住）',
        mockN.state.requests.length > beforeN,
        `upstreamRequests=${mockN.state.requests.length - beforeN} status=${r2.status}`
      );
    } finally {
      gwN.child.kill();
      await mockN.close();
      await sleep(100);
      try {
        fs.rmSync(tmpN, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
    }
  }

  // ============ 单元测试：请求体构成分析 + 嵌套图片 ============
  {
    const T = require('../lib/transform');
    const nested = {
      messages: [
        {
          role: 'user',
          content: [
            {
              type: 'tool_result',
              tool_use_id: 'toolu_1',
              content: [
                { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'A'.repeat(4000) } },
                { type: 'text', text: 'x'.repeat(600) },
              ],
            },
            { type: 'tool_use', name: 'Write', input: { content: 'y'.repeat(30000) } },
          ],
        },
      ],
    };
    assert('能识别 tool_result 里嵌套的图片', T.countImages(nested) === 1, `count=${T.countImages(nested)}`);
    const bd = T.bodyBreakdown(nested);
    assert('breakdown 统计到 tool_use 的 input', bd.toolUseChars > 29000, `${bd.toolUseChars}`);
    assert('breakdown 统计到 tool_result 的文本', bd.toolResultChars === 600, `${bd.toolResultChars}`);
    assert('breakdown 统计到图片字节', bd.imageBytes === 3000, `${bd.imageBytes}`);
    const sum = T.summarizeRequest(nested);
    assert('摘要里标出了 tool_use 的体积', !!sum.toolIn, JSON.stringify(sum));
  }

  // ============ 单元测试：历史 thinking 块（请求体虚胖的真正原因） ============
  {
    const T = require('../lib/transform');
    const big = 'B'.repeat(50000);
    const hist = {
      system: 'S'.repeat(50000),
      tools: [{ name: 'Bash', description: 'D'.repeat(50000), input_schema: { type: 'object' } }],
      messages: [
        { role: 'user', content: [{ type: 'text', text: 'hi' }] },
        {
          role: 'assistant',
          content: [
            { type: 'thinking', thinking: 'old thought', signature: big },
            { type: 'redacted_thinking', data: big },
            { type: 'text', text: 'old answer' },
          ],
        },
        { role: 'user', content: [{ type: 'text', text: 'again' }] },
        {
          role: 'assistant',
          content: [
            { type: 'thinking', thinking: 'latest thought', signature: 'C'.repeat(100) },
            { type: 'tool_use', id: 'toolu_9', name: 'Bash', input: { command: 'ls' } },
          ],
        },
        { role: 'user', content: [{ type: 'tool_result', tool_use_id: 'toolu_9', content: 'ok' }] },
      ],
    };
    const bd2 = T.bodyBreakdown(hist);
    assert('breakdown 统计到 thinking 签名', bd2.thinkingChars >= 50000, `${bd2.thinkingChars}`);
    assert('breakdown 统计到 redacted_thinking', bd2.redactedChars >= 50000, `${bd2.redactedChars}`);
    assert('breakdown 统计到 system', bd2.systemChars === 50000, `${bd2.systemChars}`);
    assert('breakdown 统计到 tools 定义', bd2.toolsChars > 50000, `${bd2.toolsChars}`);
    const sum2 = T.summarizeRequest(hist);
    assert('摘要里标出了 thinkHist / redact / sys', !!sum2.thinkHist && !!sum2.redact && !!sum2.sys, JSON.stringify(sum2));
    // 没配 thinking 时要标 auto（自适应思考默认开着），不能写成 off
    assert('没带 thinking 时 think=auto', sum2.think === 'auto', JSON.stringify(sum2.think));
    assert('没指定档位时 effort=auto', sum2.effort === 'auto', JSON.stringify(sum2.effort));

    // ---- 思维强度：budget_tokens / output_config.effort ----
    const withThink = T.summarizeRequest({
      model: 'claude-x',
      max_tokens: 16000,
      thinking: { type: 'enabled', budget_tokens: 8000 },
      messages: [{ role: 'user', content: 'hi' }],
    });
    assert('thinking.budget_tokens 显示成 think=8000', withThink.think === 8000, JSON.stringify(withThink.think));
    const disabledThink = T.summarizeRequest({
      model: 'claude-x',
      max_tokens: 16000,
      thinking: { type: 'disabled' },
      messages: [{ role: 'user', content: 'hi' }],
    });
    assert('thinking.type=disabled 显示成 off', disabledThink.think === 'off', JSON.stringify(disabledThink.think));
    const effortThink = T.summarizeRequest({
      model: 'claude-x',
      max_tokens: 16000,
      thinking: { type: 'enabled', budget_tokens: 32000 },
      output_config: { effort: 'high' },
      messages: [{ role: 'user', content: 'hi' }],
    });
    assert('output_config.effort 被带出来', effortThink.effort === 'high', JSON.stringify(effortThink));
    // 新一代模型只发 effort、不发 thinking
    const effortOnly = T.summarizeRequest({
      model: 'claude-fable-5-2',
      max_tokens: 32000,
      output_config: { effort: 'xhigh' },
      messages: [{ role: 'user', content: 'hi' }],
    });
    assert('只发 effort 时 think=auto + effort=xhigh', effortOnly.think === 'auto' && effortOnly.effort === 'xhigh', JSON.stringify(effortOnly));

    // ---- 渠道识别：响应头里的 rid / 接入节点 ----
    const U = require('../lib/upstream');
    const ch = U.channelInfo({
      'x-oneapi-request-id': '20261112103637112559015mK9XRBJn',
      via: '1.1 Caddy, ens-cache38.l2hk12[18,0,DP], ens-cache7.hk43[56,0,DP], ens-cache7.hk43[57,0]',
      server: 'ESA',
    });
    assert('渠道里取到中转请求 ID', ch.rid === '20261112103637112559015mK9XRBJn', JSON.stringify(ch));
    assert('渠道里取到 CDN 接入节点', ch.edge === 'hk43', JSON.stringify(ch));
    assert('没有渠道头时不瞎编', Object.keys(U.channelInfo({})).length === 0, JSON.stringify(U.channelInfo({})));

    const r2 = T.stripAnthropicHistoryThinking(hist);
    assert('剥离了历史 thinking 块', r2.removed === 2, `removed=${r2.removed}`);
    const kept = hist.messages[3].content.some((p) => p.type === 'thinking');
    assert('保留最后一条 assistant 的 thinking（tool_use 回传要求）', kept, JSON.stringify(hist.messages[3].content.map((p) => p.type)));
    assert('更早的 thinking 已清空', hist.messages[1].content.every((p) => p.type === 'text'), JSON.stringify(hist.messages[1].content.map((p) => p.type)));

    // ---- count_tokens 本地估算（上游没这个端点）----
    const estBody = {
      model: 'claude-fable-5-2',
      system: 'x'.repeat(10000),
      messages: [{ role: 'user', content: 'y'.repeat(5000) }],
    };
    const est = T.estimateInputTokens(estBody);
    // 15000 字符 / 2.5 = 6000，再加一条消息的固定开销
    assert('count_tokens 估算落在合理区间', est >= 5500 && est <= 6500, `est=${est}`);
    assert('空请求不会算出 0', T.estimateInputTokens({}) >= 1, `${T.estimateInputTokens({})}`);
    // 图片按字节折算
    const withImg = T.estimateInputTokens({
      messages: [{ role: 'user', content: [{ type: 'image', source: { type: 'base64', data: 'a'.repeat(7500) } }] }],
    });
    assert('图片按字节折算成 token', withImg >= 10, `img=${withImg}`);

    // ---- 压缩请求识别 + 预算补足（默认不降智） ----
    // 辅助请求也会打包长文本，形态本身不能证明是压缩。
    const compactish = {
      model: 'claude-fable-5-2',
      max_tokens: 1024,
      system: 's'.repeat(139000),
      messages: [{ role: 'user', content: 'conversation log '.repeat(300) }],
    };
    assert('messages=1 + 无 tools + 长正文不会误判为压缩', T.isCompactionRequest('/v1/messages', compactish) === false, 'should not be compaction');
    const notCompact = {
      model: 'claude-fable-5-2',
      max_tokens: 32000,
      system: 's'.repeat(139000),
      tools: new Array(15).fill({ name: 'Bash', description: 'x' }),
      messages: [{ role: 'user', content: 'conversation log '.repeat(300) }],
    };
    assert('带 tools 的正常请求不被误判成压缩', T.isCompactionRequest('/v1/messages', notCompact) === false, 'should not be compaction');

    compactish.messages[0].content = 'Your task is to create a detailed summary of the conversation so far.\n' + compactish.messages[0].content;
    assert('明确摘要指令识别为压缩', T.isCompactionRequest('/v1/messages', compactish) === true, 'should be compaction');

    const tuned = JSON.parse(JSON.stringify(compactish));
    const tr = T.tuneCompactionRequest(tuned, { compact: { minMaxTokens: 8192 } });
    assert('压缩请求的 max_tokens 被抬到下限', tuned.max_tokens === 8192 && tr.maxTokens === 8192, JSON.stringify(tr));
    assert(
      '默认不压 effort（摘要也是模型写的，压档位=持续降智）',
      !tuned.output_config && !tr.effort,
      JSON.stringify(tuned.output_config)
    );
    // 老机制：默认也不动 budget_tokens
    const tunedOld = { max_tokens: 32000, thinking: { type: 'enabled', budget_tokens: 8000 } };
    T.tuneCompactionRequest(tunedOld, { compact: { minMaxTokens: 8192 } });
    assert('默认不动老模型的 thinking 预算', tunedOld.thinking.budget_tokens === 8000, JSON.stringify(tunedOld.thinking));
    // 显式打开 tuneEffort 才降档（救急用）
    const tunedLow = JSON.parse(JSON.stringify(compactish));
    T.tuneCompactionRequest(tunedLow, { compact: { minMaxTokens: 8192, tuneEffort: true } });
    assert(
      'compact.tuneEffort=true 时才压 effort=low',
      tunedLow.output_config && tunedLow.output_config.effort === 'low',
      JSON.stringify(tunedLow.output_config)
    );
  }

  // ============ 单元测试：容量提醒使用本次用量和模型窗口 ============
  {
    const T = require('../lib/transform');
    const actual = { ctxSource: 'upstream', ctxTokens: 345526, contextWindow: 1000000,
      bodyBytes: 1295974, messages: 265, bd: { thinkingChars: 406000, toolResultChars: 347000 } };
    assert('实际 345K / 1M 窗口不因 1.24MB 请求体或 265 条消息报警', T.sessionAdvice(actual) === null, '');
    assert('窗口未知不沿用旧 120K / 400K 阈值', T.sessionAdvice({ ...actual, contextWindow: 0 }) === null, '');
    assert('上一轮用量不冒充本次上下文', T.sessionAdvice({ ...actual, contextWindow: 200000, ctxSource: 'previous' }) === null, '');
    const near = T.sessionAdvice({ ...actual, ctxTokens: 180000, contextWindow: 200000 });
    assert('200K 模型实际用了 90% 会提醒', near && near.contextPercent === 90 && !near.hard, JSON.stringify(near));
    assert('容量标题不把字节数当 token', near && near.head.includes('180K/200K tokens'), near && near.head);
    const hard = T.sessionAdvice({ ...actual, ctxTokens: 195000, contextWindow: 200000 });
    assert('接近 95% 时升级提醒', hard && hard.hard, JSON.stringify(hard));
    assert('压缩请求本身不建议再压缩', T.sessionAdvice({ ...actual, contextWindow: 200000, isCompact: true }) === null, '');
    assert('关闭提醒不打扰', T.sessionAdvice({ ...actual, contextWindow: 200000, advise: { enabled: false } }) === null, '');
    assert('Anthropic 输入包含读缓存、写缓存和未缓存输入', T.contextTokensOf({ cacheRead: 17436, cacheWrite: 328088, inputTokens: 2 }) === 345526, '');
    assert('snake_case 用量兼容', T.contextTokensOf({ cache_read_input_tokens: 216277, cache_creation_input_tokens: 5642, input_tokens: 2 }) === 221921, '');
    assert('同名字段的两种写法不重复计数', T.contextTokensOf({ inputTokens: 2, input_tokens: 2, cacheRead: 100, cache_read_input_tokens: 100 }) === 102, '');
    assert('没有用量不瞎猜', T.contextTokensOf(null) === 0, '');
    const note = T.cacheNote({ cacheRead: 17436, cacheWrite: 328088 });
    assert('缓存日志用十进制 token，说明仍可能有排队延迟', note && note.includes('17.4K') && note.includes('328.1K') && note.includes('上游排队'), note);
    assert('缓存命中时不重复提醒', T.cacheNote({ cacheRead: 216277, cacheWrite: 5642 }) === null, '');
  }

  // ============ 单元测试：模型别名（客户端硬编码的模型名 -> 上游真实模型） ============
  {
    const T = require('../lib/transform');
    const cfg = {
      model: {
        default: 'gpt-6-astra',
        anthropicDefault: 'claude-fable-5-2',
        force: '',
        aliases: { 'claude-opus-5': 'claude-fable-5-2' },
      },
    };
    assert('aliases 命中就改写', T.applyModel({ model: 'claude-opus-5' }, cfg, true).model === 'claude-fable-5-2', '');
    assert('未命中保持原样', T.applyModel({ model: 'claude-haiku-5-5' }, cfg, true).model === 'claude-haiku-5-5', '');
    assert('没带 model 仍走 anthropicDefault', T.applyModel({}, cfg, true).model === 'claude-fable-5-2', '');
    assert('没配 aliases 就不改写', T.applyModel({ model: 'gpt-6-astra' }, { model: {} }, false).model === 'gpt-6-astra', '');
    assert(
      'force 优先级高于 aliases',
      T.applyModel({ model: 'claude-opus-5' }, { model: { force: 'claude-opus-4-5-20251101', aliases: { 'claude-opus-5': 'claude-fable-5-2' } } }, true)
        .model === 'claude-opus-4-5-20251101',
      ''
    );
  }

  // ============ 单元测试：SSE 非标准 delta.type 也要能统计正文 ============
  {
    const { SSEMonitor } = require('../lib/sse');
    const mk = (lines) => {
      const m = new SSEMonitor();
      for (const l of lines) m.feed(Buffer.from(l));
      return m;
    };
    const std = mk([
      'event: message_start\ndata: {"type":"message_start","message":{"model":"m1","usage":{"input_tokens":3}}}\n\n',
      'event: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"abcdef"}}\n\n',
    ]);
    assert('标准 text_delta 能统计到正文', std.textChars === 6, `${std.textChars}`);
    // 中转改写后的写法：delta.type 不是 text_delta
    const odd = mk([
      'event: message_start\ndata: {"type":"message_start","message":{"model":"m1","usage":{"input_tokens":3}}}\n\n',
      'event: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text","text":"abcdef"}}\n\n',
    ]);
    assert('非标准 delta.type=text 也能统计到正文', odd.textChars === 6, `${odd.textChars}`);
    // 完全不带 type 的 delta
    const bare = mk(['data: {"type":"content_block_delta","delta":{"text":"abcdef"}}\n\n']);
    assert('不带 delta.type 也能统计到正文', bare.textChars === 6, `${bare.textChars}`);
    // thinking 不要算进正文
    const th = mk(['data: {"type":"content_block_delta","delta":{"thinking":"abcd"}}\n\n']);
    assert('thinking delta 不算正文', th.textChars === 0 && th.reasoningChars === 4, JSON.stringify(th.summary()));
    // 事件直方图 + stop_reason
    const hist2 = mk([
      'data: {"type":"message_start","message":{"model":"m1"}}\n\n',
      'data: {"type":"ping"}\n\n',
      'data: {"type":"ping"}\n\n',
      'data: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":7}}\n\n',
    ]);
    assert('事件直方图按次数倒序', hist2.topTypes(2) === 'ping:2,message_start:1', hist2.topTypes());
    assert('记录 stop_reason', hist2.summary().stopReason === 'max_tokens', JSON.stringify(hist2.summary()));

    // ---- 纯工具调用的一轮：没有正文字符是正常的，不能算"SSE 结构非标准" ----
    const toolTurn = mk([
      'data: {"type":"message_start","message":{"model":"m1","usage":{"input_tokens":3}}}\n\n',
      'data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"Write","input":{}}}\n\n',
      'data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\\"path\\":\\"a.js\\","}}\n\n',
      'data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\\"body\\":\\"hello\\"}"}}\n\n',
      'data: {"type":"content_block_stop","index":0}\n\n',
      'data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":12}}\n\n',
      'data: {"type":"message_stop"}\n\n',
    ]);
    const ts = toolTurn.summary();
    assert('工具入参分片被计入 toolJsonChars', ts.toolJsonChars > 10, JSON.stringify(ts));
    // Codex 自定义工具（freeform）：入参走 custom_tool_call_input.delta，不能算正文
    const customTool = mk([
      'data: {"type":"response.output_item.added","item":{"type":"custom_tool_call"}}\n\n',
      'data: {"type":"response.custom_tool_call_input.delta","delta":"*** Begin Patch\\n"}\n\n',
      'data: {"type":"response.custom_tool_call_input.delta","delta":"*** End Patch\\n"}\n\n',
      'data: {"type":"response.completed","response":{"status":"completed","usage":{"output_tokens":9}}}\n\n',
    ]);
    const cts = customTool.summary();
    assert('自定义工具入参被单独计数', cts.customToolChars > 10 && cts.textChars === 0, JSON.stringify(cts));
    assert('见到终止事件就不算断流', cts.terminal === 'response.completed' && customTool.truncated === false, String(cts.terminal));
    // 没终止事件 = 断流
    const cut = mk([
      'data: {"type":"response.created","response":{"id":"r1"}}\n\n',
      'data: {"type":"response.output_item.added","item":{"type":"message"}}\n\n',
      'data: {"type":"response.output_text.delta","delta":"半截"}\n\n',
    ]);
    assert('没有终止事件即判定为断流', cut.truncated === true, JSON.stringify(cut.summary()));
    assert('纯工具调用时正文为 0 且 stopReason=tool_use', ts.textChars === 0 && ts.stopReason === 'tool_use', JSON.stringify(ts));
    assert('记录了 content_block 类型', /tool_use:1/.test(ts.blocks || ''), JSON.stringify(ts.blocks));
    // 思考块要能被识别出来，和 tool_use 区分开
    const thinkThenTool = mk([
      'data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}\n\n',
      'data: {"type":"content_block_delta","index":0,"delta":{"thinking":"abcd"}}\n\n',
      'data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","input":{}}}\n\n',
      'data: {"type":"message_delta","delta":{"stop_reason":"tool_use"}}\n\n',
    ]);
    assert('thinking + tool_use 能分别计数', /thinking:1/.test(thinkThenTool.summary().blocks) && /tool_use:1/.test(thinkThenTool.summary().blocks), JSON.stringify(thinkThenTool.summary().blocks));
  }

  // ============ 单元测试：Anthropic 图片压缩 ============
  {
    const T = require('../lib/transform');
    const anthBodyImg = {
      messages: [
        {
          role: 'user',
          content: [
            { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AAAA' } },
            { type: 'text', text: 'ocr this' },
          ],
        },
      ],
    };
    assert('能识别 Anthropic 图片块', T.countImages(anthBodyImg) === 1, `count=${T.countImages(anthBodyImg)}`);

    let sharp = null;
    try {
      // eslint-disable-next-line global-require
      sharp = require('sharp');
    } catch {
      /* 没装 sharp 就跳过压缩断言 */
    }
    if (sharp) {
      const w = 800;
      const h = 800;
      // 真随机噪声：PNG 压不动，才能验证"压成 jpeg 后确实变小"
      const raw = require('crypto').randomBytes(w * h * 3);
      const png = await sharp(raw, { raw: { width: w, height: h, channels: 3 } }).png().toBuffer();
      const body = {
        messages: [
          {
            role: 'user',
            content: [
              {
                type: 'image',
                source: { type: 'base64', media_type: 'image/png', data: png.toString('base64') },
              },
              { type: 'text', text: 'ocr this' },
            ],
          },
        ],
      };
      const before = Buffer.byteLength(JSON.stringify(body));
      const r = await T.compressImages(body, { image: { maxDimension: 1568, quality: 72 } });
      const src = body.messages[0].content[0].source;
      const after = Buffer.byteLength(JSON.stringify(body));
      assert('Anthropic 图片被压成 jpeg', r.changed && src.media_type === 'image/jpeg', `${src.media_type}`);
      assert('压缩后请求体明显变小', after < before, `${(before / 1024).toFixed(0)}KB -> ${(after / 1024).toFixed(0)}KB`);
      assert('text 块没被破坏', body.messages[0].content[1].text === 'ocr this', '');
    } else {
      process.stdout.write(`  ${C.yellow}SKIP${C.reset} 未安装 sharp，跳过图片压缩断言\n`);
    }
  }

  process.stdout.write(
    `\n${failed === 0 ? C.green + '全部通过' : C.red + '存在失败'}${C.reset}  ${passed} passed, ${failed} failed\n\n`
  );
  process.exit(failed === 0 ? 0 : 1);
}

main().catch((err) => {
  process.stderr.write(`\n${C.red}测试异常:${C.reset} ${err.stack}\n`);
  process.exit(1);
});
