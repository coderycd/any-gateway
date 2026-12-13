'use strict';

/**
 * 单次上游请求 + 前缀探测。
 * 这里只做"一次尝试"，重试策略在 gateway.js 里。
 *
 * 关键点：在拿到第一个有意义的 token 事件之前，不向客户端写任何字节，
 * 这样才能安全地掐断重试（僵尸请求 / 200 里藏 error）。
 */

const http = require('http');
const https = require('https');
const tls = require('tls');
const { SSEMonitor } = require('./sse');
const { parseRetryAfter } = require('./errors');

const MAX_PREFIX_BYTES = 1024 * 1024; // 前缀最多缓冲 1MB
const MAX_ERROR_BYTES = 256 * 1024;

const HOP_BY_HOP = new Set([
  'host',
  'connection',
  'keep-alive',
  'proxy-connection',
  'transfer-encoding',
  'te',
  'trailer',
  'upgrade',
  'content-length',
  'accept-encoding',
  'expect',
  // 网关内部的 Key 路由提示，不属于上游认证或客户端身份要求。
  'x-gateway-client',
]);

const agents = new Map();

/**
 * 通过 HTTP(S) 代理建立 CONNECT 隧道。
 * Node 的 http.request 默认不读 HTTPS_PROXY，国内机器通常靠 Clash/V2Ray 出网，
 * 所以这里自己建隧道，保证网关行为和 Codex 客户端一致。
 */
function createTunnel(proxyUrl, target, cfg, cb, trace, signal) {
  trace?.phase('proxy-connect');
  const isHttpsProxy = proxyUrl.protocol === 'https:';
  const mod = isHttpsProxy ? https : http;
  const targetHost = target.hostname;
  const targetPort = Number(target.port) || (target.protocol === 'https:' ? 443 : 80);
  const authority = `${targetHost}:${targetPort}`;
  let settled = false;
  let tunnelSocket;
  let secure;
  let timer;
  const finish = (err, socket) => {
    if (settled) return;
    settled = true;
    clearTimeout(timer);
    signal?.removeEventListener('abort', onAbort);
    if (err) {
      proxyReq.destroy();
      secure?.destroy();
      tunnelSocket?.destroy();
    }
    cb(err, socket);
  };
  const onAbort = () => finish(signal.reason || new Error('代理连接已取消'));

  const proxyReq = mod.request({
    host: proxyUrl.hostname,
    port: proxyUrl.port || (isHttpsProxy ? 443 : 80),
    method: 'CONNECT',
    path: authority,
    headers: { host: authority, 'proxy-connection': 'keep-alive' },
    agent: false,
    rejectUnauthorized: !cfg.upstream.insecureTLS,
  });
  proxyReq.once('socket', (socket) => {
    socket.once('lookup', () => trace?.mark('proxyDnsMs'));
    socket.once('connect', () => trace?.mark('proxyTcpConnectedMs'));
  });

  // Covers CONNECT and target TLS, including the period before the Agent has
  // assigned a socket to the request. A request socket timeout cannot cover it.
  if (cfg.timeout.connectMs > 0) timer = setTimeout(() => finish(Object.assign(
    new Error(`代理连接或 TLS 握手超时(${cfg.timeout.connectMs}ms)`), { code: 'ETIMEDOUT' })), cfg.timeout.connectMs);

  proxyReq.once('connect', (res, socket) => {
    if (settled) { socket.destroy(); return; }
    tunnelSocket = socket;
    trace?.mark('proxyTunnelMs');
    if (res.statusCode !== 200) {
      socket.destroy();
      finish(new Error(`代理 CONNECT 失败: HTTP ${res.statusCode}`));
      return;
    }
    if (target.protocol !== 'https:') {
      trace?.phase('sending-request');
      finish(null, socket);
      return;
    }
    trace?.phase('tls-handshake');
    secure = tls.connect(
      {
        socket,
        servername: targetHost,
        ALPNProtocols: ['http/1.1'],
        rejectUnauthorized: !cfg.upstream.insecureTLS,
      },
      () => { trace?.mark('tlsReadyMs', 'sending-request'); finish(null, secure); }
    );
    secure.once('error', (err) => finish(err));
  });

  proxyReq.once('error', (err) => finish(err));
  if (signal?.aborted) { onAbort(); return; }
  signal?.addEventListener('abort', onAbort, { once: true });
  proxyReq.end();
}

// 本地 / 内网地址一律直连，避免把 mock 上游也塞进代理
function bypassProxy(host) {
  const h = String(host || '').toLowerCase();
  return (
    h === 'localhost' ||
    h === '::1' ||
    h === '[::1]' ||
    /^127\./.test(h) ||
    /^10\./.test(h) ||
    /^192\.168\./.test(h) ||
    /^172\.(1[6-9]|2\d|3[01])\./.test(h)
  );
}

/**
 * 通过代理的 Agent。
 * 注意：https.Agent 会忽略 options.createConnection，必须用子类覆盖原型方法，
 * 否则隧道代码根本不会被调用（表现为仍然直连、握手失败）。
 */
function makeTunnelAgent(cfg, target, proxyUrl) {
  const Base = target.protocol === 'https:' ? https.Agent : http.Agent;
  class TunnelAgent extends Base {
    createConnection(options, cb) {
      createTunnel(proxyUrl, target, cfg, cb, options.gatewayTrace, options.gatewaySignal);
    }
  }
  return new TunnelAgent({
    keepAlive: cfg.http.keepAlive,
    maxSockets: cfg.http.maxSockets,
  });
}

function getAgent(cfg, target) {
  const proxy = cfg.upstream.resolvedProxy && !bypassProxy(target.hostname) ? cfg.upstream.resolvedProxy : '';
  const key = `${target.protocol}|${cfg.http.keepAlive}|${cfg.http.maxSockets}|${cfg.upstream.insecureTLS}|${proxy}`;
  if (agents.has(key)) return agents.get(key);

  let agent;
  if (proxy) {
    let proxyUrl;
    try {
      proxyUrl = new URL(proxy);
    } catch {
      throw new Error(`代理地址不合法: ${proxy}`);
    }
    agent = makeTunnelAgent(cfg, target, proxyUrl);
  } else {
    const Agent = target.protocol === 'https:' ? https.Agent : http.Agent;
    agent = new Agent({
      keepAlive: cfg.http.keepAlive,
      maxSockets: cfg.http.maxSockets,
      rejectUnauthorized: !cfg.upstream.insecureTLS,
    });
  }

  agents.set(key, agent);
  return agent;
}

/** 把客户端头转成上游头：剔除逐跳头，补 key，重算 content-length */
function buildHeaders(clientHeaders, cfg, bodyLength, overrides) {
  const out = {};
  for (const [k, v] of Object.entries(clientHeaders || {})) {
    const lk = k.toLowerCase();
    if (HOP_BY_HOP.has(lk)) continue;
    out[lk] = v;
  }
  out['accept-encoding'] = 'identity';
  if (cfg.upstream.apiKey) out['authorization'] = `Bearer ${cfg.upstream.apiKey}`;
  if (bodyLength !== null && bodyLength !== undefined) out['content-length'] = String(bodyLength);
  if (overrides) {
    for (const [k, v] of Object.entries(overrides)) {
      if (v === null || v === undefined) delete out[k];
      else out[k] = v;
    }
  }
  return out;
}

function readAll(res, cap = MAX_ERROR_BYTES, options = {}) {
  return new Promise((resolve) => {
    const chunks = [];
    let size = 0;
    let truncated = false;
    let settled = false;
    let idleTimer;
    let deadlineTimer;
    const finish = (failure) => {
      if (settled) return;
      settled = true;
      clearTimeout(idleTimer);
      clearTimeout(deadlineTimer);
      res.removeListener('data', onData);
      res.removeListener('end', onEnd);
      res.removeListener('error', onError);
      res.removeListener('aborted', onError);
      res.removeListener('close', onClose);
      if (failure) res.destroy();
      resolve({ body: Buffer.concat(chunks), truncated, ...failure });
    };
    const timeout = (phase) => finish({ kind: 'stream-timeout', errorOrigin: 'gateway',
      timeoutPhase: phase, errorText: `响应体读取超时（${phase}）` });
    const armIdle = () => {
      clearTimeout(idleTimer);
      if (options.idleMs > 0) idleTimer = setTimeout(() => timeout('body-idle'), options.idleMs);
    };
    const onData = (c) => {
      armIdle();
      if (size < cap) {
        const kept = c.subarray(0, cap - size);
        chunks.push(kept);
        size += kept.length;
        if (kept.length < c.length) truncated = true;
      } else {
        truncated = true;
      }
    };
    const onEnd = () => finish();
    const onError = () => finish({ kind: 'stream-aborted', errorOrigin: 'transport', errorText: '响应体未完整接收' });
    const onClose = () => { if (!res.readableEnded) onError(); };
    res.on('data', onData);
    res.on('end', onEnd);
    res.on('error', onError);
    res.on('aborted', onError);
    res.on('close', onClose);
    armIdle();
    if (Number.isFinite(options.deadlineAt)) {
      if (options.deadlineAt <= Date.now()) return timeout('body-total');
      deadlineTimer = setTimeout(() => timeout('body-total'), options.deadlineAt - Date.now());
    }
  });
}

/**
 * 发起一次请求。
 * @returns {Promise<object>} action:
 *   - ready        前缀里已经出现有意义事件，可以开始向客户端推流
 *   - response     非流式完整响应
 *   - fail         需要判断是否重试（status / network / timeout / stream-error）
 */
function attempt({ cfg, target, method, headers, body, expectStream, sentAt, log, clientRes, firstEventMs, headersMs, deadlineAt = Infinity }) {
  return new Promise((resolve) => {
    const isHttps = target.protocol === 'https:';
    const mod = isHttps ? https : http;
    let onClientClose = null;
    const transport = { transportPhase: 'agent-queue',
      viaProxy: !!cfg.upstream.resolvedProxy && !bypassProxy(target.hostname) };
    const trace = {
      phase: (phase) => { if (!settled) transport.transportPhase = phase; },
      mark: (name, phase) => {
        if (settled) return;
        transport[name] = Math.max(0, Date.now() - sentAt);
        if (phase) transport.transportPhase = phase;
      },
    };
    const socketListeners = [];
    const tunnelAbort = new AbortController();
    const options = {
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port || (isHttps ? 443 : 80),
      path: target.pathname + (target.search || ''),
      method,
      headers,
      gatewayTrace: trace,
      gatewaySignal: tunnelAbort.signal,
    };

    let settled = false;
    let clientGone = false;
    let firstEventTimer = null;
    let firstEventFired = false;
    let onFirstEventTimeout = null;
    let responseHeadersAt = null;
    let responseStatus = null;
    const done = (result) => {
      if (settled) return;
      if (result.action === 'ready') transport.transportPhase = 'streaming';
      else if (result.action === 'response' && !result.hasError) transport.transportPhase = 'completed';
      settled = true;
      if (firstEventTimer) clearTimeout(firstEventTimer);
      if (onClientClose && clientRes) clientRes.removeListener('close', onClientClose);
      for (const [socket, event, listener] of socketListeners) socket.removeListener(event, listener);
      result.elapsedMs = Math.max(0, Date.now() - sentAt);
      result.sentAt = sentAt;
      result.upstreamHttpStatus = responseStatus;
      result.transport = { ...transport,
        headersWaitMs: transport.requestSentMs != null
          ? Math.max(0, (responseHeadersAt ?? Date.now()) - sentAt - transport.requestSentMs) : undefined };
      if (responseHeadersAt !== null) result.upstreamHeadersMs = Math.max(0, responseHeadersAt - sentAt);
      resolve(result);
    };

    let req;
    try {
      options.agent = getAgent(cfg, target);
      req = mod.request(options);
    } catch (err) {
      done({ action: 'fail', kind: 'network', errorOrigin: 'transport', errorText: err.message, code: err.code });
      return;
    }
    const abortRequest = (err) => {
      tunnelAbort.abort(err);
      req.destroy(err);
    };

    req.once('socket', (socket) => {
      if (settled) return;
      trace.mark('socketAssignedMs');
      transport.reusedConnection = !!req.reusedSocket;
      const watch = (event, listener) => {
        socket.once(event, listener);
        socketListeners.push([socket, event, listener]);
      };
      if (req.reusedSocket || transport.tlsReadyMs != null || (!isHttps && !socket.connecting)) {
        trace.phase('sending-request');
      } else {
        trace.phase(socket.connecting ? 'connecting' : 'tls-handshake');
        watch('lookup', () => trace.mark('dnsMs'));
        watch('connect', () => trace.mark('tcpConnectedMs', isHttps ? 'tls-handshake' : 'sending-request'));
        if (isHttps) watch('secureConnect', () => trace.mark('tlsReadyMs', 'sending-request'));
      }
    });
    req.once('finish', () => trace.mark('requestSentMs', responseHeadersAt === null ? 'waiting-headers' : undefined));

    // 客户端提前断开就中止上游，别继续烧额度
    if (clientRes) {
      onClientClose = () => {
        if (!clientRes.writableEnded) {
          clientGone = true;
          abortRequest(
            Object.assign(new Error('client closed'), { code: 'GATEWAY_CLIENT_CLOSED' })
          );
        }
      };
      clientRes.on('close', onClientClose);
    }

    const headersBudget = Number(headersMs) > 0 ? Number(headersMs) : cfg.timeout.headersMs;
    req.setTimeout(headersBudget, () => {
      abortRequest(Object.assign(new Error(`等待响应头超时(${headersBudget}ms)`), { code: 'GATEWAY_HEADERS_TIMEOUT' }));
    });

    // 首字计时从"发出请求"就开始：上游连响应头都不给（排队/僵尸），
    // 同样按僵尸请求处理，掐断重试。
    onFirstEventTimeout = () => {
      firstEventFired = true;
      abortRequest(
        Object.assign(new Error(`首字超时(${firstEventBudget}ms)`), { code: 'GATEWAY_FIRST_EVENT_TIMEOUT' })
      );
    };
    const firstEventBudget = Number(firstEventMs) > 0 ? Number(firstEventMs) : cfg.timeout.firstEventMs;
    firstEventTimer = setTimeout(() => onFirstEventTimeout(), firstEventBudget);

    req.on('error', (err) => {
      // 客户端自己断开 ≠ 上游故障：不重试、不计失败、不换号
      const kind =
        clientGone || err.code === 'GATEWAY_CLIENT_CLOSED'
          ? 'client-closed'
          : firstEventFired || err.code === 'GATEWAY_FIRST_EVENT_TIMEOUT' || err.code === 'GATEWAY_HEADERS_TIMEOUT'
            ? 'stream-timeout'
            : 'network';
      done({ action: 'fail', kind, errorText: err.message, code: err.code,
        errorOrigin: kind === 'client-closed' ? 'client' : kind === 'stream-timeout' ? 'gateway' : 'transport',
        timeoutPhase: kind === 'stream-timeout' ? (err.code === 'GATEWAY_HEADERS_TIMEOUT' ? 'headers' : 'first-event') : undefined });
    });

    req.on('response', (upRes) => {
      responseHeadersAt = Date.now();
      trace.phase('reading-body');
      req.setTimeout(0);
      const status = upRes.statusCode || 0;
      responseStatus = status || null;
      const contentType = String(upRes.headers['content-type'] || '');
      const readOptions = { idleMs: cfg.timeout.idleMs,
        deadlineAt: Math.min(deadlineAt, sentAt + (cfg.timeout.collectMs || 600000)) };

      // 错误状态：读完 body 交给上层决定是否重试
      if (status >= 400) {
        if (firstEventTimer) clearTimeout(firstEventTimer);
        readAll(upRes, MAX_ERROR_BYTES, readOptions).then(({ body: errBody, truncated, ...failure }) => {
          done({
            action: 'fail',
            kind: 'status',
            status,
            headers: upRes.headers,
            errorText: errBody.toString('utf8'),
            truncated,
            retryAfterMs: parseRetryAfter(upRes.headers['retry-after']),
            errorOrigin: 'upstream', bodyReadFailure: failure.kind,
          });
        });
        return;
      }

      const looksSSE = contentType.includes('text/event-stream') || (expectStream && !contentType.includes('application/json'));

      if (!looksSSE) {
        if (firstEventTimer) clearTimeout(firstEventTimer);
        readAll(upRes, 64 * 1024 * 1024, readOptions).then(({ body: full, truncated, ...failure }) => {
          if (failure.kind || truncated) {
            done({ action: 'fail', kind: 'stream-error', errorOrigin: 'gateway',
              errorText: '响应体超过大小上限', ...failure });
            return;
          }
          let json = null;
          try {
            json = JSON.parse(full.toString('utf8'));
          } catch {
            /* 非 JSON，原样透传 */
          }
          done({
            action: 'response',
            status,
            headers: upRes.headers,
            body: full,
            json,
            hasError: !!(json && (json.error || json.type === 'error' || json.status === 'failed' ||
              json.type === 'too_many_requests' || (json.response && json.response.error))),
          });
        });
        return;
      }

      // 流式：先缓冲前缀，直到出现有意义的 token 事件
      trace.phase('waiting-first-event');
      const monitor = new SSEMonitor();
      const chunks = [];
      let size = 0;
      let finished = false;

      const cleanup = () => {
        upRes.removeListener('data', onData);
        upRes.removeListener('end', onEnd);
        upRes.removeListener('error', onErr);
        upRes.removeListener('aborted', onErr);
      };

      const finish = (reason) => {
        if (finished) return;
        finished = true;
        cleanup();
        upRes.pause();
        if (reason !== 'ready') {
          // 放弃这条上游连接，避免泄漏
          upRes.destroy();
        }
        const ttft = monitor.hasMeaningful ? Date.now() - sentAt : null;
        // events=0 既可能是空响应，也可能是正文格式不符合 SSE；保留实测字节数区分两者。
        // 只有正常 EOF 且没有任何正文才算空流，等待首字超时不能据此判定上游已返回空响应。
        const streamInfo = {
          upstreamBodyBytes: size,
          upstreamContentType: contentType || '(missing)',
          upstreamContentEncoding: String(upRes.headers['content-encoding'] || 'identity'),
          emptyStream: reason === 'ended' && size === 0,
        };
        done({
          action: reason === 'ready' ? 'ready' : 'fail',
          kind: reason === 'ready' ? undefined : reason === 'client-closed' ? 'client-closed' : `stream-${reason}`,
          status,
          headers: upRes.headers,
          upstreamRes: upRes,
          prefix: chunks,
          monitor,
          ttftMs: ttft,
          ...streamInfo,
          errorText: reason === 'ready' ? undefined : describeMonitor(monitor, { ...streamInfo, status, prefix: chunks }),
          errorOrigin: reason === 'timeout' ? 'gateway' : reason === 'client-closed' ? 'client' : 'upstream',
          timeoutPhase: reason === 'timeout' ? 'first-event' : undefined,
        });
      };

      const onData = (chunk) => {
        chunks.push(chunk);
        size += chunk.length;
        monitor.feed(chunk);
        if (monitor.error || monitor.failedEvent) return finish('error');
        if (monitor.hasMeaningful) return finish('ready');
        if (size >= MAX_PREFIX_BYTES) return finish('ready');
      };
      const onEnd = () => finish(monitor.hasMeaningful ? 'ready' : 'ended');
      const onErr = (err) => {
        if (finished) return;
        finish(clientGone || (err && err.code === 'GATEWAY_CLIENT_CLOSED') ? 'client-closed' : 'aborted');
        if (err && err.message) monitor.error = monitor.error || { message: err.message };
      };

      // 复用同一个首字计时器：从请求发出算起，超时即判定僵尸
      onFirstEventTimeout = () => finish('timeout');
      upRes.on('data', onData);
      upRes.on('end', onEnd);
      upRes.on('error', onErr);
      upRes.on('aborted', onErr);
    });

    if (body && body.length) req.write(body);
    req.end();
  });
}

function describeMonitor(monitor, streamInfo = {}) {
  const s = monitor.summary();
  if (monitor.error) {
    try {
      return JSON.stringify(monitor.error).slice(0, 4000);
    } catch {
      return String(monitor.error);
    }
  }
  if (streamInfo.emptyStream) {
    return `上游返回 HTTP ${streamInfo.status}（${streamInfo.upstreamContentType}），但响应体为 0 字节，未收到任何事件；本次响应不是 SSE 正文解析失败。`;
  }
  // 对没有解析出事件的非空响应，只保留有界前缀，方便发现 JSON、压缩数据或错误的 SSE 分隔。
  // 不记录请求头或完整 URL，避免把认证信息带入诊断。
  const preview = s.events === 0 && streamInfo.upstreamBodyBytes > 0
    ? Buffer.concat(streamInfo.prefix || [], Math.min(1024, streamInfo.upstreamBodyBytes)).toString('utf8') : undefined;
  return `流在首个有效事件前结束: ${JSON.stringify(s)}；响应格式诊断: ${JSON.stringify({
    bytes: streamInfo.upstreamBodyBytes, contentType: streamInfo.upstreamContentType,
    contentEncoding: streamInfo.upstreamContentEncoding, preview,
  })}`;
}

// ---------------------------------------------------------------- 渠道识别

// one-api / new-api 系的中转没有"渠道 ID"标准头，但会留这些痕迹
const CH_HEADERS = {
  rid: ['x-oneapi-request-id', 'x-newapi-request-id', 'x-request-id', 'x-trace-id'],
  ch: ['x-channel', 'x-channel-id', 'x-channel-name', 'x-upstream-channel', 'x-provider', 'x-upstream'],
};

function pickHeader(headers, keys) {
  for (const k of keys) {
    const v = headers[k];
    if (v) return Array.isArray(v) ? String(v[0]) : String(v);
  }
  return '';
}

/** Via: 1.1 Caddy, ens-cache38.l2hk12[18,0,DP], ens-cache7.hk43[56,0,DP] → hk43 */
function edgeNodeOf(via) {
  const segs = String(via || '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  for (let i = segs.length - 1; i >= 0; i--) {
    const m = /\.([a-z]{2,3}\d{1,3})(?:\[|$|\s)/i.exec(segs[i]);
    if (m) return m[1].toLowerCase();
  }
  return '';
}

/**
 * 从上游响应头里能挖到的"这次走了谁"。
 *  - rid   中转侧请求 ID（出问题时给对方查单用）
 *  - ch    极少数中转会回渠道名，有就带上
 *  - edge  CDN 接入节点（hk43 / l2hk12 这种），能看出落地在哪个区域
 * 真实模型名看响应体里的 model 字段（SSEMonitor 已采集），响应头里没有。
 */
function channelInfo(headers) {
  if (!headers) return {};
  const out = {};
  const rid = pickHeader(headers, CH_HEADERS.rid);
  if (rid) out.rid = rid;
  const ch = pickHeader(headers, CH_HEADERS.ch);
  if (ch) out.ch = ch;
  const edge = edgeNodeOf(pickHeader(headers, ['via']));
  if (edge) out.edge = edge;
  return out;
}

/**
 * 协议终止事件已送达客户端后释放上游响应流：
 *  - 若 HTTP 分块已读完，直接 resume() 让 socket 归还 keep-alive 池；
 *  - 若 0\r\n\r\n 在后续 TCP/TLS 包中，先给短暂排空窗口（drainMs）等待自然 EOF 复用连接；
 *  - 超时、收到过多冗余字节或出错时主动 destroy()，防止悬挂连接泄漏。
 */
function releaseUpstream(up, drainMs = 0) {
  if (!up || up.destroyed) return;
  if (up.complete || up.readableEnded) {
    up.resume();
    return;
  }
  const waitMs = Number(drainMs) > 0 ? Number(drainMs) : 0;
  if (!waitMs) {
    up.destroy();
    return;
  }
  let settled = false;
  let drained = 0;
  const finish = (destroy) => {
    if (settled) return;
    settled = true;
    clearTimeout(timer);
    up.removeListener('data', onData);
    up.removeListener('end', onDone);
    up.removeListener('close', onDone);
    up.removeListener('error', onError);
    if (destroy && !up.complete && !up.readableEnded && !up.destroyed) up.destroy();
  };
  const onData = (chunk) => {
    drained += chunk ? chunk.length : 0;
    if (drained > 16384) finish(true);
  };
  const onDone = () => finish(false);
  const onError = () => finish(true);
  const timer = setTimeout(() => finish(true), waitMs);
  if (typeof timer.unref === 'function') timer.unref();
  up.on('data', onData);
  up.once('end', onDone);
  up.once('close', onDone);
  up.once('error', onError);
  up.resume();
}

module.exports = { attempt, buildHeaders, parseRetryAfter, channelInfo, releaseUpstream, MAX_PREFIX_BYTES };
