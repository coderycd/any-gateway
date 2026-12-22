'use strict';

/**
 * 配置加载：默认值 <- config.json <- 环境变量 <- 命令行参数
 * 优先级从低到高，任何一层都可以只写自己关心的字段。
 */

const fs = require('fs');
const path = require('path');
const { AT_BASE } = require('./upstream-name');

const DEFAULTS = {
  // 本地监听地址。Codex 里把 base_url 指向 http://127.0.0.1:8787/v1
  listen: { host: '127.0.0.1', port: 8787 },

  upstream: {
    // 上游 base，末尾不要带斜杠
    baseUrl: AT_BASE,
    // 留空则透传客户端自己的 Authorization
    apiKey: '',
    // 多 key 池：填了就用这里的（apiKey 会自动并进来当第一把）。
    // 429 / 渠道不可用时网关会换 key 再试，能区分"整个模型没容量"和"这把 key 没容量"
    apiKeys: [],
    // Antigravity 专用 Key，单独填写；不并入 apiKeys，不改变原有 Key 的序号。
    // 非空时优先于 clientKeyRouting 和 keyRouting.antigravity，日志仅显示脱敏标签。
    antigravityApiKey: '',
    // null 共享 key 池；例如 { anthropic: [1], openai: [2] } 按协议严格隔离。
    // 序号从 1 开始，对应 apiKey + apiKeys 去重后的顺序，不能跨池重复。
    // 可选 antigravity: [3]，按客户端 User-Agent 或本地 x-gateway-client 头独立分配。
    // 省略该字段沿用协议池；配置 [] 则拒绝该客户端转发，不借用其他池的 Key。
    keyRouting: null,
    // 客户端显式复用已有 Key 池，例如 { antigravity: 'anthropic' } 复用 anthropic 池。
    // 只选择凭据池，不改变请求协议；与原客户端共享该池的冷却和轮换状态。
    clientKeyRouting: {},
    // 上游是 https 时是否跳过证书校验（自签代理时用，默认关闭）
    insecureTLS: false,
    // 出网代理：
    //   ''        跟随环境变量 HTTPS_PROXY / HTTP_PROXY / ALL_PROXY
    //   'direct'  强制直连，忽略环境变量
    //   'http://127.0.0.1:7890'  指定代理（支持 http / https 代理的 CONNECT）
    proxy: '',
    // Anthropic 原生请求额外补的 beta 头（逗号分隔，留空则透传客户端的）
    anthropicBeta: '',
    // Claude 的非流式请求改走上游流式、网关收完再拼回 JSON。
    // 非流式必须等全部生成完才回包，慢中转上很容易被 Cloudflare 判源站超时（520）。
    streamify: true,
  },

  // 仅对明确识别为 Antigravity 的 Gemini 原生流式请求启用兼容或延迟心跳保活。
  gemini: { antigravityStreamViaGenerate: false, streamHeartbeatDelayMs: 15000, heartbeatMs: 15000, timeoutMs: 600000 },

  model: {
    // 请求体里 model 为空时的兜底模型
    default: 'gpt-6-astra',
    // OpenAI Responses / Chat Completions 未指定 service_tier 时补入此值；留空只透传。
    // priority 可请求 Fast 档，实际是否采用以上游返回为准。
    defaultServiceTier: '',
    // /v1/messages（Claude 原生协议）请求体没带 model 时的兜底模型
    anthropicDefault: 'claude-fable-5-2',
    // 非空则固定 Claude 请求的模型，并关闭该协议的模型降级和通道预检。
    // 只影响 /v1/messages，不改写 OpenAI 请求；优先于通用 force。
    anthropicForce: '',
    // 非空则强制改写请求体里的 model
    force: '',
    // 默认不自行封锁上游不可用的模型；上游 Retry-After 由重试逻辑遵守并返回。
    // 0 禁用模型冷却；只有显式设为正数时才启用本地快速失败窗口。
    cooldownMs: 0,
    // 冷却结束后的新一轮仍失败才翻倍；同轮在途请求的迟到失败不增加冷却。
    maxCooldownMs: 0,
    // 主模型整体无渠道时，按顺序降级的备用模型（留空则不降级）
    // 只对 OpenAI 路径生效；模型 ID 的接口支持需以上游信息确认，不从前缀猜测。
    fallback: [],
    // Anthropic 路径的备用模型列表；保持原协议，不按模型前缀自行限制。
    anthropicFallback: [],
    // 模型名映射：客户端硬编码的模型名 -> 上游真实存在的模型。
    // cc switch / Claude Desktop 会发 claude-opus-5 这种中转根本没有的名字，
    // 上游只会回 429/503 "Service Unavailable"（看起来像限流，其实是没这个渠道）。
    // 例：{ "claude-opus-5": "claude-fable-5-2" }
    aliases: {},
    // 精确模型 ID -> 经上游确认的输入/上下文窗口。留空时读取 /models 元数据；
    // 上游没有提供窗口就标为未知，不凭模型名或别名猜测 200K / 1M。
    contextWindows: {},
  },

  log: {
    dir: './logs',
    level: 'info', // debug | info | warn | error
    // 把完整请求/响应体落盘到 logs/dump，排查 400 时非常有用
    dumpBodies: false,
    // 控制台/JSONL 里单条 body 最多保留多少字节
    maxBodyLogBytes: 8192,
    jsonl: true,
    color: true,
  },

  retry: {
    // 一次客户端请求最多尝试几次（含首次）
    maxAttempts: 6,
    // 真正的令牌/请求限流最多尝试两次；重复发大包会继续消耗上游的分钟额度。
    rateLimitMaxAttempts: 2,
    // 失败后只在这个总耗时预算内重试。已经成功开始的生成不受此预算影响。
    // 0 表示不限制。Claude 大上下文仍使用各自的首字超时。
    maxElapsedMs: 60000,
    // 首次尝试遇到连接故障时，从失败起提供一次恢复窗口；不因后续失败续期。
    // 与原重试截止时间取较晚值，仍受客户端/请求总预算约束；0 禁用。
    networkRecoveryMs: 60000,
    // Claude 同一会话、完全相同的请求跨客户端重试共享预算；成功后清除。
    // maxElapsedMs=0 禁用；耗尽后固定冷却 cooldownMs，拒绝重试不会延后恢复。
    sameRequest: { maxElapsedMs: 600000, cooldownMs: 60000, ttlMs: 1800000, maxEntries: 1000, largeUnavailableMaxPosts: 3 },
    // Claude 重试至少保留这些时间等待首字；至少 3 个同会话/模型/类型样本才使用中位数。
    // 估计值最多占重试窗口一半（不低于此下限），避免单次慢响应阻止重试。
    // 剩余预算不足就返回本次真实错误，避免花几秒重发整包后变成网关 504。
    anthropicMinAttemptMs: 30000,
    // Claude 的普通 Service Unavailable 不证明会话/账号失效，默认保持路由和缓存。
    // 确认上游需要通过换会话恢复时可开启；真实配额限流仍按原策略处理。
    anthropicRotateOnUnavailable: false,
    // 加密 reasoning/compaction 或服务器端历史引用保持原 key 和会话，避免切号后无法解密。
    preserveEncryptedHistory: true,
    // 仅在命中 session_concurrency_limit 时，允许本次请求临时借用其他路由或 apiKeys 中的备用 Key 重试；
    // 无限制及非并发限流错误仍严格按 keyRouting 隔离，且不改变后续请求的默认主 Key 绑定。
    sessionConcurrencyCrossPoolFailover: false,
    // 并发错误切到未尝试的备用 Key 时，提供一次固定恢复窗口；后续失败不续期，0 关闭。
    sessionConcurrencyRecoveryMs: 120000,
    // 备用 Key 重试至少保留的首字等待时间；不足时保留当前上游错误，避免无效重发。
    sessionConcurrencyMinAttemptMs: 30000,
    // session_concurrency_limit 跨池兜底时，最多对可用 Key 轮试几轮（1=每把 Key 试一次；>1 时轮间拉长退避等槽位释放）。
    sessionConcurrencyMaxRounds: 1,
    // OpenAI Responses 遇到 400 invalid_encrypted_content 时，保持原 Key/会话且绝不剥离密文的原样重试次数（0 关闭）。
    // 用于应对中转多后端偶发路由漂移（密文本身未坏，重发落回原账号即可恢复）。
    encryptedContent400MaxRetries: 0,
    // 网络层故障（DNS/TLS/连接被拒）单独限次：换号救不了网络，多试只是拖时间
    networkMaxAttempts: 2,
    // 网络层故障是否也换会话 ID（默认否）
    rotateOnNetworkError: false,
    // 渠道失败（get_channel_failed / 负载已达上限）最多切几个号；
    // 超过就认定是模型整体没容量，提前放弃，不再白等
    channelMaxAttempts: 3,
    // 渠道失败且会切换路由时的短等待上限；保持原路由时使用指数退避。
    channelDelayMs: 400,
    // Claude 请求的僵尸重试次数：大上下文一次重试就是 1~2 分钟，默认只给一次
    anthropicZombieMaxAttempts: 1,
    // 请求体超过这个字节数就砍半重试次数：上游要读完整个包才回 429，
    // 1.7MB 时单次尝试 40~50s，6 次就是 4 分钟白等
    bigBodyBytes: 1000000,
    // 连续 N 次网络失败就熔断一段时间，让客户端立刻拿到错误而不是干等
    circuitBreaker: { threshold: 3, cooldownMs: 15000 },
    // 这些状态码会触发自动重试
    statuses: [408, 409, 429, 500, 502, 503, 504, 520, 522, 524],
    baseDelayMs: 700,
    maxDelayMs: 20000,
    jitterRatio: 0.3,
    respectRetryAfter: true,
    // 重试时换一个新的会话 ID（AT 按会话 ID 绑账号，换 ID 才能切号）
    rotateSession: true,
    // 同时改写请求体里的 prompt_cache_key，保持一致
    rotatePromptCacheKey: true,
    // 换会话后清掉 x-codex-turn-state，避免旧账号的 turn blob 带到新账号
    dropTurnStateOnRotate: true,
    // 某个上游会话 ID 被 429 后，多久之内不再使用（毫秒）
    cooldownMs: 180000,
    // 上游返回 200 但流里第一个事件就是 error / response.failed，也重试
    retryOnStreamError: true,
  },

  timeout: {
    connectMs: 30000,
    // 等响应头
    headersMs: 180000,
    // Claude 协议单独放宽：2.8MB 请求体 + 12 万字符上下文，中转要 160~200s 才回头
    anthropicHeadersMs: 300000,
    // Gemini 原生接口单独放宽：大上下文思考/prefill 实测常见 120~300s+ 才返回响应头，
    // 配合延迟 SSE 心跳保活可安全等待，默认 600s（与 gemini.timeoutMs 一致）避免误杀
    geminiHeadersMs: 600000,
    // 从发出请求到「第一个有意义的 token 事件」，超过就掐断重试（僵尸请求）
    firstEventMs: 120000,
    // Claude 协议单独放宽：大上下文 prefill 常见 60~120s 首字，卡 120s 会误杀
    anthropicFirstEventMs: 300000,
    // Gemini 原生流式单独放宽：与上面 geminiHeadersMs 配套
    geminiFirstEventMs: 600000,
    // 已经开始向客户端推流后，多久没有任何数据就断开（此时无法重试）；0 禁用。
    // 也用于非流式响应收集的空闲检查；禁用不影响 collectMs 等总预算。
    idleMs: 300000,
    // 非流式/流转 JSON 的整个请求总时限；辅助请求单独限时。
    collectMs: 600000,
    auxiliaryMs: 120000,
    // x-stainless-timeout 的单位为秒，提前返回以给客户端留出接收时间。
    clientGraceMs: 1000,
  },

  compact: {
    // 默认保留上游拒绝的原始历史；显式开启才允许剥离无效块并重试。
    stripEncryptedOn400: false,
    // 只对 compaction（本地压缩）请求做剥离，避免普通请求每次触发剥离导致持续 0 缓存
    onlyCompaction: true,
    // 剥离后最多再试几次
    maxStripRetries: 1,
    // 【默认关闭，且不建议开】剥掉历史里的 thinking / redacted_thinking。
    //
    // 它确实能让请求体瘦一大圈（实测 36 块 / -1.22MB），但这些块是模型自己的推理链：
    // 剥掉之后模型"忘了自己刚才为什么这么改"，长任务里会重复试错、丢上下文结论，
    // 而且日志里看不出来 —— 这就是隐形的降智。
    // 请求体太大应该用 /compact 或新开会话解决（见 advise 段），不是让网关偷偷改请求。
    stripHistoryThinking: false,
    // 仅当上面为 true 时才生效的触发阈值
    stripHistoryThresholdBytes: 900000,
    // 压缩请求的正文预算下限：adaptive thinking 会把 max_tokens 吃光，摘要就成空的了。
    // 补预算不改质量，所以保留。
    minMaxTokens: 8192,
    // 摘要少于这么多字符就算"没压成"：实测出现过 output=8 / 9 字符的"摘要"，
    // 客户端却当成压缩成功，上下文一点没变小，下一轮又触发压缩。
    minSummaryChars: 200,
    // 【默认关闭】是否替客户端压低压缩请求的思考档位（effort=low / budget_tokens=1024）。
    // 摘要也是模型写的，压低档位 = 摘要变粗 = 后面每一轮都吃这份粗摘要，
    // 属于持续性降智。宁可摘要失败让你看见（日志会明确报"压缩返回空正文"），
    // 也不要静默产出一份劣质摘要。
    tuneEffort: false,
  },

  // 容量提醒：优先比较本次上游实际输入 token 与该模型已确认的窗口；
  // 也可显式配置 tokenWarnThreshold，按实测输入 token 数提醒（不代表模型窗口上限，也不拦截请求）。
  advise: {
    enabled: true,
    contextRatio: 0.8,
    hardContextRatio: 0.95,
    tokenWarnThreshold: 0,
    desktopNotify: false,
    // 同一客户端会话多久之内只提醒一次；上游切号不重新计时。
    repeatMs: 120000,
  },

  // 可选通道探针：仅记录探针结果，真实请求仍按自身响应处理。
  // 小包、非流式请求的路由可能与真实请求不同，探针失败不能证明模型不可用。
  preflight: {
    enabled: false,
    // 只对大包预检：小包本来就不慢，省一次往返
    minBodyBytes: 200000,
    maxTokens: 1,
    // 探针结果的缓存时间，仅用于诊断日志，不拦截真实请求。
    ttlMs: 15000,
    timeoutMs: 20000,
  },

  image: {
    enabled: true,
    // 请求体超过这个字节数才压缩图片
    thresholdBytes: 1200000,
    // Claude 原生协议的图片（base64）阈值：一张图就能把请求顶到几百 KB
    anthropicThresholdBytes: 400000,
    // 无论如何都压缩（调试用）
    always: false,
    maxDimension: 1568,
    quality: 72,
  },

  reasoning: {
    // 从请求/响应里解析思维强度并打日志
    log: true,
    // 实际强度低于请求强度时告警（疑似降智）
    warnOnDowngrade: true,
  },

  session: {
    // 保存已接受请求的 key 指纹和会话 ID，重启后继续保持绑定；不保存密钥或消息正文。
    persistAffinity: true,
    // 客户端会话 ID -> 上游会话 ID 的粘性映射时长
    stickyMs: 1800000,
    // 强制给每个请求换新会话（相当于全局 0 缓存，慎用）
    forceRotateEveryRequest: false,
  },

  http: {
    keepAlive: true,
    maxSockets: 32,
    // 协议终止事件到达后等待上游发完 HTTP 分块结束符（0\r\n\r\n）的宽限，用于回收 keep-alive 连接；0 表示立刻断开
    keepAliveDrainMs: 1500,
  },

  // 仅供测试：把上游换成本地 mock
  debug: {
    enabled: false,
  },

  // 启动时探一次上游，把"域名挂了/要代理"这类问题在第一秒就暴露出来
  startup: {
    check: true,
    // 握手失败时顺带探一下 80 端口，识别 Cloudflare 1001 之类的域名级故障
    diagnose: true,
  },
};

function isPlainObject(v) {
  return v !== null && typeof v === 'object' && !Array.isArray(v);
}

function deepMerge(base, over) {
  if (!isPlainObject(over)) return base;
  const out = Array.isArray(base) ? base.slice() : Object.assign({}, base);
  for (const key of Object.keys(over)) {
    const bv = out[key];
    const ov = over[key];
    if (isPlainObject(bv) && isPlainObject(ov)) out[key] = deepMerge(bv, ov);
    else if (ov !== undefined) out[key] = ov;
  }
  return out;
}

function num(v, fallback) {
  const n = Number(v);
  return Number.isFinite(n) ? n : fallback;
}

function bool(v, fallback) {
  if (v === undefined || v === null || v === '') return fallback;
  const s = String(v).toLowerCase();
  if (['1', 'true', 'yes', 'on'].includes(s)) return true;
  if (['0', 'false', 'no', 'off'].includes(s)) return false;
  return fallback;
}

function parseArgs(argv) {
  const args = { _: [] };
  const take = (i) => argv[i + 1];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    switch (a) {
      case '-h':
      case '--help':
        args.help = true;
        break;
      case '-c':
      case '--config':
        args.config = take(i);
        i++;
        break;
      case '-p':
      case '--port':
        args.port = take(i);
        i++;
        break;
      case '--host':
        args.host = take(i);
        i++;
        break;
      case '-u':
      case '--upstream':
        args.upstream = take(i);
        i++;
        break;
      case '-k':
      case '--key':
        args.key = take(i);
        i++;
        break;
      case '--keys':
        args.keys = take(i);
        i++;
        break;
      case '-m':
      case '--model':
        args.model = take(i);
        i++;
        break;
      case '--log-dir':
        args.logDir = take(i);
        i++;
        break;
      case '--max-attempts':
        args.maxAttempts = take(i);
        i++;
        break;
      case '--first-event-ms':
        args.firstEventMs = take(i);
        i++;
        break;
      case '--dump':
        args.dump = true;
        break;
      case '--debug':
        args.level = 'debug';
        break;
      case '--no-retry':
        args.noRetry = true;
        break;
      case '--check':
        args.check = true;
        break;
      case '--probe':
        args.probe = take(i);
        i++;
        break;
      default:
        args._.push(a);
    }
  }
  return args;
}

function loadConfig(argv = process.argv.slice(2)) {
  const args = parseArgs(argv);
  const root = path.resolve(__dirname, '..');

  let configPath = args.config || process.env.ANY_GATEWAY_CONFIG || path.join(root, 'config.json');
  let fileCfg = {};
  let loadedFrom = null;
  if (configPath && fs.existsSync(configPath)) {
    const text = fs.readFileSync(configPath, 'utf8').trim();
    if (text) fileCfg = JSON.parse(text);
    loadedFrom = configPath;
  }

  const cfg = deepMerge(DEFAULTS, fileCfg);
  if (typeof cfg.model.defaultServiceTier !== 'string') {
    throw new Error('model.defaultServiceTier 必须是字符串，留空表示不补入档位');
  }
  cfg.model.defaultServiceTier = cfg.model.defaultServiceTier.trim();
  for (const field of ['sessionConcurrencyRecoveryMs', 'sessionConcurrencyMinAttemptMs', 'encryptedContent400MaxRetries']) {
    if (!Number.isInteger(cfg.retry[field]) || cfg.retry[field] < 0) throw new Error(`retry.${field} 必须是非负整数`);
  }
  if (!Number.isInteger(cfg.retry.sessionConcurrencyMaxRounds) || cfg.retry.sessionConcurrencyMaxRounds < 1) {
    throw new Error('retry.sessionConcurrencyMaxRounds 必须是正整数');
  }

  // 环境变量
  if (process.env.ANY_GATEWAY_UPSTREAM) cfg.upstream.baseUrl = process.env.ANY_GATEWAY_UPSTREAM;
  if (process.env.ANY_GATEWAY_API_KEY) cfg.upstream.apiKey = process.env.ANY_GATEWAY_API_KEY;
  if (process.env.ANY_GATEWAY_ANTIGRAVITY_API_KEY) cfg.upstream.antigravityApiKey = process.env.ANY_GATEWAY_ANTIGRAVITY_API_KEY;
  if (process.env.ANY_GATEWAY_API_KEYS) {
    cfg.upstream.apiKeys = String(process.env.ANY_GATEWAY_API_KEYS)
      .split(/[,;\s]+/)
      .filter(Boolean);
  }
  if (process.env.ANY_API_KEY && !cfg.upstream.apiKey) cfg.upstream.apiKey = process.env.ANY_API_KEY;
  if (process.env.ANY_GATEWAY_HOST) cfg.listen.host = process.env.ANY_GATEWAY_HOST;
  if (process.env.ANY_GATEWAY_PORT) cfg.listen.port = num(process.env.ANY_GATEWAY_PORT, cfg.listen.port);
  if (process.env.ANY_GATEWAY_LOG_DIR) cfg.log.dir = process.env.ANY_GATEWAY_LOG_DIR;
  if (process.env.ANY_GATEWAY_MODEL) cfg.model.default = process.env.ANY_GATEWAY_MODEL;
  if (process.env.ANY_GATEWAY_PROXY) cfg.upstream.proxy = process.env.ANY_GATEWAY_PROXY;
  if (process.env.ANY_GATEWAY_DUMP) cfg.log.dumpBodies = bool(process.env.ANY_GATEWAY_DUMP, cfg.log.dumpBodies);

  // 命令行
  if (args.host) cfg.listen.host = args.host;
  if (args.port) cfg.listen.port = num(args.port, cfg.listen.port);
  if (args.upstream) cfg.upstream.baseUrl = args.upstream;
  if (args.key) cfg.upstream.apiKey = args.key;
  if (args.keys) cfg.upstream.apiKeys = String(args.keys).split(/[,;\s]+/).filter(Boolean);
  if (args.model) cfg.model.default = args.model;
  if (args.logDir) cfg.log.dir = args.logDir;
  if (args.maxAttempts) cfg.retry.maxAttempts = Math.max(1, num(args.maxAttempts, cfg.retry.maxAttempts));
  if (args.firstEventMs) cfg.timeout.firstEventMs = num(args.firstEventMs, cfg.timeout.firstEventMs);
  if (args.dump) cfg.log.dumpBodies = true;
  if (args.level) cfg.log.level = args.level;
  if (args.noRetry) cfg.retry.maxAttempts = 1;

  // key 池归一化：apiKey 排在第一位，其余按配置顺序，去重去空
  const keyList = [];
  const pushKey = (v) => {
    const k = String(v || '').trim();
    if (k && !keyList.includes(k)) keyList.push(k);
  };
  pushKey(cfg.upstream.apiKey);
  for (const k of Array.isArray(cfg.upstream.apiKeys) ? cfg.upstream.apiKeys : []) pushKey(k);
  cfg.upstream.keyList = keyList;
  cfg.upstream.apiKey = keyList[0] || '';
  if (cfg.upstream.antigravityApiKey == null) cfg.upstream.antigravityApiKey = '';
  if (typeof cfg.upstream.antigravityApiKey !== 'string') throw new Error('upstream.antigravityApiKey 必须是字符串');
  cfg.upstream.antigravityApiKey = cfg.upstream.antigravityApiKey.trim();

  if (!isPlainObject(cfg.gemini) || typeof cfg.gemini.antigravityStreamViaGenerate !== 'boolean') {
    throw new Error('gemini.antigravityStreamViaGenerate 必须是布尔值');
  }
  if (!Number.isInteger(cfg.gemini.streamHeartbeatDelayMs) || cfg.gemini.streamHeartbeatDelayMs < 0) {
    throw new Error('gemini.streamHeartbeatDelayMs 必须是非负整数毫秒数');
  }
  if (!Number.isInteger(cfg.gemini.heartbeatMs) || cfg.gemini.heartbeatMs < 1 || cfg.gemini.heartbeatMs > 30000) {
    throw new Error('gemini.heartbeatMs 必须是 1..30000 毫秒的整数');
  }
  if (!Number.isInteger(cfg.gemini.timeoutMs) || cfg.gemini.timeoutMs < 1) {
    throw new Error('gemini.timeoutMs 必须是正整数毫秒数');
  }
  for (const field of ['geminiHeadersMs', 'geminiFirstEventMs']) {
    if (!Number.isInteger(cfg.timeout[field]) || cfg.timeout[field] < 1) {
      throw new Error(`timeout.${field} 必须是正整数毫秒数`);
    }
  }
  if (!Number.isInteger(cfg.advise.tokenWarnThreshold) || cfg.advise.tokenWarnThreshold < 0) {
    throw new Error('advise.tokenWarnThreshold 必须是非负整数');
  }
  if (typeof cfg.advise.desktopNotify !== 'boolean') {
    throw new Error('advise.desktopNotify 必须是布尔值');
  }
  if (!Number.isInteger(cfg.http.keepAliveDrainMs) || cfg.http.keepAliveDrainMs < 0) {
    throw new Error('http.keepAliveDrainMs 必须是非负整数毫秒数');
  }
  if (typeof cfg.retry.sessionConcurrencyCrossPoolFailover !== 'boolean') {
    throw new Error('retry.sessionConcurrencyCrossPoolFailover 必须是布尔值');
  }

  if (cfg.upstream.baseUrl === 'AT') cfg.upstream.baseUrl = AT_BASE;
  cfg.upstream.baseUrl = String(cfg.upstream.baseUrl).replace(/\/+$/, '');
  cfg.log.dir = path.isAbsolute(cfg.log.dir) ? cfg.log.dir : path.resolve(root, cfg.log.dir);

  // 代理：配置里写了就用配置，否则跟随环境变量；写 direct 表示强制直连
  let proxy = String(cfg.upstream.proxy || '').trim();
  if (!proxy) {
    proxy =
      process.env.HTTPS_PROXY ||
      process.env.https_proxy ||
      process.env.HTTP_PROXY ||
      process.env.http_proxy ||
      process.env.ALL_PROXY ||
      process.env.all_proxy ||
      '';
  }
  if (/^(direct|none|off)$/i.test(proxy.trim())) proxy = '';
  cfg.upstream.resolvedProxy = proxy.trim();

  cfg._meta = { root, configPath: loadedFrom, args };
  return cfg;
}

module.exports = { loadConfig, parseArgs, DEFAULTS, deepMerge };
