'use strict';

const crypto = require('crypto');

/**
 * API Key 池
 *
 * 中转的 429 / 503 有两种成因，本地分不出来：
 *   1. 整个模型没容量（换 key 也没用）—— 上游返回 {"error":{"message":"Service Unavailable"}}
 *   2. 这个 key 所在分组被限流（换 key 立刻可用）
 * 无加密状态时可以轮换 key / 会话；加密历史由网关指定原 key，避免跨账号验证失败。
 *
 * 关键设计：冷却按「key + 模型」记，不是按 key 全局记。
 * 以前是全局冷却，结果一个 claude-haiku（Claude Code 的 Bash 安全分类器，几乎每个
 * 工具调用前都发一次）的 429 会把两把 key 一起锁 600s，之后连 claude-opus 的正常
 * 请求都变成"所有 API Key 都在冷却，快速失败"，形成死锁。
 * haiku 没容量不代表 opus 没容量，冷却必须分开记。
 *
 * 单 key 时行为跟以前一样（池里只有一项，切不动）。
 */

/** 将 API Key 转为脱敏标签，便于记录日志。 */
function maskKey(key) {
  const s = String(key || '');
  if (!s) return '-';
  if (s.length <= 14) return `${s.slice(0, 3)}***`;
  return `${s.slice(0, 6)}…${s.slice(-4)}`;
}

/** 没有指定模型时用的冷却槽位 */
const ANY = '*';

class KeyPool {
  constructor(list) {
    const seen = new Set();
    this.entries = [];
    for (const raw of Array.isArray(list) ? list : []) {
      const key = String(raw || '').trim();
      if (!key || seen.has(key)) continue;
      seen.add(key);
      this.entries.push({
        key,
        id: crypto.createHash('sha256').update(key).digest('hex'),
        label: maskKey(key),
        index: this.entries.length,
        // 模型 -> 冷却截止时间戳；按模型分开，haiku 挂了不影响 opus
        cooldowns: new Map(),
        // 模型 -> 连续被限流次数（仅用于统计）
        fails: new Map(),
        ok: 0,
        uses: 0,
        inflight: 0,
        lastError: null,
        lastUsedAt: 0,
      });
    }
    this.cursor = 0;
  }

  get size() {
    return this.entries.length;
  }

  /** 池里是否真的有多把 key 可以轮换 */
  get rotatable() {
    return this.entries.length > 1;
  }

  labels() {
    return this.entries.map((e) => e.label);
  }

  /** 这把 key 在某个模型上的冷却截止时间 */
  until(entry, model) {
    if (!entry) return 0;
    return entry.cooldowns.get(model || ANY) || 0;
  }

  /** 这把 key 在这个模型上的剩余冷却（毫秒） */
  coolingFor(entry, model) {
    return Math.max(0, this.until(entry, model) - Date.now());
  }

  /** 这把 key 上最长的剩余冷却（用于日志/统计展示） */
  maxCooling(entry) {
    const now = Date.now();
    let max = 0;
    for (const v of entry.cooldowns.values()) {
      const left = v - now;
      if (left > max) max = left;
    }
    return max;
  }

  /**
   * 挑一把可用的 key：从 cursor 开始找第一个「在这个模型上」不在冷却期的；
   * 全都冷却就挑最快恢复的（总比直接失败强）。
   */
  byId(id) {
    return this.entries.find((entry) => entry.id === id) || null;
  }

  pick(model, preferredId) {
    if (preferredId) {
      const entry = this.byId(preferredId);
      if (!entry) return null;
      entry.uses++;
      entry.lastUsedAt = Date.now();
      return entry;
    }
    const now = Date.now();
    const n = this.entries.length;
    if (n === 0) return null;
    const m = model || ANY;
    for (let i = 0; i < n; i++) {
      const e = this.entries[(this.cursor + i) % n];
      if ((e.cooldowns.get(m) || 0) <= now) {
        this.cursor = (this.cursor + i) % n;
        e.uses++;
        e.lastUsedAt = now;
        return e;
      }
    }
    let best = this.entries[0];
    for (const e of this.entries) {
      if ((e.cooldowns.get(m) || 0) < (best.cooldowns.get(m) || 0)) best = e;
    }
    best.uses++;
    best.lastUsedAt = now;
    return best;
  }

  /**
   * 这个模型上所有 key 里最短的剩余冷却（有任意一把可用就返回 0）。
   * 只看这一个模型：别的模型在冷却跟当前请求无关。
   */
  coolingLeft(model) {
    const now = Date.now();
    const m = model || ANY;
    let min = Infinity;
    for (const e of this.entries) {
      const left = (e.cooldowns.get(m) || 0) - now;
      if (left <= 0) return 0;
      if (left < min) min = left;
    }
    return Number.isFinite(min) ? min : 0;
  }

  /** 成功：清掉这个模型上的失败记录（别的模型不受影响） */
  reward(entry, model) {
    if (!entry) return;
    const m = model || ANY;
    entry.fails.delete(m);
    // An in-flight success can arrive after another response set a server deadline.
    if (!this.coolingFor(entry, m)) entry.cooldowns.delete(m);
    entry.ok++;
    entry.lastError = null;
  }

  /** 记录限流并按需轮换候选 key；仅上游明确给出等待时间时才设置冷却。 */
  penalize(entry, reason, model, retryAfterMs, { rotate = true } = {}) {
    if (!entry) return;
    const m = model || ANY;
    entry.fails.set(m, (entry.fails.get(m) || 0) + 1);
    entry.lastError = reason || 'rate-limited';
    if (rotate) this.rotateAway(entry);
    if (Number.isFinite(retryAfterMs) && retryAfterMs > 0) {
      const until = Date.now() + retryAfterMs;
      // Overlapping responses may carry different minimum waits for this key/model.
      entry.cooldowns.set(m, Math.max(this.until(entry, m), until));
    }
  }

  /** 清空所有 key 的冷却与失败计数（上游恢复后手动解除，不用干等） */
  resetAll() {
    for (const entry of this.entries) {
      entry.fails.clear();
      entry.cooldowns.clear();
      entry.lastError = null;
    }
    this.cursor = 0;
    return this.entries.length;
  }

  /**
   * 只挪 cursor，不进冷却。
   * 只改变下一次尝试的候选，不推断模型容量或 Key 是否失效。
   * 未声明等待时间的失败不能凭空设置 Key 冷却。
   */
  rotateAway(entry) {
    if (!this.entries.length) return null;
    const from = entry ? entry.index : this.cursor;
    this.cursor = (from + 1) % this.entries.length;
    const next = this.entries[this.cursor];
    return next && next !== entry ? next : null;
  }

  /** 下一把可用（指定模型）的 key，不改变冷却状态，只用于日志预览 */
  peekNext(fromEntry, model) {
    if (!this.entries.length) return null;
    const now = Date.now();
    const m = model || ANY;
    const start = fromEntry ? fromEntry.index + 1 : this.cursor;
    for (let i = 0; i < this.entries.length; i++) {
      const e = this.entries[(start + i) % this.entries.length];
      if (e !== fromEntry && (e.cooldowns.get(m) || 0) <= now) return e;
    }
    return null;
  }

  snapshot() {
    const now = Date.now();
    return this.entries.map((e) => {
      const models = {};
      for (const [m, until] of e.cooldowns) {
        const left = Math.round((until - now) / 1000);
        if (left > 0) models[m] = left;
      }
      let fails = 0;
      for (const v of e.fails.values()) fails = Math.max(fails, v);
      return {
        key: e.label,
        // 最长剩余冷却，保留老字段名兼容
        cooling: Math.round(this.maxCooling(e) / 1000),
        coolingByModel: Object.keys(models).length ? models : undefined,
        fails,
        ok: e.ok,
        uses: e.uses,
        lastError: e.lastError || undefined,
      };
    });
  }
}

// 序号从 1 开始，引用去重后的 Key 列表；显式分池后，重试也不能跨池借用凭据。
function createKeyPools(list, routing, clientRouting = {}, antigravityKey = '') {
  antigravityKey = antigravityKey == null ? '' : antigravityKey;
  if (typeof antigravityKey !== 'string') throw new Error('upstream.antigravityApiKey 必须是字符串');
  // 专用 Key 在独立池中管理，不并入通用列表或改变原有分配序号。
  const dedicatedAntigravity = antigravityKey.trim() ? new KeyPool([antigravityKey]) : null;
  clientRouting = clientRouting == null ? {} : clientRouting;
  if (typeof clientRouting !== 'object' || Array.isArray(clientRouting) ||
      Object.entries(clientRouting).some(([client, pool]) => client !== 'antigravity' || !['anthropic', 'openai'].includes(pool))) {
    throw new Error('upstream.clientKeyRouting 只支持 antigravity 指向 anthropic / openai Key 池');
  }
  if (routing == null && Object.keys(clientRouting).length) {
    throw new Error('upstream.clientKeyRouting 需要同时配置 upstream.keyRouting，明确目标池的 Key 分配');
  }
  const pickFailover = (primaryPool, model, triedIds, allEntries) => {
    const tried = triedIds || new Set();
    const isAvailable = (pool, entry) => entry && !tried.has(entry.id) && pool.coolingFor(entry, model) <= 0;
    const pickLeastLoaded = (candidates) => {
      let best = null;
      for (const candidate of candidates) {
        if (!best || (candidate.entry.inflight || 0) < (best.entry.inflight || 0)) best = candidate;
      }
      return best;
    };
    if (primaryPool) {
      const inPool = primaryPool.entries
        .filter((entry) => isAvailable(primaryPool, entry))
        .map((entry) => ({ pool: primaryPool, entry, crossPool: false }));
      if (inPool.length) return pickLeastLoaded(inPool);
    }
    const crossPool = [];
    for (const candidate of allEntries) {
      if (candidate.pool === primaryPool) continue;
      if (isAvailable(candidate.pool, candidate.entry)) {
        crossPool.push({ pool: candidate.pool, entry: candidate.entry, crossPool: true });
      }
    }
    return pickLeastLoaded(crossPool);
  };
  const shared = new KeyPool(list);
  if (routing == null) {
    const sharedCandidates = shared.entries.map((entry) => ({ pool: shared, entry }));
    if (dedicatedAntigravity) {
      for (const entry of dedicatedAntigravity.entries) {
        if (!shared.byId(entry.id)) sharedCandidates.push({ pool: dedicatedAntigravity, entry });
      }
    }
    return {
      shared, isolated: false,
      forProtocol: (protocol) => protocol === 'antigravity' && dedicatedAntigravity ? dedicatedAntigravity : shared,
      routeForClient: (client, protocol) => client === 'antigravity' && dedicatedAntigravity ? 'antigravity' : protocol,
      nextFailover: (primaryPool, model, triedIds) => pickFailover(primaryPool, model, triedIds, sharedCandidates),
      snapshot: () => [...shared.snapshot(), ...(dedicatedAntigravity
        ? dedicatedAntigravity.snapshot().map((entry) => ({ ...entry, protocol: 'antigravity' })) : [])],
      resetAll: () => shared.resetAll() + (dedicatedAntigravity ? dedicatedAntigravity.resetAll() : 0),
    };
  }
  if (typeof routing !== 'object' || Array.isArray(routing) ||
      Object.keys(routing).some((name) => !['anthropic', 'openai', 'antigravity'].includes(name))) {
    throw new Error('upstream.keyRouting 必须包含 anthropic / openai 序号数组，可选 antigravity');
  }
  const pools = {};
  const assigned = new Set();
  const protocols = ['anthropic', 'openai'];
  // 保留原有两池配置；专用客户端池只有显式配置时才参与分配和校验，[] 也算配置。
  if (Object.hasOwn(routing, 'antigravity')) protocols.push('antigravity');
  for (const protocol of protocols) {
    if (!Array.isArray(routing[protocol])) throw new Error(`upstream.keyRouting.${protocol} 必须是 key 序号数组`);
    const entries = [];
    for (const slot of routing[protocol]) {
      if (!Number.isInteger(slot) || slot < 1 || slot > shared.size) {
        throw new Error(`upstream.keyRouting.${protocol} 存在无效序号；可用范围 1..${shared.size}`);
      }
      if (assigned.has(slot)) throw new Error('upstream.keyRouting 的 key 序号不能重复或跨协议共用');
      assigned.add(slot);
      entries.push(shared.entries[slot - 1].key);
    }
    pools[protocol] = new KeyPool(entries);
  }
  if (dedicatedAntigravity) pools.antigravity = dedicatedAntigravity;
  // 按 apiKeys 配置顺序构建跨池兜底列表（同 Key 复用其所属池的状态；未分配的额外 Key 归属 shared 池）
  const poolByKeyId = new Map();
  for (const pool of Object.values(pools)) {
    for (const entry of pool.entries) {
      if (!poolByKeyId.has(entry.id)) poolByKeyId.set(entry.id, { pool, entry });
    }
  }
  const failoverCandidates = [];
  const seenCandidateIds = new Set();
  for (const entry of shared.entries) {
    if (seenCandidateIds.has(entry.id)) continue;
    seenCandidateIds.add(entry.id);
    failoverCandidates.push(poolByKeyId.get(entry.id) || { pool: shared, entry });
  }
  if (dedicatedAntigravity) {
    for (const entry of dedicatedAntigravity.entries) {
      if (seenCandidateIds.has(entry.id)) continue;
      seenCandidateIds.add(entry.id);
      failoverCandidates.push({ pool: dedicatedAntigravity, entry });
    }
  }
  return {
    shared, isolated: true,
    // 未填写专用 Key 时，客户端映射复用已有池实例，共享冷却状态。
    // 返回的名称仅用于挑凭据，请求仍按原路径处理 Gemini / Anthropic / OpenAI 协议。
    // 直接填写的专用 Key 优先，旧的客户端复用规则不会将它覆盖成 Claude / Codex 的 Key。
    routeForClient: (client, protocol) => client === 'antigravity' && dedicatedAntigravity ? 'antigravity'
      : Object.hasOwn(clientRouting, client) ? clientRouting[client] : protocol,
    forProtocol: (protocol) => {
      if (!pools[protocol]) throw new Error('未知 key 路由协议');
      return pools[protocol];
    },
    nextFailover: (primaryPool, model, triedIds) => pickFailover(primaryPool, model, triedIds, failoverCandidates),
    snapshot: () => Object.entries(pools).flatMap(([protocol, pool]) =>
      pool.snapshot().map((entry) => ({ ...entry, protocol }))),
    resetAll: () => Object.values(pools).reduce((count, pool) => count + pool.resetAll(), 0),
  };
}

module.exports = { KeyPool, maskKey, createKeyPools };
