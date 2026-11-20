'use strict';

/**
 * 会话映射：Any 按会话 ID 把请求绑定到具体上游账号。
 *  - 默认让客户端会话 ID 原样透传（保持缓存）
 *  - 无加密状态时，429 可使用新会话候选；收到有效输出后才保存该路由
 *  - 加密/服务器端历史保持已接受的 key 与会话绑定，不因冷却自动迁移
 *  - 已接受的绑定可持久化，避免重启后丢失 key 来源
 */

const { newSessionId } = require('./transform');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const MAX_BINDINGS = 512;

class SessionStore {
  constructor(cfg, log) {
    this.cfg = cfg;
    this.log = log;
    this.map = new Map(); // clientKey -> { upstreamId, expiresAt, rotated, reason }
    this.cooldown = new Map(); // upstreamId -> until
    this.stats = { rotations: 0, cooling: 0 };
    this.bindings = new Map(); // clientId -> accepted { upstreamId, keyId, at }
    this.upstreamId = crypto.createHash('sha256').update(String(cfg.upstream && cfg.upstream.baseUrl || '')).digest('hex');
    this.affinityFile = cfg.session.persistAffinity !== false && cfg.log && cfg.log.dir
      ? path.join(cfg.log.dir, 'session-affinity.json') : null;
    this._loadBindings();
  }

  _clientKey(clientId) {
    return clientId || '__anonymous__';
  }

  isCooling(id) {
    const until = this.cooldown.get(id);
    if (!until) return false;
    if (until <= Date.now()) {
      this.cooldown.delete(id);
      return false;
    }
    return true;
  }

  /** 取得本次请求应该使用的上游会话 ID */
  resolve(clientId, { preserve = false } = {}) {
    if (preserve) {
      const binding = this.binding(clientId);
      const entry = this.map.get(this._clientKey(clientId));
      // Unknown old ciphertext: keep the client's original route, never a
      // failed candidate or a new ID chosen merely because of cooldown.
      const upstreamId = binding ? binding.upstreamId : entry && entry.reason === 'manual' ? entry.upstreamId
        : clientId || (entry && entry.upstreamId) || newSessionId();
      this.map.set(this._clientKey(clientId), {
        upstreamId, expiresAt: Date.now() + this.cfg.session.stickyMs,
        rotated: upstreamId !== clientId, reason: 'preserved-state',
      });
      return upstreamId;
    }
    if (this.cfg.session.forceRotateEveryRequest) return newSessionId();

    const key = this._clientKey(clientId);
    const now = Date.now();
    const entry = this.map.get(key);
    if (entry && entry.expiresAt > now) {
      if (!this.isCooling(entry.upstreamId)) {
        entry.expiresAt = now + this.cfg.session.stickyMs;
        return entry.upstreamId;
      }
      // 当前绑定的上游 ID 正在冷却，换一个
      const fresh = newSessionId();
      entry.upstreamId = fresh;
      entry.expiresAt = now + this.cfg.session.stickyMs;
      entry.rotated = true;
      entry.reason = 'cooldown';
      this.stats.rotations++;
      this.log.info('session', '上游会话 ID 处于冷却期，已切换', {
        client: short(clientId),
        to: short(fresh),
      });
      return fresh;
    }

    // 首次见到这个对话
    let upstreamId = clientId && !this.isCooling(clientId) ? clientId : newSessionId();
    this.map.set(key, {
      upstreamId,
      expiresAt: now + this.cfg.session.stickyMs,
      rotated: upstreamId !== clientId,
      reason: upstreamId !== clientId ? 'cooled-client-id' : 'identity',
    });
    this._gc();
    return upstreamId;
  }

  /** 重试时强制换号：给这个对话换一个新的上游会话 ID */
  rotate(clientId, reason = 'retry') {
    const key = this._clientKey(clientId);
    const fresh = newSessionId();
    this.map.set(key, {
      upstreamId: fresh,
      expiresAt: Date.now() + this.cfg.session.stickyMs,
      rotated: true,
      reason,
    });
    this.stats.rotations++;
    this.bindings.delete(clientId);
    this._saveBindings();
    return fresh;
  }

  /** A retry candidate is not sticky until the upstream accepts it. */
  candidate() {
    this.stats.rotations++;
    return newSessionId();
  }

  binding(clientId) {
    return clientId ? this.bindings.get(clientId) || null : null;
  }

  remember(clientId, upstreamId, keyId) {
    if (!clientId || !upstreamId) return;
    const prior = this.bindings.get(clientId);
    const changed = !prior || prior.upstreamId !== upstreamId || prior.keyId !== keyId;
    this.bindings.delete(clientId);
    this.bindings.set(clientId, { upstreamId, keyId: keyId || '', at: Date.now() });
    this.map.set(this._clientKey(clientId), {
      upstreamId, expiresAt: Date.now() + this.cfg.session.stickyMs,
      rotated: upstreamId !== clientId, reason: 'accepted',
    });
    while (this.bindings.size > MAX_BINDINGS) this.bindings.delete(this.bindings.keys().next().value);
    if (changed) this._saveBindings();
  }

  _loadBindings() {
    if (!this.affinityFile || !fs.existsSync(this.affinityFile)) return;
    try {
      if (fs.statSync(this.affinityFile).size > 512 * 1024) throw new Error('绑定文件过大');
      const saved = JSON.parse(fs.readFileSync(this.affinityFile, 'utf8'));
      if (saved.version !== 1 || saved.upstream !== this.upstreamId || !Array.isArray(saved.bindings)) return;
      for (const entry of saved.bindings.slice(-MAX_BINDINGS)) {
        if (!entry || typeof entry.clientId !== 'string' || !entry.clientId || typeof entry.upstreamId !== 'string' || !entry.upstreamId) continue;
        if (entry.keyId && !/^[a-f0-9]{64}$/.test(entry.keyId)) continue;
        this.bindings.set(entry.clientId, { upstreamId: entry.upstreamId, keyId: entry.keyId || '', at: entry.at || 0 });
      }
    } catch (err) {
      this.log.warn('session', '无法读取会话绑定，保持客户端原始会话 ID', { error: err.message });
    }
  }

  _saveBindings() {
    if (!this.affinityFile) return;
    // Atomic replacement; the ledger contains only route IDs and key hashes.
    const temporary = `${this.affinityFile}.${process.pid}.tmp`;
    try {
      fs.mkdirSync(path.dirname(this.affinityFile), { recursive: true });
      fs.writeFileSync(temporary, JSON.stringify({
        version: 1, upstream: this.upstreamId,
        bindings: Array.from(this.bindings, ([clientId, binding]) => ({ clientId, ...binding })),
      }), { mode: 0o600 });
      fs.renameSync(temporary, this.affinityFile);
    } catch (err) {
      this.log.warn('session', '会话绑定保存失败，本进程仍保持绑定', { error: err.message });
    }
  }

  /** 标记某个上游会话 ID 被限流，冷却一段时间内不再使用 */
  markCooling(upstreamId, ms) {
    if (!upstreamId) return;
    this.cooldown.set(upstreamId, Date.now() + (ms || this.cfg.retry.cooldownMs));
    this.stats.cooling = this.cooldown.size;
  }

  _gc() {
    if (this.map.size < 500) return;
    const now = Date.now();
    for (const [k, v] of this.map) {
      if (v.expiresAt <= now) this.map.delete(k);
    }
  }

  snapshot() {
    return { sessions: this.map.size, cooling: this.cooldown.size, rotations: this.stats.rotations,
      bindings: this.bindings.size, persistAffinity: !!this.affinityFile };
  }
}

function short(id) {
  if (!id) return '-';
  const s = String(id);
  return s.length > 8 ? `${s.slice(0, 8)}…` : s;
}

module.exports = { SessionStore, short };
