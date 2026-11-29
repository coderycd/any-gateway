'use strict';

/**
 * 日志：控制台（人看）+ JSONL 文件（事后 grep / 统计）
 * 目的：Codex 客户端会吞掉上游错误细节，这里把原始状态码、响应头、body 全留下。
 */

const fs = require('fs');
const path = require('path');
const { publicText } = require('./upstream-name');

const LEVELS = { debug: 10, info: 20, warn: 30, error: 40 };

const COLOR = {
  reset: '\x1b[0m',
  dim: '\x1b[2m',
  red: '\x1b[31m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  blue: '\x1b[34m',
  magenta: '\x1b[35m',
  cyan: '\x1b[36m',
  gray: '\x1b[90m',
};

function pad(n) {
  return n < 10 ? '0' + n : String(n);
}

function ts(d = new Date()) {
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${String(d.getMilliseconds()).padStart(3, '0')}`;
}

function dayStamp(d = new Date()) {
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

// 把 sk-xxx 之类的密钥打码，避免日志/截图泄漏
function redact(text) {
  if (typeof text !== 'string') return text;
  return publicText(text).replace(/(sk-[A-Za-z0-9_-]{6})[A-Za-z0-9_-]+/g, '$1***');
}

function truncate(text, max) {
  if (typeof text !== 'string') return text;
  if (text.length <= max) return text;
  return text.slice(0, max) + `... [truncated ${text.length - max} chars]`;
}

class Logger {
  constructor(cfg) {
    this.cfg = cfg;
    this.min = LEVELS[cfg.log.level] || LEVELS.info;
    this.color = cfg.log.color && process.stdout.isTTY && !process.env.NO_COLOR;
    this.dir = cfg.log.dir;
    this.stream = null;
    this.currentDay = null;
    if (cfg.log.jsonl) {
      try {
        fs.mkdirSync(this.dir, { recursive: true });
      } catch (err) {
        process.stderr.write(`[any-gateway] 无法创建日志目录 ${this.dir}: ${err.message}\n`);
      }
    }
  }

  _jsonl(rec) {
    if (!this.cfg.log.jsonl) return;
    const day = dayStamp();
    if (day !== this.currentDay) {
      if (this.stream) this.stream.end();
      try {
        fs.mkdirSync(this.dir, { recursive: true });
        this.stream = fs.createWriteStream(path.join(this.dir, `gateway-${day}.jsonl`), { flags: 'a' });
        this.stream.on('error', () => {});
        this.currentDay = day;
      } catch {
        return;
      }
    }
    try {
      this.stream.write(publicText(JSON.stringify(rec)) + '\n');
    } catch {
      /* 日志失败不能影响转发 */
    }
  }

  _emit(level, tag, msg, fields) {
    const rec = Object.assign({ ts: new Date().toISOString(), level, tag, msg }, fields || {});
    this._jsonl(rec);
    if (LEVELS[level] < this.min) return;
    const c = this.color;
    const colorOf = { debug: COLOR.gray, info: COLOR.cyan, warn: COLOR.yellow, error: COLOR.red }[level] || '';
    const tagStr = tag ? (c ? `${COLOR.magenta}${tag}${COLOR.reset}` : tag) : '';
    const head = c
      ? `${COLOR.dim}${ts()}${COLOR.reset} ${colorOf}${level.toUpperCase().padEnd(5)}${COLOR.reset}`
      : `${ts()} ${level.toUpperCase().padEnd(5)}`;
    let line = `${head} ${tagStr} ${msg}`;
    if (fields && Object.keys(fields).length) {
      const extra = Object.keys(fields)
        .filter((k) => k !== 'tag' && fields[k] !== undefined && fields[k] !== null)
        .map((k) => `${k}=${formatVal(fields[k])}`)
        .join(' ');
      if (extra) line += c ? ` ${COLOR.dim}${extra}${COLOR.reset}` : ` ${extra}`;
    }
    const out = level === 'error' ? process.stderr : process.stdout;
    out.write(redact(line) + '\n');
  }

  debug(tag, msg, fields) {
    this._emit('debug', tag, msg, fields);
  }

  info(tag, msg, fields) {
    this._emit('info', tag, msg, fields);
  }

  warn(tag, msg, fields) {
    this._emit('warn', tag, msg, fields);
  }

  error(tag, msg, fields) {
    this._emit('error', tag, msg, fields);
  }

  // 大块文本（错误 body、请求摘要）单独打印，保持可读性
  block(tag, title, text) {
    const c = this.color;
    const body = truncate(String(text || ''), this.cfg.log.maxBodyLogBytes * 4);
    const bar = c ? `${COLOR.gray}${'-'.repeat(8)}${COLOR.reset}` : '--------';
    process.stdout.write(`${bar} ${title} ${bar}\n${redact(body)}\n${bar}\n`);
    this._jsonl({ ts: new Date().toISOString(), level: 'debug', tag, msg: title, detail: body });
  }

  dump(name, content) {
    if (!this.cfg.log.dumpBodies) return null;
    try {
      const dir = path.join(this.dir, 'dump');
      fs.mkdirSync(dir, { recursive: true });
      const file = path.join(dir, `${Date.now()}-${name}`);
      fs.writeFileSync(file, content);
      return file;
    } catch {
      return null;
    }
  }

  close() {
    if (this.stream) this.stream.end();
  }
}

function formatVal(v) {
  if (v === null || v === undefined) return String(v);
  if (typeof v === 'object') {
    try {
      return truncate(JSON.stringify(v), 600);
    } catch {
      return '[object]';
    }
  }
  return truncate(String(v), 600);
}

module.exports = { Logger, redact, truncate, COLOR };
