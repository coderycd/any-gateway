'use strict';

// 客户端身份与请求协议分别判断：Antigravity 也可以使用 OpenAI / Anthropic 兼容接口。
// 身份决定可选的专用 Key 池；只有显式启用的 Gemini 兼容模式才更换原生生成方法。
// 不据此转换到 OpenAI / Anthropic 协议，也不伪造上游客户端标识。
function buildTarget(baseUrl, rawUrl) {
  const incoming = new URL(rawUrl, 'http://127.0.0.1');
  const base = new URL(baseUrl);
  let path = incoming.pathname;
  // 客户端可能重复拼接 /v1；兼容接口的版本段由上游 baseUrl 提供。
  while (path === '/v1' || path.startsWith('/v1/')) path = path === '/v1' ? '' : path.slice(3);
  // Gemini 自带 /v1beta 或 /v1alpha，替换上游末尾的版本段，保留部署子路径。
  // 例如 /proxy/v1 + /v1beta/models -> /proxy/v1beta/models，避免 /v1/v1beta/models。
  if (/^\/v1(?:beta|alpha)(?:\/|$)/.test(path)) {
    base.pathname = base.pathname.replace(/\/v1(?:beta|alpha)?\/?$/, '');
  }
  base.pathname = base.pathname.replace(/\/+$/, '') + path;
  base.search = incoming.search;
  return base;
}

function isGeminiPath(pathname) {
  // gemini-* 模型也可能走 Chat Completions，只有原生路径才能决定请求体的处理方式。
  return /\/(?:v1beta|v1alpha)\/models(?:\/|$)/.test(pathname);
}

function geminiModel(pathname) {
  return isGeminiPath(pathname) ? (/\/models\/([^/:]+)(?::|\/|$)/.exec(pathname) || [])[1] || '' : '';
}

function clientKind(headers) {
  // 本地标记用于客户端未提供可识别 User-Agent 的情况；不从模型名猜测客户端。
  // x-gateway-client 在 buildHeaders 中移除，真实 User-Agent 保持透传。
  if (String(headers['x-gateway-client'] || '').toLowerCase() === 'antigravity' ||
      /antigravity/i.test(String(headers['user-agent'] || ''))) return 'antigravity';
  return '';
}

// 部分中转的原生模型列表使用裸 ID；CC Switch 只提取带 models/ 前缀的 name。
// 只补资源名前缀，不推断模型的生成能力或上下文窗口。
function normalizeGeminiModelList(json) {
  if (!json || !Array.isArray(json.models)) return json;
  let changed = false;
  const models = json.models.map((model) => {
    if (!model || typeof model.name !== 'string' || !model.name || model.name.includes('/')) return model;
    changed = true;
    return { ...model, name: `models/${model.name}` };
  });
  return changed ? { ...json, models } : json;
}

function keyProtocol(pathname, headers, isAnthropic, routing) {
  // 未配置专用池时沿用协议分配；显式配置 [] 则选中空池，由网关拒绝借用其他 Key。
  if (clientKind(headers) === 'antigravity' && routing && Object.hasOwn(routing, 'antigravity')) return 'antigravity';
  // /models 没有请求体，靠 anthropic-version 识别 Claude 的模型探测；原生 Gemini 路径优先。
  return isAnthropic || (!isGeminiPath(pathname) && /\/models(?:\/|$)/.test(pathname) && headers['anthropic-version'])
    ? 'anthropic' : 'openai';
}

module.exports = { buildTarget, isGeminiPath, geminiModel, normalizeGeminiModelList, clientKind, keyProtocol };
