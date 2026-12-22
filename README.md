# Any Gateway

给 Codex / ChatGPT 客户端和 anyrouter.top（简称AT）之间加一层本地转发器。网关返回的信息统一使用 `AT`。

在项目目录运行下列直连示例前，先在同一个 Bash 终端设置域名变量：

```bash
AT_HOST=$(node -p "new URL(require('./lib/upstream-name').AT_BASE).hostname")
```

```
发请求：Codex  ──>  本地网关  ──>  AT
收消息：AT    ──>  本地网关  ──>  Codex
```

零依赖（图片压缩除外，可选装 `sharp`），单进程，`node gateway.js` 就能跑。

---

## 它解决什么

| 问题 | 网关的处理 |
| --- | --- |
| 客户端吞掉上游错误，只给一句 "请求失败" | 完整保留状态码、`x-request-id`、原始响应体，控制台直接打印 + JSONL 落盘 |
| 思维强度被悄悄降级（high 实际跑 low） | 从请求体和 SSE 流里解析真实 `reasoning.effort`，降级时打 WARN |
| 持续性 429 | 无加密状态时可换 key / 会话；加密或服务器端历史保持原绑定，按限额等待或快速失败 |
| 会话绑定的上游资源没了（502） | 同上，换会话 ID 重新分配 |
| 400「无法解密的加密块」 | 默认保留加密历史及原 key/会话，返回上游原始错误；剥离兼容需显式开启 |
| 请求体积太大（高清截图） | 超过阈值的图片做微损压缩，降低请求大小 |
| 请求 4~5 分钟没有首字 | 首字超时（默认 120s）直接掐断重试 |

关键设计：**在第一个有意义的 token 事件到达之前，不向客户端写任何字节**。
所以超时、429、`200 + error` 这几种失败都能干净地重试，不会给客户端留下半截响应。

---

## 快速开始

```bash
cd tools/any-gateway
node gateway.js
```

启动后：

```
Codex / ChatGPT 客户端 base_url 请填:  http://127.0.0.1:8787/v1
```

默认配置在 `config.json`（已填好上游地址、Key、`gpt-6-astra`），改端口/Key 直接改它，或者用命令行：

```bash
node gateway.js --port 8788 --key sk-xxx --model gpt-6-astra
node gateway.js --check      # 只打印生效配置
node gateway.js --dump       # 把完整请求体落盘到 logs/dump（排查 400 用）
```

### 客户端配置

Codex CLI（`~/.codex/config.toml`）：

```toml
model = "gpt-6-astra"
model_provider = "any"

[model_providers.any]
name = "AT (local gateway)"
base_url = "http://127.0.0.1:8787/v1"
env_key = "ANY_GATEWAY_KEY"
wire_api = "responses"
```

`env_key` 指向的环境变量必须有值，Codex 才会发起请求。因为网关会用 `config.json` 里的 Key 覆盖 `Authorization`，所以这里随便填一个非空值即可：

```bash
# Windows
setx ANY_GATEWAY_KEY sk-local
# macOS / Linux
export ANY_GATEWAY_KEY=sk-local
```

ChatGPT 桌面端 / 其它客户端：把自定义 API Base 改成 `http://127.0.0.1:8787/v1`，API Key 随便填（同样会被网关覆盖）。

### Claude Code / Claude CLI（Anthropic 原生协议）

同一个进程同时吃两种协议：`/v1/responses`（OpenAI）和 `/v1/messages`（Anthropic），不用再开第二个网关。

```bash
# Windows（当前窗口生效；要长期生效用 setx）
set ANTHROPIC_BASE_URL=http://127.0.0.1:8787
set ANTHROPIC_AUTH_TOKEN=sk-你的AT Key
set ANTHROPIC_MODEL=claude-fable-5-2

# macOS / Linux
export ANTHROPIC_BASE_URL=http://127.0.0.1:8787
export ANTHROPIC_AUTH_TOKEN=sk-你的AT Key
export ANTHROPIC_MODEL=claude-fable-5-2
```

- 网关会自动补 `x-api-key` / `authorization` / `anthropic-version`，客户端里填的 token 只是占位
- 路径会自动归一化：`ANTHROPIC_BASE_URL` 写 `http://127.0.0.1:8787` 或 `.../v1` 都能用
- 走本地 HTTP 就没有 TLS 握手了，直连上游时的 `API Error: Unable to connect to API (EPROTO)` 不会再出现
- 模型名原样透传：客户端选什么就发什么，不改名、不自动降级（`model.aliases` / `model.anthropicFallback` 默认都是空的）
- 从 `metadata.session_id` 或 `metadata.user_id`（旧式字符串 / JSON 字符串）识别 Claude 会话；需要换号时同步改写，成功后后续请求沿用已接受的会话 ID。
- Claude 的普通 `429/503 Service Unavailable` 默认不触发换 key / 会话；真实配额限流仍按原策略处理。需要恢复原切换行为可设 `retry.anthropicRotateOnUnavailable=true`。
- 模型自主冷却默认关闭（`model.cooldownMs=0`、`model.maxCooldownMs=0`）。普通 `Service Unavailable` 不会封锁该模型的后续请求；上游未提供等待提示时，也不会因此生成 `Retry-After`。上游明确给出的 `Retry-After` 仍会透传，并用于本次内部重试等待。
- 400 + `thinking block signature is invalid` 时，压缩请求会自动剥掉 `thinking` / `redacted_thinking` 再试一次

**一定要把客户端自己的超时放宽**，否则它会在上游刚出首字前就断开：

```bash
set API_TIMEOUT_MS=600000        # 默认 60000，60s 对 12 万字符的上下文根本不够
set CLAUDE_CODE_MAX_RETRIES=2    # 客户端别自己疯狂重试，交给网关
```

上下文越大首字越慢：12 万字符 / 30+ 条消息时，中转侧首字常在 60~120s。到了这个量级先 `/compact` 或开新会话，比调参有用。

### cc switch / Claude Desktop

cc switch 那类工具把请求地址填 `http://127.0.0.1:8787` 就行，其余照上面的 Claude 配置。

两个专门为这类客户端准备的处理：

**1）连通性探测本地应答。** 客户端会先发 `HEAD /api/hello` 探一下地址是否可用。
以前这条会被转发到上游换回一个 404（日志里一行 ERROR，客户端也可能把地址判成不可用），
现在网关本地直接回 200，不打上游：

```
DEBUG hello 客户端连通性探测，本地应答 method=HEAD path=/api/hello
```

**2）模型名原样透传（默认不改写）。** 客户端选什么模型，网关就发什么模型 ——
不改名、不映射、也不在主模型没渠道时偷偷换成别的模型。

客户端硬编码的模型名（比如 `claude-opus-5`）如果上游不支持，可能返回
429/503 `Service Unavailable`，但这一响应也可能来自临时不可用，不能单独证明模型不存在。可以先核对上游列出的模型：

```bash
curl -s -x http://127.0.0.1:7897 -H "Authorization: Bearer sk-你的Key" \
  https://${AT_HOST}/v1/models | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>console.log(JSON.parse(s).data.map(m=>m.id).filter(i=>/claude/i.test(i)).join('\n')))"
```

对照结果去客户端里改模型名即可，网关这边什么都不用配。

两个可选（**默认都关着**，开了就等于允许改写你的选择）：

```json
"model": {
  "aliases": {},              // 例 {"claude-opus-5":"claude-opus-4-7"}：只改命中的那个名字
  "anthropicFallback": []     // 例 ["claude-opus-4-5-20251101"]：主模型没渠道时换模型顶上
}
```

开了的话日志会把改写标出来，绝不静默：

```
alias=claude-opus-5 → claude-opus-4-7
主模型无可用渠道，降级到备用模型 from=claude-opus-5 to=claude-opus-4-5-20251101
```

> `model.force` 优先级最高，但它会把两种协议的模型一起改写，一般别用。

### 客户端报 `529 Overloaded` 是配置错了吗

**不是。** Claude Code 拿到 `error.type = "overloaded_error"` 就会显示
`API Error: Repeated 529 Overloaded errors. The API is at capacity`，
而这个类型是网关在**上游返回 503** 时按 Anthropic 错误类型补的（`anthropicErrorType()`）。

对照方法：网关日志里同一条请求会写

```
ERROR 请求最终失败 status=503 attempts=6 clientSees=529 Overloaded（overloaded_error）
```

`status=503` 是这次请求实际返回的 HTTP 状态。`529` 是客户端对
`overloaded_error` 的显示方式；单凭它不能确定是临时容量不足、分组配置问题还是其他上游故障。

**30 秒确认到底是谁的问题**（绕开网关直连上游，只花几个 token）：

```bash
# 1) 上游到底有哪些模型（不烧额度）
curl -s -x http://127.0.0.1:7897 -H "Authorization: Bearer sk-你的Key" \
  https://${AT_HOST}/v1/models

# 2) 最小请求试一下：仍返回 503，说明绕过网关后这次调用也未成功
curl -s -x http://127.0.0.1:7897 -w "\nhttp=%{http_code}\n" \
  -H "content-type: application/json" -H "anthropic-version: 2023-06-01" \
  -H "Authorization: Bearer sk-你的Key" \
  -d '{"model":"claude-fable-5-2","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}' \
  https://${AT_HOST}/v1/messages
```

实测过的一轮（2026-11-13 05:12）：**清单里 10 个 Claude 模型全部 503**（含 `claude-fable-5-2`、
`claude-opus-4-7`、`claude-sonnet-4-5`），两把 key 都一样；同期 `gpt-6-astra` 回的是
`get_channel_failed 负载已经达到上限`。这些记录说明当时测试的请求在上游失败，不能据此判断现在的可用性。

默认不再设置模型冷却，因此后续 POST 不会仅因之前的 `Service Unavailable` 被本地拒绝。
如果显式启用了正数模型冷却，需等其到期；管理接口也可手动清除冷却，但会同时重置 key 冷却和网络熔断：

```bash
curl -s http://127.0.0.1:8787/__gateway/reset
```

### 通道探针只作诊断

`preflight.enabled` 默认关闭。小包、非流式探针与真实请求可能使用不同的上游路由：
探针返回 503 时，真实流式请求仍可能成功。探针结果不能证明模型不可用，也不能据此拦截请求。

需要额外诊断时可以开启；失败记 INFO，缓存命中记 DEBUG，真实请求继续按自身响应处理：

```
INFO 通道预检失败，继续转发真实请求 model=claude-fable-5-2 probe=503/1479ms
     hint=探针响应不代表真实请求的路由与可用性，以真实请求结果为准
```

探针会多一次往返并消耗少量 token。`preflight.ttlMs` 只控制诊断结果缓存时间。
启动时的连通性检查使用 `GET /models`；若上游在该列表提供窗口元数据，网关会记下这些窗口。
### 小模型（Bash 安全分类器）单独配置

Claude Code 每次调 Bash 前会发一个**小模型请求**判断命令是否安全，走的不是
`ANTHROPIC_MODEL`。这个请求同样要经过中转，所以它挂了会表现为
`auto mode cannot determine the safety of Bash`。

```bash
# 新名（推荐）
set ANTHROPIC_DEFAULT_HAIKU_MODEL=claude-haiku-5-5
# 旧名，部分版本还认
set ANTHROPIC_SMALL_FAST_MODEL=claude-haiku-5-5
```

不想让它每次都去问模型，就把常用命令加进白名单（`<项目>/.claude/settings.json`）：

```json
{
  "permissions": {
    "allow": ["Bash(python:*)", "Bash(pip:*)", "Bash(git:*)", "Bash(npm:*)", "Bash(node:*)"]
  }
}
```

命中白名单的命令不再触发分类请求，能省掉一次慢请求 + 一次 429 机会。

**缓存能不能救你，看日志里的这两个字段：**

```
← 流结束 completed ... inputTokens=2 cacheRead=120000 cacheWrite=0    ← 命中，输入几乎不花钱
缓存未命中，本次为全量 prefill（首字慢的原因）                          ← 冷启动
```

Anthropic 的 prompt cache 是 **5 分钟滑动 TTL**，超过 5 分钟没请求就过期；换号（429）会让缓存直接作废。
如果首字耗时随上下文体积线性上涨，说明缓存实际没起作用，只能靠压缩上下文。

### 需要代理出网的话

网关自己会建 `CONNECT` 隧道（Node 的 `http.request` 默认不读 `HTTPS_PROXY`，这点和 Codex 客户端不一样）：

- `upstream.proxy` 留空：跟随环境变量 `HTTPS_PROXY` / `HTTP_PROXY` / `ALL_PROXY`
- `upstream.proxy: "direct"`：强制直连，忽略环境变量
- `upstream.proxy: "http://127.0.0.1:7890"`：显式指定

`127.0.0.1`、`localhost` 和内网地址永远直连，不会被塞进代理。

---

## 每个功能的细节

### 1. 详细错误

上游非 2xx 时，控制台会打：

```
13:37:29 WARN 036f2f13 上游返回错误 attempt=1/6 kind=status status=429 rid=... msg={"error":{"message":"当前分组上游负载已饱和..."}}
-------- 上游错误详情 (status 429) --------
{完整响应体}
------------------------------------------
```

同时写进 `logs/gateway-YYYY-MM-DD.jsonl`，字段含 `status`、`rid`、`error`、`attemptLog`。

### 2. 思维强度

请求里读 `reasoning.effort`（OpenAI）或 `thinking.budget_tokens` / `output_config.effort`（Anthropic），
流里读 `response.completed.response.reasoning.effort` 和 `reasoning_tokens`。

**Claude 侧在请求那一行就把档位打出来**，没带也写 `auto`——否则日志里只剩一个 `model=`，
根本分不清"没指定"和"指定了但没打出来"：

```
INFO → POST /v1/messages model=claude-fable-5-2 stream=true think=auto effort=auto tools=15 messages=89 ...
INFO → POST /v1/messages model=claude-x      stream=true think=8000 effort=auto tools=15 messages=89 ...
```

- `think=8000` —— `thinking.budget_tokens`（**老机制**，Opus 4.5 及更早）
- `think=auto` —— 请求里没带 `thinking`。Fable 5.x / Opus 5.x / Sonnet 5.x 是
  adaptive thinking（常开、关不掉），`auto` = 由模型自己决定想多久，不是"没思考"
- `think=off` —— 显式 `thinking.type=disabled`
- `effort=low|medium|high|xhigh|max` —— `output_config.effort`（**新机制**，5.x 上唯一的旋钮）
- `effort=auto` —— 客户端没发档位（`CLAUDE_CODE_EFFORT_LEVEL=auto`），走模型默认档

> **`budget_tokens` 和 `effort` 不能互相换算。** 官方文档明确说 effort 是
> "behavioral signal, not a strict token budget"，没有公开的 `N tokens = 某档位` 映射，
> 而且同一档位名在不同模型上力度不同（按模型标定）。想在 Claude Code 里调档位用 `/effort`，
> 不要指望 `MAX_THINKING_TOKENS`——在 5.x 模型上它会被忽略。

```
INFO  ← 流结束 completed events=6 effort=high reasoningTokens=312 ttft=1.42s
WARN  思维强度被降级（疑似降智） requested=high(high) actual=low(low) reasoningTokens=48
```

档位映射沿用 AT 的规则（**仅 OpenAI 协议**）：`low→low`、`medium/mid/high→high`、`xhigh/max→max`。
只有实际档位低于请求档位才告警，避免误报。Anthropic 协议没有回传档位，这里不会触发。

### 2a. Fast 模式档位

OpenAI 请求中的 `service_tier` 保留透传，重试和切换 Key 时也保留。
需要网关默认请求 Fast 时，在 `config.json` 中设置 `model.defaultServiceTier="priority"`，重启网关生效：

```json
{ "model": { "defaultServiceTier": "priority" } }
```

只对 POST `/responses` 和 `/chat/completions`（含 `/v1` 前缀）且请求体没有 `service_tier` 字段时补入。
客户端显式提供的值（含 `default`、`auto`、`null`）保持原样；留空关闭默认补入。
请求日志记录发往上游的 `requestedServiceTier` 和 `serviceTierSource`；首个有效事件、流结束、非流式完成和最终失败日志记录
`requestedServiceTier` 与 `upstreamServiceTier`，JSONL 和请求历史同样保留这两个字段。

```text
INFO → POST /v1/responses ... requestedServiceTier=priority serviceTierSource=gateway-default
INFO ← 流结束 completed ... requestedServiceTier=priority serviceTierSource=gateway-default upstreamServiceTier=default
```

`requestedServiceTier=unspecified` 表示发往上游时未指定档位；`upstreamServiceTier=unknown` 表示上游没有明确返回档位。
`serviceTierSource=gateway-default` 表示由网关补入，`client` 表示客户端显式提供，`unspecified` 表示双方均未指定。
上游档位取自 Responses SSE 的 `response.service_tier`、Chat Completions SSE 的 `service_tier` 或非流式 JSON 的 `service_tier`；
流结束时使用最后一个明确返回的值。请求中的 `fast` / `priority` 只表示客户端请求，实际档位以上游返回为准，`effort` 单独记录思考强度。

### 2b. 这次到底走了哪个渠道

中转不会在响应头里告诉你"渠道 ID"，但能挖到的痕迹都打出来了，首字那一行就能看到：

```
INFO 首字到达，开始推流 ttft=86.02s attempt=1/6 realModel=claude-fable-5-2 think=auto effort=auto
     key=sk-YvJ…fEwd rid=20261112103637112559015mK9XRBJn edge=hk43
```

| 字段 | 含义 |
|---|---|
| `realModel` | **上游真正回给我们的模型名**（取自 `message_start.message.model`）。中转常把请求的模型映射到别的实体，这个字段才是实际生效的那个 |
| `key` | 这次用的是哪把 key（多 key 轮换时能看出是哪把在扛） |
| `rid` | 中转侧请求 ID（`X-Oneapi-Request-Id`），出问题拿这个号找 AT 查单 |
| `edge` | CDN 接入节点（`Via` 头里的 `hk43` / `l2hk12` 这类），能看出落地在哪个区域 |
| `ch` | 极少数中转会回 `x-channel` / `x-upstream` 之类，有就带上，没有就不出现 |

`AT` 实测只给 `Server: ESA` + `Via` + `X-Oneapi-Request-Id`，**没有渠道头**。
所以判断"是不是被偷偷降级了"，看 `realModel` 和 `← 流结束` 里的 `model`/`outputTokens` 更可靠。

### 3. 429 / 502 / 渠道失败 自动切号

- 重试状态码默认 `[408,409,429,500,502,503,504,520,522,524]`
- `get_channel_failed` 只证明本次上游渠道尝试失败，可能包含权限、凭据、过载或限流等多种原文；不会据关键词把上游 HTTP 500 改成 429，也不推断整个模型或账号不可用。
- 只在确实会改写上游会话字段且配置允许时生成新的会话候选；不把本地跟踪 ID 的变化当成上游会话或账号切换。Antigravity 原生 Gemini 请求保持客户端原有字段。
- 不因限流或渠道失败推断会话失效、添加会话冷却。Key 等待只依据上游实际提供的等待指令。
- 会话候选被上游接受后才保存绑定；生成候选不代表实际切换了账号。
- 尊重 `Retry-After`，其余情况指数退避 + 抖动

**限制本次请求的重试次数**：连续收到渠道不可用错误达到 `retry.channelMaxAttempts`（默认 3）后，
网关结束本次重试并返回真实上游错误；保持原路由时，这 3 次尝试不代表已经试过 3 个账号。
当前默认行为是：

1. 达到次数或耗时预算后停止本次重试；不据此宣称整个模型的所有渠道都不可用。
2. `model.cooldownMs` 和 `model.maxCooldownMs` 均默认为 `0`，不设置模型冷却；下一次 POST 正常进入请求处理，不会被之前的模型失败直接拦成 503。
3. 上游未要求等待时，不因普通 `Service Unavailable` 合成 `Retry-After`；明确给出的等待提示仍会保留，本次内部重试也会遵守。

单请求尝试上限、客户端截止时间和同一请求共享预算仍然生效。若需要兼容以前的本地冷却策略，可以显式设置正数，例如：

```json
"model": { "cooldownMs": 20000, "maxCooldownMs": 300000 }
```

这时才会启用本地 20 秒起步、最高 300 秒的模型冷却；这些时间是显式本地策略，不是上游返回的等待要求。

### 3b. 模型降级（默认关闭：客户端选什么就发什么）

**两条降级链默认都是空的**（`model.fallback: []`、`model.anthropicFallback: []`），
模型暂不可用时网关**如实失败**，不会替你换成别的模型，也不会默认设置模型冷却。

这是刻意的：换模型不是"降级"，是**换了另一个东西在写你的代码**。Claude Code 依赖
`tool_use` / `thinking` 的语义，换成 `gpt-*` 会直接坏掉；Codex 那边换成 `claude-*` 同理。
日志里 `model=` 永远等于你客户端选的那个名字。

真想要自动顶上，自己配（**只能同协议**）：

```json
"model": { "fallback": ["gpt-6.1-sol"] }
```

```
WARN 主模型无可用渠道，降级到备用模型 from=gpt-6-astra to=gpt-6.1-sol tries=3 cooldown=0s
WARN 本次请求由备用模型完成 requested=gpt-6-astra actual=gpt-6.1-sol attempts=4
```

- **协议不能串味**：`anthropicFallback` 里的 `gpt-*`、`fallback` 里的 `claude-*` 会被硬过滤掉，
  配置写错了也不会生效，启动时会打 WARN 提示哪个被忽略了
- 默认不冷却主模型，后续请求仍先尝试客户端选定的模型。只有显式启用正数模型冷却时，冷却期间才直接尝试已配置的备用模型。
- 备用模型有独立的尝试预算，不会被主模型的次数耗尽
- 成功只清除实际成功模型的冷却；备用模型成功不能证明主模型已恢复。

> **跨模型或路由切换可能触发 `400 invalid_encrypted_content`**：推理块是上游生成的不可读状态，
> 能否在新模型或路由上继续使用，以上游验证为准。网关不根据这个错误断定整个会话已失效。
> 2026-11-13 实测：`gpt-6-astra` → `gpt-6.1-sol` 降级后，下一轮立刻 400 `invalid_encrypted_content`。

> 2026-11-13 实测：`gpt-6.1-sol` 在 `/v1/chat/completions` 和 `/v1/responses` 上都回
> `404 当前 API 不支持所选模型`，`gpt-5-codex` 同样 —— 这个中转的模型清单比实际能用的多，
> 配降级链之前先实测一下，否则只会多浪费一次重试。

> 注意：切号那次请求一定是 0 缓存，这是换号的代价。

### 3c. 多 API Key 轮换（上游证据与本地策略分开）

429 / 503 可能来自不同层级的上游服务。仅凭状态码或汇总错误，无法确认模型容量、账号配额或换 Key 是否能恢复。网关只按配置在当前池中挑选重试候选，并记录每次实际使用的 Key 和真实结果：

```json
"upstream": {
  "apiKey": "sk-第一把",
  "apiKeys": ["sk-第一把", "sk-第二把"]
}
```

会话候选、Key 轮换和模型降级都由本地配置控制，不代表上游已经声明了相应能力或故障范围；未配置降级链时不会自动替换模型。显式配置的模型 ID 不会因 gpt/claude 前缀被拒绝；尝试始终使用原请求的协议和路径，接口支持由真实上游结果确认。

```
WARN 上游限流，准备重试 session=ad1efe40… key=sk-YvJw…fEwd
WARN 已切换 API Key from=sk-YvJw…fEwd to=sk-djK9…FOdt cooldown=60s
INFO ← 流结束 completed ... session=…
```

- 上游给出有效的等待时间时，网关按该时长冷却这把 key。上游只说 `please retry later` 时，下一次客户端请求可以继续转发。旧配置中的 `upstream.keyCooldownMs` 和 `upstream.keyMaxCooldownMs` 已停用。
- **冷却按「key + 模型」记，不是按 key 全局记**（见 3d）
- 所有 key 都在冷却时，请求**毫秒级**返回 429 并说明还要等几秒，不白试
- 只有一把 key 时，内部重试仍受 `retry.rateLimitMaxAttempts` 和本次请求的等待预算限制。
- `/__gateway/stats` 的 `keys` 字段能看到每把 key 的冷却、失败次数、成功次数；`keySwitches` 是换 key 次数

也可以用环境变量或命令行：

```bash
set ANY_GATEWAY_API_KEYS=sk-aaa,sk-bbb
node gateway.js --keys sk-aaa,sk-bbb
```

### Claude Code 与 Codex 使用独立 key

默认 `upstream.keyRouting=null`，保留共享池行为。两边同时工作需要隔离时，可在 `upstream` 中配置：

```json
"keyRouting": { "anthropic": [1], "openai": [2] }
```

序号从 1 开始，按 `apiKey` 在前、`apiKeys` 随后并去重的最终顺序计算。以上配置让 Claude `/v1/messages` 使用第 1 把 key，Codex `/v1/responses` 和其他 OpenAI 接口使用第 2 把。分配是固定的，与启动顺序或请求间隙无关；修改后需重启网关。

- 重试、模型降级、Claude 通道预检都只使用该协议的池，所有 key 冷却后也不会跨池借用。
- 有更多 key 时可以分配为 `{ "anthropic": [1, 3], "openai": [2, 4] }`，各自池内轮换。
- 两个数组必须都配置；序号重复、越界或跨池共用会拒绝启动。空数组表示未分配，请求返回 `503 client_key_pool_empty`，不会透传客户端 key 作为兜底。
- `/__gateway/health` 和 `/__gateway/stats` 返回 `keyRouting`，各 key 的 `protocol` 标明所属池；`--check` 和启动日志也显示分配。
- 已有 Codex 加密历史优先沿用原 key。原 key 已移出 Codex 池时，网关用当前池中的一把 key 携带原会话和密文请求上游。上游接受后才更新绑定。若返回 `invalid_encrypted_content`，可恢复原 key 分配后重试。
- 需要“平时严格隔离、仅在 `session_concurrency_limit` 时临时借用其他 Key”时，可开启 `retry.sessionConcurrencyCrossPoolFailover=true`。无限制及非并发限流错误仍按 `keyRouting` 隔离；命中 `session_concurrency_limit` 时按 `apiKeys` 顺序依次尝试其他可用 Key（含后续追加进 `apiKeys` 的额外备用 Key），保持原会话 ID 不变且不改写后续请求的默认主 Key 绑定。
- 有未尝试的备用 Key 时，`retry.sessionConcurrencyRecoveryMs` 默认提供一次 120 秒恢复窗口，从首次并发失败开始计时，后续失败不续期。日志标记 `retryBudgetScope=session-concurrency-recovery`，客户端总截止时间仍优先；设为 0 关闭。`retry.sessionConcurrencyMinAttemptMs` 默认要求重试前至少剩余 30 秒首字等待时间，不足时保留当前上游错误。
- 环境变量、`--key` 和 `--keys` 会影响最终 key 顺序；改动后用 `--check` 核对序号。

### Antigravity 客户端

客户端使用 OpenAI 兼容接口时，base URL 填 `http://127.0.0.1:8787/v1`；使用 Gemini 原生接口时填 `http://127.0.0.1:8787`，客户端发来的 `/v1beta/models` 会转发到上游 `/v1beta/models`，不会拼成 `/v1/v1beta/models`。上游仍需支持相应接口。Chat Completions 和 Gemini 原生 SSE 均能在正文或工具分片到达时开始转发。

原生请求的模型由客户端 URL 决定，不应用通用 `model.force` / `model.aliases` / `model.fallback`。请求、成功和失败日志以及 `/__gateway/recent` 记录 `clientModel`、`upstreamRequestedModel`、`requestModelSource=client-url`、`modelRewritten` 和不含查询串的 `clientPath`，用于按请求 ID 核对模型来源；上游实际返回的模型仍单独记录为 `upstreamModel`。不同请求可同时使用不同模型，不能把一条请求的错误当成另一条的结果。

若主对话选了一个模型，日志仍出现其他模型，应同时检查 Antigravity 的 `~/.gemini/config/config.json` 中 `models.defaultModelId` 和客户端语言服务日志。对话标题等后台任务可能使用默认模型；`conversation title generation` 错误可确认是标题任务。网关不会根据小包或无工具请求猜测用途，也不会将它自动改写成另一个模型。

网关保留客户端的 `User-Agent`、`x-goog-api-client` 等请求头；识别为 Antigravity 的请求不会额外注入 Codex 的 `session_id` / `conversation_id`。上游说“仅支持 Antigravity”并不能确定它要求哪个参数；需确认该渠道的模型 ID、Key 分组、API 地址及明确规定的请求头。`model_not_found` / `No available channel for model ... under group default` 表示当前 Key 的分组未能分配该模型渠道，网关不会因此把会话拉入冷却。

上游明确返回 `model_not_found` / `unsupported_model` / `not_found_error` 时，网关保留实际 HTTP 状态与错误正文，停止在同一模型/Key 上重复尝试；下一次客户端请求仍可正常转发，不设置推断性模型冷却。

推荐直接在 `upstream` 中填写 Antigravity 专用 Key：

```json
"antigravityApiKey": "sk-在这里填写 Antigravity 的 Key"
```

该 Key 不加入 `apiKeys`，不占用序号，非空时优先于旧的 `clientKeyRouting` 和 `keyRouting.antigravity` 分配。可以用环境变量 `ANY_GATEWAY_ANTIGRAVITY_API_KEY` 覆盖。启动日志和 `--check` 只显示脱敏标签，健康检查的 `antigravityKeyConfigured` 标明是否已填写。希望未填写时明确拒绝 Antigravity 请求，可将 `keyRouting.antigravity` 设为 `[]` 并移除旧的客户端复用规则；填写专用 Key 后会自动启用独立池。

已有多 Key 列表时，也可按序号分配独立客户端池（以下示例需要三把不同的 Key）：

```json
"keyRouting": { "anthropic": [1], "openai": [2], "antigravity": [3] }
```

`User-Agent` 包含 `Antigravity` 时使用该池；客户端没有这一标识时，可配置本地请求头 `x-gateway-client: antigravity`。该头仅供网关选择 Key，上游不会收到它；它也不能代替上游对真实客户端的要求。Antigravity 池可用于 OpenAI、Anthropic 或 Gemini 原生请求，请求协议仍由路径决定。序号不能与其他池重复；空池拒绝转发，重试不跨池借用。未配置 `antigravity` 数组时，沿用原来的协议分配，OpenAI 兼容请求仍走 `openai` 池。

如果 Antigravity 使用的 Key 已在现有池中，可显式复用该池。例如 Claude 使用第 1 把、Codex 使用第 2 把，而 Antigravity 也需使用第 1 把时，在 `upstream` 中配置：

```json
"keyRouting": { "anthropic": [1], "openai": [2] },
"clientKeyRouting": { "antigravity": "anthropic" }
```

未填写专用 Key 时，`clientKeyRouting` 优先于默认的客户端/协议分配，目标只能是已有的 `anthropic` 或 `openai` 池，且必须同时配置 `keyRouting`。这是显式选择凭据池，原生 Gemini 请求仍按 `/v1beta/models/...` 转发。复用同一池实例会共享冷却和轮换状态，不需要把同一把 Key 重复分配到多个池；目标为空时仍拒绝转发。请求日志的 `keyCandidates` 显示脱敏后的候选 Key，`keyRoutingSource=clientKeyRouting` 表示使用了该显式配置。配置更新后需重启网关。

Gemini 原生请求保留 `contents` / `generationConfig`，不注入 OpenAI 的 `model`、`stream` 或兜底模型。配置了网关 Key 时，原生请求的 `x-goog-api-key` 使用本次选中的 Key，并移除 URL 中客户端传入的 `key`，避免同时携带不同的凭据。日志中的 `client`、`keyPool`、`upstreamPath` 用于核对实际路由；修改配置后重启生效。

CC Switch 4.0.47 获取 Gemini 原生模型时只识别 `models[].name` 中的 `models/` 资源名前缀。若上游返回裸模型 ID，即使 HTTP 200，客户端仍会得到空列表。网关对原生 `GET /v1beta/models` / `/v1alpha/models` 自动补此前缀，保留分页和其他元数据；不会据此补写生成方法或宣称模型渠道可用。模型列表成功后仍需单独验证生成请求。

上游 `streamGenerateContent` 已修复时，应将 `gemini.antigravityStreamViaGenerate` 设为 `false`（默认值），并重启网关。请求会保留 `streamGenerateContent?alt=sse`，在正文、思考或工具分片到达时开始转发，无需等待整段生成完成。

原生流式默认开启延迟心跳保活（`gemini.streamHeartbeatDelayMs: 15000`，`0` 为禁用）：上游在 15 秒内返回首字或错误时完全透传；若大上下文思考导致等待超过 15 秒，网关会提前返回 `200 text/event-stream` 并按 `heartbeatMs` 发送 `data: {}` 防止客户端在 60 秒断开，待上游首字到达后无缝切回原生分片流式转发。原生接口的响应头与首字等待独立使用 `timeout.geminiHeadersMs` / `timeout.geminiFirstEventMs`（默认均为 `600000` 毫秒），不再被通用的 120 秒 `timeout.firstEventMs` 提前掐断。此外，流式收到协议终止事件后会按 `http.keepAliveDrainMs`（默认 `1500ms`）短暂排空尾部分块结束符以复用 keep-alive 连接，减少重复 TLS 握手。

仅当已确认同一模型的 `generateContent` 能生成，而 `streamGenerateContent` 空流或长期无响应时，可在顶层启用 Antigravity 的非流式上游兼容：

```json
"gemini": {
  "antigravityStreamViaGenerate": true,
  "streamHeartbeatDelayMs": 15000,
  "heartbeatMs": 15000,
  "timeoutMs": 600000
}
```

该模式仅作用于明确识别为 Antigravity 的原生 `POST ...:streamGenerateContent`，把上游方法改成 `generateContent` 并移除 `alt=sse`，保留原模型、请求体及选中的 Key。网关立即返回 SSE 响应头，等待期间发送不包含模型信息的 `data: {}` 作为本地传输保活，避免客户端约 60 秒的响应头等待限制。Go GenAI 会把普通 SSE 注释视为非法数据，因此不用注释心跳。上游 JSON 返回后，以一个 Gemini 原生 SSE 事件交付原有内容、工具参数、thoughtSignature、finishReason 和实际用量；缺失的字段保持缺失，不添加 `[DONE]`。回复会在生成结束后整段到达。

`timeoutMs` 是配置的本地总等待保护，不是上游模型的时间限制；重试次数、限流策略和 Key 池沿用现有规则。已建立 SSE 后的错误需要按 Go GenAI 的数值 `error.code` 格式封装，原始错误同时保留在 `upstreamError` 中，不补写原文不存在的状态枚举。客户端取消时中止上游生成。有效 JSON 不会因缺少 finishReason 或候选为空被网关额外拒绝，也不会被网关补成已完成；仅无法解析的正文和明确错误按实际情况处理。默认关闭；设为 false 恢复原生流式透传。重启生效，健康检查的 `gemini` 字段和请求日志中的 `geminiMode` 显示当前配置和实际路径。

若出现 `HTTP 200` 但 `events=0`，不能单凭事件数认定是解析错误。失败日志的 `upstreamBodyBytes`、`upstreamContentType`、`upstreamContentEncoding` 记录实际收到的正文和格式；`emptyStream=true` 表示上游响应正常结束且正文为 0 字节。非空、未识别的响应会保留有界正文前缀。`upstreamAlt` 显示原生请求的响应格式参数，缺省记为 `default`，不会输出完整查询串或认证信息。排查时可用 `node gateway.js --no-retry` 暂时只发一次请求，并将上游请求 ID 提供给渠道方追踪空响应；网关不会因此认定 Key 失效或自行改用其他客户端的 Key。

### 3d. 429 的两种成因必须分开：否则会死锁

有些上游以 HTTP 429 返回如下正文：

```json
{"error":{"message":"Service Unavailable","type":"error"},"type":"error"}
```

该状态码和正文不能单独证明 Key 配额耗尽或模型整体无容量。以前按错误直接添加本地冷却，会出现以下连锁问题：

1. Claude Code 每次调用 Bash 前都会发一个 `claude-haiku` 的**安全分类请求**
2. haiku 没容量 → 429 → 两把 key 一起进冷却（60s，翻倍到 600s）
3. 冷却表是按 key 全局记的，于是 `claude-opus` / `claude-fable` 的正常请求也被拦
4. 每个请求都毫秒级返回「所有 API Key 都在冷却，快速失败，wait=594s」
5. CLI 每 15 秒重试一次，重试本身又在延长冷却 → **彻底死锁**

现在：

- 保留真实上游 HTTP 状态与完整错误字段。汇总 `get_channel_failed` 中的 rate limit、权限或凭据字样不被外推成用户配额或全模型状态；上游未提供的 TPM、RPM、上下文窗口和用量保持未知。
- 此类错误**不冷却 key，也不默认冷却模型**。Claude 默认保留当前 key / 会话；OpenAI 或开启 `retry.anthropicRotateOnUnavailable` 时可以切换尝试。达到渠道失败次数上限后返回本次错误；模型冷却和模型降级都需要显式配置。
- 冷却槽位按 `模型` 分开存，`haiku` 挂了不影响 `opus`，日志里能看到 `模型: xxx`
- `/__gateway/stats` 的 `keys[].coolingByModel` 能看到每个模型上各自的剩余冷却

```
WARN Claude 上游暂不可用，保留当前会话和 key status=429 session=… reason=未发现配额限流证据，换会话不能保证恢复容量
```

两把 key 都返回同一句 `Service Unavailable`，说明这两次调用都未能获得服务；这不足以证明全部模型渠道都没容量，也不能确认 key 配额耗尽。应结合上游请求 ID、分组和渠道日志继续核对。

上游 HTTP 错误用 `statusOrigin=upstream-http` 标记；HTTP 200 内明确提供的数值错误码用 `upstream-error-code` 标记；必要的协议封装或网关自行生成的错误用 `gateway-protocol-adaptation` 标记。本地等待、次数与重试预算用 `gateway-config` 标记，不能作为上游渠道限制。上游正文、原始错误代码与提供的限流头独立保留；不添加 `param:null` 等默认错误字段，也不把缺失的 token 用量写成 0。大请求不会被自动削减配置的重试次数。

### 4. 上游加密历史验证失败

`compact.stripEncryptedOn400` 默认 `false`。上游返回 `400 invalid_encrypted_content` 时，普通 Responses 和独立 `/v1/responses/compact` 都保留原加密历史，返回上游实际状态和错误正文，不通过删除历史制造成功响应。错误本身不能证明账号、组织或模型发生了变化。

网关保留客户端独立的 `conversation_id`、`prompt_cache_key` 和 `x-codex-turn-state`。只有会话头或缓存键原本等于客户端会话 ID，且网关实际使用了新的会话候选或已接受的会话映射时，才随会话更新；`session-id` / `x-session-id` 等别名遵循相同规则。

若明确需要旧的剥离兼容，可显式设置 `compact.stripEncryptedOn400=true`。`compact.onlyCompaction=true` 将其限制在独立压缩请求；普通 Responses 中的历史 compaction 项不算新的压缩操作。保护模式下已有加密压缩摘要和未经验证的替代 key 请求仍禁止剥离。

### 5. 图片压缩

请求体超过 `image.thresholdBytes`（默认 1.2MB）时，把 `input_image` / `image_url` 里的 base64 图重编码为 JPEG：

- 长边超过 `maxDimension`（默认 1568）等比缩小
- 质量 `quality`（默认 72）
- 只在压缩后更小的时候才替换

三种图片位置都覆盖：OpenAI Responses 的 `input_image`、Chat 的 `image_url.url`、
Anthropic 原生的 `{"type":"image","source":{"type":"base64"}}`——**包括嵌在 `tool_result.content` 里的**
（Claude Code 传截图走的就是这里，只扫顶层会漏掉，图片就会一直原图直发）。

Claude 协议用单独的 `image.anthropicThresholdBytes`（默认 400KB），因为一张 1080p 截图 base64 就能顶到几百 KB。

需要 `sharp`：

```bash
npm install
```

没装也能正常跑，只是跳过压缩（日志里会提示一次）。

### 6. 僵尸请求

从**发出请求**开始计时（不是从收到响应头开始）：

- 超过 `timeout.firstEventMs`（默认 120000）还没拿到第一个 token 事件 → 断开上游、换会话、重试
- Claude 协议单独用 `timeout.anthropicFirstEventMs`（默认 300000）：大上下文 prefill 常见 60~120s 首字，卡 120s 会误杀本该成功的请求
- Gemini 原生协议单独用 `timeout.geminiHeadersMs` / `timeout.geminiFirstEventMs`（默认 600000）：与延迟 SSE 心跳保活配合，避免大上下文思考/prefill 在 120s~300s 被提前掐断
- Claude 的僵尸重试只给 `retry.anthropicZombieMaxAttempts`（默认 1）次，且**不换会话**——换号会让 12 万字符的上下文缓存全失效，重来一次只会更慢
- 流已经开始推给客户端后，`timeout.idleMs`（默认 300000）内没有新数据 → 断开（此时不能再重试，否则会重复内容）。设为 `0` 可禁用此空闲计时，持续等待上游；上游断开、返回错误或客户端取消仍会正常结束请求。
- 修改配置后需重启生效。`/__gateway/health` 的 `streamIdleTimeoutMs` 为 `0` 表示运行中的进程已禁用空闲计时；启动日志也会显示 `streamIdleTimeout=disabled`。这不会取消开始推流前的响应头/首事件超时，或非流式收集的总预算。
- 流结束日志的 `lastUpstreamDataAgoMs` 是距网关最近一次收到上游数据的毫秒数，`streamIdleTimeoutMs` 是本进程的空闲时限。持续有数据却在固定总时长断开，应核查代理、中转和模型后端的总时限；本地禁用空闲计时不能恢复已经断开的上游连接。

### 7. 客户端断开就立刻收手

客户端（Claude Code 默认 60s）超时断开后，**不再重试上游**：重试只会白烧额度，还把上游压得更慢，形成"越重试越慢"的雪崩。
日志里会打一行 `客户端已断开，本次请求不再重试`，`/__gateway/stats` 的 `clientClosed` 会累加。

### 8. 请求体到底重在哪

日志里 `inputChars` 只统计**文本**，`tool_use` 的 input、`tool_result` 的内容、图片 base64 都不算，
所以会出现"12 万字符，请求体 2.8MB"这种看不懂的组合。现在摘要会补上重量级来源：

```
→ POST /v1/messages stream=true tools=17 messages=113 inputChars=126162
  toolIn=2.4M toolOut=180K imgMB=820K body=2803.2KB
```

- `toolIn` —— `tool_use` 的 `input` 体积（Write/Edit 写大文件时会暴涨）
- `toolOut` —— `tool_result` 的文本体积（Read 大文件、grep 一堆结果）
- `imgMB` —— 图片 base64 解码后的字节数
- `thinkHist` —— 历史 `thinking` 块的正文 + **signature**（base64，往往比正文大）
- `redact` —— 历史 `redacted_thinking` 的 `data`（加密思考，单块几十 KB）
- `sys` / `toolDefs` —— system prompt 和工具定义的固定成本

> `thinkHist` 是"历史思考块占了多少字符"，和请求行里的 `think=8000`（本次思考预算）不是一回事，
> 所以故意用了两个名字，别混。

### 8a. 容量提示按本次模型和已确认窗口判断

容量提醒只读取**本次上游响应的输入用量**，优先按响应报告的 `model` 查窗口。
模型别名、固定模型与实际响应模型不一致时，以响应模型的精确 ID 查找；不会把别名的窗口套给另一个模型。
中转也可能原样回显请求中的模型名，因此响应名称不能证明底层实体；网关会同时记录 `modelSource`。

窗口来源有两种：

- `model.contextWindows`：精确模型 ID 对应的、已向上游确认的窗口，优先级最高。
- 上游 `GET /models` 返回的 `max_input_tokens`、`context_window`、`context_length` 或 `max_context_tokens`。
  只使用输入/上下文容量，`max_tokens`、`max_output_tokens` 不作为窗口。

两种来源都没有时标记 `contextWindow=unknown`，同模型只额外说明一次，并继续记录实际输入 token。
不凭 `claude-*`、`[1M]` 后缀或成功接收过多少 token 猜窗口。
例如 AT 的 `claude-fable-5-2` 列表若只返回 `id/object/created/owned_by`，其窗口仍是未知。
确认容量后，把该响应模型的精确 ID 和 token 数填入 `model.contextWindows`，再重启网关即可。

默认阈值是窗口的 80% / 95%，而非统一的 120K / 400K：

| 本次输入 | 已确认窗口 | 结果 |
| --- | --- | --- |
| 345,526 tokens | 1,000,000 | 34.6%，不提醒压缩 |
| 180,000 tokens | 200,000 | 90%，可按需 `/compact` |
| 195,000 tokens | 200,000 | 97.5%，建议先压缩或新建会话 |
| 345,526 tokens | 未知 | 记录实际用量，容量不作推断 |

```
INFO ← 流结束 completed upstreamModel=claude-fable-5-2 ctxTokens=345526
     ctxSource=upstream contextWindow=unknown contextWindowSource=unknown
WARN 上下文接近模型窗口（180K/200K tokens，90.0%） → 可按需 /compact
     upstreamModel=已确认的响应模型 contextWindow=200000 contextWindowSource=upstream-models
```

`contextWindowSource=config` 表示显式配置，`upstream-models` 表示上游模型元数据。
提醒按客户端会话节流 2 分钟，支持 Claude Code 的 `metadata.user_id` 中会话 ID；上游切号不会重新刷屏。
从普通提醒升到 95% 的提醒时会立即输出。压缩请求本身不再被提示继续压缩。

上下文用量的口径：

- Anthropic：`cache_read_input_tokens + cache_creation_input_tokens + input_tokens`。
- OpenAI：`input_tokens` 已包含缓存部分，不重复加 `cached_tokens`。
- 不把上一轮用量、本地估算、body 字节、消息数、历史 thinking 字符数作为本次容量预警依据。

例如日志里的 `body=1.24MB`、`messages=265`、`thinkHist=406K` 都是传输/历史组成信息。
签名和 JSON 开销会放大请求体，不能据此认定模型窗口接近上限；这些信息仍保留在请求 INFO 中。
旧的 advise.bodyBytes/ctxTokens/hardBytes/hardCtxTokens 等固定阈值不再参与容量提示。
缓存命中率低说明新写入部分需要 prefill，但首字也受上游排队、路由和网络影响，不能单凭缓存统计断定原因。

### 8b. 压缩要核对后续实际输入

普通 `/v1/messages` 仅在最近用户消息以明确的对话摘要指令开头时，才按压缩请求处理
（也保留显式 compact 路径、模型标记的识别）。日志 `compactReason` 标出识别依据。
不再使用“单条消息、无 tools、正文超过 3500 字符”的兜底规则，也不匹配历史引用中
孤立的 `conversation so far`。长文本辅助任务也有这种形态，误判会擅自提高输出预算，
并产生“摘要过短／压缩未生效”的误报。无法明确识别的请求正常转发，不自动补压缩预算。

`compact.minMaxTokens` 默认 8192，仅补输出总预算；默认不改 effort。
`max_tokens` 包括模型思考等输出，补预算不保证一定产生可用摘要。
`/v1/messages/count_tokens` 的兼容结果是本地估算，响应头 x-gateway-data-origin=gateway-estimate 与日志明确标出；它不代表上游实际用量或端点支持状态，容量提醒使用上游实际响应用量。

摘要短于 `compact.minSummaryChars`（默认 200 字符）时会提示核对。
若 `stopReason=stop_sequence`，说明上游报告命中停止序列，本身不代表异常；
是否符合摘要预期需核对客户端任务，增大 `max_tokens` 未必有效。网关保留客户端停止序列。
只有 `stopReason=max_tokens` 时才建议调高 `compact.minMaxTokens`。

```
WARN 压缩摘要过短（9 字符），压缩效果待确认 stopReason=stop_sequence
     do=上游报告命中 stop_sequence；是否符合摘要预期需核对客户端任务，增大 max_tokens 未必有效
```

摘要返回后，同客户端会话、同模型的下一次普通请求会与压缩前的**实际输入 token**对照：

```
WARN 压缩后上下文未明显下降，请核对摘要是否被客户端采用 beforeTokens=345526 afterTokens=345526 reductionPercent=0
INFO 压缩效果已确认，上游实际输入已下降 beforeTokens=345526 afterTokens=40000 reductionPercent=88.4
```

下降不足 5% 时提示未明显下降，保留前后数字；没有压缩前实测数据或模型已变化时不作比较。
摘要长度只提供线索，实际缩小效果以随后输入为准。无可识别客户端会话时不跨请求比较。
`compact.stripHistoryThinking` 和 `compact.tuneEffort` 仍默认关闭。

### 8c. 传输成本与重试预算分开处理

超过 `retry.bigBodyBytes`（默认 1MB）仍会降低重复上传次数，但该策略只记 DEBUG，
不再输出“请求体偏大 → 建议压缩”的容量告警。

首次 Claude 请求继续使用 `timeout.anthropicFirstEventMs`（默认 300 秒），
`retry.maxElapsedMs`（默认 60 秒）只限制失败后的重试，从收到客户端请求时起算。
如果**首次尝试发生连接故障**（如 `socket hang up`），另提供一次 `retry.networkRecoveryMs`
恢复窗口（默认从失败起 60 秒），与原重试截止时间取较晚值。后续失败不续期；HTTP 502/429
以及网关主动超时不会开启该窗口。设置为 `0` 可关闭；`maxElapsedMs=0` 仍表示内部重试不限时。
若先前的网络故障发生在发送 HTTP 请求字节之前（`agent-queue`、`connecting`、`proxy-connect`、`tls-handshake` 阶段，如代理 TLS 握手重置），
下一次重试仍是发往上游的首次真实请求，在重试窗口与客户端/请求总截止时间允许的前提下保留该协议完整的首字与响应头超时，不会被 60 秒 `networkRecoveryMs` 截短。
若请求已发出后再断连，例如首次等待 155 秒后断连，默认还有最多 60 秒用于退避和下一次首事件等待，
而不是因为原 60 秒预算已过就直接放弃。客户端截止时间、辅助请求时限和同请求共享预算始终优先，
网络尝试次数、熔断和已开始输出后不重放的限制也继续生效。成功推流后不受内部重试窗口中断。
重试至少要保留 `retry.anthropicMinAttemptMs`（默认 30 秒）；
同会话、同模型、同类请求最近最多 9 次首事件耗时，至少有 3 个有效样本才使用中位数。
样本按会话粘性时长过期；估计值最多占当前配置重试窗口的一半、不低于上述最低值，
最终不超过该协议首事件超时。单次 77 秒的慢响应不会直接阻止后续仍有 54 秒预算的重试。
请求日志用 `requestKind=conversation|auxiliary|compact` 区分普通对话、无工具的非流式辅助请求和压缩请求。
模型冷却默认关闭（`model.cooldownMs=0`、`model.maxCooldownMs=0`）。**显式启用正数冷却时**，
按请求入场轮次计数：同一轮并发失败只开启一次冷却，其他在途请求的迟到失败，
包括冷却到期后才返回的失败，都不会续期或翻倍。同轮成功会解除该轮冷却；
只有冷却结束后新入场的请求再次失败才递增等待时间，旧轮结果不会覆盖更新一轮的冷却。
本地冷却拒绝返回 503、`attempts=0` 和 `errorOrigin=gateway`，并保留最近真实的
`upstreamHttpStatus`、`lastUpstreamError` 和 `retryAt`，不会将上游 429 误报为上游 503。
在该显式冷却模式下，触发冷却的 429/503 也带上相应 `Retry-After`；默认模式不因普通
`Service Unavailable` 自行生成这个头，上游明确提供的等待提示仍会保留。Claude 保持原 key/会话时使用指数退避，
仅在允许切换路由时使用 `retry.channelDelayMs` 的短等待上限。
非流式完成日志记录 `requestKind`、`textChars` 和 `stopReason`，不输出响应正文；
辅助任务的短回复不会触发压缩失败提示或后续压缩效果核对。
`transportPhase=streaming` 表示已经开始推流，`completed` 表示完成，
`stream-failed` 表示推流失败；结束日志不再沿用等待首个事件时的状态。
这是一种按请求形态的分类，不推断辅助请求的具体用途。辅助请求以客户端原始 `stream` 值识别，不受 `streamify` 影响。
辅助请求和压缩请求各自记录用量及耗时，不覆盖主对话的 `previousContextTokens`，也不参与压缩后效果确认。
例如主对话首事件耗时 128 秒，不会再让辅助请求的首次连接失败直接跳过仍有预算的重试。
剩余预算不足就返回当前上游错误，不重发整包再制造几秒的 504：

```
WARN 剩余重试时间不足以等待 Claude 首字，返回当前上游错误
     remainingMs=3035 minimumMs=30000 errorStatus=408
```

真实 429/408 和中途断流仍按失败记录。Claude 断流会补发标准 Anthropic `event: error` / `type: error`，
OpenAI Responses 则补发 `response.failed`；此时不能自动重放已经推给客户端的内容。
`streamEndReason` 与 `transportError` 保留结束方式和传输错误，`aborted` 本身不能证明限流或渠道掉线。

---
## 管理接口

| 路径 | 说明 |
| --- | --- |
| `GET /__gateway/health` | 存活 + 当前上游 / 模型 / 会话数 |
| `GET /__gateway/stats` | 请求数、重试数、429 次数、剥离次数、僵尸次数、断流次数、平均首字 |
| `GET /__gateway/recent?n=20` | 最近 N 条请求摘要（含每次尝试的状态） |
| `GET /__gateway/rotate?session=xxx` | 手动把这个对话切到新会话 |
| `GET /__gateway/reset` | 清空模型冷却 / key 冷却 / 熔断（上游恢复后手动解除，不用干等） |
| `POST /__gateway/requests/reset?fingerprint=xxx` | 只清除指定请求预算；接受日志中的 16 位指纹或完整 64 位指纹，执行中的请求拒绝重置 |

```bash
curl -s http://127.0.0.1:8787/__gateway/stats
```

## 日志

```
logs/gateway-2026-10-24.jsonl   每次请求一行（含每次尝试）
logs/dump/*.json                完整请求体（仅 --dump 时）
```

```bash
# 今天有多少次 429
grep -c '"status":429' logs/gateway-*.jsonl
# 看最近被降级的请求
grep '思维强度被降级' logs/gateway-*.jsonl | tail -5
# 看上游真实回了什么模型
grep '首字到达' logs/gateway-*.jsonl | tail -5
```

### `未统计到正文字符（上游 SSE 结构非标准）`

`← 流结束` 里的 `textChars` 是网关按 SSE 事件累加出来的正文字符数。中转偶尔会把
`delta.type` 改写成 `text` 甚至干脆不带 `type`，导致"有 `outputTokens` 但 `textChars=0`"。
这种情况下会额外打一行事件类型直方图：

```
WARN 未统计到正文字符（上游 SSE 结构非标准，需要对照直方图） outputTokens=1185
     stopReason=end_turn blocks=text:0 toolJsonChars=0
     types=message_start:1,ping:6,content_block_delta:1,message_delta:1,message_stop:1
```

统计逻辑已经按"只看 `delta.text` / `delta.thinking` / `delta.partial_json`，不看 `delta.type`"处理，
正常情况下不会再出现这行；如果还在出现，`types=` 就是上游真实的事件构成，照着它调解析即可。

**`textChars=0` 有两种完全正常的情况，都不会再告警：**

| 情况 | 日志表现 | 说明 |
|---|---|---|
| 只调工具，没写话 | `stopReason=tool_use` + `blocks=tool_use:1` + `toolJsonChars>0` | 最常见。`input_json_delta` 里的 `partial_json` 是工具入参，不是正文 |
| 只思考，没写话 | `reasoningChars>2000` 且 `textChars=0` | 思考预算吃满了，会打 `整条流只有思考没有正文` 警告 |

`blocks=` 是这一轮真正产出的块类型统计（`text:1` / `thinking:1,tool_use:1`），
`toolJsonChars` 是工具入参 JSON 的字符数——`toolJsonChars=120K` 说明模型在写一个大文件，
不是"上游坏了"。

Codex 的**自定义工具**（freeform，如 `apply_patch` / 裸文本入参的 shell）走的是
`response.custom_tool_call_input.delta`，既不是正文也不是 function_call 的 JSON。
这类入参单独计入 `customToolChars`，所以"只调自定义工具"的一轮不会再被误报成
`未统计到正文字符`。

## 输出一半就断了：先看 `← 流结束` 里有没有 `terminal`

客户端的表现是"内容写到一半，光标一停，这轮就结束了"——没有报错、没有重试，
下一轮还可能直接 400 `invalid_encrypted_content`。原因不在客户端，而在**上游断流**：
上游被区域限额（`japaneast ... exceeded token rate limit`）或渠道掉线打断时，
经常是**直接把 SSE 连接关掉**，既不回错误事件，也不发终止事件。

网关以前把"连接结束"一律记成 `completed`，所以日志看起来一切正常，客户端却拿到半截内容。
现在区分成功结束、上游明确失败和缺少终止事件的断流：

| `terminal=` | 日志 | 含义 |
|---|---|---|
| `response.completed` / `response.incomplete` / `message_stop` / `[DONE]` | `← 流结束 completed` | 真的说完了 |
| `response.failed` | `← 流结束 failed` | 上游明确失败，保留原错误，原失败事件只转发一次 |
| 空，但已收到错误事件 | `← 流结束 failed` | 上游明确报错；需要时补失败终止事件，保留原错误码 |
| 空且没有错误事件（并带 `lastEvent=`） | `← 流结束 truncated` + `ERROR 上游中途断流` | 上游没有给出终止事件就结束了传输 |

断流的日志会把"断在哪一步"和"能不能重试"说清楚：

```
ERROR 上游中途断流：没发终止事件就关连接，客户端看到的就是"输出一半就断了"
      events=7 lastEvent=response.output_text.delta dur=53.2s
      cause=未收到终止事件且传输已结束；仅凭断流无法确认限流或渠道故障
      do=已向客户端补发失败事件（response.failed / error）
```

**为什么不能自动重试**：内容已经推给客户端了，重发会让用户看到重复的输出。
缺少失败终止事件时，网关补一个失败事件（OpenAI 路径 `response.failed`，Claude 路径 `event: error`）。
上游已经发出的 `response.failed` 不重复补发。请求历史保留 `failed=true`、`upstreamError`、`errorStatus` 和真实 `upstreamHttpStatus`；HTTP 200 只表示已建立连接，不代表生成成功。

OpenAI Responses 的空 `response.output_item.added` / `response.content_part.added` 等元数据会继续在有界前缀中缓冲，直到正文、思考、工具载荷或终止事件到达。
仅元数据阶段遇到错误仍可按原历史绑定与重试预算处理；已转发有效输出后保留这轮输出并报告失败。

这一步很关键：以前半截输出被当成"完整回答"收下，客户端会把残缺的 reasoning 条目
写进会话历史，下一轮再发上来就变成 `400 invalid_encrypted_content` —— 于是"断流"
变成"这个会话彻底用不了"。补失败事件之后，这一环就断了。

上游 `response.failed` 到达时立即结束本轮。只报错误而不提供终止事件或关闭连接时，保留 2 秒宽限后结束失败的流。

### `400 invalid_encrypted_content` 到底是谁的错

`upstreamHttpStatus=400`、`errorOrigin=upstream`、`upstreamErrorCode=invalid_encrypted_content` 表示本次上游拒绝了加密历史。网关保留模型、加密块和已接受的 key/会话绑定，记录上游诊断并返回原始错误。

同名模型也可能经由不同的上游路由，但这个错误无法单独证明账号、组织、模型或历史内容发生了哪种变化。应将本次上游请求 ID 和原始错误提供给渠道方确认；网关无法解密、修复或重建这些加密块。

## 测试

```bash
npm test
```

包括原有冒烟测试、限流/加密路由回归，以及模型容量与压缩效果回归：
实际响应模型与别名不同、1M/200K/未知窗口、1.24MB 长会话、切号后提醒节流、
流式/非流式实际用量、`stop_sequence` 短摘要、后续输入变化、剩余预算不足时保留上游 408/429。

---
## 排查：连不上上游

网关启动后会自动探一次 `GET /v1/models`，失败会直接打印原因，不用猜。

**1. `SSL alert number 40` + 自检打印 `Cloudflare error 1001`**

```
ERROR 上游连通性检查失败 kind=network msg=... SSL alert number 40
ERROR 直连上游域名在 CDN 侧不可用（Cloudflare error 1001） host=AT http=409 server=cloudflare
```

直连解析到的地址在 Cloudflare 侧没有对应的源站记录。分两种情况：

- **浏览器也打不开** → 域名真的挂了/换了，去 AT 公告确认新域名
- **浏览器能打开**（尤其你开着 Clash）→ 是本地 DNS 解析被污染，走代理即可，见下面 2b

判断方法（不用起网关）：

```bash
curl -s http://${AT_HOST}/          # 返回 error code: 1001 就是这种情况
nslookup "$AT_HOST"                 # 看 CNAME 指向哪
```

拿到新域名后先单独探一下，通了再改配置：

```bash
node gateway.js --probe https://新域名/v1
```

> 2026-10-24 实测：`AT` CNAME 到 `bestali.030101.xyz → bestcf.030101.xyz`（CF 优选 IP 域名）。
> 直连时这条链落在 CF 上一个不存在的自定义主机名，所以 80 端口回 1001、443 握手失败；
> 走 Clash 时代理侧用远端 DNS，解析到真实节点（响应头 `Server: ESA`），一切正常。
> 也就是说：**链路没坏，是本机直连的解析结果不对**。

**2. 浏览器能打开 AT 首页，但网关握手失败**

几乎一定是上面那种情况：本地 DNS 被污染，必须走代理。`upstream.proxy` 填你的 Clash 端口：

```json
{ "upstream": { "proxy": "http://127.0.0.1:7897" } }
```

或者设环境变量 `HTTPS_PROXY`。改完用 `--probe` 验一下：

```bash
node gateway.js --probe AT
# 上游连通性检查通过 status=200  →  OK
```

网关的代理走标准 `CONNECT` 隧道，TLS 由网关自己建立。
（踩过的坑：`https.Agent` 会静默忽略 `options.createConnection`，必须子类覆盖原型方法，否则隧道根本没被调用、表现为"仍然直连握手失败"。）

**3. `ECONNREFUSED` / `ETIMEDOUT`**

DNS 或网络不通，同上，优先查代理。

网络类故障不会被当成 429 重试 6 次：默认只试 2 次、**不换会话 ID**（换号救不了网络），连续 3 次失败后熔断 15 秒，期间请求立刻返回 503，不会让客户端卡 20 多秒。

如果是启动自检就发现域名级故障，会**直接熔断**，第一个请求也是毫秒级返回，并且把原因写进响应体：

```json
{"error":{"message":"[any-gateway] 上游连续连接失败，网关已熔断，11 秒后自动恢复；直连时 AT 在 CDN 侧不可用（Cloudflare error 1001），本地 DNS 解析结果可能是错的；检测到本地 7897 端口有代理在跑，设置 \"proxy\": \"http://127.0.0.1:7897\" 即可", ...}}
```

---

## 配置项

`config.json`（可从 `config.example.json` 复制）：

| 键 | 默认 | 说明 |
| --- | --- | --- |
| `listen.port` | 8787 | 本地监听端口 |
| `upstream.baseUrl` | `AT` | 上游地址 |
| `upstream.apiKey` | - | 留空则透传客户端的 Authorization |
| `upstream.proxy` | 空 | 空=跟随环境变量，`direct`=强制直连，也可填代理 URL |
| `model.default` | `gpt-6-astra` | OpenAI 协议请求没带 model 时兜底 |
| `model.defaultServiceTier` | 空 | OpenAI Responses / Chat Completions 未带 `service_tier` 时补入；设为 `priority` 默认请求 Fast，客户端显式值优先 |
| `model.anthropicDefault` | `claude-fable-5-2` | `/v1/messages` 请求没带 model 时兜底 |
| `model.force` | 空 | 非空则强制改写 model（两种协议都改） |
| `model.aliases` | `{}` | 模型名映射（默认空=原样透传）。开了才改写，如 `{"claude-opus-5":"claude-opus-4-7"}` |
| `model.contextWindows` | `{}` | 精确响应模型 ID 对应的已确认窗口；优先于上游 `/models` 元数据，没有来源时标为未知 |
| `upstream.anthropicBeta` | 空 | 给 Claude 请求额外补的 `anthropic-beta`，留空则只透传客户端的 |
| `upstream.apiKeys` | `[]` | 多 key 池，429 / 渠道不可用时自动换 key |
| `upstream.antigravityApiKey` | `""` | Antigravity 专用 Key，不占用通用列表序号，优先于旧的分配/复用规则 |
| `upstream.keyRouting` | `null` | 按去重后的 key 序号隔离协议，例如 `{ "anthropic": [1], "openai": [2] }`；重试不跨池 |
| `upstream.clientKeyRouting` | `{}` | 客户端显式复用现有凭据池，例如 `{ "antigravity": "anthropic" }`；共享冷却，保留请求协议 |
| `retry.maxAttempts` | 6 | 单次请求最多尝试次数（含首次） |
| `retry.rateLimitMaxAttempts` | 2 | 令牌/请求限流的尝试上限；HTTP 200 中的错误也计入 |
| `retry.maxElapsedMs` | 60000 | 失败后的重试总耗时预算，从接收请求起算；首次请求使用原首字超时，成功推流后使用空闲超时；0 表示不限 |
| `retry.networkRecoveryMs` | 60000 | 首次连接故障后的单次恢复窗口；不续期，受请求总预算约束；0 禁用 |
| `retry.anthropicMinAttemptMs` | 30000 | Claude 重试所需的最低剩余时间；结合至少 3 个近期样本的有界中位数，不足时保留当前错误 |
| `retry.anthropicRotateOnUnavailable` | false | Claude 普通 Service Unavailable 是否触发 key / 会话切换；默认保留路由，真实配额限流仍按原策略处理 |
| `retry.preserveEncryptedHistory` | true | reasoning、加密压缩摘要及服务器端历史引用保留会话并优先沿用原 key，原 key 移出池时尝试池内替代 key |
| `retry.sessionConcurrencyCrossPoolFailover` | false | 仅在命中 `session_concurrency_limit` 时允许本次请求临时跨池借用其他可用 Key（含额外 `apiKeys`），保持原会话不改写默认主 Key 绑定 |
| `retry.sessionConcurrencyRecoveryMs` | 120000 | 并发失败且有未尝试的备用 Key 时开启一次固定恢复窗口；不续期，受客户端截止时间约束；0 关闭 |
| `retry.sessionConcurrencyMinAttemptMs` | 30000 | 切到备用 Key 前至少保留的首字等待时间；不足时保留当前上游错误 |
| `retry.sessionConcurrencyMaxRounds` | 1 | `session_concurrency_limit` 跨池兜底最多轮试几轮可用 Key；>1 时轮间拉长退避等槽位释放，并发请求自动优先选择在途负载最低的备用 Key |
| `retry.encryptedContent400MaxRetries` | 0 | OpenAI Responses 遇 `400 invalid_encrypted_content` 时保持原 Key/会话且绝不剥离密文的原样重试次数（应对上游多后端偶发路由漂移） |
| `retry.networkMaxAttempts` | 2 | 网络层故障（DNS/TLS/连接被拒）单独限次，换号救不了网络 |
| `retry.rotateOnNetworkError` | false | 网络故障是否也换会话 ID |
| `retry.channelMaxAttempts` | 3 | 本次请求的渠道失败尝试上限；保持原路由时不代表换了多个账号 |
| `retry.channelDelayMs` | 400 | 允许切换路由时的短等待上限；保持原路由时使用指数退避 |
| `model.cooldownMs` | 0 | 模型自主冷却，默认关闭；显式设为正数可启用本地快速失败窗口 |
| `model.maxCooldownMs` | 0 | 显式启用模型冷却时的递增上限；0 使用基础冷却时长 |
| `model.fallback` | `[]` | OpenAI 路径的显式备用模型列表；不按模型名称推断接口支持，始终保持原请求协议 |
| `model.anthropicFallback` | `[]` | Anthropic 路径的显式备用模型列表；默认空，不按模型名称自行排除候选 |
| `retry.circuitBreaker` | `{threshold:3, cooldownMs:15000}` | 连续 N 次网络失败后熔断，期间直接返回 503 |
| `retry.statuses` | 见上 | 触发重试的状态码 |
| `retry.baseDelayMs` / `maxDelayMs` | 700 / 20000 | 无服务器等待提示时的退避区间；不会截短 `Retry-After` |
| `retry.rotateSession` | true | 重试时换会话 ID |
| `retry.rotatePromptCacheKey` | true | 同步改写 `prompt_cache_key` |
| `retry.cooldownMs` | 180000 | 429 会话的冷却时长 |
| `timeout.firstEventMs` | 120000 | OpenAI 协议的首字超时 |
| `timeout.anthropicHeadersMs` | 300000 | Claude 协议等响应头的超时（2.8MB 请求体常要 160~200s） |
| `timeout.anthropicFirstEventMs` | 300000 | Claude 协议的首字超时（大上下文更宽容） |
| `timeout.geminiHeadersMs` | 600000 | Gemini 原生接口等响应头的超时 |
| `timeout.geminiFirstEventMs` | 600000 | Gemini 原生流式的首字超时（配合延迟 SSE 心跳保活） |
| `retry.anthropicZombieMaxAttempts` | 1 | Claude 僵尸请求最多重试几次（不换号） |
| `timeout.idleMs` | 300000 | 推流/响应收集的空闲超时；0 禁用空闲检查，非流式收集仍受总预算约束 |
| `compact.stripEncryptedOn400` | false | 显式开启后才允许在 400 时剥离无效块并重试；默认保留上游原始错误与历史 |
| `compact.onlyCompaction` | true | 只在 compaction 请求上剥离 |
| `compact.stripHistoryThinking` | **false** | 剥掉历史 thinking 块。默认关：会丢推理链、掉质量，请求体大请用 `/compact` 或新开会话 |
| `compact.stripHistoryThresholdBytes` | 900000 | 上面那条的触发阈值（仅 `stripHistoryThinking=true` 时生效） |
| `compact.minMaxTokens` | 8192 | 压缩请求的输出总预算下限；`stop_sequence` 提前结束时增大预算未必有效 |
| `compact.minSummaryChars` | 200 | 摘要过短提示阈值；是否缩小上下文以随后上游实际输入为准 |
| `compact.tuneEffort` | **false** | 是否替客户端压低压缩请求的思考档位。默认关：摘要变粗会持续降智 |
| `advise.enabled` | true | 本次上游用量的模型容量提醒开关 |
| `advise.contextRatio` | 0.8 | 本次输入占已确认模型窗口的提醒比例 |
| `advise.hardContextRatio` | 0.95 | 更接近窗口上限时升级提醒的比例 |
| `advise.tokenWarnThreshold` | 0 | 显式实测输入 token 提醒阈值（如 `300000`）；0 关闭，不代表模型窗口上限，也不拦截请求 |
| `advise.desktopNotify` | false | 触发提醒时是否异步发送 Windows 桌面气泡通知；失败静默忽略，不影响转发 |
| `advise.repeatMs` | 120000 | 同客户端会话、同响应模型的提醒间隔；上游切号不重新计时，升级提醒可立即输出 |
| `preflight.enabled` | false | 可选诊断探针；失败仍转发真实请求，固定 Claude 模型时不探测 |
| `preflight.minBodyBytes` | 200000 | 只有超过这个字节的请求才探路（小包直接发） |
| `preflight.maxTokens` | 1 | 探针的输出预算 |
| `preflight.ttlMs` | 15000 | 诊断结果缓存时间，缓存命中只记 DEBUG |
| `preflight.timeoutMs` | 20000 | 探针自身的超时 |
| `retry.bigBodyBytes` | 1000000 | 请求体超过这个字节数，降低重复上传次数，策略记 DEBUG；不代表模型上下文接近上限 |
| `image.thresholdBytes` | 1200000 | 超过才压图 |
| `reasoning.warnOnDowngrade` | true | 降级告警 |
| `session.stickyMs` | 1800000 | 会话映射有效期 |
| `session.persistAffinity` | true | 在日志目录保存已接受的 Responses 路由绑定；仅含会话 ID 和 key 指纹，不含密钥或消息正文 |
| `startup.check` | true | 启动时探一次上游 |
| `startup.diagnose` | true | 握手失败时探测 80 端口，识别 Cloudflare 1001 之类域名故障 |

环境变量：`ANY_GATEWAY_UPSTREAM`、`ANY_GATEWAY_API_KEY`、`ANY_GATEWAY_PORT`、`ANY_GATEWAY_LOG_DIR`、`ANY_GATEWAY_MODEL`。

---

## Codex：大请求持续无输出、未选 luna 却出现 luna 请求

日志中的 `status=200 kind=stream-error` 只表示 HTTP 连接成功。若流中的错误是
`rate_limit_exceeded` / `too_many_requests`，实际是上游的令牌限流。
网关会记录 `status=200 errorStatus=429`，无加密状态时可在首个有效输出前切换 key / 会话重试，
最多尝试 `retry.rateLimitMaxAttempts` 次。失败时向客户端返回 HTTP 429 和原错误码。
只有上游给出等待时间才会设置 key 冷却。后续请求若没有可用 key，会收到剩余等待时间。
`Retry-After`、毫秒等待头及耗尽的 `x-ratelimit-reset-*` 都会用于等待；
等待超出重试预算时立即返回错误并保留 `Retry-After`。

**加密历史需要保持路由。** `encrypted_content` 可能依赖产生它的上游账号/组织；
同名模型在换 key 或会话后也可能返回 `invalid_encrypted_content`。
默认 `retry.preserveEncryptedHistory=true`：带 reasoning/compaction 密文、
`previous_response_id` 或 `conversation` 的请求保持原 key 和会话，限流时等待该 key 的冷却，
等待超过预算就直接返回 429。纯文本请求仍可切换。
失败的重试候选不会覆盖已接受的绑定；有效 Responses 输出的绑定保存在
`logs/session-affinity.json`，重启后可恢复，key 用 SHA-256 指纹识别。
请求日志的 `affinity=last-accepted` 仅表示沿用上一次成功的 Key/会话记录，不代表网关验证了密文，也不能确认上游实际后端账号保持不变。
旧历史缺少绑定记录时，网关保留客户端原会话，优先尝试配置中的主 key。原绑定 key 或主 key 已移出当前池时，
网关在本次请求中固定使用池内替代 key。上游如果拒绝密文，网关返回该错误，保留历史和上次成功的绑定。
普通 `/responses` 中携带历史 compaction 项不算新的压缩操作。
已有加密压缩摘要承载先前历史，保护模式下即使调用 `/responses/compact` 也不会自动删除它。
不含这类历史摘要的独立 compact 请求，只有显式开启 `compact.stripEncryptedOn400` 才可剥离无效 reasoning 字段；默认保留上游错误。

**上下文窗口与每分钟令牌限额是两项限制。** 模型能够容纳长上下文，并不代表
中转所在区域拥有足够的 TPM。请求体字节数也不是输入 token 数：工具定义、历史工具结果、
加密推理块等都会影响体积。网关不能提高上游 TPM；持续限流时应压缩对话、降低并发，
或让上游提供更高容量的 key / 分组 / 区域。

例如一次成功响应回报 `inputTokens=302642`，下一轮仍携带约 30 万 token 历史，
就可能消耗大量 TPM。即使模型窗口是 100 万 token，窗口能容纳一次请求也不代表
该部署每分钟可以接受同等规模的多次请求。不同 API Key 还可能共享同一部署的额度。
实际 TPM、剩余额度和长上下文配额必须以上游返回或其控制台为准。

诊断日志增加：

- `tpmLimit` / `tpmRemaining` / `tpmReset`：HTTP 响应头及错误内嵌 headers 中的限额信息；缺少有效限额时写 `tpmLimit=not-provided`。
- `quotaRegion`：错误消息明确给出的上游区域，例如 `eastus2`；`edge=hk57` 是 CDN 接入节点。
- `cachedInputTokens` / `uncachedInputTokens`：上游用量报告中的缓存拆分；`0` 表示报告了零命中，字段缺失表示没有报告。
- `previousContextTokens`：前一次响应回报的上下文规模，不能当作本次请求的精确估算。
- `upstreamHeadersMs` / `attemptMs` / `afterHeadersMs`：等待响应头、尝试总耗时、拿到头后等待首个有效事件的耗时，帮助区分等待阶段。
- `previousUpstreamHttpStatus` / `previousUpstreamErrorStatus` / `previousUpstreamErrorCode` / `previousUpstreamError`：后续网关超时或连接故障发生前，本次请求收到的最近一次真实上游失败。保留当前失败的状态与来源，同时提供前因。

缓存输入仍计入 TPM。缓存可以减少 prefill 开销，保持前缀及路由有助于缓存复用，
但缓存无法解除令牌限额。网关只记录上游数据，不根据请求字节数猜测或强制修改模型压缩阈值。
所有模型使用各自的默认窗口与自动压缩阈值时，不设置 `model_context_window`、
`model_auto_compact_token_limit` 或 `model_post_turn_compact_threshold_percent`。

`maxElapsedMs=60000` 限制失败后的自动重试；首次请求仍保留 120 秒首个有效事件超时。
因此第一次请求在 88 秒后报限流会直接失败，成功生成也可以超过 60 秒。
空 `response.output_item.added` 不触发推流；带工具身份或实际内容的 item 仍可触发，所以 `firstMeaningful=response.output_item.added` 不一定是正文首字。
`textChars=0`、`customToolChars>0`、`terminal=response.completed` 表示成功的工具调用回合。

Codex 可以发出与主对话不同的内部模型请求。排查时应对照完整会话 ID 和 Codex 日志，
不能仅凭 `luna / low` 断定主模型被降级，也不能只凭该模型名断定后台任务用途。
如果上游不支持 `gpt-6-luna`，可以在本地 `config.json` 显式配置：

```json
{
  "model": { "aliases": { "gpt-6-luna": "gpt-6.1-sol" } },
  "retry": { "rateLimitMaxAttempts": 2, "maxElapsedMs": 60000 }
}
```

这个别名会把 luna 请求转到 sol，保留请求的 `low` effort；主对话的 sol / xhigh 请求照常转发。
别名可能改变辅助请求的费用和延迟；网关日志会显示 `alias=gpt-6-luna → gpt-6.1-sol` 和实际响应模型。

让 Codex 按所选模型元数据自动决定上下文大小与压缩阈值时，删除配置中手动写死的
`model_context_window` 和 `model_auto_compact_token_limit`。自定义 provider 的客户端重试
可设为较小值，避免与网关重试叠加：

```toml
[model_providers.custom]
request_max_retries = 1
stream_max_retries = 1
```

修改网关后重新启动网关；修改 Codex 配置后重新加载应用/会话。
官方说明：[OpenAI Docs 配置参考](https://developers.openai.com/codex/config-reference/)、
[API 限流](https://developers.openai.com/api/docs/guides/rate-limits)、
[缓存与 TPM](https://developers.openai.com/api/docs/guides/prompt-caching)、
[推理历史](https://developers.openai.com/api/docs/guides/reasoning)。

## Claude 请求等待与完整性保护

收到完整的 `message_stop` 后，网关立即返回已收集的消息，不再等待上游 HTTP 连接关闭。
流式转发也会在协议终止事件已转发后结束响应。缺失终止事件、未关闭的内容块或损坏的工具
参数 JSON 会作为失败返回，不补造 `end_turn` 或空工具参数。

`streamify` 的收集阶段以及普通 JSON 响应体都有空闲超时和总时限；客户端断开会取消上游。
`x-stainless-timeout` 按秒解析，再转换成日志中的 `clientTimeoutMs`。默认预算如下：

```json
{
  "timeout": {
    "collectMs": 600000,
    "auxiliaryMs": 120000,
    "clientGraceMs": 1000
  },
  "retry": {
    "sameRequest": { "maxElapsedMs": 600000, "cooldownMs": 60000, "ttlMs": 1800000, "maxEntries": 1000, "largeUnavailableMaxPosts": 3 }
  }
}
```

- `collectMs`：从本次请求开始计算的非流式响应收集上限，默认 10 分钟。
- `auxiliaryMs`：辅助请求从进入网关到完整响应的上限，默认 2 分钟；`0` 禁用此额外限制。
- `clientGraceMs`：提前给客户端留出接收时间，最多为客户端超时的 10%。实际等待取各预算的较小值。
- `sameRequest.maxElapsedMs`：Claude 同一会话、相同客户端认证身份、相同路径/协议头及原始请求体
  的累计等待上限，默认 10 分钟。客户端再次 POST 不会重置此预算；已经开始正常推流的生成
  不会被它中断。内容或会话变化使用新预算，成功完成后删除对应记录。`0` 禁用此保护。
- 同一请求已有失败记录时，客户端再次 POST 也会检查最低首字等待窗口。剩余时间不足时
  不再发送上游请求，保留此前失败并返回 `x-gateway-attempts: 0`、`x-should-retry: false`。
  首次请求仍可使用自身剩余时间；检查不会把新一轮内部重试预算当作首次尝试的上限。
  提前停止标记为 `requestBudgetInsufficient: true`，只有真正到达截止时间才标记
  `requestBudgetExhausted: true`；恢复时间仍是原共享预算截止时间加冷却时间。
- 达到预算后返回 `x-should-retry: false`，进入固定 `sameRequest.cooldownMs` 冷却（默认 60 秒）。
  冷却从共享预算截止时间起算，期间相同请求快速失败，重复请求不会推迟恢复时间。
  到期后的下一次请求获得新预算；仍有执行中的请求时不重置其预算。只保存指纹和失败摘要，最多 1000 条。
  响应头 `x-gateway-retry-at`（UTC 时间）和 `x-gateway-cooldown-ms` 明确标出何时可以再试。
  因共享预算剩余时间不足而提前停止时也返回这两个头，倒计时包含尚未用完的预算和固定冷却。
  `x-should-retry: false` 只停止当前自动重试链，不代表永久拒绝；网关不会主动重新发送请求。
  此提示不能保证客户端外层停止重试；忽略提示的客户端在冷却到期后仍可能开始下一轮。
- 对达到 `retry.bigBodyBytes` 的 Claude 主对话，`sameRequest.largeUnavailableMaxPosts` 默认是 `3`。
  同一指纹连续三次 POST 最终收到上游 HTTP 429 或 503，且错误表示服务暂不可用、没有配额语义或等待指示时，
  网关返回 `x-should-retry: false` 和恢复时间。每次 POST 的内部尝试只算一次。期间相同请求快速返回此前的错误，
  日志标记 `largeRequestUnavailable=true`，本地拦下的 POST 记录 `attempts=0`、`errorOrigin=gateway`。
  `sameRequest.cooldownMs` 控制暂停时长，原有的 10 分钟总预算继续计时。设 `largeUnavailableMaxPosts=0` 可关闭此保护。
  可以等上游恢复后重试，也可以 `/compact` 后发送新内容。请求体大小仅用于衡量重复传输的成本。
  大请求失败日志中的 `bodyBytes`、`previousBodyBytes`、`previousFirstEventMs` 和 `previousContextTokens`
  可用于对照当前转发体积与同会话、同模型、同类请求最近一次返回用量时的实测数据。
- 如需立即手动恢复单个请求，可用日志中的指纹调用下面的接口；不改动其他请求、key 或会话。
  指纹无效返回 400、不存在返回 404、前缀冲突或请求仍在执行返回 409。
  重启或调用 `/__gateway/reset` 仍可清除全部内存预算。

```powershell
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8787/__gateway/requests/reset?fingerprint=日志中的16位指纹'
```

日志中 `errorOrigin=gateway` 表示本地超时或限制，`upstream` 表示上游响应错误，`transport`
表示连接故障。`timeoutPhase` 区分首事件等待、响应体读取和流收集阶段。`requestFingerprint`、
`sameRequestCount`、`sameRequestElapsedMs`、`clientRetryCount` 用于关联客户端重复请求。
失败日志的 `upstreamHttpStatus` 是实际收到的 HTTP 状态（未收到为 JSON `null`），
`upstreamHttpReceived=false` 会明确显示没有收到响应头；`gatewayStatus` 是映射给客户端的状态，
`transportCode` 保留如 `ECONNRESET` 的错误码。因此 `transport + null + 502` 不代表上游返回了 HTTP 502。
同一请求的真实上游 HTTP 错误另外记录在 `upstreamFailureCount`、`lastUpstreamHttpStatus` 和
`lastUpstreamError` 中；只统计实际收到的 4xx/5xx，不把本地超时、HTTP 200 后超时或重复返回
缓存错误计入次数。最终错误会保留这段历史，避免最后的本地 504 掩盖此前连续的上游 429。
标准 Anthropic 错误需要补充历史或停止说明时保留原错误类型和其他字段，在 `error.message`
追加说明，并在 `error.gateway` 提供结构化诊断。
重试决策同时记录 `retryBudgetScope=request-elapsed|network-recovery`、`retryBudgetMs`、
`retryBudgetElapsedMs`、`retryRemainingMs` 和 `requestRemainingMs`；最后一项是客户端、辅助请求和
共享请求截止时间的最小剩余值，内部重试预算耗尽不等于跨客户端的 10 分钟预算耗尽。
`ttft` 保留原有的首个有效事件含义（可能是 `message_start`）；`firstContentMs` 记录首次内容，
`terminalMs` 记录协议终止事件，`terminalToFinishMs` 记录终止事件之后的网关收尾耗时。

`transportPhase` 区分 `agent-queue`（等待可用连接）、`connecting`、`proxy-connect`、
`tls-handshake`、`sending-request`、`waiting-headers`、`waiting-first-event` 和 `reading-body`。
`socketAssignedMs`、`dnsMs`、`tcpConnectedMs`、`proxyTcpConnectedMs`、`proxyTunnelMs`、`tlsReadyMs`、
`requestSentMs` 均为本次尝试开始后的累计毫秒数，未完成或不适用的阶段不填；
`headersWaitMs` 则是本地请求发送完成到收到响应头（或此次失败）的等待时间。
`requestSentMs` 仅表示请求已交给本地传输层，不证明远端已完整收到；`reusedConnection=true`
表示连接复用，不会为它伪造本次 DNS/TCP/TLS 握手耗时。
代理 CONNECT 和目标 TLS 握手现在共同受 `timeout.connectMs` 限制，客户端取消和首事件截止时间
也会关闭尚未分配给请求的代理连接，避免请求结束后留下等待中的隧道。
冷却期快速失败会标记 `failureFromPreviousRequest=true`，保留此前错误的 HTTP 状态和阶段信息。

## 注意

- `config.json` 里有 Key，已加入 `.gitignore`，别提交。
- 只在首个 token 之前重试；已经开始推流后不会重试（避免客户端收到重复内容）。
- `/v1/messages` 返回真实上游 503 `Service Unavailable`，表示该次上游调用未能提供服务；分组配置、容量和渠道故障需进一步核对。网关保留错误，默认不会因此封锁模型的后续请求。
- 重试也会消耗上游限额；普通故障由 `maxAttempts` 限次，令牌限流默认最多尝试 2 次，并受总耗时预算约束。
- 这是本地工具，默认只监听 `127.0.0.1`，不要改成 `0.0.0.0` 暴露到公网。
