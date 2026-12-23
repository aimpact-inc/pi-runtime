# 模型与网关接入

宿主先选择连接方式，再选择协议和模型。运行时只使用宿主选择的连接。它不登录账号、不读取其他应用的密钥或配置，也不在请求失败时切换厂商、地区或付费方式。

| `access` | 选择方式 | 认证与用量 |
| --- | --- | --- |
| `api` | 厂商 API、OpenCode Go、OpenRouter，或提供 API Key 的订阅套餐 | 使用所选端点的 Key。普通 API 与套餐分别保存会话和统计。是否收费、计费单位及剩余额度以供应商为准 |
| `gateway` | `magpie`、`cc-switch` | 网关管理账号、轮换和上游认证。要求鉴权时只交付网关 Key |
| `local` | `ollama`、`lm-studio`、`vllm`、`llama-cpp`、`mlx`，或显式配置的本地服务 | 预设使用回环地址。局域网明文 HTTP 需同时显式设置 `local: true` 与 `allowLanHttp: true`（仅允许 RFC 1918、链路本地、ULA、Tailscale `100.64/10` / `*.ts.net` 与 mDNS `*.local`）；局域网自签 HTTPS 可通过 `caCertPath` 加载 PEM 根证书。模型由独立服务加载 |

## 选择与发现

```sh
pi-runtime --list-providers
pi-runtime --list-models --host-config /absolute/path/catalog.json
pi-runtime --mode rpc --host-config /absolute/path/session.json
```

- `--list-providers` 不联网。输出的 `providers[]` 包含稳定 ID、`access`、`plan` 和可用的 `routes[]`。厂商 API 默认使用第一条协议。具体 URL 和组合以[内置表](../crates/pi-runtime/src/catalog.rs)为准。空的 `baseUrl` 表示必须提供自己的地址。
- `--list-models` 只访问指定服务的模型目录，不建会话。配置可包含 `provider`、`plan`、`api`、`baseUrl`、`local`、`allowLanHttp`、`timeoutMs`、`proxyUrl`、`useSystemProxy`、`caCertPath` 和 `headers`。模型 ID 原样传回。除 `contextWindow`、`maxTokens`、`supportsTools` 外，目录行还会返回 `inputModalities`（如 `["text","image"]`）和 `supportsReasoning`；服务未声明的字段为 `null`。服务不提供目录时，宿主仍可按供应商公布的信息手动指定模型和限制。
  - Ollama 使用 `/api/tags` 与 `/api/show` 读取上下文长度和 `tools` / `vision` / `thinking` 能力；同时提供 OpenAI Chat（`http://127.0.0.1:11434/v1`）与 Anthropic Messages（`http://127.0.0.1:11434`）两条路由。
  - LM Studio 使用 `/api/v0/models` 读取 `loaded_context_length` / `max_context_length`、`vlm`/`llm` 模态和能力。
  - OpenRouter 解析 `context_length`、`top_provider.max_completion_tokens`、`architecture.input_modalities` 与 `supported_parameters`；vLLM 解析 `max_model_len`；llama.cpp 解析 `meta.n_ctx_train`。
- 本地 Chat Completions 服务（以及网关和自定义端点）默认发送 `max_tokens`（即使开启 `thinking`），并自动将流式 `delta.content` 中的 `<think>...</think>` 提取为独立的思维块。非第一方 Anthropic 兼容端点默认关闭 `eager_input_streaming`。
- 对需要认证的调用追加 `--rpc-startup-credential`，按 [stdin 握手](rpc.md#startup)交付密钥。不要把 Key 放到 JSON、命令行或日志中。目录和推理各用一次独立握手。
- `ready.route` 返回选定的访问类型、供应商、套餐、协议、模型与限制。`model`、`api`、`baseUrl`、`provider` 或套餐更换时，使用新的 `sessionId`。保留原会话的未决操作，先完成核对再迁移。

## Magpie

只读目录配置可以只写一行。

```json
{"provider":"magpie"}
```

默认连接 `http://127.0.0.1:3425`。端口改变时设置 `baseUrl`。下面是会话配置，`model` 仅为示例，使用当前网关目录里的确切 ID。

```json
{
  "provider": "magpie",
  "model": "opencode-go/deepseek-v4.1-flash",
  "maxTokens": 1024,
  "sessionDir": "/absolute/path/to/sessions",
  "sessionId": "gateway-demo"
}
```

缺少 `api`、`contextWindow` 或 `maxTokens` 时，会话启动时先读取 [Magpie 模型目录](https://github.com/yetone/magpie/blob/v0.1.7041/docs/integrating.md#1-talk-to-the-gateway)。优先使用与目录一致的 `magpie_prefers`。只有一个已知原生协议时采用该协议。多个协议都支持时，若包含 Chat Completions，默认选它。没有足够信息的自动路由或模型组需要显式 `api`。三项填齐后可离线启动 RPC，不额外请求目录。

`native_endpoints` 描述协议。它不能证明套餐具有某项服务端工具。使用 [DeepSeek 原生搜索](deepseek-search.md)时必须核实实际执行事件。不同订阅的模型不能仅凭名称推断搜索能力。

### 没有原生搜索时使用本机 Magpie

模型端点和搜索端点可以独立选择。直连 OpenCode Go、Ollama 和其他有预设的模型，可以在配置里加入下列字段。运行时先检查当前协议是否已有原生适配器。只有缺少适配器时，才通过本机 Magpie 的 `web_search` 发出查询。

```json
{"search":{"mode":"auto","fallback":{"type":"magpie","maxCalls":1}}}
```

当模型也走 Magpie 或 CC Switch 时，网关目录只声明模型协议。宿主已确认这条线路缺少原生搜索时，可以按下例配置。若已知网关会转发某种内置工具，改为明确声明 `search.provider` 和 `mode: "native"`。不要根据模型名字猜测是哪家执行搜索。

```json
{
  "provider": "magpie",
  "model": "opencode-go/deepseek-v4.1-flash",
  "api": "openai-completions",
  "contextWindow": 32000,
  "maxTokens": 1024,
  "sessionDir": "/absolute/path/to/sessions",
  "sessionId": "search-demo",
  "search": {
    "mode": "auto",
    "independentReason": "notSupported",
    "fallback": {"type": "magpie", "baseUrl": "http://127.0.0.1:3425", "maxCalls": 1}
  }
}
```

`maxCalls` 限制每回合从 runtime 发出的 MCP 调用次数。一次调用可能让 Magpie 查询多家服务。要求上游最多搜一次时，使用 `maxSearches: 1`。Magpie 无法保证该限制，运行时会在请求前拒绝。模型端口变化时单独设置顶层 `baseUrl`，搜索地址用 `fallback.baseUrl`。两者的凭据互不传递。

宿主可从 `search_sources.data.sources` 读取代搜结果的标题和网址。按 `provenance: "magpieMcpText"` 和 `verified: false` 显示为“网关搜索结果”。与厂商的 `search_citations` 分开展示。即使最终回答逐字使用某条网址，也保留该来源的原始标记。

Magpie 负责选择搜索服务和账号，运行时不会启用或修改 Magpie 的设置。启用前需确认查询可以交给这些服务。授权、宿主自有搜索的回执和计量见[搜索配置](search.md#native-first-selection)。

## CC Switch

默认连接 `http://127.0.0.1:15721`。必须显式选择 `api`，运行时不更改应用接管设置。先确认 CC Switch 的代理服务已经监听。安装或打开应用本身并不一定启动服务。

| `api` | 请求路径 | 目录格式 |
| --- | --- | --- |
| `openai-responses` | `/v1/responses` | `GET /v1/models`，Codex 目录 `models[].slug` |
| `openai-completions` | `/v1/chat/completions` | 同上 |
| `anthropic-messages` | `/v1/messages` | `GET /v1/models` 加 `anthropic-version`，Claude 目录 `data[].id` |
| `google-generative-ai` | `/v1beta/models/{model}:streamGenerateContent?alt=sse` | `GET /v1beta/models`，Gemini 目录 `models[].name` |

按 [CC Switch 4.0.60 路由](https://github.com/farion1231/cc-switch/blob/v4.0.60/src-tauri/src/proxy/server.rs#L325-L445) 和[模型发现处理器](https://github.com/farion1231/cc-switch/blob/v4.0.60/src-tauri/src/proxy/handlers.rs)区分不同客户端。原样传入所选线路的完整模型 ID，包括 Stack 标识。CC Switch 会话需要宿主给出实际的 `contextWindow` 与所选 `maxTokens`。

```json
{"provider":"cc-switch","api":"anthropic-messages"}
```

## API Key 与套餐

配置提供商、协议、模型、上下文和输出限制。下面的模型名与上下文上限只用于说明字段，请按实际套餐填写。

```json
{
  "provider": "zai",
  "plan": "coding",
  "api": "openai-completions",
  "model": "glm-5.3-flash",
  "contextWindow": 131072,
  "maxTokens": 2048,
  "sessionDir": "/absolute/path/to/sessions",
  "sessionId": "coding-plan-demo"
}
```

[Z.ai Coding Plan](https://docs.z.ai/devpack/overview) 的 Chat 地址是 `https://api.z.ai/api/coding/paas/v4`，省略套餐时为 `https://api.z.ai/api/paas/v4`。`qwen-cn` 的 `coding` 套餐同样在设置 `thinking` 时发送 `enable_thinking`。套餐搜索服务还需要单独确认授权。不要通过修改 URL 或猜测 Key 前缀来选择套餐。

| 套餐 | `provider` | `plan` |
| --- | --- | --- |
| [Z.ai](https://docs.z.ai/devpack/tool/others) 和智谱 GLM | `zai`、`zhipu` | `coding` |
| [Kimi Code](https://www.kimi.com/code/docs/en/) | `moonshot`、`moonshot-cn` | `coding` |
| [百炼 Coding Plan](https://help.aliyun.com/zh/model-studio/coding-plan-faq) | `qwen-cn` | `coding` |
| [火山方舟](https://docs.volcengine.com/docs/ark/coding-plan-personal-faq?lang=en) | `volcengine` | `coding` |
| [Step Plan](https://platform.stepfun.com/cookbook/claude-key-setup) | `stepfun`、`stepfun-cn` | `step` |
| [小米 MiMo](https://mimo.mi.com/docs/quick-start/first-api-call) | `xiaomi` | `token-cn` |

其他直连配置包括 OpenAI、Anthropic、Google、Azure OpenAI、xAI、DeepSeek、MiniMax、百度千帆、腾讯 TokenHub、硅基流动、Mistral、Groq、Perplexity、Cohere、Together、Fireworks、Cerebras 和 NVIDIA NIM。Azure OpenAI 使用资源自己的 `https://<resource>.openai.azure.com/openai/v1` 和部署名。`qwen` 与 `qwen-cn` 可通过 `baseUrl` 指向相应工作空间的兼容端点。自建服务同时指定稳定的 `provider`、`api` 和 `baseUrl`。

不同端点的协议、模型目录、工具和 [原生搜索](search.md) 能力可能不同。真实账号与本地测试覆盖范围见[验收记录](provider-verification.md)。
