# DeepSeek 原生搜索与网关

2026-12-23。分开记录模型服务、搜索执行方和用量。模型与付费凭据均由 Magpie 0.1.7041 管理，未将官方 Key 交给 runtime 直连。

## Magpie MCP 结构化来源复测

使用 [deec827](https://github.com/aimpact-inc/pi-runtime/commit/deec827639c3c2660d6e77fa861ffad5f1be2568) 的 macOS release 版，在 `opencode-go/deepseek-v4.1-flash` 的 Chat Completions 路线上复测。指定 `mode: "auto"`、`independentReason: "notSupported"`、`required: true` 和 `fallback: {"type":"magpie","maxCalls":1}`。要求检索 Rust 1.85.0 发布公告，提示词与工具查询均不含网址。

| 检查项 | 观测 |
| --- | --- |
| 旧回包离线回放 | 同一份 7,275 字符的 Magpie 原文，在旧版返回 0 条结构化来源。新版还原 6 对标题和网址，未误收摘要中的社区链接 |
| 同一路线再次在线查询 | 1 次 MCP 派发。用请求 ID 关联到 1 条 Codex 搜索记录，HTTP 200。2 次 DeepSeek 模型请求共 3,054 tokens。搜索计费次数未报告 |
| 来源与回答 | 6 条标题和网址均按本次原文顺序保留。模型逐字使用了[首条网址](https://blog.rust-lang.org/releases/1.85.0/)，打开后跳转到 [Rust 官方公告](https://blog.rust-lang.org/2025/02/20/Rust-1.85.0/)，标题及日期相符 |
| 来源与引用分离 | 6 条均标为 `route: "gateway"`、`provider: "codex"`、`provenance: "magpieMcpText"` 和 `verified: false`，未发出 `search_citations`。独立打开链接不改变这些标记 |
| 持久化 | `search_sources.data.sources` 与重启后工具结果内的 `details.search.sources` 完全一致。`get_usage` 与回合汇总一致。压缩后保留来源和标记通过本地子进程测试 |

## 同一网关的不同线路

以下对照来自搜索限额修复前的版本。

| 模型与协议 | 实际观测 |
| --- | --- |
| `deepseek/deepseek-flash`，Chat Completions | 原生搜索取得 15 个网址。1 个操作对应 3 次搜索用量。和宿主工具一起声明时，关闭思考收到 400，开启思考后完成了搜索和网址核对 |
| 同一官方 API 路由，Messages | 采用 `web_search_20250305`，返回 10 条来源并完成宿主核对。该次模型与搜索账本均指向 `api.deepseek.com` |
| `opencode-go/deepseek-v4.1-flash`，Chat Completions | 普通转发及原样转发均未取得原生搜索证据 |
| 同一 OpenCode Go 模型，Magpie Messages | 返回 18 条来源，含 16 个不同网址。该次网关账本显示 OpenCode Go 负责回答，Codex 执行 3 次搜索。模型响应没有报告搜索计费总数 |

两条 Messages 线路曾接收相同的 `max_uses: 1`。其中一次实际执行了三次代搜。新版对模型网关的正数硬上限在启动前直接拒绝。要使用单独的 [Magpie 搜索网关](providers.md#没有原生搜索时使用本机-magpie)，可以限制 runtime 发出的 MCP 调用次数。Magpie 决定一次调用背后的服务数量与重试。

[DeepSeek Messages 用量](https://api-docs.deepseek.com/zh-cn/guides/anthropic_api/)里的 `web_search_requests` 包含被拒绝的尝试，`tool_search` 记录成功且有结果的搜索。只有尝试数超过上限，无法证明成功执行了多次。上述代搜结论另有网关执行记录。运行时只接受完全匹配本次请求 ID 的账本行，无法关联时保留未知。

## OpenCode Go 原生接口对照

这条线路能调用宿主函数，但实测没有收到原生搜索证据。运行时发出了工具声明，在 Magpie 的 OpenCode Go 付费模型路径上能双向保留搜索扩展。通过 Magpie 的原样转发入口，OpenCode Go 的响应同样没有搜索事件。这将问题定位在该上游线路，无法进一步区分是中间服务过滤、模型后端不支持，还是当前请求没有触发搜索。不能把结论外推到 DeepSeek 官方服务。

[DeepSeek 的联网工具文档](https://api-docs.deepseek.com/zh-cn/guides/web_tools/)为 `deepseek-flash` 定义了 `deepseek_web_search` 和 `deepseek_read_url`，由模型决定是否使用。当前线路不能作为已联网核查的依据。不要从模型名称或 HTTP 200 推断搜索成功，也不要在没有证据时自动换用独立搜索接口。

## 对照方法

| 对照 | 观测 |
| --- | --- |
| 普通与原样转发 | 分别将相同的搜索请求送入 `/v1/chat/completions` 和 [Magpie 原样转发](https://github.com/yetone/magpie/blob/v0.1.7041/internal/gateway/native.go#L386-L518) 下的 OpenCode Go Chat 端点。按各入口要求保留或移除提供商前缀。仅搜索和携带宿主函数两组都没有 `server_tool_event`、`server_tool_calls`、引用或搜索用量 |
| 思考和读页 | 去掉宿主工具，开启思考并同时声明搜索和读页。另用只读页请求测试指定网址。均没有服务端工具证据 |
| 协议 | 原样转发测试 Messages、Responses 的 DeepSeek 联网工具，以及 Messages 的 `web_search_20250305`。未取得服务端搜索证据。客户端 `tool_use` 不计作搜索 |
| 参数校验 | 在原样转发的 Chat 请求中同时声明搜索及 JSON 对象输出。官方接口文档要求拒绝，受测线路返回 200，说明两者的参数处理有差异 |
| 模拟上游 | 独立运行 Magpie 0.1.7041，用测试服务返回包含搜索进度、来源、历史、引用和用量的 SSE。运行时直连、普通转发和原样转发都能正确解析并回放 |
| 付费路径 | 用 Magpie 的 Go 测试框架把 HTTP transport 替换成内存服务，保留真实 OpenCode Go 地址、付费模型和压缩分支。[安装版本](https://github.com/yetone/magpie/tree/757c20deefb6a63d4462174c5f91a192145c65c5)与[本次核对的 main](https://github.com/yetone/magpie/tree/c002f4e2f5ee888d087333ccada64a708b5951b6)各通过最小请求、运行时请求、原样转发三组检查。出站工具数组相同，入站保留搜索扩展 |

Magpie 对[付费与免费线路](https://github.com/yetone/magpie/blob/v0.1.7041/internal/provider/opencode_prompt.go#L90-L116)处理不同。[DeepSeek 专用搜索逻辑](https://github.com/yetone/magpie/blob/v0.1.7041/internal/gateway/search_deepseek.go#L220-L299)依赖[官方 Messages 端点](https://github.com/yetone/magpie/blob/v0.1.7041/internal/provider/native_fetch.go#L5-L15)和显式开关。它会根据客户端工具和思考设置决定是否替换搜索工具，不能据此推断 OpenCode Go 具有相同能力。

## 运行时回归

```sh
cargo test -p pi-runtime --locked --test host deepseek_
cargo test -p pi-runtime --locked -- magpie_mcp_isolated search::magpie
```

[子进程测试](../crates/pi-runtime/tests/host.rs)使用合成事件。每次 `step_reasoning_done` 划定一个步骤，早先的步骤留在原始 `server_tool_calls` 中，下一轮顶层只携带最后一步的 `reasoning_content`。多个查询词原序保存在 `queries`，单个保存在 `query`。只有开始事件或缺少对应历史的搜索会使回合失败。以上修复作用于已收到的搜索流，无法让上游凭空执行搜索。
