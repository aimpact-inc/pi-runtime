# DeepSeek 原生搜索与网关

2026-12-23。受测模型为 OpenCode Go 的 `deepseek-v4.1-flash`。通过 Magpie 转发时，模型标识为 `opencode-go/deepseek-v4.1-flash`。本次未使用 DeepSeek 官方直连凭据。

## 结论与范围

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
```

[子进程测试](../crates/pi-runtime/tests/host.rs)使用合成事件。每次 `step_reasoning_done` 划定一个步骤，早先的步骤留在原始 `server_tool_calls` 中，下一轮顶层只携带最后一步的 `reasoning_content`。多个查询词原序保存在 `queries`，单个保存在 `query`。只有开始事件或缺少对应历史的搜索会使回合失败。以上修复作用于已收到的搜索流，无法让上游凭空执行搜索。
