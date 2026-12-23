# pi-runtime 初始验收记录

最新版本见[供应商与网关验收记录](provider-verification.md)。

2026-12-23（UTC+8）。运行时源码为 [00d3eb3](https://github.com/aimpact-inc/pi-runtime/commit/00d3eb3e215e0de053ab7d3c1df078bfb8965ee6)，Git tree 为 `ad003426163e0815f407345dadc42f7595d28c84`。本文区分本地测试、真实模型观测和待验收的产品目标。

## 构建与许可

三个平台使用同一源码树与锁文件，在本地或本地容器中运行 `cargo test --workspace --locked`。每一行含 23 个真实子进程与模拟端点的 [RPC 测试](../crates/pi-runtime/tests/host.rs)。忽略项是上游 [clock 文档示例](../crates/rpi-agent/src/clock.rs#L9)。

| 环境 | 通过 | 失败 | 忽略 |
| --- | ---: | ---: | ---: |
| macOS arm64 | 542 | 0 | 1 |
| Windows x64 MSVC | 542 | 0 | 1 |
| Linux arm64，Debian Bookworm | 542 | 0 | 1 |

macOS 上以下命令的退出码均为 0。未运行 GitHub Actions，R11 中的手动 CI 仍待执行。

```sh
cargo fmt --all --check
cargo check --workspace --all-targets --locked
cargo clippy -p pi-runtime --all-targets --no-deps --locked -- -D warnings
cargo deny --locked check licenses sources bans
cargo test --workspace --locked
cargo build --release --locked -p pi-runtime
wc -c target/release/pi-runtime
gzip -n -9 -c target/release/pi-runtime | wc -c
```

额外的严格 Clippy 检查未通过。Rust 1.100.1 下，`cargo clippy --workspace --all-targets --locked -- -D warnings` 在 `rpi-ai` 停止，lib test 报 59 条。另跑 `cargo clippy -p rpi-agent --all-targets --no-deps --locked -- -D warnings`，lib test 报 2 条。对照基线 [04f0f0b](https://github.com/aimpact-inc/pi-runtime/commit/04f0f0becb08b506ea3a6c9d3c633bd2448c30a6)，按文件、规则、诊断和对应源码逐项核对，均无新增。没有关闭任何 lint。

- 依赖检查输出 `bans ok, licenses ok, sources ok`。三条警告来自当前未用到的许可白名单项。没有新增例外。`ryu 1.0.23` 的声明为 `Apache-2.0 OR BSL-1.0`，本项目选用 Apache-2.0。
- R16 按[选择性同步步骤](../UPSTREAM.md#structured-tool-results)核对六个文件。导入与上游的 patch ID 一致。后续在本地共享结构化输出，原有 JSON 字段与断言语义保持不变。
- macOS arm64 可执行文件为 7,563,328 字节，单独 gzip 压缩后为 3,493,011 字节。该数字只包含运行时，模型、宿主及其余组件单独计量。
- 启动测量使用全新会话目录，从创建进程前计时至读到 `ready`，随后发送 `ping` 和 `stop`。预热一次后测量 20 次，中位数 9.199 毫秒，子进程峰值 RSS 的最大值为 9,748,480 字节。没有发送推理请求。尚未做完整上游 CLI 的同机性能对照。

## 模型与搜索

真实 API 通过宿主配置的模型网关调用，认证由网关处理。工具测试要求运行时发出一次带操作 ID 的请求，宿主返回随机六位数，模型在第二次请求中正确回传。搜索与宿主工具共用测试要求先检索公开的 Rust 发布说明，再把未经修改的来源 URL 交给只读工具。宿主仅在 URL 与已经收到的来源逐字匹配时返回随机验证码。

| 协议与模型 | 普通工具任务 | 搜索与宿主工具共用 |
| --- | --- | --- |
| OpenAI Responses，`gpt-6-luna` | 通过 | 通过。指定搜索工具，收到 12 条有 URL 的来源，工具核对一次，模型回传验证码 |
| Anthropic Messages，`claude-haiku-5-5` | 通过 | 通过。设置 `max_uses: 1`，收到 9 条有 URL 的来源，工具核对一次，模型回传验证码 |
| Chat Completions，`deepseek-v4.1-flash` | 通过，开启思考模式 | 未通过。模型回复中没有可核对的搜索执行记录或来源。不能据此推断其他端点不支持搜索 |
| Z.ai | 真实模型验收暂缓 | 仅有本地协议测试 |

网关实测分阶段完成。常规工具任务在开发过程中运行。Anthropic 共用测试使用 [3ab54bf](https://github.com/aimpact-inc/pi-runtime/commit/3ab54bfb3f12e458252fa1f21b210e39651e8f68)，OpenAI 共用测试在修复搜索终态的 [c4e78f1](https://github.com/aimpact-inc/pi-runtime/commit/c4e78f1bcc2e0f7ac568e7143ca25775f3c70eb2) 上复验。此后结构化输出改为共享存储，未重复调用付费网关。该 Responses 网关对带 `max_tool_calls` 的请求返回 HTTP 400。成功样本单独配置为不设搜索硬上限，运行时没有自动取消限额重试。

以下为共用测试的脱敏字段摘录，省略来源正文、凭据、调用标识和随机数。两项任务各搜索一次。来源条数不能证明检索内容正确或所有正文引用均已验证。

| 观测字段 | OpenAI | Anthropic |
| --- | --- | --- |
| 首次请求的搜索配置 | `{"type":"web_search"}`，`tool_choice.type=web_search` | `{"type":"web_search_20250305","name":"web_search","max_uses":1}` |
| 回合中的搜索次数 | 第一次请求 1，第二次 0 | 第一次请求 1，第二次不再提供搜索 |
| `agent_settled.search` | `{"enabled":true,"executed":true,"sourceCount":12}` | `{"enabled":true,"executed":true,"sourceCount":9}` |

## 本地模型

[示例宿主](../examples/local_tool.py)使用 `qwen3:0.6b` 完成了两种环境的工具对话。每次只有一次 `lookup`，流式回复与宿主产生的随机数一致。未注册搜索工具。

- macOS 使用本机 Ollama，关闭云功能，运行时使用 release 构建。
- Linux 使用预先准备的 llama.cpp 服务和同一 Qwen 模型。服务容器以 `--network none` 启动，示例宿主及运行时共享该网络命名空间。启动前确认只有 `lo`，外部路由为零，进程没有云端凭据，未安装外部 Agent CLI。Linux 使用最终源码的测试构建。

启动兼容的本地服务后可用以下命令复现工具对话。断网验收还需要单独隔离模型服务及宿主的网络。

```sh
python3 examples/local_tool.py --bin target/release/pi-runtime --url http://127.0.0.1:11434/v1
```

## 行为验证

| 范围 | 观测结果 |
| --- | --- |
| 工具时限 | 在 3ab54bf 的同一 release 进程中，两个只读工具均在各自派发后约 70 秒回复。默认时限的回复在 70.002 秒被拒绝。120 秒时限的回复在 70.010 秒被接受，重复回复被拒绝。模型收到超时与有效结果并完成回合。自动测试另用虚拟时钟覆盖此边界 |
| 写入恢复 | 模拟宿主派发后终止进程。重启后状态不明时暂停，拒绝错误摘要。补交成功回执再重启，已提交结果只回放一次。确认未执行并重新授权后才允许复用操作 ID |
| 实时事件 | 首段输出在放行第二段前到达。两组交错工具参数按调用 ID 分开拼接，实际参数一致，每个调用各有一次终态。中止暂停队列，恢复后依次执行 |
| 搜索证据 | 回归样本覆盖无调用、缺失终态、仍在进行、成功但无结果和有来源。未完成的 Responses 搜索返回一次失败事件，用量缺失保持未知。来源之外的链接标记为未核实 |
| 压缩与回放 | 本地测试覆盖阈值压缩、手动压缩、明确超长后一次重试、已完成工具不重复执行、来源保留，以及 Anthropic 加密块和 DeepSeek 签名历史回放 |
| 连接与隔离 | 本地自签名证书在 HTTP 到达前被拒绝。模拟端点收到启动管道交付的测试凭据，事件和会话文件没有该值。测试工作目录没有新增文件，重复打开同一会话被拒绝 |
| 用量 | 逐请求区分未报告与明确零值，相同的累计事件只统计一次。达到阈值后阻止下次请求。单次请求仍有超过剩余 token 额度的可能 |

## 尚未通过的验收

三平台全新环境直连、GLM 真实任务、DeepSeek 网关的原生搜索、独立搜索和读页的真实授权、厂商用量对账、各宿主实际写入去重、同一版本的手动 CI，以及两个宿主对 Pi 1.9.1 的任务对照仍需独立验收。当前结果仅适用于已记录的组合。
