# 供应商与网关验收记录

## 原生优先与 Magpie MCP

2026-12-23（UTC+8）。[代码与测试 deec827](https://github.com/aimpact-inc/pi-runtime/commit/deec827639c3c2660d6e77fa861ffad5f1be2568) 的 `crates` 树为 `3ba099c2feb0e9680885ca1deab59180a7b3285e`。在 macOS arm64、Windows x64 MSVC 和 Linux arm64 Debian Bookworm 上手动运行 `cargo test --workspace --locked`，每个平台 583 项通过，0 项失败，1 项上游文档示例按原配置忽略。包含 49 项宿主 RPC 集成测试。未启动 CI。

| 实验 | 结果与范围 |
| --- | --- |
| 配置选择 | macOS release 版按 `--list-providers` 的 92 条路径逐条启动到 `ready`。28 条选择原生，56 条因未登记适配器选择已授权的 Magpie，8 条网关路径由测试宿主明确声明缺少原生能力。此项不发推理请求 |
| 单次硬上限 | 相同的模拟网关收到 `max_uses: 1` 后返回 3 次搜索。旧版 `0b47430` 完成回合，新版在启动时拒绝这项授权，模型请求为 0。直连端点若报告超额会保留用量并停止后续工具 |
| 单次 MCP 授权 | 用实际安装的 Magpie 0.1.7041，在独立配置目录和随机回环端口启动。模拟模型同轮要求 3 次搜索。设置 `fallback.maxCalls: 1` 后，只有 1 次到达模拟上游，2 次拒绝，续答不再声明搜索工具 |
| 实际执行方 | 本地模拟 SearXNG 和模型代搜分别通过。后者单独保留输入 10、输出 12 的网关记录。把模型转发和搜索放在同一实例也通过。MCP 外层记录没有重复计入，纯文本中的 URL 没有被列为已核实来源 |
| 宿主和恢复 | 单次授权只派发 1 个宿主搜索请求。回执前结束进程，恢复后用量保持未知，未重搜。修改进行中回合的额度不能恢复。普通宿主写入回执仍按原规则处理 |

以上实验使用回环服务。另在实际的 [OpenCode Go DeepSeek 线路](deepseek-search.md#magpie-mcp-结构化来源复测)做了一次付费回合。Magpie 账本中有 1 次 Codex 搜索，运行时返回 6 条结构化来源，未生成原生引用。上游未报告搜索计费次数或价格。

```sh
cargo fmt --all --check
cargo check --workspace --all-targets --locked
cargo clippy -p pi-runtime --all-targets --no-deps --locked -- -D warnings
cargo deny --locked check licenses sources bans
cargo test --workspace --locked
cargo build --release --locked -p pi-runtime
```

以上命令在 macOS 通过。额外的全仓严格 Clippy 在 `rpi-ai` 报错。与主线 `339dbed` 按文件、规则、消息和主诊断源码比对，lib 30 条和 lib test 58 条均无新增。搜索改动未更改依赖、锁文件或许可清单。

## 原有模型目录验收

以下为 2026-12-23（UTC+8）的早期结果。[运行时代码 9af809a](https://github.com/aimpact-inc/pi-runtime/commit/9af809ac1f892158f712d97d04f0abd1b6def7ac) 对应 Git tree `fb340ea45e4e7f438199966c73488c5723217d3c`。早期版本的数据保留在[初始验收记录](verification.md)。

### 测试覆盖

`--list-providers` 输出 37 个不同的提供商 ID，含地区、本地服务和网关。按 ID 与套餐组合计，共 46 组配置，其中 42 组 API（含 9 组套餐）、2 组网关和 2 组本地模型服务。不同 ID 可能属于同一家厂商。共 92 条请求路径，其中 28 条声明了原生搜索适配器。

| 协议 | 配置路径数 | 本次回归 |
| --- | ---: | --- |
| Chat Completions | 43 | 逐条通过 |
| Responses | 24 | 逐条通过 |
| Anthropic Messages | 22 | 逐条通过 |
| Gemini `streamGenerateContent` | 3 | 逐条通过 |

[程序级测试](../crates/pi-runtime/tests/host.rs)读取产品的协议表，将各端点的主机替换为回环测试服务，保留请求路径。每次启动真实二进制，检查认证头、模型输入和工具结果，要求宿主恰好执行一次工具，模型在第二次请求后正常完成。该测试不涉及真实厂商账号。

额外覆盖 Gemini 的有 ID 和无 ID 并行函数、签名顺序、尾部空块、来源索引、阻止或截断时不执行工具，套餐配额错误后停止，网关凭据不用于独立搜索，以及厂商用量和实际来源记录分开保存。Gemini 的真实模型、各厂商区域、套餐与账号权限需要单独实测。

### 真实网关及本地模型

| 场景 | 结果 |
| --- | --- |
| Magpie 0.1.7041 的 `/v1/models` | 当次读取 42 个模型。33 个可由目录选择协议，另 9 个路由组和自动路由需显式 `api`。该数字随用户启用的模型而变 |
| OpenCode Go 的 DeepSeek V4.1 Flash | 工具回合通过。原生搜索未取得服务端执行证据。后续的 [独立 Magpie MCP 测试](deepseek-search.md#magpie-mcp-结构化来源复测)记录了网关代搜 |
| Claude Haiku 5.5，经 Messages | 工具回合通过。搜索与工具共用测试返回 9 条带 URL 的来源，宿主匹配一次原始 URL 并回传随机验证码，模型回传正确 |
| GPT-6 Luna，经 Responses | 工具回合通过。同一验证方法返回 12 条带 URL 的来源。使用强制搜索，未设置该线路拒绝的硬上限 |
| Grok 4.7，经 Responses | 发出一次宿主工具调用，续答遇到上游订阅额度限制，未通过完整回合验收 |
| CC Switch 4.0.60 | 核对程序版本和[代理路由](https://github.com/farion1231/cc-switch/blob/v4.0.60/src-tauri/src/proxy/server.rs)。当次应用进程没有监听 TCP，默认健康检查拒绝连接。四种请求路径和两种模型清单通过回环测试。未改变账号或接管设置 |
| Linux arm64 本地 Qwen3 0.6B | 预载模型后只保留回环网络，无外部路由。宿主和模型回传的随机六位数一致 |

以上网关只验证了对应的路由。网关代管凭据，不能据此认证厂商直连或其他套餐。GLM 真实调用暂停。没有启用 OAuth、`agy` 或第三方搜索兜底。

### 构建和复核

三平台以相同源码和锁文件运行 `cargo test --workspace --locked`，未启动 GitHub Actions。

| 平台 | 通过 | 失败 | 忽略 |
| --- | ---: | ---: | ---: |
| macOS arm64 | 555 | 0 | 1 |
| Windows x64 MSVC | 555 | 0 | 1 |
| Linux arm64 Debian Bookworm | 555 | 0 | 1 |

每个平台包含 34 个 RPC 集成测试，忽略项是上游 [clock 文档示例](../crates/rpi-agent/src/clock.rs#L9)。macOS 下列检查通过。

```sh
cargo fmt --all --check
cargo check --workspace --all-targets --locked
cargo clippy -p pi-runtime --all-targets --no-deps --locked -- -D warnings
cargo deny --locked check licenses sources bans
cargo build --release --locked -p pi-runtime
cargo test --locked -p pi-runtime --test host published_provider_routes
```

单独执行 `cargo clippy --workspace --all-targets --locked -- -D warnings` 未通过，`rpi-ai` 的 lib test 诊断由基线 59 条降为 58 条。按文件、规则、消息和主诊断源码对照没有新增。未修改锁文件和许可白名单。

macOS arm64 release 可执行文件 7,746,912 字节，单文件 gzip 后 3,585,652 字节。SHA-256 为 `629ff7d0f16d9f3938b516a6553561e11f5fa78f2597649ac6c18248cc088dcf`。本地无推理启动预热一次、采样 20 次，从创建进程到读出 `ready` 的中位数为 9.386 毫秒。

正式切换宿主前仍须验证真实业务写入、直连凭据、计费与授权、CC Switch 已启用的代理、宿主与 Pi 的同任务对照，以及 PRD 规定的手动 CI。
