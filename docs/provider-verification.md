# 供应商与网关验收记录

日期为 2026-12-23（UTC+8）。[运行时代码 9af809a](https://github.com/aimpact-inc/pi-runtime/commit/9af809ac1f892158f712d97d04f0abd1b6def7ac) 对应 Git tree `fb340ea45e4e7f438199966c73488c5723217d3c`。早期版本的数据保留在[初始验收记录](verification.md)。

## 测试覆盖

`--list-providers` 输出 37 个不同的提供商 ID，含地区、本地服务和网关。按 ID 与套餐组合计，共 46 组配置，其中 42 组 API（含 9 组套餐）、2 组网关和 2 组本地模型服务。不同 ID 可能属于同一家厂商。共 92 条请求路径，其中 28 条声明了原生搜索适配器。

| 协议 | 配置路径数 | 本次回归 |
| --- | ---: | --- |
| Chat Completions | 43 | 逐条通过 |
| Responses | 24 | 逐条通过 |
| Anthropic Messages | 22 | 逐条通过 |
| Gemini `streamGenerateContent` | 3 | 逐条通过 |

[程序级测试](../crates/pi-runtime/tests/host.rs)读取产品的协议表，将各端点的主机替换为回环测试服务，保留请求路径。每次启动真实二进制，检查认证头、模型输入和工具结果，要求宿主恰好执行一次工具，模型在第二次请求后正常完成。该测试不涉及真实厂商账号。

额外覆盖 Gemini 的有 ID 和无 ID 并行函数、签名顺序、尾部空块、来源索引、阻止或截断时不执行工具，套餐配额错误后停止，网关凭据不用于独立搜索，以及厂商用量和实际来源记录分开保存。Gemini 的真实模型、各厂商区域、套餐与账号权限需要单独实测。

## 真实网关及本地模型

| 场景 | 结果 |
| --- | --- |
| Magpie 0.1.7041 的 `/v1/models` | 当次读取 42 个模型。33 个可由目录选择协议，另 9 个路由组和自动路由需显式 `api`。该数字随用户启用的模型而变 |
| OpenCode Go 的 DeepSeek V4.1 Flash | 工具回合通过。原生搜索未取得服务端执行证据。见[分层对照](deepseek-search.md) |
| Claude Haiku 5.5，经 Messages | 工具回合通过。搜索与工具共用测试返回 9 条带 URL 的来源，宿主匹配一次原始 URL 并回传随机验证码，模型回传正确 |
| GPT-6 Luna，经 Responses | 工具回合通过。同一验证方法返回 12 条带 URL 的来源。使用强制搜索，未设置该线路拒绝的硬上限 |
| Grok 4.7，经 Responses | 发出一次宿主工具调用，续答遇到上游订阅额度限制，未通过完整回合验收 |
| CC Switch 4.0.60 | 核对程序版本和[代理路由](https://github.com/farion1231/cc-switch/blob/v4.0.60/src-tauri/src/proxy/server.rs)。当次应用进程没有监听 TCP，默认健康检查拒绝连接。四种请求路径和两种模型清单通过回环测试。未改变账号或接管设置 |
| Linux arm64 本地 Qwen3 0.6B | 预载模型后只保留回环网络，无外部路由。宿主和模型回传的随机六位数一致 |

以上网关只验证了对应的路由。网关代管凭据，不能据此认证厂商直连或其他套餐。GLM 真实调用暂停。没有启用 OAuth、`agy` 或第三方搜索兜底。

## 构建和复核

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
