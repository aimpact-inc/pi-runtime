# pi-runtime

A Rust agent process for applications that own their tools and credentials. It streams model replies over JSON Lines, asks the host to execute tools, and records the outcome in a session directory chosen by the host. An application can use the same executable with a local inference server or a provider API.

The executable has no terminal UI, dynamic plugin loader, shell tools, account login or model weights. Search is off by default (or explicitly `"search": false`). The host can [prefer native search and authorize third-party HTTP search tools, a cooldown pool, an API-key auxiliary model searcher, a local Magpie gateway, or a host tool](docs/search.md#native-first-selection) when the endpoint lacks a compatible native tool. Fixed providers never change routes on errors; only an explicit candidate pool fails over across providers with cooldowns.

## Pick a provider

`pi-runtime --list-providers` prints the built-in endpoints without contacting a server. A provider with a subscription API key, including Z.ai Coding Plan, uses the API path. For a local reverse proxy, choose `magpie` or `cc-switch` and keep sign-in in the proxy.

```sh
cargo build --locked --release -p pi-runtime
target/release/pi-runtime --list-providers
printf '%s\n' '{"provider":"magpie"}' >catalog.json
target/release/pi-runtime --list-models --host-config "$PWD/catalog.json"
```

To make a real tool request, choose a model ID returned by the running gateway. This can consume the selected account's quota.

```sh
python3 examples/local_tool.py --provider magpie --model "$MODEL_ID"
```

See [API keys, plans and gateways](docs/providers.md) for CC Switch, Gemini, authenticated APIs and model selection. [Verification results](docs/provider-verification.md) distinguish simulated protocol checks from live service access.

## Try a local model

Build with stable Rust and a C compiler. The binary uses rustls (TLS 1.3 and TLS 1.2) with the operating system certificate store through rustls-native-certs.

```sh
cargo build --locked --release -p pi-runtime
python3 examples/local_tool.py
```

The [example host](examples/local_tool.py) expects a tool-capable local Chat Completions server at `http://127.0.0.1:11434/v1` with `qwen3:0.6b` available. Use `--url` and `--model` to select another server. The host creates a fresh directory and a random inventory count. It checks that the model calls the registered tool once and streams the corresponding result.

## Launch from an application

Write a configuration file with an absolute session directory. Adjust the URL and model limits to match the selected endpoint.

```json
{
  "provider": "local",
  "api": "openai-completions",
  "local": true,
  "baseUrl": "http://127.0.0.1:11434/v1",
  "model": "qwen3:0.6b",
  "contextWindow": 4096,
  "maxTokens": 1024,
  "sessionDir": "/absolute/path/to/host-state",
  "sessionId": "example"
}
```

```sh
target/release/pi-runtime --mode rpc --host-config /absolute/path/to/config.json
```

Wait for the `ready` frame. Then send one command per line on stdin. Keep stdin open until the turn settles.

```json
{"type":"prompt","id":1,"message":"Reply in one sentence."}
```

For an API key, add `--rpc-startup-credential` and use the [private stdin handshake](docs/rpc.md#startup). Keep credentials out of the JSON configuration. Shut down with `{"type":"stop","id":2}`.

## Scope and verification

| Module | Responsibility |
| --- | --- |
| [src/](src) | Host RPC, tool receipts, SQLite session state, compaction, search, and usage |
| [src/agent/](src/agent) | Provider-neutral agent loop, tool validation and ordered events |
| [src/ai/](src/ai) | Streaming Chat Completions, Responses, Anthropic Messages and Gemini adapters |

See [RPC and recovery](docs/rpc.md), [local packaging and verification](docs/distribution.md), [search capabilities](docs/search.md), the [product requirements](docs/prd.md), [initial acceptance record](docs/verification.md) and [source history](UPSTREAM.md). Run the offline checks locally with `cargo test --locked`. They use loopback providers and do not require an account. Passing the fixtures does not certify a live endpoint or plan.

## License

New contributions are licensed under [Apache-2.0](LICENSE). The imported portions retain their [MIT terms](LICENSES/MIT.txt). The Cargo expression `Apache-2.0 AND MIT` reflects both sets of notices in mixed-source packages. Keep the [NOTICE](NOTICE), [upstream notice](LICENSES/NOTICE-upstream.txt) and both license texts with distributions.
