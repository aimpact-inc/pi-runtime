# Host RPC

## Startup

The host launches `pi-runtime --mode rpc --host-config /absolute/path/to/config.json` with its own stdin and stdout pipes. The process accepts a single host and session. It never scans working directories for instructions, provider files, credentials or tools. The host controls the storage directory and access to the process.

For authenticated requests, append `--rpc-startup-credential`. The first line on stdout is `{"type":"startup_credential_request","protocol":"rpi","version":1}`. Write the length of the UTF-8 API key as an unsigned four-byte big-endian integer, then the key bytes, with no newline. The accepted length is 1 through 65,536 bytes. The key stays in process memory and is not an RPC command, CLI argument or configuration field. Do not log the stdin stream.

For built-in third-party HTTP search tools (`mode: "tool"`) or an auxiliary model searcher (`mode: "searcher"`), append `--rpc-startup-search-credential`. After any model credential request, stdout emits `{"type":"startup_search_credential_request","protocol":"rpi","version":1}`. Write a four-byte big-endian length prefix (`1..=65,536`) followed by a UTF-8 JSON object mapping slot names (`1..=64` ASCII letters, digits, `_`, `-`) to either a single key string or an array of `1..=16` key strings (`1..=32` slots). Search keys stay in zeroized memory and are checked across all credential-echo redaction boundaries alongside the model key.

The next line is `ready`. Its `route` object reports `access`, `provider`, `plan`, `api`, `model`, `contextWindow` and `maxTokens`. An explicitly anonymous local endpoint skips the credential handshake on all four protocols. Each remaining frame is a single UTF-8 JSON object, at most 4 MiB on input including the newline. A response echoes the request `id` and reports `success` with `data` or a diagnostic `error`. A successful prompt response acknowledges admission. Wait for `agent_settled` for the result.

`ready.build` identifies the executable, and `ready.contractVersion` the commands, events and fields described here. The contract version rises by one with each incompatible change. The older `version` field belongs to the `rpi` framing and changes only when the framing itself changes.

```json
{"type":"ready","version":1,"contractVersion":1,"build":{"version":"0.1.0","target":"aarch64-apple-darwin","commit":"<40 hex digits>","dirty":false}}
```

Pin the archive digest before starting the process. Check the expected package version, target triple, full commit and RPC contract in `ready`, and require `dirty` to be `false`. Tracked changes, staged files and untracked files visible to Git anywhere in the worktree set `dirty` to true. A build without Git metadata reports null for both `commit` and `dirty`. See [local packaging](distribution.md).

For model selection before opening a session, use [discovery](providers.md#选择与发现). `--list-providers` is local. `--list-models --host-config <absolute path>` accepts the startup credential flag and exits after its `models` frame. It does not open a session or send prompts.

For offline request-body inspection before opening a session, run `pi-runtime --mode prepare --host-config /absolute/path/to/config.json` (startup credential flags are rejected). Write one UTF-8 JSON object (at most 4 MiB) to stdin with `message` (or multimodal `content`) and optional `tools`, `appendSystemPrompt`, `constraintSnapshot`, and ordered `history` (`[{"role":"user"|"assistant","text":"..."}]`); unknown fields are rejected. It reuses the exact provider serialization path with no API key, no network I/O, and no session written to disk, prints one `prepared_request` line with `bodySha256` (64 lowercase hex characters) and `bodyBytes`, and exits `0`.

```json
{"type":"prepared_request","protocol":"rpi","version":1,"contractVersion":1,"bodySha256":"<64 lowercase hex>","bodyBytes":1234}
```

### Configuration

| Field | Meaning |
| --- | --- |
| `api` | `openai-completions`, `openai-responses`, `anthropic-messages` or `google-generative-ai`. Required with CC Switch and custom endpoints |
| `provider`, `model` | Explicit provider and endpoint model IDs. For a gateway keep the full ID it supplies |
| `plan` | Optional direct subscription API selection. Use a value from `--list-providers` for that provider, for example `coding` for Z.ai |
| `baseUrl` | Omit to use the preset. For custom APIs provide a Chat or Responses version base, a Messages root before `/v1/messages`, or the Gemini base before `/models`. For gateways use the service root. Use HTTPS for remote APIs. No credentials, query, fragment or redirects |
| `local` | Explicitly permits local HTTP. Local service and gateway presets default to anonymous access only on loopback |
| `allowLanHttp` | `false` by default. Requires `local: true`. Explicitly allows plaintext `http://` to RFC 1918 (`10/8`, `172.16/12`, `192.168/16`), link-local (`169.254/16`, `fe80::/10`), ULA (`fc00::/7`), Tailscale (`100.64/10`, `*.ts.net`), and mDNS (`*.local`) hosts |
| `contextWindow`, `maxTokens` | Positive model context and output limits. Magpie may provide these via discovery. Set `maxTokens` below the context window |
| `temperature` | Optional sampling temperature, 0 through 1 on `anthropic-messages` and 0 through 2 on the other protocols. When it is omitted or `null`, no temperature is sent. A value that would not take effect fails startup. See [temperature](#temperature) |
| `inputModalities` | Optional non-empty array of `"text"` and `"image"`, always including `"text"` (defaults to `["text"]`) |
| `compactAt` | Optional estimated input threshold, capped at the available input window |
| `cacheRetention` | `short` by default, `long` or `none`. See [prompt caching](#prompt-caching) |
| `sessionDir`, `sessionId` | Absolute host state directory and identifier using 1–128 ASCII letters, digits, underscores or hyphens |
| `allowModelChange` | `false` by default. Set it to continue an existing session with another model or endpoint. See [changing the model](#changing-the-model) |
| `systemPrompt`, `skills` | Optional explicit instructions and an array of `{name,content}` entries |
| `thinking`, `thinkingFormat`, `supportsReasoningEffort`, `thinkingLevelMap`, `forceAdaptiveThinking`, `thinkingBudget` | Reasoning controls. Non-`"off"` `thinking` fails closed when effective `supportsReasoningEffort` is `false` and no vendor thinking syntax applies (`deepseek`, `zai`, `qwen`, or `qwen-chat-template` `thinkingFormat`; `deepseek`/`volcengine` default to `deepseek`, `zai`/`zhipu` to `zai`, and `qwen`/`qwen-cn`/`siliconflow`/`siliconflow-cn` to `qwen` when `thinking` is set). `qwen` emits `enable_thinking: true\|false`; `qwen-chat-template` (llama.cpp/vLLM) emits `chat_template_kwargs: {"enable_thinking": bool, "preserve_thinking": true}`. `thinkingLevelMap` maps levels to provider effort strings or `null` (including explicit `"off"` mappings such as `"none"` when `supportsReasoningEffort` is enabled). `forceAdaptiveThinking` (`anthropic-messages` only) uses adaptive thinking + `output_config.effort`; explicit `thinking: "off"` on `anthropic-messages` sends `thinking: {"type":"disabled"}` unless `thinkingLevelMap.off` is `null`. `thinkingBudget` sets a positive reasoning budget on `google-generative-ai` (`thinkingConfig.thinkingBudget`) or `openai-completions` with `qwen`/`qwen-chat-template` (`thinking_budget`); `gemini-2.5*` models also use `thinkingBudget` automatically while Gemini 3+ models use `thinkingLevel` |
| `streamReasoning` | `false` by default. Emits `thinking_delta` updates and preserves non-redacted thinking blocks in projected messages. On Gemini, also sends `thinkingConfig.includeThoughts: true` when thinking is enabled |
| `maxTokensField`, `supportsUsageInStreaming`, `supportsFinishReason`, `requiresReasoningContent`, `reasoningCountsTowardMaxTokens`, `supportsDeveloperRole` | Optional Chat Completions (`openai-completions` only) compatibility overrides. `maxTokensField` accepts `"max_tokens"` or `"max_completion_tokens"` and defaults to `"max_tokens"` for local, gateway, custom, and non-OpenAI/Azure/OpenCode-Go/Groq presets even when thinking is enabled |
| `maxRetries`, `maxTurns`, `timeoutMs`, `streamIdleTimeoutMs` | Transport retry budget (default 2), optional positive model-turn cap per RPC turn (`maxTurns`, settling `failed` with `"turn limit reached (<N>)"` and no pending ops if exceeded), request timeout (`timeoutMs`), and stream byte-silence watchdog (`streamIdleTimeoutMs`, default 300,000 ms). A request that timed out, or whose stream broke off after the provider had reported usage or content, is repeated at most once, because the provider may bill every attempt |
| `semanticIdleTimeoutMs` | Optional positive duration after HTTP response headers. It stops a stream that sends bytes without model progress. Text, reasoning, signatures, tool or search progress, and terminal frames reset this watchdog. Heartbeats and empty frames extend only the byte-silence watchdog. Omit this option to allow silent reasoning within the existing request limits. A semantic timeout follows the existing timeout retry policy. |
| `proxyUrl`, `useSystemProxy`, `caCertPath`, `headers` | Network options. `proxyUrl` (`http://` or `https://`) and `useSystemProxy` (`HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY`) are mutually exclusive; SOCKS5 and PAC proxies are unsupported (no `socks` feature in locked `reqwest`) and fail closed. `caCertPath` is an absolute path to a PEM CA certificate or bundle (max 1 MiB) for self-signed LAN HTTPS. `headers` adds up to 32 custom HTTP headers (e.g. OpenRouter `HTTP-Referer`/`X-Title`) while rejecting auth-override, reserved protocol/hop-by-hop, duplicate case-insensitive names, and values containing the startup credential |
| `tokenLimit` | Per-turn stop threshold for subsequent model and compaction requests. If a prior total is unreported, stop before another request. A single request can exceed its remaining allowance |
| `stopOnToolLoop` | `false` by default. Set to `true` to stop before the next model request when the tool loop guard warns. Calls in the current batch settle first |
| `search` | Optional [provider search contract](search.md) (object or `false` to disable) |

A session belongs to one model, protocol, provider, plan and endpoint. Opening it with another is refused unless the host [declares the change](#changing-the-model). Gemini replies keep their original signed model parts in this session, including the order and optional IDs of parallel function calls. Only client function calls reach the host. A host should keep the state directory private and separate from the document workspace. The runtime locks a single session and stores prompts, results, provider replay material and accounting there. The host owns retention.

### Temperature

`temperature` is sent with every request to the session's model, and `--mode prepare` includes it in the body digest. This covers the requests that summarize history during compaction: they go to the same model, and some servers substitute their own default when the field is missing. An auxiliary [model searcher](search.md) is another model and never receives it. `top_p` has no configuration field.

The runtime never drops the value. It refuses to start, with the reason, in these cases:

- The value is outside the range of the protocol. JSON has no NaN or infinity, and a file that contains one is refused as invalid JSON. Many serializers write them as `null`, which here means that no temperature is set, so check that the value is finite before writing the file.
- `thinking` is on with `anthropic-messages` or `openai-responses`. [Claude](https://platform.claude.com/docs/en/build-with-claude/thinking/reference/configuration#sampling-parameters) and [OpenAI](https://developers.openai.com/api/docs/guides/latest-model?model=gpt-5.4) reject a custom temperature while the model reasons. Chat Completions and Gemini send both.
- The request goes to the DeepSeek API and does not turn thinking off. DeepSeek thinks by default and then [ignores the value without an error](https://api-docs.deepseek.com/guides/thinking_mode). See the table below.
- The model ID names a model whose vendor documents that it rejects or ignores a custom temperature, on any protocol and behind any gateway: Claude 4.7 and later, [Gemini 3.5 and later](https://ai.google.dev/gemini-api/docs/whats-new-gemini-3.6#sampling-parameter-deprecation), Claude and Gemini IDs without a version such as `gemini-flash-latest`, and `gemini-2.5-pro` and `gemini-2.5-flash`, which Google [serves with later models](https://ai.google.dev/gemini-api/docs/changelog).

For DeepSeek, set `thinking` to `"off"` and keep `thinkingLevelMap.off` from being `null`. Some routes need more, because `"off"` alone sends nothing there:

| Route | Also needed |
| --- | --- |
| `anthropic-messages` | Nothing. The request says `thinking: {"type":"disabled"}` |
| `openai-completions` with `provider: "deepseek"` | Nothing. It says the same |
| `openai-completions` through a gateway, OpenRouter or a custom endpoint | `supportsReasoningEffort: true` and `thinkingLevelMap: {"off":"none"}`, which send `reasoning_effort: "none"`. `thinkingFormat: "deepseek"` is not enough: [OpenRouter](https://openrouter.ai/docs/guides/best-practices/reasoning-tokens) documents only `reasoning_effort`, and a gateway can lose `thinking` when it translates the request |
| `openai-responses`, `google-generative-ai` | Not possible, startup is refused |

This applies to every model of `provider: "deepseek"`. On gateways, OpenRouter, OpenCode Go and endpoints without a preset it applies to the IDs `deepseek-flash`, `deepseek-pro`, `deepseek-v4` and later, with any route before and any suffix after them, such as `deepseek/deepseek-flash`. It does not apply to presets of local servers and other vendors, or to IDs of open weights such as `deepseek-ai/DeepSeek-V4-Flash` and `deepseek-r1:8b`: those run outside the DeepSeek API, and nothing documents that they ignore the value.

The model and `thinking` cannot change while the process runs. Reopening a session checks the new configuration in the same way before the session is changed. The temperature is not part of the session's identity, so a host can reopen a session with another value.

Any other model that does not accept a temperature answers with its own error. An OpenAI reasoning model does so unless its effort is `none`, and on `openai-responses` the runtime sends no effort when `thinking` is off, so a model that reasons by default rejects the request.

### Prompt caching

A long task repeats its whole history on every request. Vendors bill the repeated prefix at a reduced price when they find it in their cache. The runtime asks for this in the way each vendor documents.

| Route | What the runtime sends |
| --- | --- |
| `anthropic-messages` | `cache_control` on the last host tool, the system prompt, the newest input and the end of the previous request |
| OpenRouter with an `anthropic/` or `qwen/` model | The same marks, and `x-session-id` |
| `openai-responses` | `prompt_cache_key` |
| Chat Completions on OpenAI, Azure OpenAI, Kimi, Mistral, Fireworks, Together and Volcengine | `prompt_cache_key` |
| Chat Completions on xAI | `x-grok-conv-id` |
| OpenCode Go | `x-session-affinity` |
| Other Chat Completions routes and Gemini | Nothing. DeepSeek, Z.ai, Qwen and Gemini cache repeated prefixes automatically |

The key is a SHA-256 digest of `sessionId`. Keep the same `sessionId` when reopening a conversation.

`long` keeps Claude's cache for one hour instead of five minutes. It applies to `anthropic`, to `anthropic/` models on OpenRouter, and to gateways and custom endpoints using `anthropic-messages`. Elsewhere it equals `short`. Claude bills a one-hour write at 2 times the input price and a five-minute write at 1.25 times. Choose `long` when a person reads and answers between turns, and `short` for unattended tasks. `none` sends no marks or keys. Vendors that cache automatically still do. Summary requests are never marked, because they are not repeated.

A cache entry matches only an identical prefix, in the order tools, system prompt, messages. The host can keep it intact:

- Register the same tools with the same definitions after a restart. Their order does not matter, because the runtime sorts them by name.
- Declare `"variesBySession": true` on a tool that other sessions of the same host define differently or do not have. The runtime sends the declared tools after all other host tools and sorts each group by name, so sessions share a longer prefix. The default is `false`, and the field is never sent to the provider. Changing the declaration reorders the tools, so an existing session pays for its prefix once more. Where the runtime marks the prefix with `cache_control`, the tool mark stays on the last host tool and Claude stores a tool prefix only at that mark. Sessions that each have their own declared tools therefore usually do not share a tool prefix there. A session can still reuse an entry that ended at the last shared tool.
- Keep `systemPrompt`, `skills` and `appendSystemPrompt` constant within a session. Put the date, open files and other changing facts in the prompt message.
- A search limit (`maxSearches` or `maxCalls`) or `required` can change the tool list or tool choice after a search. The following request then pays for part or all of the prefix again.

Check `cacheRead` and `cacheWrite` in `request_usage` to see what the vendor reported.

## Turn lifecycle

1. On a brand-new empty session while idle, optionally call `seed_history` with `{"type":"seed_history","messages":[{"role":"user"|"assistant","text":"..."}]}` to write ordered prior text messages in one transaction. Sessions with any existing message, summary, pending operation, or active turn are rejected.
2. Register authorized tools while idle. Validation covers the whole registration batch. Set `appendSystemPrompt` on the same command if needed.
3. Submit `prompt` with a string `message` (or multimodal `content`), an optional idempotent `requestId` (1–128 non-control characters, advertised by `ready.promptRequestId: true`), and an optional `expectedRequestBodySha256` (64 lowercase hex characters from `--mode prepare`).
   - When `expectedRequestBodySha256` is present, pre-first-request auto-compaction and `steer` injection are suppressed for that prompt. Immediately before network I/O, the runtime hashes the exact encoded HTTP request body bytes; on mismatch it aborts immediately without sending any HTTP request and settles `failed` with `failure.kind: "request_digest_mismatch"`, `retryable: false`, `expectedSha256`, `actualSha256`, and `actualBytes`.
   - The runtime emits ordered events including `message_update` deltas for text, available reasoning summaries and tool parameters. Incomplete parameters are previews. Only `external_tool_request` authorizes the host to consider execution.
   - When `requestId` is supplied, it is committed atomically with the turn and content digest. Replaying the same `requestId` with identical content after the turn settles (including after restart or `discard_turn`) returns `{"accepted":true,"duplicate":true,"turnId":"...","resumed":false,"settled":{"outcome":"...","error":...,"failure":...}}` without starting a new turn or model request. Replaying a `requestId` whose turn is still interrupted fails closed until resolved/resumed via `resume_pending` or `discard_turn`. Reusing a `requestId` with different content fails closed.
4. The host validates arguments and current authorization before execution. On each write, it stores the operation identity and outcome durably with its business mutation. It must retain the outcome for later recovery.
5. During a run, `queue_message` with `deliverAs: "steer"` adds an instruction at a tool boundary. A late instruction is refused or reported as `steering_unapplied`. With `"followUp"`, each item starts a separate turn in FIFO order. Use `cancel_queued` with `entryId` to withdraw it.
6. `abort` and `stop_run` stop dispatch and pause queued work. The host can issue `resume_queue` after resolving any interrupted turn. `compact` requests a summary while idle. `stop` exits the process. EOF cancels active work.

```json
{"id":"config","type":"configure_external_tools","tools":[{"name":"save","description":"Commit a reviewed change","inputSchema":{"type":"object","properties":{"revision":{"type":"integer"}},"required":["revision"],"additionalProperties":false},"timeoutMs":120000}]}
{"id":"start","type":"prompt","message":"Save the approved change."}
```

`external_tool_request` carries `requestId`, `operationId`, `toolCallId`, `toolName`, `arguments` and `argumentsSha256`. The transport request ID expires with its waiter. The model's tool call ID may repeat. The runtime reserves its own operation ID before execution. The digest covers the JSON argument value with object keys sorted recursively. Store both runtime fields verbatim.

### Host constraint snapshots

A host can send a complete versioned constraint set with a `prompt`. Use a positive JavaScript-safe integer for `revision`, strictly greater than the last admitted revision in the session. The entries array accepts up to 32 unique keys of 1–64 ASCII alphanumeric, dot, hyphen or underscore bytes, each with a nonblank string value. The object may occupy at most 4,096 bytes in compact JSON.

```json
{"type":"prompt","requestId":"render-2","message":"Render the report.","constraintSnapshot":{"revision":2,"entries":[{"key":"layout","value":"cobalt"},{"key":"currency","value":"HKD"}]}}
```

Omit `constraintSnapshot` to keep the current revision, or submit a higher revision with `entries: []` to clear it. A queued message cannot update the set. Admission commits the version with the opening prompt. The version survives cancellation, an interrupted turn and reopen. A matching settled request ID can still be replayed after newer revisions are accepted. Changing its snapshot is a request-ID conflict. Entry order is canonicalized by key. `get_messages` returns the original message content. The runtime reads constraints from admitted prompt metadata.

The provider sees a snapshot appended to the user message that supplied it. Each snapshot supersedes all earlier snapshots in that session. Older snapshot projections stay in the cached prefix until compaction. When compaction can shorten the provider prefix by removing earlier snapshot projections, it commits that reduction by itself and preserves every original message. A subsequent compaction can shorten the message history. In a session with snapshots, that compaction keeps the opening input, newest request and latest snapshot intact and builds a deterministic checkpoint from bounded references, recorded tool outcomes and stored search evidence. Free-form text in the compacted segment may be omitted. Ordinary conversation can still mention past values as history. The host decides the meaning of free-form requests and submits an updated set when that meaning changes.

For prepared input in an empty session, give `--mode prepare` the same `constraintSnapshot` as the first RPC prompt. It uses the same projection, so the snapshot participates in the encoded request body digest. Prepare does not load a saved session or its snapshot.

### Parallel tool calls

A model reply can hold several tool calls. By default they run one at a time, in the order the model gave. A tool declared with `"parallel": true` may run beside other parallel tools of the same reply:

- When every call in the reply names a parallel tool, the host receives all the requests without waiting for an answer, up to 64 at a time. Answer them in any order.
- When any call names a tool without that declaration, or `web_search` or `web_read`, the whole reply runs one at a time.

Match progress and results by `requestId`, and store outcomes by `operationId`. `tool_execution_end` follows completion order. The model always sees the results in the order of its calls. Each result is stored when its call ends. Incoming provider arguments are limited to 4 MiB of UTF-8 per tool call, including streamed fragments and complete snapshots. If the limit is exceeded, the response fails without dispatching tools from that response. After a crash or an abort only the unfinished calls are pending. During a parallel batch, `get_messages` stops at the first unresolved result. Later results are already durable and become visible in call order as the gaps close.

`tool_loop_warning` reports a sequence of 20 consecutive settled tool results with either the same fingerprint (`pattern: "repeated"`) or two distinct fingerprints alternating (`pattern: "alternating"`). It includes `turnId` and `count` and fires once as a sequence reaches the threshold. Each fingerprint covers the tool name, recursively key-sorted arguments, error flag and complete model-visible result content. Private details and call IDs are excluded. Counting starts fresh on a new prompt or when a steering message enters the conversation. With `stopOnToolLoop` enabled, the turn settles as `failed` with a local tool loop diagnostic after the current batch. Queued steering for that turn is reported as `steering_unapplied` with its `entryId`.

Declare `parallel` for reads. If one call without `replaySafe` times out or ends without a confirmed outcome, the turn stops, and the other running calls stay pending for reconciliation too.

```json
{"id":3,"type":"external_tool_progress","requestId":"<requestId>","progress":{"rows":10}}
{"id":4,"type":"external_tool_response","requestId":"<requestId>","result":{"content":[{"type":"text","text":"committed"}]}}
```

Use exactly one outcome per reply, either `result`, `error`, or `cancelled: true`. A valid response is accepted once. Late or duplicate replies return `accepted: false`. A successful `result` must include a `content` array. An optional `structuredContent` object is kept for the host and projected to the model as JSON text unless that value is already present in `content`. Keep host-private metadata outside these fields.

The default deadline is 60 seconds. Tool declarations may set `timeoutMs` from 1 through 86,400,000. Treat writes with an unknown outcome as unresolved even after a timeout.

### Input schemas

Arguments are validated by the dialect that the root `$schema` of `inputSchema` names: `https://json-schema.org/draft/2020-12/schema`, or `http://json-schema.org/draft-07/schema`, `draft-06` or `draft-04`. A schema without `$schema` is read as Draft 7. MCP defaults to 2020-12, so a host that forwards an MCP schema without `$schema` adds the 2020-12 URI itself.

Registration refuses what the validator cannot check, instead of ignoring it:

- Any other dialect, and a nested `$schema` that switches between 2020-12 and an older draft.
- References that are not root-local JSON Pointers, reference cycles, `$id`, anchors and dynamic references. No reference is ever fetched.
- Schemas that are too large, too deep or too costly to validate. `unevaluatedProperties` or `unevaluatedItems` on more than about ten nested levels of `allOf`, `anyOf` and the like, all for the same value, is too costly.
- In an undeclared schema, `prefixItems`, `dependentRequired`, `dependentSchemas`, `unevaluatedItems`, `unevaluatedProperties`, `minContains` and `maxContains` require an explicit 2020-12 declaration.

`format` is an annotation in 2020-12 and is checked in the older drafts. For 2020-12 tuples use `prefixItems` for the fixed positions, `items` for the remainder and `unevaluatedItems` to restrict entries left over after applying subschemas. External calls use the original JSON values before authorization and again at execution, including recovery. An integer slot rejects a string such as `"5"`. The host only receives a request for valid arguments, unless the tool declares [`hostValidates`](#arguments-validated-by-the-host).

When a definition or its schema is refused, no tool of the batch is registered and the error names a refused tool, for example `external tool "save": ...`. When several tools are invalid, the order of diagnostics is unspecified.

### Arguments validated by the host

By default an argument object that fails `inputSchema` validation goes back to the model as a tool error. The host may see argument previews and start events, but receives no `external_tool_request` for that call. A host that can repair common mistakes, such as an array sent as a JSON string, can declare `"hostValidates": true`.

```json
{"name":"edit","description":"Edit a file","inputSchema":{"type":"object","properties":{"edits":{"type":"array"}},"required":["edits"]},"hostValidates":true}
```

- After the provider adapter parses the call, the runtime requires a JSON object. Other JSON values produce a tool error without dispatch. A malformed provider frame can fail the turn earlier, for example when Gemini sends non-object `functionCall.args`.
- `external_tool_request.arguments` holds the JSON object the model sent, without conversion, and `argumentsSha256` covers that value. Keep the original digest for `resolve_external_tool`, even after repairing the arguments.
- The host must validate and authorize the final arguments before executing the tool. Answer with `error` if the call cannot be repaired or approved.
- `inputSchema` is still checked at registration and sent to the model. `hostValidates` itself is never sent to the provider.
- Recovery follows the current registration. Declare the field again after a restart, or a pending call that does not match the schema fails when it is reissued.

## Failure reason

`agent_settled` has a `failure` object when `outcome` is `failed`. It is null for every other outcome. A search or tool call that fails goes back to the model as an error result, so it is a failure only if it ends the turn. Choose the next step from this object. `error` is text for people.

```json
{"type":"agent_settled","outcome":"failed","error":"provider HTTP 429 (insufficient_quota)","failure":{"kind":"quota","httpStatus":429,"providerCode":"insufficient_quota","retryable":false}}
```

| Field | Meaning |
| --- | --- |
| `kind` | One of the values below. Treat an unknown value as `other` |
| `httpStatus` | Status of the provider's error response. Absent without such a response, and for an error inside a stream |
| `providerCode` | A provider code of up to 64 ASCII letters, digits, dots, dashes or underscores. Absent for a missing or unsafe value, including one that shares six or more characters in a row with the credential |
| `limit` | The plan limit that is used up, with the fields below. Present only if the provider names it in fields, which today is OpenCode Go on a direct connection (`provider: "opencode-go"`) |
| `retryable` | True if the same request can succeed later. The runtime repeats such a request itself, until `maxRetries` is used up. After a timeout, or a stream that broke off after the provider had begun its work, it repeats once. It does not repeat a request once the host has received part of an answer or a search event, or when `maxSearches` or `tokenLimit` forbids another request |

| `limit` field | Meaning |
| --- | --- |
| `scope` | `account`: every model of this key draws from the limit |
| `window` | `five_hour`, `weekly` or `monthly` |
| `resetAt` | RFC 3339 UTC time of the reset. Absent without `Retry-After` or `retry-after-ms`. It is this computer's clock plus that delay, so two failures in one window can differ by some seconds. Do not compare it for equality |

A limit that the provider describes only in prose has no `limit`. A gateway can use another account for each request, so its failures have none either.

| `kind` | Cause |
| --- | --- |
| `auth` | The provider rejected the key, or the key has no permission |
| `quota` | The balance, plan or spend limit is used up |
| `rate_limit` | Too many requests for now |
| `model_not_found` | The model does not exist, or the account cannot use it |
| `context_overflow` | The input does not fit. The runtime already tried one compaction where the history allowed it |
| `request_digest_mismatch` | The encoded first HTTP request body did not match `expectedRequestBodySha256`; no network request was sent. `failure` also reports `expectedSha256`, `actualSha256`, and `actualBytes` |
| `connection` | No connection, or the response ended before its final event |
| `timeout` | No complete response in time |
| `other` | Everything else, including a failed TLS verification and failures that no model request caused |

The kind comes from error codes, finish reasons and HTTP status, never from the wording of a message. A cause that the provider only describes in prose stays `other`. For example, Anthropic reports an input that is too long as a plain `invalid_request_error`.

Some providers use one code for several causes:

- Gemini reports a used-up daily quota as `RESOURCE_EXHAUSTED`, like any other limit, so it appears as `rate_limit`.
- Anthropic answers `not_found_error` for an unknown path too. A wrong `baseUrl` can therefore appear as `model_not_found`.
- Z.ai code 1313 restricts the account under its fair-use policy. It appears as `quota`.

When compaction cannot recover an overflow, the turn keeps `kind: "context_overflow"` and the original provider status and code. `error` explains why compression failed, and `compaction_end` reports the summary error separately. The last committed history stays available. For manual compaction or a proactive summary below the input limit, a failed summary has its own failure kind.

## Restart and write reconciliation

Reopen the same session and register the current authorized tools. Check `ready.pendingOperations` or call `get_pending_operations`. Several operations can be pending after [parallel calls](#parallel-tool-calls). Resolve them one by one, in any order. Resuming then issues the ones not yet run one at a time. Bind each receipt to the original operation ID, tool name and argument digest. Do not infer success from a missing record.

```json
{"id":5,"type":"resolve_external_tool","operationId":"<operationId>","toolName":"save","argumentsSha256":"<argumentsSha256>","status":"completed","result":{"content":[{"type":"text","text":"committed"}]}}
{"id":6,"type":"resume_pending"}
```

| Host evidence | Action |
| --- | --- |
| `completed` | Commit the returned result once. A subsequent resume uses it without dispatching the write |
| `running` or `unknown` | Keep the operation pending. Another prompt and a dependent continuation stay blocked |
| `notExecuted` | The host affirmatively confirms that execution did not occur. A resume may reissue the authorized operation with the same operation ID and a fresh request ID |
| `replaySafe` | Permitted only for tools declared `replaySafe: true` before the original call and again at recovery |

Only operations with `dispatched: true` need evidence from the host. Use `resume_pending` for the others. Register only the tools the host actually authorizes. The runtime records which tools were offered on each model request, including changes when the search budget runs out.

| Undispatched call | On resume |
| --- | --- |
| To a tool the model was given | Issued to the host. If the host has not registered the tool again, the turn fails and the call stays pending. Register the tool and resume |
| To a name the model invented, including a reserved or malformed one | Answered with `Tool <name> not found` or the empty-name error, as in an uninterrupted run. It is never issued, even if a tool of that name is registered later. `notExecuted` is also accepted, without a registered tool |

Sessions saved by an earlier runtime lack the offered tool list. Malformed names are rejected locally. Reserved searches still require the original search grant. Acknowledging an undispatched legacy search with `notExecuted` grants no permission. An unknown but valid host tool name remains pending until reauthorized. If the host knows that the tool never existed, it can register a stand-in that only returns an `error`.

The host must implement idempotency in its own system. The runtime cannot atomically commit a mutation made in a separate application. A missing or unverifiable receipt must stop automatic execution.

Reserved searches follow a separate rule. A paid read can finish while the runtime is offline. The runtime records the reservation before dispatch and will never replay it automatically. Use `resume_pending` with the same search grant and limit. `resolve_external_tool` cannot replace a reserved search with an invented result. A changed grant is allowed on a new turn. Interrupted searches keep their request ID and unknown usage. A hard limit with unresolved usage stops further capped requests. If the host reports multiple searches on a single grant, the turn fails. The runtime records the overrun and closes the remaining undispatched operations in that batch as errors. Restarting cannot authorize those writes.

## Changing the model

Stop the process, then reopen the same `sessionId` with the new model settings and `"allowModelChange": true`. The new model sees the earlier messages, tool calls and tool results. `ready.modelChanged` is true when this start changed the model. The session now belongs to the new model, and later starts need no declaration. While the field stays set, every start may change the model, so set it only when the user asked for one. Changing `thinking` alone never needed it.

The change is refused, and the session keeps its model, in two cases:

- Tool operations are pending. Reopen with the previous model and [resolve them](#restart-and-write-reconciliation).
- A turn is unfinished after a crash or a paused search. Reopen with the previous model and send `resume_pending`. A turn that ended with `failed` and left no pending operations, such as one stopped by `quota`, does not block the change.

The stored messages stay as they are, and `get_messages` returns them unchanged. Requests to the new model differ from them:

- Signatures, encrypted or redacted reasoning and search replay data of the previous model are left out. This also applies after changing back. Readable reasoning is only sent as `reasoning_content`, to Chat Completions endpoints that ask for it.
- Earlier tool calls and the recorded outcomes in summaries carry new IDs. If a new call uses one of those IDs, its own ID takes precedence. The earlier call and its result are remapped together.
- The earlier model's answer stays. Provider search results and replay fields stay out of requests to the new endpoint, including summary requests. The host can still read sources and citations in `get_messages`.
- Images are replaced with a note when `inputModalities` has no `image`, including in a follow-up queued before the first prompt. Earlier tool results sent to Gemini also use that note.

When the history exceeds the new model's input window, the next `prompt` compacts it first. A history larger than the window takes several summaries, each with its own `compaction_start`, `compaction_end` and usage. The estimate reserves space for instructions, JSON escaping and request framing. If one complete group of calls and results is too large, the summary request contains its beginning and end with the omitted byte count. The original goal, the latest user request and steering input are never summarized. When these or the summary itself cannot fit, the turn fails with `context_overflow`.

The new model has no cached prefix, so its first request pays for the whole history.

## Search outcome

Every `agent_settled` frame includes a `search` object. Read it together with the turn outcome and [search events](search.md#evidence).

```json
{"enabled":true,"executed":true,"sourceCount":0}
```

This example describes a completed search without structured results. `enabled` reflects the session setting after applying a zero cap. `executed` records execution evidence, including a provider-reported overrun on a failed turn. A provider that reports a search after its grant is exhausted stops the turn before dependent host calls can run. `sourceCount` counts records, including repeats, missing URLs and unverified Magpie results. It does not count verified citations.

A client-side `search_completed` event is published after the tool result is committed to the session. A cancelled or failed client search ends with `search_failed` and can be paired with its start using `attemptId` and `callId`. MCP initialization and tool discovery consume a reservation but contribute no observed query. If they fail, search usage stays unknown.

The live list is at `search_sources.data.sources`. For Magpie, read the same list from the `web_search` tool result at `get_messages.data.messages[].details.search.sources` after restart. A compacted group preserves its records at `messages[].sources` on the summary. Match the attempt and call IDs to the original search. A result can have the following fields.

```json
{
  "provenance": "magpieMcpText",
  "verified": false,
  "route": "gateway",
  "provider": "codex",
  "attemptId": "<attemptId>",
  "callId": "<callId>",
  "query": "Rust 1.85.0 release",
  "title": "Announcing Rust 1.85.0 and Rust 2024 | Rust Blog",
  "url": "https://blog.rust-lang.org/releases/1.85.0/",
  "snippet": null,
  "publishedAt": null
}
```

Show these as gateway search results. Only the separate `search_citations` event carries provider citation positions and matching status. A failed or interrupted call cannot substantiate an answer.

## Usage

`request_usage` identifies a physical attempt by `turnId` and `attemptId`. Missing vendor fields are null. Each cumulative stream update replaces the prior value for that field. Cache and reasoning counters preserve the vendor's inclusion rules. The runtime never adds them blindly to a reported total. `turn_usage` and `get_usage` report each known subtotal and the number of contributing requests with an unknown value. Use `get_state` and `get_messages` to inspect the current session. Current text deltas and history projections exclude private replay signatures.

When the latest HTTP response for an attempt includes recognized non-secret rate-limit or quota headers (`x-ratelimit-*`, `anthropic-ratelimit-*`, `retry-after`, `retry-after-ms`), `request_usage` also includes an optional `rateLimits` object. It is omitted completely when no recognized valid header is present, and it is not persisted into `usage` or `turn_usage` totals. Each window contains only strictly parsed fields actually reported by the vendor:

| Field | Meaning |
| --- | --- |
| `rateLimits.requests` / `tokens` / `inputTokens` / `outputTokens` / `general` | Quota window for the matching header family (`general` holds unscoped `x-ratelimit-{limit,remaining,reset}`) |
| `<window>.limit` / `remaining` | Non-negative integer count parsed strictly from ASCII digits |
| `<window>.resetAt` | Validated RFC 3339 timestamp (or UTC RFC 3339 converted from Unix epoch seconds on `x-ratelimit-reset`) |
| `<window>.resetAfterSeconds` | Relative reset duration in seconds (parsed from Go-style durations such as `1m30s` or `120ms`, or plain non-negative seconds) |
| `rateLimits.retryAfterSeconds` | Retry delay in seconds from `retry-after-ms` or `Retry-After` (delta-seconds or RFC 9110 HTTP-date) |

Unknown, malformed, and credential-bearing headers (such as `authorization`, `set-cookie`, `x-api-key`, or non-numeric quota values) are never copied into `rateLimits`. On retry, the latest HTTP response replaces the previous snapshot so stale headers are not carried forward.

For a search-capable request, `usage.search` identifies its route and transport. `turn_usage.usage.searchActivity` and `get_usage` expose the same evidence by attempt ID after compaction or restart. An in-flight or interrupted request keeps its route and null observation counts.

| Field | Meaning |
| --- | --- |
| `search.protocolProvider` | The requested model protocol adapter. It does not establish who searched |
| `search.executor` | The direct provider, the executor in a host receipt, or the sole successful service identified by Magpie. Null if unknown or mixed |
| `search.observedCalls` | Distinct search operations observed in the model stream or a runtime tool invocation. A single operation can contain several queries |
| `search.reportedSearches` | Search count explicitly supplied in usage or a host receipt. Missing stays null |
| `searchAttempts` | [DeepSeek Messages](https://api-docs.deepseek.com/zh-cn/guides/anthropic_api/) `web_search_requests`, which can include refusals, failed searches and empty results. On this route `searches` uses `tool_search`, the count with nonempty results |
| `searchDispatches` | Per-turn client-side search reservations, including interrupted attempts. This counter enforces Magpie `maxCalls` |
| `gatewaySearchRequests` | Per-turn subtotal of exactly correlated upstream request rows, including failed requests. A missing or incomplete ledger contributes an unknown request |
| `search.upstreamRequests` | Individual gateway rows with provider and HTTP status. Model rows can include `model` and Magpie's `ledgerTokens`. `costUsd` appears only for priced rows. These numbers are separate from the primary model totals |

For local Magpie, the runtime sends a fresh attempt ID as `X-Magpie-Session` and queries the same origin's [request ledger](https://github.com/yetone/magpie/blob/v0.1.7041/internal/usage/ledger.go). Only exact session matches for `web_search` count. Tool wrappers, client reports, log imports and unrelated calls are excluded. A missing, partial or inaccessible ledger leaves attribution unknown. No account, credential label, query text or ledger error is copied into usage. One MCP call, one upstream request, one billable query and one returned URL are distinct units.
