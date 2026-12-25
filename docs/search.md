# Provider search

The host turns search on for a session in its explicit configuration. Without `search` (or with `"search": false`), the runtime does not register search tools. The provider ID is a declaration, never a guess based on a URL. Choose the native tool when supported. Require an explicit reason and a credential grant before selecting a same-vendor independent endpoint. A timeout, authentication error, quota response, empty result or model decision never changes a fixed route; only an explicit `tool` candidate pool (`providers` with `strategy: "order" | "random"`) applies cooldowns and fails over across configured providers.

## Native-first selection

Use a single policy for API presets and local models. The host can keep the same model connection and authorize the [local Magpie web search MCP server](https://github.com/yetone/magpie/blob/v0.1.7041/internal/gateway/search_mcp.go) as the alternative.

```json
{
  "search": {
    "mode": "auto",
    "fallback": {"type": "magpie", "maxCalls": 1}
  }
}
```

* A preset with a registered `nativeSearch` adapter uses it. Native requirements such as a Z.ai engine still apply. A preset without an adapter uses the authorized fallback and reports `reason: "noNativeAdapter"`. This describes runtime coverage. It makes no claim about other versions of the vendor API.
* A model gateway can route the same model name to different services. To request its upstream tool, declare the protocol with `search.provider`. To authorize a fallback for a route already checked by the host, set `independentReason` to `notSupported` or `incompatibleWithHostTools`. Custom endpoints also need explicit evidence of missing support before delegation. See [the OpenCode Go example](providers.md#magpie).
* With no suitable route, startup fails. A response without a search, an empty result, HTTP 401 or 429, a timeout and a refused limit all leave the selected route unchanged. The runtime never calls both the native service and a fallback for the same prompt.

### Magpie

The MCP origin defaults to `http://127.0.0.1:3425`. Set `fallback.baseUrl` to another loopback origin if necessary. This setting is separate from the model connection. The runtime negotiates MCP, lists tools and calls `web_search` with only `query` at `/mcp/magpie/web-search`. It forwards no model key, proxy settings, conversation ID, tool history or attachments. A query can contain sensitive text chosen by the model. Authorize Magpie only if its configured upstream services may see the query.

Magpie decides which search APIs or models it contacts. [Multiple APIs and retries](https://github.com/yetone/magpie/blob/v0.1.7041/internal/gateway/search_api.go) are possible. `fallback.maxCalls` caps runtime dispatches to MCP per turn. Magpie's `count` controls result count. Neither controls upstream billable searches. `maxSearches: 1` on a delegated Magpie route fails before inference. Use an enforceable native endpoint or the single-call host contract for a hard cap. `maxSearches: 0` always hides search tools.

Magpie 0.1.7041 returns text. The model receives the original text as `untrustedWebData`. The host receives structured titles and links from two Magpie formats, the [numbered result headings](https://github.com/yetone/magpie/blob/v0.1.7041/internal/gateway/search_api.go#L452-L466) and the [final Sources list](https://github.com/yetone/magpie/blob/v0.1.7041/internal/gateway/search.go#L1342-L1372). The parser preserves order and exact addresses, including query strings and fragments. It excludes prose, snippet links and invalid or credential-bearing URLs. If neither format matches, the source array stays empty.

Each extracted record carries `route: "gateway"`, `provenance: "magpieMcpText"` and `verified: false`. The provider comes from the correlated ledger and can be null. Snippets and publication dates stay null. The runtime generates no citation spans from these records. A matching link in the final answer does not change their status.

### Third-party HTTP search tools and pools

Select `mode: "tool"` (or `mode: "auto"` with `fallback: {"type": "tool", ...}`) to run built-in HTTP search adapters using credentials delivered via `--rpc-startup-search-credential` (never read from environment variables or stored in JSON config).

Supported providers: `tavily`, `exa`, `firecrawl` (`/v2/search`), `parallel` (`/v1/search`), `perplexity` (`/search`), `tinyfish` (key optional), `brave` (`/res/v1/web/search`), and `searxng` (explicit `endpoint` required, key optional). Optional model-facing `web_search` filter arguments are `count` (`1..=20`, default `6`), `allowedDomains`, `blockedDomains`, and `recencyDays`. Results strip common inline HTML highlight tags, clip snippets to 1,500 UTF-8 bytes, and disable HTTP redirects so API keys never cross origins.

Single fixed provider (never fails over across providers; multi-key arrays in the credential slot still rotate on key refusal/rate limit):

```json
{
  "search": {
    "mode": "auto",
    "fallback": {
      "type": "tool",
      "provider": "tavily",
      "count": 6
    }
  }
}
```

Explicit candidate pool with cooldown failover (`strategy: "order"` or sticky `"random"`):

```json
{
  "search": {
    "mode": "tool",
    "tool": {
      "strategy": "random",
      "providers": [
        {"provider": "tavily"},
        {"provider": "exa"},
        {"provider": "searxng", "endpoint": "http://127.0.0.1:8080/search"}
      ]
    }
  }
}
```

* Transient failures (`408`, `502`, `503`, `504`, or request timeout) retry once (`250ms`) on the same key before failing over in pool mode.
* `429` cools down the key/provider for `Retry-After` seconds (`1..=3600`, default `60s`). `401`, `402`, `403`, Tavily `432`/`433`, and pool `5xx` responses cool down for `15m`.
* Every upstream attempt is recorded in `search.upstreamRequests` (`provider`, `status`). When all candidates are cooling down, `web_search` fails immediately without network traffic.

### API-key auxiliary model searcher

Select `mode: "searcher"` (or `mode: "auto"` with `fallback: {"type": "searcher", ...}`) to borrow a separate direct API preset with `nativeSearch` (such as `openai` Responses, `anthropic` Messages, `google` Gemini, `deepseek`, `xai`, `perplexity`, `zai`, or `qwen`). Deliver its key in the `"searcher"` slot (or custom `credential` slot) via `--rpc-startup-search-credential`.

```json
{
  "search": {
    "mode": "auto",
    "fallback": {
      "type": "searcher",
      "provider": "openai",
      "model": "gpt-4.1-mini"
    }
  }
}
```

The searcher runs a single-turn request without host tools, reuses the runtime's native `Collector`, fails closed if the model answers without executing a web search, strips private replay/encrypted blocks before returning `{summary, sources}` to the primary model, and records searcher token usage under `search.upstreamRequests[].ledgerTokens` separately from primary model totals. Positive `maxSearches` is allowed only on protocols supporting hard native caps (`openai` Responses, `anthropic`/`deepseek` Messages); use `searcher.maxCalls` to cap dispatches on other protocols.

### Host search

Select `"fallback": {"type": "host"}` in auto mode. Use a host that can enforce one upstream search per authorized operation. The runtime owns the reserved `web_search` schema. Leave it out of `configure_external_tools`. Alongside required `query` (`1..=10000` characters), `web_search` exposes the optional filter parameters `count` (`1..=20`), `allowedDomains` (up to 20 strings), `blockedDomains` (up to 20 strings) and `recencyDays` (`1..=3650`), with `additionalProperties: false`. Invalid arguments fail schema validation before dispatching to the host. The host receives an `external_tool_request` with `toolName: "web_search"`, the validated `arguments` unchanged (including any filter parameters), `operationId` and `search: {"route":"host","maxSearches":1}`. Return the actual provider and one search using the ordinary tool response.

```json
{
  "type": "external_tool_response",
  "requestId": "<requestId>",
  "result": {
    "content": [],
    "structuredContent": {
      "provider": "Exa",
      "searches": 1,
      "sources": [{"url":"https://example.org/report","title":"Example report","snippet":"Public excerpt"}]
    }
  }
}
```

Each source can include `url`, `title`, `snippet` and `publishedAt`. Return an empty list for a successful search without matches. Return an explicit tool error when the host cannot meet the grant. A missing executor or an invalid count cannot confirm execution. A host that reports multiple searches on one grant fails the turn. A process cannot undo calls already made by a service.

## Native tools

Set `search.provider` to the route's `nativeSearch` value from `--list-providers`. Region and plan IDs can share an adapter. For Magpie or CC Switch the host declares the upstream search contract explicitly. The request still goes only to the configured gateway. Its own upstream routing and search policies remain under its operator's control. Verify those policies before sharing queries.

Tool support depends on the endpoint, model and account. Unlisted combinations fail before a search request. A tool declaration does not prove that the service performed a search.

| Provider | Protocol and tool | Controls |
| --- | --- | --- |
| `openai` | [Responses](https://developers.openai.com/api/docs/guides/tools-web-search) with `web_search` and `web_search_call.action.sources` | `required` selects the tool for the initial search. A cap uses the built-in tool-call limit |
| `anthropic` | [Messages search](https://platform.claude.com/docs/en/agents-and-tools/tool-use/web-search-tool) with `web_search_20250305` | `maxSearches` sets `max_uses`. `readPages` enables [Web Fetch](https://platform.claude.com/docs/en/agents-and-tools/tool-use/web-fetch-tool). Forced search is unavailable |
| `deepseek` | [Chat and Responses](https://api-docs.deepseek.com/guides/web_tools/) use `deepseek_web_search`. [Messages](https://api-docs.deepseek.com/guides/anthropic_api/) uses `web_search_20250305` for search only | `readPages` adds the native reading tool. Messages page reading requires a turn without host tools. Only search-only Messages supports a positive cap. Forced search is unavailable |
| `zai` | [Chat Completions](https://docs.z.ai/api-reference/llm/chat-completion) with `web_search` | Set `engine` explicitly for this endpoint. `required` asks for search and the runtime checks for evidence. A positive hard limit is unavailable |
| `google` | [Gemini Developer API](https://aistudio.google.com/docs/google-search?generate-content=true) with `googleSearch` and optional `urlContext` | [Mixed tools](https://aistudio.google.com/docs/tool-combination?generate-content=true) request server-side invocation parts. Grounding may omit billable intermediate searches. No forced search or positive cap |
| `azure-openai` | [Azure OpenAI v1 Responses](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/web-search) | Collect action sources and separate reported request counts |
| `xai` | [Grok Responses](https://docs.grok.com/developers/tools/web-search) | Request encrypted reasoning, retain the server tool sequence and [response-wide citations](https://docs.grok.com/developers/tools/citations) |
| `moonshot` | [Kimi Responses](https://platform.kimi.ai/docs/api/responses.md) | Request action sources. Do not force a tool or request OpenAI reasoning fields |
| `minimax` | [MiniMax Messages or Responses](https://platform.minimax.io/docs/guides/server-tools) | Prefer Messages for structured search results |
| `qwen` | [Model Studio Responses](https://www.alibabacloud.com/help/en/model-studio/web-search) or [Chat](https://help.aliyun.com/zh/model-studio/web-search/) | Prefer Responses for sources. Chat can report search usage alone |
| `volcengine` | [Ark Responses](https://console.volcengine.com/ark/region%3Acn-beijing/docs/web-search) | Request the Doubao source. Citations without a matching source remain unverified |
| `qianfan` | [Baidu Qianfan Chat](https://cloud.baidu.com/doc/qianfan-api/s/wmwbl48n4) | Select `auto` or `required` on endpoints supporting `web_search_options`. A count alone cannot verify a link |
| `tokenhub` | [Tencent TokenHub Chat or Responses](https://cloud.tencent.com/document/product/1823/132358) | Requires an entitled endpoint. Streaming Chat may report usage without sources |
| `openrouter` | [OpenRouter Chat](https://openrouter.ai/docs/guides/features/plugins/web-search) | Explicit `engine=native` only. The runtime never requests automatic external search selection |
| `perplexity` | [Perplexity Agent Responses](https://docs.perplexity.ai/docs/agent-api/tools/web-search) | Read `search_results` items and the vendor's invocation count separately |

Unless specified above, positive hard caps, forced searches and separate page reading are unavailable. The host must reject links lacking matching source evidence even if the model returned an answer. The [provider checks](provider-verification.md) identify which routes were tested with a live service.

This example requests one required search and allows at most two built-in calls on an OpenAI Responses endpoint that supports `max_tool_calls`.

```json
{"search":{"provider":"openai","mode":"native","required":true,"maxSearches":2}}
```

The hard cap is per turn. A gateway can accept `max_tool_calls` or `max_uses` and still perform several upstream searches. Magpie and CC Switch model routes reject positive native caps before contacting the gateway. A supported direct API receives the remaining allowance. If it reports more searches than granted, the runtime records the count and stops before dispatching dependent tools. Missing usage can prevent further capped requests. A token threshold is a separate control.

## Independent endpoints

The `independent` and `codingPlan` modes remain separate, explicit choices for the same vendor. Gateway profiles cannot forward a gateway key to these services. A selected subscription API must never fall through to pay-as-you-go search.

Use this route only when the host has established that the built-in tool is unavailable or incompatible with the task's host tools. Specify `independentReason` as `notSupported` or `incompatibleWithHostTools`. Independent tools require Chat Completions, `shareCredential: true` and a credential delivered at startup. Anonymous local gateways can use native search but cannot forward a key to an independent endpoint. The configured search origin must be identical to the model origin. The example grants use of the same API key for DeepSeek's [Search and Fetch](https://api-docs.deepseek.com/guides/search/) endpoints.

```json
{
  "search": {
    "provider":"deepseek",
    "mode":"independent",
    "independentReason":"incompatibleWithHostTools",
    "shareCredential":true,
    "endpoint":"https://api.deepseek.com/v1/tools/search",
    "readPages":true,
    "readEndpoint":"https://api.deepseek.com/v1/tools/fetch",
    "maxSearches":3
  }
}
```

Z.ai's [standalone Search API](https://docs.z.ai/api-reference/tools/web-search) uses `mode: "independent"`. For a separately entitled [Coding Plan MCP service](https://docs.z.ai/devpack/mcp/search-mcp-server), choose `mode: "codingPlan"` and supply the official MCP endpoint and optional [reader endpoint](https://docs.z.ai/devpack/mcp/reader-mcp-server). The SDK checks the declared service's tool list. A normal API account does not establish access to a subscription endpoint.

The host profile registers `web_search` with a `query` parameter and, when allowed, `web_read` with a `url` parameter. Only the vendor service retrieves page content. Do not treat snippets as full page reads.

## Evidence

`ready.searchRoute` gives the selected route, transport, gateway, protocol provider, reason and applicable limits. Direct vendor search uses `native`, `independent` or `codingPlan`. Server tools requested through Magpie or CC Switch use `gateway` with transport `model`. The separate Magpie server uses `gateway` with transport `mcp`. A host callback uses `host` with transport `rpc`. A configured protocol provider identifies the wire format. Display the executor from [request usage](rpc.md#usage) only when available.

Consume `search_started`, `search_sources`, `search_completed`, `search_failed` and `search_citations` events. Correlate requests by turn, attempt and call. A configured tool is not proof of execution. A completed call can yield zero results. On the Responses protocol a search call must itself reach `completed`. If only the assistant finishes, the runtime emits `search_failed` for the unfinished call and leaves its unreported usage unknown. See the [turn summary](rpc.md#search-outcome) and [tested combinations](verification.md#模型与搜索).

Use `provenance` to identify where a source came from. `providerResponse` identifies provider-protocol evidence, including responses via a model gateway. `hostReceipt` identifies a host-supplied search result. `magpieMcpText` identifies a result extracted from gateway text. `searchTool` identifies a structured result returned by a built-in HTTP search tool adapter. `searcherModel` identifies a structured source collected from an auxiliary API-key model searcher (alongside `searcherModel: "<provider>/<model>"`). Use the route and executor fields separately to identify the service.

Sources include the route, attempt ID, provider when established, call ID, query when available, URL, title, snippet, publication date and runtime retrieval time. One query is reported in `query`. A batch uses `queries` in provider order and leaves `query` null. See the [DeepSeek relay and replay checks](deepseek-search.md). Missing attributes stay null. Body offsets and block positions retain their provider semantics. An unmatched citation must not be presented as verified. A URL in free text does not establish a verified citation. The host owns final display and review.

Gemini grounding offsets have `unit: "utf8Bytes"` and refer to the original part. Use the supplied chunk indices for attribution. The optional `search_entry_point` event and saved `searchEntryPoint` hold provider-supplied content subject to Google's display requirements. Treat this content as untrusted and isolate it from application scripts.

Signed DeepSeek tool history and Anthropic search blocks are stored for replay to the bound model. Their private fields do not enter the source projection. Compaction keeps the corresponding message groups intact.

These routes have different controls. A provider documentation link or a loopback fixture is not a live model or plan qualification.
