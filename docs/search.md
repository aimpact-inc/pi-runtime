# Provider search

The host turns search on for a session in its explicit configuration. Without `search`, the runtime does not register search tools. The provider ID is a declaration, never a guess based on a URL. Choose the native tool when supported. Require an explicit reason and a credential grant before selecting a same-vendor independent endpoint. A timeout, authentication error, quota response, empty result or model decision never changes routes.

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

A gateway may reject `max_tool_calls` even when it supports search. The runtime reports the error and preserves the requested limit. It never resubmits a rejected request with the limit removed. Setting `maxSearches` to zero disables exposure. A positive hard limit must be enforceable before making a request. Search attempts with missing usage can leave the remaining allowance unknown. The runtime refuses another limited search in that case. The host may supply a token stop threshold separately.

## Independent endpoints

Gateway profiles reject all independent search. The host cannot forward a gateway key to a search endpoint. A selected subscription API must never fall through to pay-as-you-go search.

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

Consume `search_started`, `search_sources`, `search_completed`, `search_failed` and `search_citations` events. Correlate requests by turn, attempt and call. A configured tool is not proof of execution. A completed call can yield zero results. On the Responses protocol a search call must itself reach `completed`. If only the assistant finishes, the runtime emits `search_failed` for the unfinished call and leaves its unreported usage unknown. See the [turn summary](rpc.md#search-outcome) and [tested combinations](verification.md#模型与搜索).

Sources include the provider, call ID, query when available, URL, title, snippet, publication date and runtime retrieval time. One query is reported in `query`. A batch uses `queries` in provider order and leaves `query` null. See the [DeepSeek relay and replay checks](deepseek-search.md). Missing attributes stay null. Body offsets and block positions retain their provider semantics. An unmatched citation must not be presented as verified. Plain text URLs are not evidence. The host owns final display and review.

Gemini grounding offsets have `unit: "utf8Bytes"` and refer to the original part. Use the supplied chunk indices for attribution. The optional `search_entry_point` event and saved `searchEntryPoint` hold provider-supplied content subject to Google's display requirements. Treat this content as untrusted and isolate it from application scripts.

Signed DeepSeek tool history and Anthropic search blocks are stored for replay to the bound model. Their private fields do not enter the source projection. Compaction keeps the corresponding message groups intact.

These routes have different controls. A provider documentation link or a loopback fixture is not a live model or plan qualification.
