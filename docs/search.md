# Provider search

The host turns search on for a session in its explicit configuration. Without `search`, the runtime does not register search tools. The provider ID is a declaration, never a guess based on a URL. Choose the native tool when supported. Require an explicit reason and a credential grant before selecting a same-vendor independent endpoint. A timeout, authentication error, quota response, empty result or model decision never changes routes.

## Native tools

Set `provider` on the model and inside `search` to the same value. The host must choose an endpoint and model entitled to that tool. Only the corresponding native protocol is accepted.

| Provider | Protocol and tool | Controls |
| --- | --- | --- |
| `openai` | [Responses](https://developers.openai.com/api/docs/guides/tools-web-search) with `web_search` and `web_search_call.action.sources` | `required` selects the tool for the initial search. A cap uses the built-in tool-call limit |
| `anthropic` | [Messages search](https://platform.claude.com/docs/en/agents-and-tools/tool-use/web-search-tool) with `web_search_20250305` | `maxSearches` sets `max_uses`. `readPages` enables [Web Fetch](https://platform.claude.com/docs/en/agents-and-tools/tool-use/web-fetch-tool). Forced search is unavailable |
| `deepseek` | [Chat Completions](https://api-docs.deepseek.com/guides/web_tools/) with `deepseek_web_search` | `readPages` enables `deepseek_read_url`. Forced search and positive hard limits are unavailable on this route |
| `zai` | [Chat Completions](https://docs.z.ai/api-reference/llm/chat-completion) with `web_search` | Set `engine` explicitly for this endpoint. `required` asks for search and the runtime checks for evidence. A positive hard limit is unavailable |

This example requests one required search and allows at most two built-in calls on an OpenAI Responses endpoint that supports `max_tool_calls`.

```json
{"search":{"provider":"openai","mode":"native","required":true,"maxSearches":2}}
```

A gateway may reject `max_tool_calls` even when it supports search. The runtime reports the error and preserves the requested limit. It never resubmits a rejected request with the limit removed. Setting `maxSearches` to zero disables exposure. A positive hard limit must be enforceable before making a request. Search attempts with missing usage can leave the remaining allowance unknown. The runtime refuses another limited search in that case. The host may supply a token stop threshold separately.

## Independent endpoints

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

Signed DeepSeek tool history and Anthropic search blocks are stored for replay to the bound model. Their private fields do not enter the source projection. Compaction keeps the corresponding message groups intact.

These routes have different controls. A provider documentation link or a loopback fixture is not a live model or plan qualification.
