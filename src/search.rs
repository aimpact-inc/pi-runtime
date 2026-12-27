// SPDX-License-Identifier: Apache-2.0
//! The host declares the provider, transport and credential grant explicitly.
//! A model error never changes that choice.
use crate::ai::Api;
use crate::{
    config::{endpoint, Config},
    usage::Totals,
    Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

mod independent;
mod magpie;
mod mcp;
mod native;
mod routing;
mod searcher;
mod tool_providers;
mod tools;

pub(crate) use magpie::attach_gateway_evidence;
pub(crate) use native::Collector;
pub(crate) use routing::{
    Activity, PoolStrategy, Route, SearcherConfig, ToolEndpoint, ToolProvider, ToolSearchConfig,
    Upstream,
};
pub(crate) use searcher::{bind as bind_searcher, BoundSearcher};
pub(crate) use tool_providers::SearchPoolState;
pub(crate) use tools::{backend, tool_definitions, TOOL_NAMES};

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Vendor {
    Openai,
    Anthropic,
    Deepseek,
    Zai,
    Google,
    Xai,
    #[serde(rename = "azure-openai")]
    AzureOpenai,
    Moonshot,
    Minimax,
    Qwen,
    Volcengine,
    Tokenhub,
    Qianfan,
    Openrouter,
    Perplexity,
}

impl Vendor {
    fn label(self) -> Option<String> {
        json!(self).as_str().map(str::to_owned)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Reason {
    NoNativeAdapter,
    NotSupported,
    IncompatibleWithHostTools,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct SearchConfig {
    pub provider: Option<Vendor>,
    pub fallback: Option<routing::Fallback>,
    pub mode: Mode,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub read_pages: bool,
    pub max_searches: Option<u32>,
    pub engine: Option<String>,
    pub independent_reason: Option<Reason>,
    pub endpoint: Option<String>,
    pub read_endpoint: Option<String>,
    #[serde(default)]
    pub share_credential: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<ToolSearchConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub searcher: Option<SearcherConfig>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Mode {
    Auto,
    Gateway,
    Host,
    Tool,
    Searcher,
    Native,
    Independent,
    CodingPlan,
}

impl SearchConfig {
    pub fn validate(&self, config: &Config) -> Result<()> {
        if self.required && self.max_searches == Some(0) {
            return Err("required search cannot have a zero limit".into());
        }
        if matches!(self.mode, Mode::Gateway | Mode::Host | Mode::Tool) {
            self.validate_delegation()?;
            if self.mode == Mode::Tool {
                if self.provider.is_some() || self.searcher.is_some() {
                    return Err("tool search cannot declare a native provider or searcher".into());
                }
                let tool = self
                    .tool
                    .as_ref()
                    .ok_or("missing tool search configuration")?;
                tool.validate(config)?;
            }
            return Ok(());
        }
        if self.mode == Mode::Searcher {
            if self.read_pages
                || self.share_credential
                || self.endpoint.is_some()
                || self.read_endpoint.is_some()
                || self.engine.is_some()
                || self.provider.is_some()
                || self.tool.is_some()
            {
                return Err("searcher mode accepts only searcher settings and limits".into());
            }
            let searcher = self
                .searcher
                .as_ref()
                .ok_or("missing searcher configuration")?;
            let (api, vendor, _) = searcher.resolve_route(config.allow_lan_http)?;
            if self.max_searches.is_some_and(|n| n > 0) {
                let capped = matches!(
                    (vendor, &api),
                    (Vendor::Openai, Api::OpenaiResponses)
                        | (Vendor::Anthropic | Vendor::Deepseek, Api::AnthropicMessages)
                );
                if !capped {
                    return Err("searcher model protocol cannot enforce a hard search limit; use searcher.maxCalls to cap dispatches".into());
                }
            }
            return Ok(());
        }
        let vendor = self.vendor()?;
        let preset = crate::catalog::preset(&config.provider, config.plan.as_deref())
            .ok_or("search requires an explicit provider preset")?;
        if preset.access == crate::catalog::Access::Gateway {
            if self.mode != Mode::Native {
                return Err("a gateway credential cannot be used for independent search".into());
            }
            if !crate::catalog::PRESETS
                .iter()
                .flat_map(|p| p.routes)
                .any(|r| r.api == config.api && r.native_search == Some(vendor))
            {
                return Err("unsupported gateway search protocol".into());
            }
        } else if preset.route(Some(&config.api))?.native_search != Some(vendor) {
            return Err("search and model providers must match on this protocol".into());
        }
        if self.mode == Mode::Native {
            if self.endpoint.is_some()
                || self.read_endpoint.is_some()
                || self.independent_reason.is_some()
                || self.share_credential
            {
                return Err("native search only uses the model endpoint".into());
            }
            let capped = matches!(
                (vendor, &config.api),
                (Vendor::Openai, Api::OpenaiResponses)
                    | (Vendor::Anthropic, Api::AnthropicMessages)
            ) || (vendor == Vendor::Deepseek
                && config.api == Api::AnthropicMessages
                && !self.read_pages);
            if self.max_searches.is_some_and(|n| n != 0) && !capped {
                return Err("native search cannot enforce a hard limit for this provider".into());
            }
            if self.read_pages
                && !matches!(
                    vendor,
                    Vendor::Deepseek | Vendor::Anthropic | Vendor::Google | Vendor::Openai
                )
            {
                return Err("native page reading unavailable on this endpoint".into());
            }
            if self.engine.is_some() && vendor != Vendor::Zai {
                return Err("this provider does not accept a search engine selection".into());
            }
            if vendor == Vendor::Zai
                && self.max_searches != Some(0)
                && self
                    .engine
                    .as_deref()
                    .is_none_or(|name| name.trim().is_empty())
            {
                return Err("explicit Z.ai search engine required".into());
            }
            if self.required && !matches!(vendor, Vendor::Openai | Vendor::Zai | Vendor::Qianfan) {
                return Err("forced search is not supported for this model endpoint".into());
            }
        } else {
            if config.plan.is_some() && self.mode != Mode::CodingPlan {
                return Err("plan credentials must not be sent to pay-as-you-go search".into());
            }
            if config.api != Api::OpenaiCompletions {
                return Err(
                    "independent search requires the Chat Completions tool protocol".into(),
                );
            }
            if self.independent_reason.is_none() || !self.share_credential {
                return Err(
                    "independent search needs an explicit reason and credential grant".into(),
                );
            }
            if !matches!(
                (vendor, self.mode),
                (Vendor::Deepseek | Vendor::Zai, Mode::Independent)
                    | (Vendor::Zai, Mode::CodingPlan)
            ) {
                return Err("unsupported independent search interface".into());
            }
            if self.read_pages != self.read_endpoint.is_some()
                || (self.read_pages && self.mode == Mode::Independent && vendor == Vendor::Zai)
            {
                return Err("page reading needs a supported, authorized readEndpoint".into());
            }
            let search = self.endpoint.as_deref().ok_or("missing search endpoint")?;
            let base = endpoint(&config.base_url, config.local)?;
            for url in std::iter::once(search).chain(self.read_endpoint.as_deref()) {
                let target = endpoint(url, config.local)?;
                if target.origin() != base.origin() {
                    return Err("independent search must use the granted model origin".into());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn remaining(&self, totals: &Totals) -> Result<Option<u32>> {
        if self.max_searches == Some(0) {
            return Ok(Some(0));
        }
        let dispatch_rem = self
            .dispatch_cap()
            .map(|n| n.saturating_sub(u32::try_from(totals.search_dispatches).unwrap_or(u32::MAX)));
        let search_rem = match self.max_searches {
            Some(_) if totals.searches.unknown_requests > 0 => {
                return Err("unreported search usage prevents a hard limit".into());
            }
            Some(n) => {
                Some(n.saturating_sub(u32::try_from(totals.budget_used).unwrap_or(u32::MAX)))
            }
            None => None,
        };
        Ok(match (dispatch_rem, search_rem) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    pub(crate) fn add_native(
        &self,
        api: &Api,
        body: &mut Value,
        remaining: Option<u32>,
        force: bool,
    ) -> std::result::Result<(), String> {
        if remaining == Some(0) {
            return Ok(());
        }
        use Vendor::*;
        let vendor = self.provider.ok_or("missing search protocol")?;
        match (api, vendor) {
            (Api::OpenaiCompletions, Qwen) => {
                body["enable_search"] = json!(true);
                body["include_tool_usage"] = json!(true);
            }
            (Api::OpenaiCompletions, Qianfan) => {
                body["web_search_options"] =
                    json!({"search_mode":if force{"required"}else{"auto"}});
            }
            (Api::OpenaiCompletions, Tokenhub) => {
                body["web_search_options"] = json!({"enable":true})
            }
            (Api::OpenaiCompletions, Openrouter) => {
                // No automatic engine selection: that can send the query to a third party.
                body["plugins"] = json!([{"id":"web","engine":"native"}]);
            }
            (Api::OpenaiCompletions, Zai) => {
                let engine = self
                    .engine
                    .as_deref()
                    .ok_or("explicit Z.ai search engine required")?;
                request_tools(body)?.push(json!({"type":"web_search","web_search":{"enable":true,"search_engine":engine,"search_result":true,"require_search":force}}));
            }
            (Api::OpenaiCompletions | Api::OpenaiResponses, Deepseek) => {
                let tools = request_tools(body)?;
                tools.push(json!({"type":"deepseek_web_search"}));
                if self.read_pages {
                    tools.push(json!({"type":"deepseek_read_url"}));
                }
            }
            (Api::AnthropicMessages, Deepseek) if self.read_pages => {
                let tools = request_tools(body)?;
                if !tools.is_empty() {
                    return Err("DeepSeek native page reading cannot be combined with host tools on this route".into());
                }
                for name in ["deepseek_web_search", "deepseek_read_url"] {
                    tools.push(json!({"type":name,"name":name}));
                }
            }
            (Api::AnthropicMessages, Anthropic | Minimax | Deepseek) => {
                let mut def = json!({"type":"web_search_20250305","name":"web_search"});
                if let Some(n) = remaining {
                    def["max_uses"] = json!(n);
                }
                let tools = request_tools(body)?;
                tools.push(def);
                if self.read_pages {
                    tools.push(json!({"type":"web_fetch_20250910","name":"web_fetch"}));
                }
            }
            (
                Api::OpenaiResponses,
                Openai | Xai | AzureOpenai | Qwen | Moonshot | Minimax | Perplexity | Volcengine
                | Tokenhub,
            ) => {
                request_tools(body)?.push(if vendor == Volcengine {
                    json!({"type":"web_search","sources":["doubao"]})
                } else {
                    json!({"type":"web_search"})
                });
                if force {
                    body["tool_choice"] = json!({"type":"web_search"});
                }
                if let Some(n) = remaining {
                    body["max_tool_calls"] = json!(n);
                }
                if matches!(vendor, Openai | AzureOpenai | Moonshot | Qwen) {
                    let includes = body
                        .as_object_mut()
                        .ok_or("invalid request body")?
                        .entry("include")
                        .or_insert_with(|| json!([]))
                        .as_array_mut()
                        .ok_or("invalid include list")?;
                    includes.push(json!("web_search_call.action.sources"));
                }
            }
            (Api::GoogleGenerativeAi, Google) => {
                let defs = request_tools(body)?;
                let with_functions = !defs.is_empty();
                defs.push(json!({"googleSearch":{}}));
                if self.read_pages {
                    defs.push(json!({"urlContext":{}}));
                }
                if with_functions {
                    body["toolConfig"] = json!({"includeServerSideToolInvocations":true});
                }
            }
            _ => return Err("native search unavailable on this protocol".into()),
        }
        Ok(())
    }
}

fn request_tools(body: &mut Value) -> std::result::Result<&mut Vec<Value>, String> {
    body.as_object_mut()
        .ok_or("invalid request body")?
        .entry("tools")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(|| "invalid tool catalog".into())
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SearchTerms {
    query: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    queries: Vec<String>,
}

impl SearchTerms {
    fn single(text: &str) -> Self {
        Self {
            query: Some(text.into()),
            queries: Vec::new(),
        }
    }

    fn from_action(action: &Value) -> Result<Option<Self>> {
        if let Some(query) = action["query"].as_str() {
            return Ok(Some(Self::single(query)));
        }
        let Some(raw) = action.get("queries").filter(|q| !q.is_null()) else {
            return Ok(None);
        };
        let mut queries = Vec::<String>::deserialize(raw)?;
        Ok(match queries.len() {
            0 => None,
            1 => Some(Self {
                query: queries.pop(),
                queries,
            }),
            _ => Some(Self {
                query: None,
                queries,
            }),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "provenance", rename_all = "camelCase")]
enum SourceEvidence {
    ProviderResponse,
    HostReceipt,
    MagpieMcpText {
        verified: bool,
    },
    SearchTool,
    SearcherModel {
        #[serde(rename = "searcherModel")]
        searcher_model: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Source {
    #[serde(flatten)]
    evidence: SourceEvidence,
    pub provider: Option<String>,
    pub route: Mode,
    pub attempt_id: String,
    pub call_id: String,
    #[serde(flatten)]
    terms: SearchTerms,
    pub url: Option<String>,
    pub title: Option<String>,
    pub snippet: Option<String>,
    pub published_at: Option<String>,
    pub retrieved_at_ms: u64,
}

impl Source {
    fn from_item(
        provider: Vendor,
        route: Mode,
        attempt: &str,
        call: &str,
        terms: Option<&SearchTerms>,
        item: &Value,
    ) -> Self {
        let text = |k: &str| item.get(k).and_then(Value::as_str).map(str::to_owned);
        let (url, snippet, published_at) = match provider {
            Vendor::Zai => (text("link"), text("content"), text("publish_date")),
            Vendor::Deepseek => (
                text("url"),
                text("snippet").or_else(|| text("content")),
                text("published_at").or_else(|| text("date")),
            ),
            Vendor::Anthropic => (text("url"), text("cited_text"), text("page_age")),
            Vendor::Minimax => (text("url"), text("content"), text("page_age")),
            Vendor::Tokenhub | Vendor::Qianfan | Vendor::Perplexity => {
                (text("url"), text("snippet"), text("date"))
            }
            Vendor::Google => (text("uri"), None, None),
            _ => (text("url"), text("snippet"), text("published_at")),
        };
        Self {
            evidence: SourceEvidence::ProviderResponse,
            provider: (route != Mode::Gateway)
                .then_some(provider)
                .and_then(Vendor::label),
            route,
            attempt_id: attempt.into(),
            call_id: call.into(),
            terms: terms.cloned().unwrap_or_default(),
            url: url.filter(|u| web_url(u)),
            title: if provider == Vendor::Tokenhub {
                text("name").or_else(|| text("title"))
            } else {
                text("title")
            },
            snippet,
            published_at,
            retrieved_at_ms: crate::now_ms() as u64,
        }
    }
}

fn web_url(value: &str) -> bool {
    reqwest::Url::parse(value).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && u.host().is_some()
            && u.username().is_empty()
            && u.password().is_none()
    })
}

async fn bounded(mut response: reqwest::Response) -> Result<Vec<u8>> {
    if !response.status().is_success() {
        return Err(format!("search provider HTTP {}", response.status().as_u16()).into());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "search response interrupted")?
    {
        if bytes.len() + chunk.len() > crate::protocol::MAX_FRAME_BYTES {
            return Err("search result exceeds RPC limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
