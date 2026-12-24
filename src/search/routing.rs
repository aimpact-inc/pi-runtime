// SPDX-License-Identifier: Apache-2.0
//! Select once, before inference. Runtime errors never grant another service access.
use super::{Mode, Reason, SearchConfig, Vendor};
use crate::ai::Api;
use crate::{
    catalog::{self, Access, Preset},
    config::{
        endpoint, endpoint_with_lan, is_lan_host, is_loopback, valid_credential_slot, Config,
    },
    Result,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const MAX_POOL_PROVIDERS: usize = 16;

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ToolProvider {
    Tavily,
    Exa,
    Firecrawl,
    Parallel,
    Perplexity,
    Tinyfish,
    Brave,
    Searxng,
}

impl ToolProvider {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Tavily => "tavily",
            Self::Exa => "exa",
            Self::Firecrawl => "firecrawl",
            Self::Parallel => "parallel",
            Self::Perplexity => "perplexity",
            Self::Tinyfish => "tinyfish",
            Self::Brave => "brave",
            Self::Searxng => "searxng",
        }
    }

    pub(crate) fn default_endpoint(self) -> Option<&'static str> {
        match self {
            Self::Tavily => Some("https://api.tavily.com/search"),
            Self::Exa => Some("https://api.exa.ai/search"),
            Self::Firecrawl => Some("https://api.firecrawl.dev/v2/search"),
            Self::Parallel => Some("https://api.parallel.ai/v1/search"),
            Self::Perplexity => Some("https://api.perplexity.ai/search"),
            Self::Tinyfish => Some("https://api.search.tinyfish.ai/"),
            Self::Brave => Some("https://api.search.brave.com/res/v1/web/search"),
            Self::Searxng => None,
        }
    }

    pub(crate) fn requires_key(self) -> bool {
        !matches!(self, Self::Tinyfish | Self::Searxng)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum PoolStrategy {
    Order,
    Random,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ToolEndpoint {
    pub provider: ToolProvider,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
}

impl ToolEndpoint {
    pub(crate) fn credential_slot(&self) -> &str {
        self.credential
            .as_deref()
            .unwrap_or_else(|| self.provider.as_str())
    }

    pub(crate) fn resolved_endpoint(&self) -> Result<String> {
        self.endpoint
            .as_deref()
            .or_else(|| self.provider.default_endpoint())
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                format!("{} requires an explicit endpoint", self.provider.as_str()).into()
            })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ToolSearchConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ToolProvider>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<PoolStrategy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub providers: Option<Vec<ToolEndpoint>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u32>,
}

impl ToolSearchConfig {
    pub(crate) fn is_pool(&self) -> bool {
        self.providers.is_some()
    }

    pub(crate) fn effective_count(&self) -> u32 {
        self.count.unwrap_or(super::tool_providers::DEFAULT_COUNT)
    }

    pub(crate) fn endpoints(&self) -> Result<Vec<ToolEndpoint>> {
        if let Some(list) = &self.providers {
            Ok(list.clone())
        } else if let Some(provider) = self.provider {
            Ok(vec![ToolEndpoint {
                provider,
                endpoint: self.endpoint.clone(),
                credential: self.credential.clone(),
            }])
        } else {
            Err("tool search requires either provider or providers".into())
        }
    }

    pub(crate) fn validate(&self, config: &Config) -> Result<()> {
        if self
            .count
            .is_some_and(|n| !(1..=super::tool_providers::MAX_COUNT).contains(&n))
        {
            return Err("tool search count must be between 1 and 20".into());
        }
        match (self.provider.is_some(), self.providers.as_ref()) {
            (true, None) => {
                if self.strategy.is_some() {
                    return Err("strategy requires a providers pool".into());
                }
            }
            (false, Some(list)) => {
                if self.endpoint.is_some() || self.credential.is_some() {
                    return Err("configure endpoint and credential per entry in providers".into());
                }
                if list.is_empty() || list.len() > MAX_POOL_PROVIDERS {
                    return Err("providers pool must contain 1 to 16 entries".into());
                }
            }
            _ => return Err("tool search requires exactly one of provider or providers".into()),
        }
        for ep in self.endpoints()? {
            if let Some(slot) = ep.credential.as_deref() {
                if !valid_credential_slot(slot) {
                    return Err("invalid search credential slot name".into());
                }
            }
            let url = ep.resolved_endpoint()?;
            validate_search_endpoint(&url, config)?;
        }
        Ok(())
    }
}

pub(crate) fn validate_search_endpoint(raw: &str, config: &Config) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(raw).map_err(|_| "invalid search endpoint")?;
    let http_allowed = parsed.scheme() == "http"
        && (is_loopback(&parsed)
            || (config.local && config.allow_lan_http && is_lan_host(&parsed)));
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host().is_none()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !(parsed.scheme() == "https" || http_allowed)
    {
        return Err("search endpoints require HTTPS except loopback HTTP (or LAN HTTP with local and allowLanHttp); credentials, query and fragments are not permitted".into());
    }
    Ok(parsed)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SearcherConfig {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<Api>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    #[serde(default)]
    pub local: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_calls: Option<u32>,
}

impl SearcherConfig {
    pub(crate) fn credential_slot(&self) -> &str {
        self.credential.as_deref().unwrap_or("searcher")
    }

    pub(crate) fn resolve_route(&self, allow_lan_http: bool) -> Result<(Api, Vendor, String)> {
        if self.model.trim().is_empty() {
            return Err("searcher requires a non-empty model".into());
        }
        if let Some(slot) = self.credential.as_deref() {
            if !valid_credential_slot(slot) {
                return Err("invalid searcher credential slot name".into());
            }
        }
        if self.max_calls == Some(0) {
            return Err(
                "searcher maxCalls must be positive; use maxSearches zero to disable search".into(),
            );
        }
        if self.max_tokens.is_some_and(|n| !(64..=8192).contains(&n)) {
            return Err("searcher maxTokens must be between 64 and 8192".into());
        }
        let preset = catalog::preset(&self.provider, self.plan.as_deref())
            .filter(|p| p.access == Access::Api)
            .ok_or("searcher requires a direct API preset with native search")?;
        let route = match self.api.as_ref() {
            Some(api) => preset.route(Some(api))?,
            None => preset
                .routes
                .iter()
                .find(|r| r.native_search.is_some())
                .ok_or("searcher preset has no native search route")?,
        };
        let vendor = route
            .native_search
            .ok_or("selected searcher protocol has no native search adapter")?;
        if vendor == Vendor::Zai {
            if self
                .engine
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
            {
                return Err("explicit Z.ai search engine required for searcher".into());
            }
        } else if self.engine.is_some() {
            return Err("this searcher provider does not accept an engine selection".into());
        }
        let base_url = self
            .base_url
            .as_deref()
            .unwrap_or(route.base_url)
            .trim_end_matches('/');
        if base_url.is_empty() {
            return Err("searcher provider requires an explicit baseUrl".into());
        }
        endpoint_with_lan(base_url, self.local, allow_lan_http)?;
        Ok((route.api.clone(), vendor, base_url.to_owned()))
    }
}

pub(super) fn provider_label(value: &Value) -> Option<String> {
    let name = value.as_str()?;
    (!name.trim().is_empty()
        && name.len() <= 100
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || " ._-()/+".contains(c)))
    .then(|| name.to_owned())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Fallback {
    Magpie {
        base_url: Option<String>,
        max_calls: Option<u32>,
    },
    Host {},
    Tool {
        #[serde(default)]
        provider: Option<ToolProvider>,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        credential: Option<String>,
        #[serde(default)]
        strategy: Option<PoolStrategy>,
        #[serde(default)]
        providers: Option<Vec<ToolEndpoint>>,
        #[serde(default)]
        count: Option<u32>,
    },
    Searcher {
        provider: String,
        #[serde(default)]
        plan: Option<String>,
        #[serde(default)]
        api: Option<Api>,
        #[serde(default)]
        base_url: Option<String>,
        model: String,
        #[serde(default)]
        engine: Option<String>,
        #[serde(default)]
        credential: Option<String>,
        #[serde(default)]
        local: bool,
        #[serde(default)]
        max_tokens: Option<u64>,
        #[serde(default)]
        max_calls: Option<u32>,
    },
}

impl Fallback {
    fn into_tool_config(self) -> Option<ToolSearchConfig> {
        match self {
            Self::Tool {
                provider,
                endpoint,
                credential,
                strategy,
                providers,
                count,
            } => Some(ToolSearchConfig {
                provider,
                endpoint,
                credential,
                strategy,
                providers,
                count,
            }),
            _ => None,
        }
    }

    fn into_searcher_config(self) -> Option<SearcherConfig> {
        match self {
            Self::Searcher {
                provider,
                plan,
                api,
                base_url,
                model,
                engine,
                credential,
                local,
                max_tokens,
                max_calls,
            } => Some(SearcherConfig {
                provider,
                plan,
                api,
                base_url,
                model,
                engine,
                credential,
                local,
                max_tokens,
                max_calls,
            }),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Transport {
    Model,
    Http,
    Mcp,
    Rpc,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Route {
    pub route: Mode,
    pub transport: Transport,
    pub gateway: Option<String>,
    pub protocol_provider: Option<Vendor>,
    pub reason: Option<Reason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_searches: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_calls: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_provider: Option<ToolProvider>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_strategy: Option<PoolStrategy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_providers: Option<Vec<ToolProvider>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub searcher_model: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Upstream {
    pub provider: Option<String>,
    pub status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger_tokens: Option<LedgerTokens>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<serde_json::Number>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LedgerTokens {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Activity {
    #[serde(flatten)]
    pub route: Route,
    pub executor: Option<String>,
    pub observed_calls: Option<u64>,
    pub reported_searches: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream_requests: Vec<Upstream>,
}

impl Activity {
    pub fn exceeds_host_grant(&self) -> bool {
        self.route.route == Mode::Host && self.reported_searches.is_some_and(|n| n > 1)
    }
}

impl Route {
    pub fn model(
        config: &Config,
        protocol_provider: Option<Vendor>,
        max_searches: Option<u32>,
    ) -> Self {
        let gateway = (config.access() == Access::Gateway).then(|| config.provider.clone());
        Self {
            route: if gateway.is_some() {
                Mode::Gateway
            } else {
                Mode::Native
            },
            transport: Transport::Model,
            gateway,
            protocol_provider,
            reason: None,
            max_searches,
            max_calls: None,
            tool_provider: None,
            pool_strategy: None,
            pool_providers: None,
            searcher_model: None,
        }
    }

    pub fn direct_executor(&self) -> Option<String> {
        self.protocol_provider
            .filter(|_| self.gateway.is_none())
            .and_then(Vendor::label)
    }

    pub fn activity(&self, observed_calls: u64, reported_searches: Option<u64>) -> Activity {
        Activity {
            route: self.clone(),
            executor: if observed_calls > 0 || reported_searches.is_some_and(|n| n > 0) {
                self.direct_executor()
            } else {
                None
            },
            observed_calls: Some(observed_calls),
            reported_searches,
            upstream_requests: Vec::new(),
        }
    }
}

impl SearchConfig {
    pub fn vendor(&self) -> Result<Vendor> {
        self.provider
            .ok_or_else(|| "explicit search provider required".into())
    }

    pub fn preflight(&self, preset: Option<&Preset>) -> Result<()> {
        if self.independent_reason == Some(Reason::NoNativeAdapter) {
            return Err("native adapter availability is determined by the provider catalog".into());
        }
        if matches!(self.mode, Mode::Gateway | Mode::Host)
            || (self.mode != Mode::Auto && self.fallback.is_some())
        {
            return Err("select a fallback only through search.mode auto".into());
        }
        if self.mode == Mode::Auto && (self.tool.is_some() || self.searcher.is_some()) {
            return Err(
                "configure tool or searcher inside search.fallback when mode is auto".into(),
            );
        }
        if self.mode == Mode::Tool && self.tool.is_none() {
            return Err("missing tool search configuration".into());
        }
        if self.mode == Mode::Searcher && self.searcher.is_none() {
            return Err("missing searcher configuration".into());
        }
        if self.mode == Mode::Auto
            && self.provider.is_none()
            && self.independent_reason.is_none()
            && preset.is_none_or(|p| p.access == Access::Gateway)
        {
            return Err(
                "unknown native capability requires a provider or an explicit reason".into(),
            );
        }
        if let Some(Fallback::Magpie {
            base_url,
            max_calls,
        }) = &self.fallback
        {
            let url = endpoint(base_url.as_deref().unwrap_or(catalog::MAGPIE), true)?;
            if !is_loopback(&url) || url.path() != "/" {
                return Err("Magpie search requires a loopback origin".into());
            }
            if *max_calls == Some(0) {
                return Err(
                    "maxCalls must be positive; use maxSearches zero to disable search".into(),
                );
            }
        }
        if let Some(Fallback::Searcher { max_calls, .. }) = &self.fallback {
            if *max_calls == Some(0) {
                return Err(
                    "searcher maxCalls must be positive; use maxSearches zero to disable search"
                        .into(),
                );
            }
        }
        // A proxy can translate max_uses into ordinary function calls. Reject
        // the unenforceable promise even before Magpie model discovery.
        if preset.is_some_and(|p| p.access == Access::Gateway)
            && self.max_searches.is_some_and(|v| v > 0)
            && !(self.mode == Mode::Tool
                || (self.mode == Mode::Searcher && self.searcher_supports_hard_cap())
                || (self.mode == Mode::Auto
                    && self.independent_reason.is_some()
                    && (matches!(
                        self.fallback,
                        Some(Fallback::Host {} | Fallback::Tool { .. })
                    ) || matches!(self.fallback, Some(Fallback::Searcher { .. }) if self.fallback_searcher_supports_hard_cap()))))
        {
            return Err("a model gateway cannot guarantee a hard upstream search limit".into());
        }
        Ok(())
    }

    fn searcher_supports_hard_cap(&self) -> bool {
        self.searcher.as_ref().is_some_and(|s| {
            let Ok((api, vendor, _)) = s.resolve_route(true) else {
                return false;
            };
            matches!(
                (vendor, api),
                (Vendor::Openai, Api::OpenaiResponses)
                    | (Vendor::Anthropic | Vendor::Deepseek, Api::AnthropicMessages)
            )
        })
    }

    fn fallback_searcher_supports_hard_cap(&self) -> bool {
        self.fallback
            .clone()
            .and_then(Fallback::into_searcher_config)
            .is_some_and(|s| {
                let Ok((api, vendor, _)) = s.resolve_route(true) else {
                    return false;
                };
                matches!(
                    (vendor, api),
                    (Vendor::Openai, Api::OpenaiResponses)
                        | (Vendor::Anthropic | Vendor::Deepseek, Api::AnthropicMessages)
                )
            })
    }

    pub fn resolve(mut self, config: &Config) -> Result<Self> {
        if self.mode != Mode::Auto {
            return Ok(self);
        }
        let preset = catalog::preset(&config.provider, config.plan.as_deref());
        let native = match preset {
            Some(p) if p.access != Access::Gateway => {
                let declared = p.route(Some(&config.api))?.native_search;
                if self.provider.is_some() && self.provider != declared {
                    return Err("search and model providers must match on this protocol".into());
                }
                declared
            }
            _ => self.provider,
        };
        if self.independent_reason.is_none() && native.is_some() {
            self.mode = Mode::Native;
            self.provider = native;
            self.fallback = None;
        } else {
            let fallback = self
                .fallback
                .take()
                .ok_or("no authorized search fallback")?;
            match fallback {
                Fallback::Magpie { .. } => {
                    self.mode = Mode::Gateway;
                    self.fallback = Some(fallback);
                }
                Fallback::Host {} => {
                    self.mode = Mode::Host;
                }
                fb @ Fallback::Tool { .. } => {
                    self.mode = Mode::Tool;
                    self.tool = fb.into_tool_config();
                }
                fb @ Fallback::Searcher { .. } => {
                    self.mode = Mode::Searcher;
                    self.searcher = fb.into_searcher_config();
                }
            }
            self.provider = None;
            self.independent_reason
                .get_or_insert(Reason::NoNativeAdapter);
        }
        Ok(self)
    }

    pub(super) fn validate_delegation(&self) -> Result<()> {
        if self.read_pages
            || self.share_credential
            || self.endpoint.is_some()
            || self.read_endpoint.is_some()
            || self.engine.is_some()
        {
            return Err("delegated search accepts only a query and no credential grant".into());
        }
        if matches!(self.mode, Mode::Gateway | Mode::Host)
            && (self.tool.is_some() || self.searcher.is_some())
        {
            return Err("delegated search accepts only a query and no credential grant".into());
        }
        if self.mode == Mode::Gateway && self.max_searches.is_some_and(|n| n > 0) {
            return Err(
                "Magpie MCP limits dispatches only; upstream search count cannot be guaranteed"
                    .into(),
            );
        }
        Ok(())
    }

    pub fn dispatch_cap(&self) -> Option<u32> {
        match (&self.fallback, &self.searcher) {
            (Some(Fallback::Magpie { max_calls, .. }), _) => *max_calls,
            (_, Some(searcher)) => searcher.max_calls,
            _ => None,
        }
    }

    pub fn magpie_origin(&self, config: &Config) -> Option<String> {
        match &self.fallback {
            Some(Fallback::Magpie { base_url, .. }) => Some(
                base_url
                    .as_deref()
                    .unwrap_or(catalog::MAGPIE)
                    .trim_end_matches('/')
                    .to_owned(),
            ),
            _ if self.mode == Mode::Native && config.provider == "magpie" && config.local => {
                let url = endpoint(&config.base_url, true).ok()?;
                is_loopback(&url).then(|| url.origin().ascii_serialization())
            }
            _ => None,
        }
    }

    pub fn route(&self, config: &Config) -> Route {
        let mut tool_provider = None;
        let mut pool_strategy = None;
        let mut pool_providers = None;
        let mut searcher_model = None;
        let mut protocol_provider = self.provider;
        let (route, transport, gateway) = match self.mode {
            Mode::Native => return Route::model(config, self.provider, self.max_searches),
            Mode::Gateway => (Mode::Gateway, Transport::Mcp, Some("magpie".into())),
            Mode::Host => (Mode::Host, Transport::Rpc, None),
            Mode::Tool => {
                if let Some(tool) = &self.tool {
                    tool_provider = tool.provider;
                    if tool.is_pool() {
                        pool_strategy = Some(tool.strategy.unwrap_or(PoolStrategy::Order));
                        pool_providers = tool
                            .providers
                            .as_ref()
                            .map(|ps| ps.iter().map(|p| p.provider).collect());
                    }
                }
                (Mode::Tool, Transport::Http, None)
            }
            Mode::Searcher => {
                if let Some(s) = &self.searcher {
                    searcher_model = Some(format!("{}/{}", s.provider, s.model));
                    protocol_provider = catalog::preset(&s.provider, s.plan.as_deref())
                        .and_then(|p| {
                            p.route(s.api.as_ref())
                                .ok()
                                .or_else(|| p.routes.iter().find(|r| r.native_search.is_some()))
                        })
                        .and_then(|r| r.native_search);
                }
                (Mode::Searcher, Transport::Model, None)
            }
            Mode::CodingPlan => (Mode::CodingPlan, Transport::Mcp, None),
            Mode::Independent => (Mode::Independent, Transport::Http, None),
            Mode::Auto => unreachable!("policy resolved before binding"),
        };
        Route {
            route,
            transport,
            gateway,
            protocol_provider,
            reason: self.independent_reason,
            max_searches: self.max_searches,
            max_calls: self.dispatch_cap(),
            tool_provider,
            pool_strategy,
            pool_providers,
            searcher_model,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use serde_json::json;

    fn local_config() -> Config {
        serde_json::from_value(json!({
            "sessionDir": "/tmp/s",
            "sessionId": "s",
            "provider": "ollama",
            "api": "openai-completions",
            "baseUrl": "http://127.0.0.1:11434/v1",
            "model": "qwen3",
            "contextWindow": 8192,
            "maxTokens": 1024,
            "local": true
        }))
        .unwrap()
    }

    #[test]
    fn tool_single_and_pool_validation_and_auto_resolution() {
        let cfg = local_config();
        let single: SearchConfig = serde_json::from_value(json!({
            "mode": "tool",
            "tool": {"provider": "tavily", "count": 5}
        }))
        .unwrap();
        assert!(single.preflight(catalog::preset("ollama", None)).is_ok());
        assert!(single.validate(&cfg).is_ok());

        let bad_searxng: SearchConfig = serde_json::from_value(json!({
            "mode": "tool",
            "tool": {"provider": "searxng"}
        }))
        .unwrap();
        assert!(bad_searxng.validate(&cfg).is_err());

        let bad_http_remote: SearchConfig = serde_json::from_value(json!({
            "mode": "tool",
            "tool": {"provider": "searxng", "endpoint": "http://example.com/search"}
        }))
        .unwrap();
        assert!(bad_http_remote.validate(&cfg).is_err());

        let ok_loopback: SearchConfig = serde_json::from_value(json!({
            "mode": "tool",
            "tool": {"provider": "searxng", "endpoint": "http://127.0.0.1:8080/search"}
        }))
        .unwrap();
        assert!(ok_loopback.validate(&cfg).is_ok());

        let pool: SearchConfig = serde_json::from_value(json!({
            "mode": "auto",
            "fallback": {
                "type": "tool",
                "strategy": "random",
                "providers": [{"provider": "tavily"}, {"provider": "exa"}]
            }
        }))
        .unwrap();
        assert!(pool.preflight(catalog::preset("ollama", None)).is_ok());
        let resolved = pool.resolve(&cfg).unwrap();
        assert_eq!(resolved.mode, Mode::Tool);
        assert!(resolved.validate(&cfg).is_ok());
        let route = resolved.route(&cfg);
        assert_eq!(route.pool_strategy, Some(PoolStrategy::Random));
        assert_eq!(
            route.pool_providers,
            Some(vec![ToolProvider::Tavily, ToolProvider::Exa])
        );
    }

    #[test]
    fn searcher_resolution_and_uncapped_max_searches_rejection() {
        let cfg = local_config();
        let uncapped: SearchConfig = serde_json::from_value(json!({
            "mode": "auto",
            "maxSearches": 1,
            "fallback": {
                "type": "searcher",
                "provider": "google",
                "model": "gemini-2.5-flash"
            }
        }))
        .unwrap();
        let resolved = uncapped.resolve(&cfg).unwrap();
        assert_eq!(resolved.mode, Mode::Searcher);
        assert!(resolved.validate(&cfg).is_err());

        let capped: SearchConfig = serde_json::from_value(json!({
            "mode": "auto",
            "maxSearches": 2,
            "fallback": {
                "type": "searcher",
                "provider": "openai",
                "model": "gpt-4.1-mini"
            }
        }))
        .unwrap();
        let resolved = capped.resolve(&cfg).unwrap();
        assert!(resolved.validate(&cfg).is_ok());
        assert_eq!(
            resolved.route(&cfg).searcher_model.as_deref(),
            Some("openai/gpt-4.1-mini")
        );
    }

    #[test]
    fn search_false_disables_search_in_catalog_resolve() {
        let doc = json!({
            "sessionDir": "/tmp/s",
            "sessionId": "s",
            "provider": "ollama",
            "api": "openai-completions",
            "baseUrl": "http://127.0.0.1:11434/v1",
            "model": "qwen3",
            "contextWindow": 8192,
            "maxTokens": 1024,
            "local": true,
            "search": false
        });
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (cfg, _, _) = rt.block_on(catalog::resolve(doc, false, false)).unwrap();
        assert!(cfg.search.is_none());
    }
}
