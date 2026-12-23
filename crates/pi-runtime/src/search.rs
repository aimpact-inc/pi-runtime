// SPDX-License-Identifier: Apache-2.0
//! The host declares the provider, transport and credential grant explicitly.
//! A model error never changes that choice.
use crate::{
    config::{endpoint, Config},
    usage::Totals,
    Result,
};
use rpi_ai::Api;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

mod independent;
mod native;
pub(crate) use independent::tools;
pub(crate) use native::Collector;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Vendor {
    Openai,
    Anthropic,
    Deepseek,
    Zai,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Reason {
    NotSupported,
    IncompatibleWithHostTools,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct SearchConfig {
    pub provider: Vendor,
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
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Mode {
    Native,
    Independent,
    CodingPlan,
}

impl SearchConfig {
    pub fn validate(&self, config: &Config) -> Result<()> {
        if self.required && self.max_searches == Some(0) {
            return Err("required search cannot have a zero limit".into());
        }
        let vendor = match self.provider {
            Vendor::Openai => "openai",
            Vendor::Anthropic => "anthropic",
            Vendor::Deepseek => "deepseek",
            Vendor::Zai => "zai",
        };
        if vendor != config.provider {
            return Err("search and model providers must match".into());
        }
        if self.mode == Mode::Native {
            if self.endpoint.is_some()
                || self.read_endpoint.is_some()
                || self.independent_reason.is_some()
                || self.share_credential
            {
                return Err("native search only uses the model endpoint".into());
            }
            match (self.provider, &config.api) {
                (Vendor::Openai, Api::OpenaiResponses) => {}
                (Vendor::Anthropic, Api::AnthropicMessages) => {}
                (Vendor::Deepseek | Vendor::Zai, Api::OpenaiCompletions) => {
                    if self.max_searches.is_some_and(|n| n != 0) {
                        return Err(
                            "native search cannot enforce a hard limit for this provider".into(),
                        );
                    }
                }
                _ => return Err("unsupported native search protocol".into()),
            }
            if self.provider == Vendor::Zai
                && self.max_searches != Some(0)
                && self
                    .engine
                    .as_deref()
                    .is_none_or(|name| name.trim().is_empty())
            {
                return Err("explicit Z.ai search engine required".into());
            }
            if self.provider == Vendor::Zai && self.read_pages {
                return Err("native page reading unavailable on this endpoint".into());
            }
            if self.required && !matches!(self.provider, Vendor::Openai | Vendor::Zai) {
                return Err("forced search is not supported for this model endpoint".into());
            }
        } else {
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
                (self.provider, self.mode),
                (Vendor::Deepseek | Vendor::Zai, Mode::Independent)
                    | (Vendor::Zai, Mode::CodingPlan)
            ) {
                return Err("unsupported independent search interface".into());
            }
            if self.read_pages != self.read_endpoint.is_some()
                || (self.read_pages
                    && self.mode == Mode::Independent
                    && self.provider == Vendor::Zai)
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
        match self.max_searches {
            Some(0) => Ok(Some(0)),
            Some(_) if totals.searches.unknown_requests > 0 => {
                Err("unreported search usage prevents a hard limit".into())
            }
            Some(n) => Ok(Some(n.saturating_sub(
                u32::try_from(totals.searches.known).unwrap_or(u32::MAX),
            ))),
            None => Ok(None),
        }
    }

    pub(crate) fn add_native(
        &self,
        body: &mut Value,
        remaining: Option<u32>,
        force: bool,
    ) -> std::result::Result<(), String> {
        if remaining == Some(0) {
            return Ok(());
        }
        let tools = body
            .as_object_mut()
            .ok_or("invalid request body")?
            .entry("tools")
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .ok_or("invalid tool catalog")?;
        match self.provider {
            Vendor::Openai => {
                tools.push(json!({"type":"web_search"}));
                if force {
                    body["tool_choice"] = json!({"type":"web_search"});
                }
                if let Some(n) = remaining {
                    body["max_tool_calls"] = json!(n);
                }
                let includes = body
                    .as_object_mut()
                    .ok_or("invalid body")?
                    .entry("include")
                    .or_insert_with(|| json!([]))
                    .as_array_mut()
                    .ok_or("invalid include list")?;
                includes.push(json!("web_search_call.action.sources"));
            }
            Vendor::Anthropic => {
                let mut def = json!({"type":"web_search_20250305","name":"web_search"});
                if let Some(n) = remaining {
                    def["max_uses"] = json!(n);
                }
                tools.push(def);
                if self.read_pages {
                    tools.push(json!({"type":"web_fetch_20250910","name":"web_fetch"}));
                }
            }
            Vendor::Deepseek => {
                tools.push(json!({"type":"deepseek_web_search"}));
                if self.read_pages {
                    tools.push(json!({"type":"deepseek_read_url"}));
                }
            }
            Vendor::Zai => {
                let engine = self
                    .engine
                    .as_deref()
                    .ok_or("explicit Z.ai search engine required")?;
                tools.push(json!({"type":"web_search","web_search":{"enable":true,"search_engine":engine,"search_result":true,"require_search":force}}));
            }
        }
        Ok(())
    }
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
#[serde(rename_all = "camelCase")]
pub(crate) struct Source {
    pub provider: Vendor,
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
    fn from_item(provider: Vendor, call: &str, terms: Option<&SearchTerms>, item: &Value) -> Self {
        let text = |k: &str| item.get(k).and_then(Value::as_str).map(str::to_owned);
        let (url, snippet, published_at) = match provider {
            Vendor::Zai => (text("link"), text("content"), text("publish_date")),
            Vendor::Deepseek => (
                text("url"),
                text("snippet").or_else(|| text("content")),
                text("published_at").or_else(|| text("date")),
            ),
            Vendor::Anthropic => (text("url"), text("cited_text"), text("page_age")),
            Vendor::Openai => (text("url"), text("snippet"), text("published_at")),
        };
        Self {
            provider,
            call_id: call.into(),
            terms: terms.cloned().unwrap_or_default(),
            url: url.filter(|u| web_url(u)),
            title: text("title"),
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
