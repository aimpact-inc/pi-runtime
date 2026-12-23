// SPDX-License-Identifier: Apache-2.0
//! Select once, before inference. Runtime errors never grant another service access.
use super::{Mode, Reason, SearchConfig, Vendor};
use crate::{
    catalog::{self, Access, Preset},
    config::{endpoint, is_loopback, Config},
    Result,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
        // A proxy can translate max_uses into ordinary function calls. Reject
        // the unenforceable promise even before Magpie model discovery.
        if preset.is_some_and(|p| p.access == Access::Gateway)
            && self.max_searches.is_some_and(|v| v > 0)
            && !(self.mode == Mode::Auto
                && self.independent_reason.is_some()
                && matches!(self.fallback, Some(Fallback::Host {})))
        {
            return Err("a model gateway cannot guarantee a hard upstream search limit".into());
        }
        Ok(())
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
            self.mode = match self.fallback {
                Some(Fallback::Magpie { .. }) => Mode::Gateway,
                Some(Fallback::Host {}) => Mode::Host,
                None => return Err("no authorized search fallback".into()),
            };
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
        if self.mode == Mode::Gateway && self.max_searches.is_some_and(|n| n > 0) {
            return Err(
                "Magpie MCP limits dispatches only; upstream search count cannot be guaranteed"
                    .into(),
            );
        }
        Ok(())
    }

    pub fn gateway_calls(&self) -> Option<u32> {
        match self.fallback {
            Some(Fallback::Magpie { max_calls, .. }) => max_calls,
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
        let (route, transport, gateway) = match self.mode {
            Mode::Native => return Route::model(config, self.provider, self.max_searches),
            Mode::Gateway => (Mode::Gateway, Transport::Mcp, Some("magpie".into())),
            Mode::Host => (Mode::Host, Transport::Rpc, None),
            Mode::CodingPlan => (Mode::CodingPlan, Transport::Mcp, None),
            Mode::Independent => (Mode::Independent, Transport::Http, None),
            Mode::Auto => unreachable!("policy resolved before binding"),
        };
        Route {
            route,
            transport,
            gateway,
            protocol_provider: self.provider,
            reason: self.independent_reason,
            max_searches: self.max_searches,
            max_calls: self.gateway_calls(),
        }
    }
}
