// SPDX-License-Identifier: Apache-2.0
//! Built-in third-party HTTP search tool adapters and in-memory cooldown pool.
//! Redirects are disabled on the caller's HTTP clients so API keys never cross origins.
use super::{
    bounded, web_url, Activity, Mode, PoolStrategy, SearchTerms, Source, SourceEvidence,
    ToolEndpoint, ToolProvider, ToolSearchConfig, Upstream,
};
use crate::{config::Target, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

pub(super) const DEFAULT_COUNT: u32 = 6;
pub(super) const MAX_COUNT: u32 = 20;
const MAX_DOMAINS: usize = 20;
const MAX_SNIPPET_BYTES: usize = 1500;
const PER_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
const TRANSIENT_RETRY_DELAY: Duration = Duration::from_millis(250);
const DEFAULT_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(60);
const MIN_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(1);
const MAX_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(3600);
const REFUSAL_COOLDOWN: Duration = Duration::from_secs(900);

#[derive(Debug, Default)]
struct PoolInner {
    cooldowns: HashMap<String, Instant>,
    key_cursors: HashMap<String, usize>,
    sticky_provider: Option<usize>,
}

/// Session-scoped cooldown and sticky-selection state. Cooldown keys store only
/// a provider label and a truncated SHA-256 hash, never plaintext credentials.
#[derive(Debug, Default)]
pub(crate) struct SearchPoolState {
    inner: Mutex<PoolInner>,
}

impl SearchPoolState {
    fn key_id(provider: ToolProvider, key: Option<&str>) -> String {
        match key {
            Some(secret) => format!(
                "{}:{}",
                provider.as_str(),
                &crate::sha256_hex(secret.as_bytes())[..16]
            ),
            None => format!("{}:anon", provider.as_str()),
        }
    }

    fn is_cooling(&self, provider: ToolProvider, key: Option<&str>, now: Instant) -> bool {
        let id = Self::key_id(provider, key);
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match inner.cooldowns.get(&id).copied() {
            Some(until) if now < until => true,
            Some(_) => {
                inner.cooldowns.remove(&id);
                false
            }
            None => false,
        }
    }

    fn set_cooldown(&self, provider: ToolProvider, key: Option<&str>, dur: Duration, now: Instant) {
        let id = Self::key_id(provider, key);
        let until = now + dur;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.cooldowns.get(&id).is_some_and(|prev| *prev >= until) {
            return;
        }
        inner.cooldowns.insert(id, until);
    }

    fn clear_cooldown(&self, provider: ToolProvider, key: Option<&str>) {
        let id = Self::key_id(provider, key);
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cooldowns
            .remove(&id);
    }

    fn sticky(&self) -> Option<usize> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sticky_provider
    }

    fn set_sticky(&self, idx: usize) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sticky_provider = Some(idx);
    }

    fn rotated_key_indices(&self, slot: &str, count: usize) -> Vec<usize> {
        if count <= 1 {
            return (0..count).collect();
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cursor = inner.key_cursors.entry(slot.to_owned()).or_insert(0);
        let start = *cursor % count;
        *cursor = (*cursor + 1) % count;
        (0..count).map(|offset| (start + offset) % count).collect()
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct SearchScope {
    pub count: Option<u32>,
    pub allowed_domains: Vec<String>,
    pub blocked_domains: Vec<String>,
    pub recency_days: Option<u32>,
}

impl SearchScope {
    pub(super) fn from_args(args: &Value) -> Result<Self> {
        let count = match args.get("count") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let n = v
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .filter(|n| (1..=MAX_COUNT).contains(n))
                    .ok_or("search count must be an integer between 1 and 20")?;
                Some(n)
            }
        };
        let recency_days = match args.get("recencyDays") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let n = v
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .filter(|n| (1..=3650).contains(n))
                    .ok_or("recencyDays must be an integer between 1 and 3650")?;
                Some(n)
            }
        };
        Ok(Self {
            count,
            allowed_domains: parse_domains(args.get("allowedDomains"))?,
            blocked_domains: parse_domains(args.get("blockedDomains"))?,
            recency_days,
        })
    }

    pub(super) fn effective_count(&self, default_count: u32) -> u32 {
        self.count.unwrap_or(default_count).clamp(1, MAX_COUNT)
    }

    pub(super) fn scoped_query(&self, raw_query: &str) -> String {
        let mut out = raw_query.trim().to_owned();
        if !self.allowed_domains.is_empty() {
            let group = self
                .allowed_domains
                .iter()
                .map(|d| format!("site:{d}"))
                .collect::<Vec<_>>()
                .join(" OR ");
            out.push_str(" (");
            out.push_str(&group);
            out.push(')');
        }
        for domain in &self.blocked_domains {
            out.push_str(" -site:");
            out.push_str(domain);
        }
        out
    }
}

fn parse_domains(value: Option<&Value>) -> Result<Vec<String>> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let arr = value
        .as_array()
        .ok_or("domain filter must be an array of strings")?;
    let mut out = Vec::new();
    for item in arr {
        let raw = item
            .as_str()
            .ok_or("domain filter entries must be strings")?;
        if let Some(domain) = normalize_domain(raw) {
            if !out.contains(&domain) {
                out.push(domain);
            }
            if out.len() == MAX_DOMAINS {
                break;
            }
        }
    }
    Ok(out)
}

fn normalize_domain(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty() || s.chars().any(char::is_control) {
        return None;
    }
    let lower = if s.contains("://") {
        let url = reqwest::Url::parse(s).ok()?;
        url.host_str()?.to_ascii_lowercase()
    } else if let Some((host, _)) = s.split_once('/') {
        host.to_ascii_lowercase()
    } else {
        s.to_ascii_lowercase()
    };
    let trimmed = lower.strip_prefix("www.").unwrap_or(&lower);
    let trimmed = trimmed.trim_end_matches('.');
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '"' | '\'' | '\\'))
    {
        return None;
    }
    Some(trimmed.to_owned())
}

#[derive(Debug, Clone)]
pub(super) struct ToolSearchOutcome {
    pub values: Value,
    pub sources: Vec<Source>,
}

enum AttemptError {
    Transient {
        status: Option<u16>,
        message: String,
    },
    RateLimit {
        status: u16,
        retry_after: Duration,
        message: String,
    },
    Refusal {
        status: u16,
        message: String,
    },
    Server {
        status: u16,
        message: String,
    },
    Fatal {
        message: String,
    },
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn search(
    target: &Target,
    cfg: &ToolSearchConfig,
    raw_query: &str,
    scope: &SearchScope,
    attempt: &str,
    call_id: &str,
    timeout: Duration,
    cancel: CancellationToken,
    activity: &mut Activity,
) -> std::result::Result<ToolSearchOutcome, (String, bool)> {
    let endpoints = cfg.endpoints().map_err(|e| (e.to_string(), false))?;
    let is_pool = cfg.is_pool();
    let strategy = cfg.strategy.unwrap_or(PoolStrategy::Order);
    let count = scope.effective_count(cfg.effective_count());
    let deadline = Instant::now() + timeout;
    let pool = &target.search_pool;
    let provider_order = order_providers(&endpoints, strategy, pool.sticky(), is_pool);

    let mut attempted = false;
    let mut last_error: Option<String> = None;

    for idx in provider_order {
        let ep = &endpoints[idx];
        let slot = ep.credential_slot();
        let keys: Vec<Option<&str>> = match target.search_keys.get(slot) {
            Some(list) if !list.is_empty() => list.iter().map(|k| Some(k.as_str())).collect(),
            _ if !ep.provider.requires_key() => vec![None],
            _ => {
                last_error = Some(format!(
                    "missing search credential for {}",
                    ep.provider.as_str()
                ));
                continue;
            }
        };
        let key_indices = pool.rotated_key_indices(slot, keys.len());
        let now = Instant::now();
        let active_key_indices: Vec<usize> = key_indices
            .into_iter()
            .filter(|&k_idx| !pool.is_cooling(ep.provider, keys[k_idx], now))
            .collect();
        if active_key_indices.is_empty() {
            continue;
        }

        let endpoint_url = match ep.resolved_endpoint() {
            Ok(url) => url,
            Err(e) => {
                last_error = Some(e.to_string());
                if !is_pool {
                    return Err((e.to_string(), attempted));
                }
                continue;
            }
        };
        let parsed_url = match reqwest::Url::parse(&endpoint_url) {
            Ok(url) => url,
            Err(_) => {
                let msg = format!("invalid endpoint for {}", ep.provider.as_str());
                last_error = Some(msg.clone());
                if !is_pool {
                    return Err((msg, attempted));
                }
                continue;
            }
        };
        let client = target.client_for_url(&parsed_url);

        for k_idx in active_key_indices {
            let api_key = keys[k_idx];
            let mut retried_transient = false;
            loop {
                if cancel.is_cancelled() {
                    return Err(("search cancelled".into(), attempted));
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(("search timed out".into(), attempted));
                }
                let req_timeout = remaining.min(PER_ATTEMPT_TIMEOUT);
                attempted = true;
                activity.observed_calls = Some(1);
                match execute_once(
                    client,
                    ep.provider,
                    &endpoint_url,
                    api_key,
                    raw_query,
                    scope,
                    count,
                    req_timeout,
                    &cancel,
                )
                .await
                {
                    Ok((status, parsed_sources)) => {
                        pool.clear_cooldown(ep.provider, api_key);
                        if is_pool && strategy == PoolStrategy::Random {
                            pool.set_sticky(idx);
                        }
                        activity.upstream_requests.push(Upstream {
                            provider: Some(ep.provider.as_str().to_owned()),
                            status: Some(status),
                            model: None,
                            ledger_tokens: None,
                            cost_usd: None,
                        });
                        activity.executor = Some(ep.provider.as_str().to_owned());
                        let (values, sources) = finalize_sources(
                            ep.provider,
                            attempt,
                            call_id,
                            raw_query,
                            parsed_sources,
                        );
                        return Ok(ToolSearchOutcome { values, sources });
                    }
                    Err(AttemptError::Transient { status, message }) => {
                        if let Some(code) = status {
                            activity.upstream_requests.push(Upstream {
                                provider: Some(ep.provider.as_str().to_owned()),
                                status: Some(code),
                                model: None,
                                ledger_tokens: None,
                                cost_usd: None,
                            });
                        }
                        if !retried_transient && !cancel.is_cancelled() {
                            retried_transient = true;
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {
                                    return Err(("search cancelled".into(), attempted));
                                }
                                _ = tokio::time::sleep(TRANSIENT_RETRY_DELAY) => {}
                            }
                            continue;
                        }
                        last_error = Some(message.clone());
                        if is_pool {
                            pool.set_cooldown(
                                ep.provider,
                                api_key,
                                REFUSAL_COOLDOWN,
                                Instant::now(),
                            );
                            break;
                        }
                        return Err((message, attempted));
                    }
                    Err(AttemptError::RateLimit {
                        status,
                        retry_after,
                        message,
                    }) => {
                        activity.upstream_requests.push(Upstream {
                            provider: Some(ep.provider.as_str().to_owned()),
                            status: Some(status),
                            model: None,
                            ledger_tokens: None,
                            cost_usd: None,
                        });
                        pool.set_cooldown(ep.provider, api_key, retry_after, Instant::now());
                        last_error = Some(message);
                        // Try next key in this slot, or next provider when in pool mode.
                        break;
                    }
                    Err(AttemptError::Refusal { status, message }) => {
                        activity.upstream_requests.push(Upstream {
                            provider: Some(ep.provider.as_str().to_owned()),
                            status: Some(status),
                            model: None,
                            ledger_tokens: None,
                            cost_usd: None,
                        });
                        pool.set_cooldown(ep.provider, api_key, REFUSAL_COOLDOWN, Instant::now());
                        last_error = Some(message);
                        break;
                    }
                    Err(AttemptError::Server { status, message }) => {
                        activity.upstream_requests.push(Upstream {
                            provider: Some(ep.provider.as_str().to_owned()),
                            status: Some(status),
                            model: None,
                            ledger_tokens: None,
                            cost_usd: None,
                        });
                        last_error = Some(message.clone());
                        if is_pool {
                            pool.set_cooldown(
                                ep.provider,
                                api_key,
                                REFUSAL_COOLDOWN,
                                Instant::now(),
                            );
                            break;
                        }
                        return Err((message, attempted));
                    }
                    Err(AttemptError::Fatal { message }) => {
                        return Err((message, attempted));
                    }
                }
            }
        }
    }

    let message = if !attempted && last_error.is_none() {
        "all configured search providers are in cooldown".to_owned()
    } else {
        last_error.unwrap_or_else(|| "all configured search providers failed".to_owned())
    };
    Err((message, attempted))
}

fn order_providers(
    endpoints: &[ToolEndpoint],
    strategy: PoolStrategy,
    sticky: Option<usize>,
    is_pool: bool,
) -> Vec<usize> {
    if !is_pool || endpoints.len() <= 1 {
        return (0..endpoints.len()).collect();
    }
    match strategy {
        PoolStrategy::Order => (0..endpoints.len()).collect(),
        PoolStrategy::Random => {
            let mut rest: Vec<usize> = (0..endpoints.len()).collect();
            let mut seed = uuid::Uuid::new_v4().as_u128();
            for i in (1..rest.len()).rev() {
                let j = (seed as usize) % (i + 1);
                seed = seed.rotate_right(17) ^ seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
                rest.swap(i, j);
            }
            if let Some(pin) = sticky.filter(|&p| p < endpoints.len()) {
                rest.retain(|&idx| idx != pin);
                rest.insert(0, pin);
            }
            rest
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_once(
    client: &reqwest::Client,
    provider: ToolProvider,
    endpoint_url: &str,
    api_key: Option<&str>,
    raw_query: &str,
    scope: &SearchScope,
    count: u32,
    timeout: Duration,
    cancel: &CancellationToken,
) -> std::result::Result<(u16, Vec<ParsedItem>), AttemptError> {
    let req = build_request(
        client,
        provider,
        endpoint_url,
        api_key,
        raw_query,
        scope,
        count,
    )
    .timeout(timeout);
    let response = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            return Err(AttemptError::Fatal { message: "search cancelled".into() });
        }
        res = req.send() => res.map_err(|err| {
            if err.is_timeout() {
                AttemptError::Transient {
                    status: None,
                    message: format!("{} search timed out", provider.as_str()),
                }
            } else {
                AttemptError::Fatal {
                    message: format!("{} search transport failed", provider.as_str()),
                }
            }
        })?,
    };
    let status = response.status().as_u16();
    if !response.status().is_success() {
        let retry_after = parse_retry_after(response.headers().get(reqwest::header::RETRY_AFTER));
        let message = format!("search provider HTTP {status}");
        return Err(match status {
            429 => AttemptError::RateLimit {
                status,
                retry_after,
                message,
            },
            401..=403 => AttemptError::Refusal { status, message },
            432 | 433 if provider == ToolProvider::Tavily => {
                AttemptError::Refusal { status, message }
            }
            408 | 502 | 503 | 504 => AttemptError::Transient {
                status: Some(status),
                message,
            },
            500..=599 => AttemptError::Server { status, message },
            _ => AttemptError::Fatal { message },
        });
    }
    let bytes = bounded(response).await.map_err(|e| AttemptError::Fatal {
        message: e.to_string(),
    })?;
    let doc: Value = serde_json::from_slice(&bytes).map_err(|_| AttemptError::Fatal {
        message: "invalid search provider JSON".into(),
    })?;
    let items =
        parse_response(provider, &doc, count as usize).map_err(|e| AttemptError::Fatal {
            message: e.to_string(),
        })?;
    Ok((status, items))
}

fn build_request(
    client: &reqwest::Client,
    provider: ToolProvider,
    endpoint_url: &str,
    api_key: Option<&str>,
    raw_query: &str,
    scope: &SearchScope,
    count: u32,
) -> reqwest::RequestBuilder {
    let scoped = scope.scoped_query(raw_query);
    let mut req = match provider {
        ToolProvider::Tavily => {
            let mut body = json!({
                "query": raw_query,
                "max_results": count,
                "search_depth": "basic",
            });
            if !scope.allowed_domains.is_empty() {
                body["include_domains"] = json!(scope.allowed_domains);
            }
            if !scope.blocked_domains.is_empty() {
                body["exclude_domains"] = json!(scope.blocked_domains);
            }
            if let Some(days) = scope.recency_days {
                body["days"] = json!(days);
            }
            client.post(endpoint_url).json(&body)
        }
        ToolProvider::Exa => {
            let mut body = json!({
                "query": raw_query,
                "type": "auto",
                "numResults": count,
                "contents": {"text": {"maxCharacters": MAX_SNIPPET_BYTES}},
            });
            if !scope.allowed_domains.is_empty() {
                body["includeDomains"] = json!(scope.allowed_domains);
            }
            if !scope.blocked_domains.is_empty() {
                body["excludeDomains"] = json!(scope.blocked_domains);
            }
            if let Some(days) = scope.recency_days {
                body["startPublishedDate"] = json!(rfc3339_days_ago(days));
            }
            client.post(endpoint_url).json(&body)
        }
        ToolProvider::Firecrawl => client.post(endpoint_url).json(&json!({
            "query": scoped,
            "limit": count,
        })),
        ToolProvider::Parallel => client.post(endpoint_url).json(&json!({
            "objective": raw_query,
            "search_queries": [scoped],
            "max_results": count,
        })),
        ToolProvider::Perplexity => client.post(endpoint_url).json(&json!({
            "query": scoped,
            "max_results": count,
        })),
        ToolProvider::Tinyfish => client.get(endpoint_url).query(&[("query", scoped)]),
        ToolProvider::Brave => client
            .get(endpoint_url)
            .query(&[("q", scoped), ("count", count.to_string())]),
        ToolProvider::Searxng => client
            .get(endpoint_url)
            .query(&[("q", scoped), ("format", "json".to_owned())]),
    };
    req = req.header(reqwest::header::ACCEPT, "application/json");
    if let Some(key) = api_key {
        req = match provider {
            ToolProvider::Exa | ToolProvider::Parallel => req.header("x-api-key", key),
            ToolProvider::Tinyfish => req.header("X-API-Key", key),
            ToolProvider::Brave => req.header("X-Subscription-Token", key),
            ToolProvider::Tavily
            | ToolProvider::Firecrawl
            | ToolProvider::Perplexity
            | ToolProvider::Searxng => req.bearer_auth(key),
        };
    }
    req
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedItem {
    url: String,
    title: Option<String>,
    snippet: Option<String>,
    published_at: Option<String>,
}

fn parse_response(provider: ToolProvider, doc: &Value, limit: usize) -> Result<Vec<ParsedItem>> {
    let list = match provider {
        ToolProvider::Firecrawl => {
            if doc.get("success") == Some(&Value::Bool(false)) {
                return Err("firecrawl reported search failure".into());
            }
            doc.pointer("/data/web")
                .and_then(Value::as_array)
                .ok_or("missing firecrawl data.web results")?
        }
        ToolProvider::Brave => doc
            .pointer("/web/results")
            .and_then(Value::as_array)
            .ok_or("missing brave web.results")?,
        ToolProvider::Tavily
        | ToolProvider::Exa
        | ToolProvider::Parallel
        | ToolProvider::Perplexity
        | ToolProvider::Tinyfish
        | ToolProvider::Searxng => doc
            .get("results")
            .and_then(Value::as_array)
            .ok_or("missing search results array")?,
    };

    let mut out = Vec::new();
    for item in list {
        let Some(url) = item
            .get("url")
            .and_then(Value::as_str)
            .filter(|u| web_url(u))
        else {
            continue;
        };
        let title = item
            .get("title")
            .and_then(Value::as_str)
            .map(|s| clean_snippet(s, 300))
            .filter(|s| !s.is_empty());
        let raw_snippet: Option<String> = match provider {
            ToolProvider::Tavily | ToolProvider::Searxng => non_empty_str(item.get("content")),
            ToolProvider::Exa => non_empty_str(item.get("text"))
                .or_else(|| joined_strings(item.get("highlights")))
                .or_else(|| non_empty_str(item.get("summary"))),
            ToolProvider::Firecrawl | ToolProvider::Brave => non_empty_str(item.get("description")),
            ToolProvider::Parallel => joined_strings(item.get("excerpts")),
            ToolProvider::Perplexity | ToolProvider::Tinyfish => non_empty_str(item.get("snippet")),
        };
        let snippet = raw_snippet
            .map(|s| clean_snippet(&s, MAX_SNIPPET_BYTES))
            .filter(|s| !s.is_empty());
        let published_at = match provider {
            ToolProvider::Tavily => non_empty_str(item.get("published_date")),
            ToolProvider::Exa | ToolProvider::Searxng => non_empty_str(item.get("publishedDate")),
            ToolProvider::Firecrawl => non_empty_str(item.pointer("/metadata/publishedTime")),
            ToolProvider::Parallel => non_empty_str(item.get("publish_date")),
            ToolProvider::Perplexity | ToolProvider::Tinyfish => non_empty_str(item.get("date")),
            ToolProvider::Brave => {
                non_empty_str(item.get("page_age")).or_else(|| non_empty_str(item.get("age")))
            }
        };
        out.push(ParsedItem {
            url: url.to_owned(),
            title,
            snippet,
            published_at,
        });
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

fn non_empty_str(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned)
}

fn joined_strings(v: Option<&Value>) -> Option<String> {
    let parts: Vec<&str> = v?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}

fn finalize_sources(
    provider: ToolProvider,
    attempt: &str,
    call_id: &str,
    query: &str,
    items: Vec<ParsedItem>,
) -> (Value, Vec<Source>) {
    let retrieved_at_ms = crate::now_ms() as u64;
    let public: Vec<Value> = items
        .iter()
        .map(|item| {
            json!({
                "url": item.url,
                "title": item.title,
                "snippet": item.snippet,
                "publishedAt": item.published_at,
            })
        })
        .collect();
    let sources: Vec<Source> = items
        .into_iter()
        .map(|item| Source {
            evidence: SourceEvidence::SearchTool,
            provider: Some(provider.as_str().to_owned()),
            route: Mode::Tool,
            attempt_id: attempt.to_owned(),
            call_id: call_id.to_owned(),
            terms: SearchTerms::single(query),
            url: Some(item.url),
            title: item.title,
            snippet: item.snippet,
            published_at: item.published_at,
            retrieved_at_ms,
        })
        .collect();
    (Value::Array(public), sources)
}

fn parse_retry_after(header: Option<&reqwest::header::HeaderValue>) -> Duration {
    let secs = header
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    match secs {
        Some(n) => Duration::from_secs(n).clamp(MIN_RATE_LIMIT_COOLDOWN, MAX_RATE_LIMIT_COOLDOWN),
        None => DEFAULT_RATE_LIMIT_COOLDOWN,
    }
}

pub(super) fn clean_snippet(input: &str, max_bytes: usize) -> String {
    let stripped = strip_inline_html(input);
    let unescaped = unescape_html_entities(&stripped);
    let collapsed = unescaped.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_utf8(&collapsed, max_bytes)
}

fn strip_inline_html(input: &str) -> String {
    const TAGS: &[&str] = &["b", "strong", "em", "i", "mark", "span"];
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find('<') {
        out.push_str(&rest[..pos]);
        let after_lt = &rest[pos + 1..];
        let Some(end) = after_lt.find('>') else {
            out.push_str(&rest[pos..]);
            return out;
        };
        let inside = &after_lt[..end];
        let name_part = inside.strip_prefix('/').unwrap_or(inside);
        let tag_name = name_part
            .split(|c: char| c.is_whitespace() || c == '/')
            .next()
            .unwrap_or_default();
        if TAGS.iter().any(|t| tag_name.eq_ignore_ascii_case(t)) {
            rest = &after_lt[end + 1..];
        } else {
            out.push('<');
            rest = after_lt;
        }
    }
    out.push_str(rest);
    out
}

fn unescape_html_entities(input: &str) -> String {
    input
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&#x27;", "'")
        .replace("&nbsp;", " ")
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = input[..end].to_owned();
    out.push('…');
    out
}

// Howard Hinnant's civil-from-days algorithm: zero dependencies, exact UTC ISO-8601.
fn rfc3339_days_ago(days: u32) -> String {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let target_secs = now_secs.saturating_sub(u64::from(days) * 86_400);
    let total_days = (target_secs / 86_400) as i64;
    let sod = target_secs % 86_400;
    let hour = sod / 3600;
    let minute = (sod % 3600) / 60;
    let second = sod % 60;
    let z = total_days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_normalizes_domains_and_builds_site_operators() {
        let scope = SearchScope::from_args(&json!({
            "query": "rust 1.85",
            "count": 8,
            "allowedDomains": ["https://www.Rust-Lang.org/releases", "blog.rust-lang.org"],
            "blockedDomains": ["example.spam/path"],
            "recencyDays": 30
        }))
        .unwrap();
        assert_eq!(scope.effective_count(6), 8);
        assert_eq!(
            scope.scoped_query("rust 1.85"),
            "rust 1.85 (site:rust-lang.org OR site:blog.rust-lang.org) -site:example.spam"
        );
        assert!(SearchScope::from_args(&json!({"count": 21})).is_err());
        assert!(SearchScope::from_args(&json!({"recencyDays": 0})).is_err());
    }

    #[test]
    fn clean_snippet_strips_highlight_tags_and_clips_on_utf8_boundary() {
        let raw = "Hello <strong>Rust &amp; Go</strong>\n\n<em>world</em> &#39;ok&#39; <script>x</script>";
        assert_eq!(
            clean_snippet(raw, 1500),
            "Hello Rust & Go world 'ok' <script>x</script>"
        );
        let cjk = "你好世界测试字符串";
        let clipped = clean_snippet(cjk, 10);
        assert!(clipped.ends_with('…'));
        assert!(clipped.starts_with("你好世"));
        assert_eq!(clipped.len(), 9 + '…'.len_utf8());
    }

    #[test]
    fn parses_all_eight_provider_responses() {
        let cases = [
            (
                ToolProvider::Tavily,
                json!({"results":[{"url":"https://a.example","title":"<b>T</b>","content":"snippet a","published_date":"2026-01-01"}]}),
                Some("2026-01-01"),
                Some("snippet a"),
            ),
            (
                ToolProvider::Exa,
                json!({"results":[{"url":"https://a.example","title":"E","highlights":["h1","h2"],"publishedDate":"2026-02-01"}]}),
                Some("2026-02-01"),
                Some("h1 h2"),
            ),
            (
                ToolProvider::Firecrawl,
                json!({"success":true,"data":{"web":[{"url":"https://a.example","title":"F","description":"desc","metadata":{"publishedTime":"2026-03-01"}}]}}),
                Some("2026-03-01"),
                Some("desc"),
            ),
            (
                ToolProvider::Parallel,
                json!({"results":[{"url":"https://a.example","title":"P","excerpts":["e1","e2"],"publish_date":"2026-04-01"}]}),
                Some("2026-04-01"),
                Some("e1 e2"),
            ),
            (
                ToolProvider::Perplexity,
                json!({"results":[{"url":"https://a.example","title":"Px","snippet":"snip","date":"2026-05-01"}]}),
                Some("2026-05-01"),
                Some("snip"),
            ),
            (
                ToolProvider::Tinyfish,
                json!({"results":[{"url":"https://a.example","title":"TF","snippet":"tf snip","date":"2026-06-01"}]}),
                Some("2026-06-01"),
                Some("tf snip"),
            ),
            (
                ToolProvider::Brave,
                json!({"web":{"results":[{"url":"https://a.example","title":"B","description":"b desc","age":"2 days ago"}]}}),
                Some("2 days ago"),
                Some("b desc"),
            ),
            (
                ToolProvider::Searxng,
                json!({"results":[{"url":"https://a.example","title":"S","content":"s content","publishedDate":"2026-07-01"}]}),
                Some("2026-07-01"),
                Some("s content"),
            ),
        ];
        for (provider, doc, date, snippet) in cases {
            let items = parse_response(provider, &doc, 6).unwrap();
            assert_eq!(items.len(), 1, "{provider:?}");
            assert_eq!(items[0].url, "https://a.example");
            assert_eq!(items[0].published_at.as_deref(), date, "{provider:?}");
            assert_eq!(items[0].snippet.as_deref(), snippet, "{provider:?}");
        }
        assert!(parse_response(ToolProvider::Firecrawl, &json!({"success":false}), 6).is_err());
        assert!(parse_response(
            ToolProvider::Tavily,
            &json!({"results":[{"url":"javascript:alert(1)","title":"Bad"}]}),
            6
        )
        .unwrap()
        .is_empty());
    }

    #[test]
    fn builds_requests_with_expected_auth_headers_and_filters() {
        let client = reqwest::Client::new();
        let scope = SearchScope {
            count: Some(5),
            allowed_domains: vec!["rust-lang.org".into()],
            blocked_domains: vec!["spam.example".into()],
            recency_days: Some(7),
        };
        let req = build_request(
            &client,
            ToolProvider::Brave,
            "https://api.search.brave.com/res/v1/web/search",
            Some("brave-key"),
            "rust",
            &scope,
            5,
        )
        .build()
        .unwrap();
        assert_eq!(
            req.headers().get("X-Subscription-Token").unwrap(),
            "brave-key"
        );
        assert!(req.url().query().unwrap().contains("count=5"));
        let exa_req = build_request(
            &client,
            ToolProvider::Exa,
            "https://api.exa.ai/search",
            Some("exa-key"),
            "rust",
            &scope,
            5,
        )
        .build()
        .unwrap();
        assert_eq!(exa_req.headers().get("x-api-key").unwrap(), "exa-key");
        let body: Value =
            serde_json::from_slice(exa_req.body().unwrap().as_bytes().unwrap()).unwrap();
        assert_eq!(body["includeDomains"], json!(["rust-lang.org"]));
        assert!(body["startPublishedDate"].as_str().unwrap().ends_with('Z'));
    }
}
