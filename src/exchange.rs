// SPDX-License-Identifier: Apache-2.0
//! A single physical request. Accounting and server tool observations happen
//! before provider normalization loses absent fields and opaque signatures.
use crate::ai::{
    provider::{ProviderExchange, RateLimits},
    providers::{openai_responses::response_error_payload, rfc3339_after},
    AiError, Api,
};
use crate::{
    host::Turn,
    journal::Record,
    search::{Collector, Mode, Route, Vendor},
    usage::Counts,
    writer::write_line,
    Result,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::sync::{atomic::Ordering, Arc, Mutex};
use std::time::Duration;

/// What a failed request means. This one value decides the retry and the
/// compaction, and names the `kind` that the host sees.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Fault {
    Auth,
    Quota,
    RateLimit,
    ModelNotFound,
    #[serde(rename = "context_overflow")]
    Overflow,
    #[serde(rename = "request_digest_mismatch")]
    RequestDigestMismatch,
    Connection,
    Timeout,
    #[serde(rename = "other")]
    Retryable,
    #[serde(rename = "other")]
    Terminal,
}

/// `agent_settled.failure`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Failure {
    pub kind: Fault,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_code: Option<String>,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<Limit>,
}

/// The plan limit that refused a request. Only a provider that names it in
/// fields has one.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Limit {
    scope: &'static str,
    window: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reset_at: Option<String>,
}

const GO_USAGE_LIMIT: &str = "GoUsageLimitError";

/// All models of an OpenCode Go key draw from one allowance, so the scope is
/// the account.
fn go_limit(v: &Value, retry_after: Option<Duration>) -> Option<Limit> {
    if v.pointer("/error/type")? != GO_USAGE_LIMIT {
        return None;
    }
    let window = match v.pointer("/metadata/limitName")?.as_str()? {
        "5 hour" => "five_hour",
        "weekly" => "weekly",
        "monthly" => "monthly",
        _ => return None,
    };
    Some(Limit {
        scope: "account",
        window,
        reset_at: retry_after.and_then(rfc3339_after),
    })
}

impl From<Fault> for Failure {
    fn from(kind: Fault) -> Self {
        Self {
            kind,
            http_status: None,
            provider_code: None,
            retryable: kind.retryable(),
            expected_sha256: None,
            actual_sha256: None,
            actual_bytes: None,
            limit: None,
        }
    }
}

// Z.ai uses HTTP 429 both for rate limits and for exhausted resource packages.
fn zai_fault(v: &Value) -> Option<Fault> {
    error_codes(v).iter().find_map(|code| {
        Some(match code.as_str() {
            "1113" | "1308" | "1309" | "1310" | "1313" | "1314" | "1316" | "1317" | "1318"
            | "1319" | "1320" | "1321" => Fault::Quota,
            "1220" | "1315" => Fault::Auth,
            "1211" | "1311" => Fault::ModelNotFound,
            "1261" => Fault::Overflow,
            "1302" => Fault::RateLimit,
            "1305" => Fault::Retryable,
            _ => return None,
        })
    })
}

impl Fault {
    pub(crate) fn retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimit | Self::Connection | Self::Timeout | Self::Retryable
        )
    }

    fn classify(status: Option<u16>, v: &Value) -> Self {
        let codes = error_codes(v);
        for code in &codes {
            match code.as_str() {
                "context_length_exceeded"
                | "model_context_window_exceeded"
                | "context_window_exceeded"
                | "prompt_too_long"
                | "input_too_long" => return Self::Overflow,
                "insufficient_quota"
                | "quota_exceeded"
                | "credit_balance_exhausted"
                | "organization_spend_limit_exceeded"
                | "project_spend_limit_exceeded"
                | "api_key_spend_limit_exceeded"
                | "organization_usage_limit_exceeded"
                | "enforced_spend_limit_reached"
                | "contract_spend_limit_reached"
                | "billing_error"
                | GO_USAGE_LIMIT => return Self::Quota,
                "invalid_api_key"
                | "authentication_error"
                | "permission_error"
                | "API_KEY_INVALID"
                | "PERMISSION_DENIED" => return Self::Auth,
                // Anthropic and Gemini have no code for the model alone. It is
                // the only resource that a generation request names.
                "model_not_found" | "not_found_error" | "NOT_FOUND" => return Self::ModelNotFound,
                _ => {}
            }
        }
        // An error inside a stream can carry its HTTP status as the code.
        let status = status.or_else(|| http_status(v.get("error").unwrap_or(v).get("code")?));
        match status {
            Some(401) => return Self::Auth,
            Some(402) => return Self::Quota,
            Some(400 | 403 | 404 | 422) => return Self::Terminal,
            _ => {}
        }
        let has = |known: &[&str]| codes.iter().any(|code| known.contains(&code.as_str()));
        if status == Some(429)
            || has(&[
                "rate_limit",
                "rate_limit_exceeded",
                "rate_limit_error",
                "slow_down",
                "RESOURCE_EXHAUSTED",
            ])
        {
            Self::RateLimit
        } else if matches!(status, Some(408 | 504)) || has(&["timeout_error"]) {
            Self::Timeout
        } else if matches!(status, Some(409 | 500..=599))
            || has(&[
                "overloaded_error",
                "server_error",
                "api_error",
                "UNAVAILABLE",
            ])
        {
            Self::Retryable
        } else {
            Self::Terminal
        }
    }
}

#[derive(Default)]
struct Observed {
    counts: Counts,
    rate_limits: Option<RateLimits>,
    model_parts: Vec<Value>,
    chat_fields: serde_json::Map<String, Value>,
    search: Option<Collector>,
    fault: Option<Fault>,
    status: Option<u16>,
    retry_after: Option<Duration>,
    code: Option<String>,
    limit: Option<Limit>,
    reason: Option<String>,
    digest_mismatch: Option<(String, String, usize)>,
    content: bool,
}

pub(crate) fn first_request_search(
    config: &crate::config::Config,
    summary: bool,
    remaining: Option<u32>,
    already_searched: bool,
) -> (&'static str, bool) {
    let search = config.search.as_ref().filter(|_| !summary);
    let native = search.filter(|s| s.mode == Mode::Native);
    let force = search.is_some_and(|s| s.required) && !already_searched;
    let kind = if summary {
        "compaction"
    } else if native.is_some() && remaining != Some(0) {
        if config.access() == crate::catalog::Access::Gateway {
            "gateway_search"
        } else {
            "native_search"
        }
    } else {
        "model"
    };
    (kind, force)
}

pub(crate) fn prepare_request_body(
    config: &crate::config::Config,
    api: &Api,
    history: &[Value],
    kind: &str,
    remaining: Option<u32>,
    force: bool,
    body: &mut Value,
) -> std::result::Result<(), String> {
    config.shape_request(body);
    // A summary request is sent once. Writing it to a cache costs more.
    if kind == "compaction" {
        return Ok(());
    }
    config.cache_request(body);
    if matches!(api, Api::OpenaiCompletions | Api::AnthropicMessages)
        && history.iter().any(|v| !v.is_null())
    {
        let mut assistant = body["messages"]
            .as_array_mut()
            .ok_or("missing provider history")?
            .iter_mut()
            .filter(|m| m["role"] == "assistant");
        for raw in history {
            let m = assistant
                .next()
                .ok_or("cannot associate provider replay data")?;
            if !raw.is_null() {
                match api {
                    Api::AnthropicMessages => m["content"] = raw.clone(),
                    Api::OpenaiCompletions => {
                        for field in [
                            "server_tool_calls",
                            "reasoning_details",
                            "reasoning",
                            "reasoning_content",
                            "encrypted_content",
                        ] {
                            if let Some(value) = raw.get(field) {
                                m[field] = value.clone();
                            }
                        }
                    }
                    _ => return Err("replay data belongs to another protocol".into()),
                }
            }
        }
        if assistant.next().is_some() {
            return Err("ambiguous provider history".into());
        }
    }
    if let Some(search) = &config.search {
        if matches!(kind, "native_search" | "gateway_search") {
            search.add_native(api, body, remaining, force)?;
        } else if force && remaining != Some(0) {
            match api {
                Api::OpenaiCompletions => {
                    body["tool_choice"] =
                        json!({"type":"function","function":{"name":"web_search"}})
                }
                Api::OpenaiResponses => {
                    body["tool_choice"] = json!({"type":"function","name":"web_search"})
                }
                Api::AnthropicMessages => {
                    body["tool_choice"] = json!({"type":"tool","name":"web_search"})
                }
                Api::GoogleGenerativeAi => {
                    body["toolConfig"]["functionCallingConfig"] =
                        json!({"mode":"ANY","allowedFunctionNames":["web_search"]})
                }
                _ => return Err("unsupported search protocol".into()),
            }
        }
    }
    Ok(())
}

/// Offline request-body capture exchange for `--mode prepare`. It reuses the
/// exact body shaping path and aborts immediately before network I/O.
pub(crate) struct PrepareExchange {
    target: Arc<crate::config::Target>,
    kind: &'static str,
    remaining: Option<u32>,
    force: bool,
    captured: Mutex<Option<(String, usize)>>,
}

impl PrepareExchange {
    pub(crate) fn new(target: Arc<crate::config::Target>) -> Self {
        let remaining = target.config.search.as_ref().and_then(|s| s.max_searches);
        let (kind, force) = first_request_search(&target.config, false, remaining, false);
        Self {
            target,
            kind,
            remaining,
            force,
            captured: Mutex::new(None),
        }
    }

    pub(crate) fn take_captured(&self) -> Option<(String, usize)> {
        self.captured.lock().ok().and_then(|mut slot| slot.take())
    }
}

impl ProviderExchange for PrepareExchange {
    fn permits_anonymous(&self) -> bool {
        true
    }

    fn prepare(&self, body: &mut Value) -> std::result::Result<(), String> {
        prepare_request_body(
            &self.target.config,
            &self.target.model.api,
            &[],
            self.kind,
            self.remaining,
            self.force,
            body,
        )
    }

    fn before_send(&self, body: &[u8]) -> std::result::Result<(), AiError> {
        if let Ok(mut slot) = self.captured.lock() {
            *slot = Some((crate::sha256_hex(body), body.len()));
        }
        Err(AiError::Provider {
            code: "prepared_request_captured".into(),
            message: "prepared request captured without sending".into(),
        })
    }

    fn observe(&self, _kind: &str, _frame: &Value) {}

    fn failed(&self, _error: &AiError) {}
}

pub(crate) struct Exchange {
    turn: Arc<Turn>,
    attempt: String,
    kind: &'static str,
    remaining: Option<u32>,
    force: bool,
    history: Vec<Value>,
    state: Mutex<Observed>,
}

pub(crate) struct Observation {
    pub metadata: Value,
    pub failure: Failure,
    pub retry_after: Option<Duration>,
    pub error: Option<String>,
    pub paused: bool,
    /// The provider reported usage or content, so it can bill this request.
    pub worked: bool,
}

impl Exchange {
    pub(crate) fn begin(turn: Arc<Turn>, records: &[Record], summary: bool) -> Result<Arc<Self>> {
        let shared = &turn.shared;
        let search = turn.search().filter(|_| !summary);
        let remaining = search
            .map(|s| s.remaining(&shared.journal.usage(&turn.id)?))
            .transpose()?
            .flatten();
        let (kind, force) = first_request_search(
            &shared.target.config,
            summary,
            remaining,
            turn.searched.load(Ordering::Acquire),
        );
        if force && remaining == Some(0) {
            return Err("required search exceeds turn limit".into());
        }
        // Keep observing the declared protocol after exhaustion. The server
        // may emit a search call without reporting a usage counter.
        let native = search.filter(|s| s.mode == Mode::Native);
        let attempt =
            shared
                .journal
                .start_request(&turn.id, kind, shared.target.config.token_limit)?;
        let collector = search.map(|policy| {
            let config = &shared.target.config;
            let route = if native.is_some() {
                policy.route(config)
            } else {
                // A client-side grant never authorizes a second search on
                // the model connection. Monitor its protocol independently.
                let vendor = crate::catalog::preset(&config.provider, config.plan.as_deref())
                    .and_then(|p| p.route(Some(&config.api)).ok())
                    .and_then(|r| r.native_search);
                Route::model(config, vendor, Some(0))
            };
            Collector::new(shared.target.model.api.clone(), &turn.id, &attempt, route)
        });
        let history = records
            .iter()
            .filter(|r| r.message.is_assistant())
            .map(|r| {
                let replay = &r.metadata["search"]["replay"];
                match shared.target.model.api {
                    Api::GoogleGenerativeAi => r.metadata["providerReplay"].clone(),
                    Api::OpenaiCompletions if !replay.is_null() => {
                        json!({"server_tool_calls":replay})
                    }
                    Api::OpenaiCompletions => r.metadata["providerReplay"].clone(),
                    _ => replay.clone(),
                }
            })
            .collect();
        Ok(Arc::new(Self {
            attempt,
            kind,
            turn,
            force,
            remaining,
            history,
            state: Mutex::new(Observed {
                search: collector,
                ..Default::default()
            }),
        }))
    }

    pub(crate) fn prepare_context(
        &self,
        ctx: &mut crate::ai::Context,
        opts: &mut crate::ai::SimpleStreamOptions,
    ) {
        if self.remaining == Some(0) {
            ctx.tools
                .retain(|t| !matches!(t.name.as_str(), "web_search" | "web_read"));
        }
        if let Some(search) = self.turn.search() {
            let cfg = &self.turn.shared.target.config;
            if search.mode == Mode::Native
                && search.magpie_origin(cfg).is_some()
                && self.kind == "gateway_search"
            {
                opts.headers
                    .get_or_insert_with(Default::default)
                    .insert("X-Magpie-Session".into(), self.attempt.clone());
            }
        }
    }

    fn offers_model_search(&self) -> bool {
        matches!(self.kind, "native_search" | "gateway_search")
    }

    pub(crate) fn drain_events(&self) -> Vec<Value> {
        if !self.offers_model_search() {
            return Vec::new();
        }
        let Ok(mut state) = self.state.lock() else {
            return Vec::new();
        };
        state
            .search
            .as_mut()
            .map(Collector::drain_events)
            .unwrap_or_default()
    }

    pub(crate) async fn finish(
        &self,
        reply: Option<&mut crate::ai::AssistantMessage>,
    ) -> Result<Observation> {
        let success = reply.is_some();
        let mut state = std::mem::take(
            &mut *self
                .state
                .lock()
                .map_err(|_| "provider observation unavailable")?,
        );
        let worked = state.content || state.counts != Counts::default();
        let mut paused = false;
        let mut metadata = json!({"attemptId":self.attempt,"turnId":self.turn.id});
        let mut search_events = Vec::new();
        if let Some(search) = state.search.as_mut() {
            let offered = self.offers_model_search();
            paused = offered && search.paused;
            let result = search.close(reply);
            let reported = state.counts.searches;
            let mut activity = search.route.activity(search.searches, reported);
            if self.kind == "gateway_search"
                && (search.searches > 0 || reported.is_some_and(|n| n > 0))
            {
                let target = &self.turn.shared.target;
                if let Some(origin) = self
                    .turn
                    .search()
                    .and_then(|s| s.magpie_origin(&target.config))
                {
                    crate::search::attach_gateway_evidence(
                        target,
                        &origin,
                        &self.attempt,
                        &mut activity,
                    )
                    .await;
                }
            }
            if success
                && result.is_ok()
                && (offered || search.searches > 0)
                && search.route.gateway.is_none()
                && search.route.protocol_provider == Some(Vendor::Openai)
            {
                state.counts.searches.get_or_insert(search.searches);
                state.counts.page_reads.get_or_insert(search.reads);
            }
            if offered || search.searches > 0 || reported.is_some_and(|n| n > 0) {
                state.counts.search = Some(activity);
            }
            let allowance = if offered { self.remaining } else { Some(0) };
            let over_limit = allowance
                .is_some_and(|limit| reported.unwrap_or(0).max(search.searches) > u64::from(limit));
            if success && result.is_ok() && search.searches > 0 {
                self.turn.searched.store(true, Ordering::Release);
            }
            if offered {
                match result {
                    Ok(value) => metadata["search"] = value,
                    Err(err) => state.reason = Some(err.to_string()),
                }
                search_events = search.drain_events();
            }
            if over_limit || (!offered && search.reads > 0) {
                state.reason = Some("provider exceeded the remaining search limit".into());
                state.fault = Some(Fault::Terminal);
            }
        } else if state.counts.searches.is_some_and(|n| n > 0) {
            // The model can report a server-side search even after the grant
            // has been exhausted. Never continue with dependent host writes.
            state.reason = Some("provider reported search without an active grant".into());
            state.fault = Some(Fault::Terminal);
        }
        if success && !state.model_parts.is_empty() {
            metadata["providerReplay"] = Value::Array(state.model_parts);
        } else if success && !state.chat_fields.is_empty() {
            metadata["providerReplay"] = Value::Object(state.chat_fields);
        }
        let s = &self.turn.shared;
        for ev in search_events {
            write_line(&s.writer, &ev).await;
        }
        let event = s.journal.finish_request_with_rate_limits(
            &self.turn.id,
            &self.attempt,
            self.kind,
            &state.counts,
            state.rate_limits.as_ref(),
        )?;
        write_line(&s.writer, &event).await;
        metadata["usage"] = json!(state.counts);
        // A provider can report an error and still end its stream normally.
        let error = state
            .reason
            .or_else(|| state.status.map(|status| format!("provider HTTP {status}")))
            .or_else(|| state.fault.map(|_| provider_error(state.code.as_deref())));
        let (expected_sha256, actual_sha256, actual_bytes) = match state.digest_mismatch {
            Some((expected, actual, bytes)) => (Some(expected), Some(actual), Some(bytes)),
            None => (None, None, None),
        };
        Ok(Observation {
            metadata,
            failure: Failure {
                http_status: state.status,
                provider_code: state.code,
                expected_sha256,
                actual_sha256,
                actual_bytes,
                limit: state.limit,
                ..state.fault.unwrap_or(Fault::Terminal).into()
            },
            retry_after: state.retry_after,
            error,
            paused,
            worked,
        })
    }

    fn is_zai(&self) -> bool {
        matches!(
            self.turn.shared.target.config.provider.as_str(),
            "zai" | "zhipu"
        )
    }

    fn classify(&self, status: Option<u16>, v: &Value) -> Fault {
        self.is_zai()
            .then(|| zai_fault(v))
            .flatten()
            .unwrap_or_else(|| Fault::classify(status, v))
    }

    fn public_code(&self, v: &Value) -> Option<String> {
        error_codes(v)
            .into_iter()
            .find(|code| !self.turn.shared.target.quotes_credential(code))
    }

    fn prepare_body(&self, body: &mut Value) -> std::result::Result<(), String> {
        prepare_request_body(
            &self.turn.shared.target.config,
            &self.turn.shared.target.model.api,
            &self.history,
            self.kind,
            self.remaining,
            self.force,
            body,
        )
    }
}

impl ProviderExchange for Exchange {
    fn permits_anonymous(&self) -> bool {
        let endpoint = &self.turn.shared.target;
        endpoint.config.local && endpoint.key.is_none()
    }

    fn retains_assistant(&self, index: usize) -> bool {
        self.history.get(index).is_some_and(|data| !data.is_null())
    }

    fn assistant_replay(&self, ordinal: usize) -> Option<&Value> {
        self.history.get(ordinal).filter(|v| !v.is_null())
    }

    fn prepare(&self, body: &mut Value) -> std::result::Result<(), String> {
        self.prepare_body(body).inspect_err(|msg| {
            if let Ok(mut s) = self.state.lock() {
                s.reason = Some(msg.clone());
                s.fault = Some(Fault::Terminal);
            }
        })
    }

    fn before_send(&self, body: &[u8]) -> std::result::Result<(), AiError> {
        if let Some(expected) = self.turn.expected_request_digest() {
            let actual = crate::sha256_hex(body);
            if actual != expected {
                if let Ok(mut state) = self.state.lock() {
                    state.fault = Some(Fault::RequestDigestMismatch);
                    state.reason = Some("request body SHA-256 mismatch".into());
                    state.digest_mismatch = Some((expected, actual, body.len()));
                }
                return Err(AiError::Provider {
                    code: "request_digest_mismatch".into(),
                    message: "request body SHA-256 mismatch".into(),
                });
            }
            self.turn.clear_expected_request_digest();
        }
        Ok(())
    }

    fn observe_rate_limits(&self, limits: Option<&RateLimits>) {
        if let Ok(mut state) = self.state.lock() {
            state.rate_limits = limits.cloned();
        }
    }

    fn observe(&self, kind: &str, v: &Value) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let api = &self.turn.shared.target.model.api;
        let error = match api {
            Api::OpenaiResponses => response_error_payload(kind, v),
            _ if kind == "error" || v.get("error").is_some_and(|e| !is_blank(e)) => {
                Some(Cow::Borrowed(v))
            }
            _ => None,
        };
        if self.turn.shared.target.contains_secret(v) {
            if let Some(error) = error {
                self.turn.blame(self.classify(None, &error).into());
            }
            state.reason = Some("provider echoed private credential material".into());
            state.fault = Some(Fault::Terminal);
            self.turn
                .fail("provider echoed private credential material");
            return;
        }
        if *api == Api::GoogleGenerativeAi {
            if let Some(parts) = v
                .pointer("/candidates/0/content/parts")
                .and_then(Value::as_array)
            {
                state.content |= !parts.is_empty();
                state.model_parts.extend(parts.iter().cloned());
            }
        }
        if *api == Api::OpenaiCompletions {
            let delta = &v["choices"][0]["delta"];
            state.content |= delta
                .as_object()
                .is_some_and(|d| d.iter().any(|(key, v)| key != "role" && !is_blank(v)));
            let vendor = self.turn.shared.target.config.provider.as_str();
            if vendor == "openrouter"
                || self
                    .turn
                    .search()
                    .is_some_and(|s| s.provider == Some(Vendor::Openrouter))
            {
                if let Some(parts) = delta["reasoning_details"].as_array() {
                    let details = state
                        .chat_fields
                        .entry("reasoning_details")
                        .or_insert_with(|| json!([]));
                    if let Some(items) = details.as_array_mut() {
                        items.extend(parts.iter().cloned());
                    }
                }
            }
            // Preserve the original field and chunk order. Different models behind
            // the same service may return different reasoning representations.
            let fields: &[&str] = match vendor {
                "together" => &["reasoning", "reasoning_content"],
                "cerebras" => &["reasoning"],
                "volcengine" => &["encrypted_content"],
                _ => &[],
            };
            for &field in fields {
                if let Some(part) = delta[field].as_str() {
                    if let Value::String(text) =
                        state.chat_fields.entry(field).or_insert_with(|| json!(""))
                    {
                        text.push_str(part);
                    }
                }
            }
        }
        let vendor = state
            .search
            .as_ref()
            .and_then(|s| s.route.protocol_provider);
        for raw in [
            v.get("usageMetadata"),
            v.get("usage"),
            v.pointer("/message/usage"),
            v.pointer("/response/usage"),
        ]
        .into_iter()
        .flatten()
        {
            state.counts.observe(api, raw, vendor);
        }
        if let Some(n) = v
            .pointer("/response/tool_usage/web_search/num_requests")
            .or_else(|| v.pointer("/tool_usage/web_search/num_requests"))
            .and_then(Value::as_u64)
        {
            state.counts.searches = Some(n);
        }
        if let Some(error) = error {
            state.code = self.public_code(&error);
            state.fault = Some(self.classify(None, &error));
        }
        let stop = v
            .pointer("/choices/0/finish_reason")
            .or_else(|| v.pointer("/delta/stop_reason"))
            .and_then(Value::as_str);
        let fault = match stop {
            Some("model_context_window_exceeded") => Some(Fault::Overflow),
            Some("network_error") => Some(Fault::Connection),
            _ => None,
        };
        // An error that the provider reported says more than the stop reason.
        if let (Some(stop), Some(fault), None) = (stop, fault, state.fault) {
            state.code = Some(stop.into());
            state.reason = Some(format!("provider stopped ({stop})"));
            state.fault = Some(fault);
        }
        if let Some(collector) = &mut state.search {
            collector.observe(kind, v);
        }
    }

    fn failed(&self, error: &AiError) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        // Refused by the runtime itself. What the transport reports afterwards
        // must not turn that into a retry.
        if state.reason.is_some() {
            return;
        }
        // An error that the provider reported explains the end of its stream.
        if state.fault.is_some() && !matches!(error, AiError::Provider { .. }) {
            return;
        }
        state.fault = Some(match error {
            AiError::Http {
                status: Some(status),
                message,
            }
            | AiError::HttpRetryAfter {
                status, message, ..
            } => {
                state.status = Some(*status);
                state.retry_after = error.retry_after();
                let raw = serde_json::from_str::<Value>(message).unwrap_or_default();
                state.code = self.public_code(&raw);
                let fault = self.classify(Some(*status), &raw);
                // Behind a gateway the account can change with each request.
                if self.turn.shared.target.config.provider == "opencode-go" {
                    state.limit = go_limit(&raw, state.retry_after);
                }
                state.reason = Some(match &state.code {
                    _ if fault == Fault::Quota && self.is_zai() => {
                        format!("Z.ai quota unavailable (HTTP {status})")
                    }
                    Some(code) => format!("provider HTTP {status} ({code})"),
                    None => format!("provider HTTP {status}"),
                });
                fault
            }
            AiError::Http {
                status: None,
                message,
            } => {
                state.reason = Some(
                    if message.contains("connect=true") {
                        "provider connection failed"
                    } else if message.contains("body=true") {
                        "provider response stream interrupted"
                    } else {
                        "provider transport error"
                    }
                    .into(),
                );
                Fault::Connection
            }
            AiError::Timeout { message } => {
                state.reason = Some(
                    if message == crate::ai::providers::SEMANTIC_IDLE {
                        crate::ai::providers::SEMANTIC_IDLE
                    } else {
                        "provider request timed out"
                    }
                    .into(),
                );
                Fault::Timeout
            }
            AiError::Interrupted { .. } => {
                state.reason = Some("provider response stream interrupted".into());
                Fault::Connection
            }
            AiError::Provider { code, message } => {
                let raw = serde_json::from_str::<Value>(message).ok();
                match code.as_str() {
                    "tls_error" => {
                        state.reason =
                            Some("TLS certificate or handshake verification failed".into());
                        Fault::Terminal
                    }
                    "invalid_request" => {
                        state.reason = Some("invalid HTTP request".into());
                        Fault::Terminal
                    }
                    "invalid_gemini_message" => {
                        state.reason = Some(message.clone());
                        Fault::Terminal
                    }
                    _ => {
                        let raw = raw.unwrap_or_else(|| json!({"code":code}));
                        state.code = self.public_code(&raw);
                        state.reason = Some(provider_error(state.code.as_deref()));
                        self.classify(None, &raw)
                    }
                }
            }
            AiError::Sse { message } => {
                state.reason = Some(
                    if message == crate::ai::providers::TOOL_ARGUMENTS_TOO_LARGE {
                        crate::ai::providers::TOOL_ARGUMENTS_TOO_LARGE
                    } else {
                        "provider event stream error"
                    }
                    .into(),
                );
                Fault::Terminal
            }
            AiError::Auth { .. } => {
                state.reason = Some("provider authentication failed".into());
                Fault::Auth
            }
            AiError::Schema { .. } => {
                state.reason = Some("provider tool arguments failed schema validation".into());
                Fault::Terminal
            }
            AiError::Usage { .. } => {
                state.reason = Some("provider usage data invalid".into());
                Fault::Terminal
            }
            AiError::Abort { .. } => {
                state.reason = Some("request aborted".into());
                Fault::Terminal
            }
        });
    }
}

fn provider_error(code: Option<&str>) -> String {
    match code {
        Some(code) => format!("provider error ({code})"),
        None => "provider error".into(),
    }
}

/// Some gateways send every field in each chunk, also the unused ones.
fn is_blank(v: &Value) -> bool {
    match v {
        Value::Null | Value::Bool(false) => true,
        Value::String(s) => s.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        _ => false,
    }
}

fn http_status(code: &Value) -> Option<u16> {
    let status = u16::try_from(code.as_u64()?).ok()?;
    (400..600).contains(&status).then_some(status)
}

/// Machine-readable codes in an error payload, most specific first. A code is
/// one short ASCII word, so provider prose never passes.
fn error_codes(v: &Value) -> Vec<String> {
    let error = v.get("error").unwrap_or(v);
    // Google error details carry a `reason`.
    let reasons = error["details"].as_array().into_iter().flatten();
    [error.pointer("/details/error_code")]
        .into_iter()
        .chain(reasons.map(|detail| detail.get("reason")))
        .chain(["code", "type", "status"].map(|field| error.get(field)))
        .flatten()
        .filter_map(|code| match code {
            Value::String(code) => Some(code.clone()),
            Value::Number(_) if http_status(code).is_none() => Some(code.to_string()),
            _ => None,
        })
        .filter(|s| {
            // The type of a flat error event names the event.
            !matches!(s.as_str(), "" | "error")
                && s.len() <= 64
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fault_classification_ignores_provider_prose() {
        assert_eq!(
            zai_fault(&json!({"error":{"code":"1113"}})),
            Some(Fault::Quota)
        );
        assert_eq!(
            zai_fault(&json!({"error":{"code":1113}})),
            Some(Fault::Quota)
        );
        assert!(zai_fault(&json!({"error":{"message":"1113"}})).is_none());
        assert_eq!(
            Fault::classify(Some(403), &json!({"message":"429 overloaded"})),
            Fault::Terminal
        );
        assert_eq!(
            Fault::classify(Some(429), &json!({"error":{"code":"insufficient_quota"}})),
            Fault::Quota
        );
        assert_eq!(
            Fault::classify(
                Some(400),
                &json!({"error":{"code":"context_length_exceeded"}})
            ),
            Fault::Overflow
        );
        assert_eq!(Fault::classify(Some(429), &Value::Null), Fault::RateLimit);
        for (error, fault) in [
            (
                json!({"code":400,"status":"INVALID_ARGUMENT","details":[{"reason":"API_KEY_INVALID"}]}),
                Fault::Auth,
            ),
            (
                json!({"type":"rate_limit_error","details":{"error_code":"enforced_spend_limit_reached"}}),
                Fault::Quota,
            ),
            (json!({"code":503,"message":"overloaded"}), Fault::Retryable),
            (json!({"message":"rate_limit_error"}), Fault::Terminal),
        ] {
            assert_eq!(Fault::classify(None, &json!({"error":error})), fault);
        }
    }

    #[test]
    fn error_codes_accept_ascii_codes_and_reject_prose() {
        assert_eq!(
            error_codes(&json!({"error":{"code":"invalid_api_key","message":"secret"}})),
            ["invalid_api_key"]
        );
        assert_eq!(
            error_codes(&json!({"error":{"type":"rate_limit_error"}})),
            ["rate_limit_error"]
        );
        assert!(error_codes(&json!({"error":{"code":"has spaces"}})).is_empty());
        assert!(error_codes(&json!({"error":{"message":"only prose"}})).is_empty());
    }
}
