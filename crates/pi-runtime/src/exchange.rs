// SPDX-License-Identifier: Apache-2.0
//! A single physical request. Accounting and server tool observations happen
//! before provider normalization loses absent fields and opaque signatures.
use crate::{
    host::Turn,
    journal::Record,
    search::{Collector, Mode, Vendor},
    usage::Counts,
    writer::write_line,
    Result,
};
use rpi_ai::{provider::ProviderExchange, AiError, Api};
use serde_json::{json, Value};
use std::sync::{atomic::Ordering, Arc, Mutex};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum Fault {
    Overflow,
    Retryable,
    Terminal,
}

// Z.ai uses HTTP 429 both for rate limits and for exhausted resource packages.
fn zai_quota_code(v: &Value) -> Option<u64> {
    let error = v.get("error").unwrap_or(v);
    ["code", "type"]
        .into_iter()
        .filter_map(|field| error.get(field))
        .find_map(|v| {
            v.as_u64()
                .or_else(|| v.as_str()?.parse().ok())
                .filter(|c| matches!(c, 1113 | 1308 | 1313 | 1316..=1319))
        })
}

impl Fault {
    fn classify(status: Option<u16>, v: &Value) -> Self {
        let error = v.get("error").unwrap_or(v);
        let code = error.get("code").and_then(Value::as_str);
        let kind = error.get("type").and_then(Value::as_str);
        for code in [code, kind].into_iter().flatten() {
            match code {
                "context_length_exceeded"
                | "model_context_window_exceeded"
                | "context_window_exceeded"
                | "prompt_too_long"
                | "input_too_long" => return Self::Overflow,
                "insufficient_quota"
                | "billing_error"
                | "invalid_api_key"
                | "authentication_error"
                | "permission_error"
                | "quota_exceeded" => return Self::Terminal,
                _ => {}
            }
        }
        if matches!(status, Some(400 | 401 | 402 | 403 | 404 | 422)) {
            return Self::Terminal;
        }
        if matches!(status, Some(408 | 409 | 429 | 500..=599))
            || [code, kind].iter().any(|code| {
                matches!(
                    code,
                    Some(
                        "rate_limit_exceeded"
                            | "rate_limit_error"
                            | "overloaded_error"
                            | "server_error"
                            | "api_error"
                    )
                )
            })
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
    search: Option<Collector>,
    fault: Option<Fault>,
    status: Option<u16>,
    reason: Option<String>,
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
    pub fault: Option<Fault>,
    pub error: Option<String>,
    pub paused: bool,
}

impl Exchange {
    pub(crate) fn begin(turn: Arc<Turn>, records: &[Record], summary: bool) -> Result<Arc<Self>> {
        let shared = &turn.shared;
        let search = turn.search().filter(|_| !summary);
        let remaining = search
            .map(|s| s.remaining(&shared.journal.usage(&turn.id)?))
            .transpose()?
            .flatten();
        let force = search.is_some_and(|s| s.required) && !turn.searched.load(Ordering::Acquire);
        if force && remaining == Some(0) {
            return Err("required search exceeds turn limit".into());
        }
        let native = search.filter(|s| s.mode == Mode::Native && remaining != Some(0));
        let kind = if summary {
            "compaction"
        } else if native.is_some() {
            "native_search"
        } else {
            "model"
        };
        let attempt =
            shared
                .journal
                .start_request(&turn.id, kind, shared.target.config.token_limit)?;
        let collector =
            native.map(|s| Collector::new(s.provider, &turn.id, &attempt, shared.writer.clone()));
        let history = records
            .iter()
            .filter(|r| r.message.is_assistant())
            .map(|r| r.metadata["search"]["replay"].clone())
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

    pub(crate) async fn finish(
        &self,
        reply: Option<&mut rpi_ai::AssistantMessage>,
    ) -> Result<Observation> {
        let success = reply.is_some();
        let mut state = std::mem::take(
            &mut *self
                .state
                .lock()
                .map_err(|_| "provider observation unavailable")?,
        );
        let mut paused = false;
        let mut metadata = json!({"attemptId":self.attempt,"turnId":self.turn.id});
        if let Some(search) = state.search.as_mut() {
            paused = search.paused;
            let result = search.close(reply);
            if success && result.is_ok() {
                if search.searches > 0 {
                    self.turn.searched.store(true, Ordering::Release);
                }
                if self
                    .turn
                    .search()
                    .is_some_and(|c| c.provider == Vendor::Openai)
                {
                    // Count completed Responses calls only after validating the stream.
                    state.counts.searches = Some(search.searches);
                    state.counts.page_reads = Some(search.reads);
                }
            }
            match result {
                Ok(value) => metadata["search"] = value,
                Err(err) => state.reason = Some(err.to_string()),
            }
        }
        let s = &self.turn.shared;
        let event =
            s.journal
                .finish_request(&self.turn.id, &self.attempt, self.kind, &state.counts)?;
        write_line(&s.writer, &event).await;
        metadata["usage"] = json!(state.counts);
        let error = state
            .reason
            .or_else(|| state.status.map(|status| format!("provider HTTP {status}")));
        Ok(Observation {
            metadata,
            fault: state.fault,
            error,
            paused,
        })
    }

    fn prepare_body(&self, body: &mut Value) -> std::result::Result<(), String> {
        if self.kind == "compaction" {
            return Ok(());
        }
        let api = &self.turn.shared.target.model.api;
        if self.history.iter().any(|v| !v.is_null()) {
            let mut assistant = body["messages"]
                .as_array_mut()
                .ok_or("missing provider history")?
                .iter_mut()
                .filter(|m| m["role"] == "assistant");
            for raw in &self.history {
                let m = assistant
                    .next()
                    .ok_or("cannot associate provider replay data")?;
                if !raw.is_null() {
                    match api {
                        Api::AnthropicMessages => m["content"] = raw.clone(),
                        Api::OpenaiCompletions => m["server_tool_calls"] = raw.clone(),
                        _ => return Err("replay data belongs to another protocol".into()),
                    }
                }
            }
            if assistant.next().is_some() {
                return Err("ambiguous provider history".into());
            }
        }
        if let Some(search) = self.turn.search() {
            if self.kind == "native_search" {
                search.add_native(body, self.remaining, self.force)?;
            } else if search.mode != Mode::Native {
                if self.remaining == Some(0) {
                    if let Some(tools) = body["tools"].as_array_mut() {
                        tools.retain(|t| {
                            !matches!(
                                t["function"]["name"].as_str(),
                                Some("web_search" | "web_read")
                            )
                        });
                        if tools.is_empty() {
                            body.as_object_mut()
                                .ok_or("invalid request")?
                                .remove("tools");
                        }
                    }
                } else if self.force {
                    body["tool_choice"] =
                        json!({"type":"function","function":{"name":"web_search"}});
                }
            }
        }
        Ok(())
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

    fn prepare(&self, body: &mut Value) -> std::result::Result<(), String> {
        self.prepare_body(body).inspect_err(|msg| {
            if let Ok(mut s) = self.state.lock() {
                s.reason = Some(msg.clone());
                s.fault = Some(Fault::Terminal);
            }
        })
    }

    fn observe(&self, kind: &str, v: &Value) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if self.turn.shared.target.contains_secret(v) {
            state.reason = Some("provider echoed private credential material".into());
            state.fault = Some(Fault::Terminal);
            self.turn
                .fail("provider echoed private credential material");
            return;
        }
        let api = &self.turn.shared.target.model.api;
        for raw in [
            v.get("usage"),
            v.pointer("/message/usage"),
            v.pointer("/response/usage"),
        ]
        .into_iter()
        .flatten()
        {
            state.counts.observe(api, raw);
        }
        if v.get("error").is_some_and(|e| !e.is_null())
            || matches!(kind, "error" | "response.failed")
        {
            state.fault = Some(Fault::classify(None, v.get("response").unwrap_or(v)));
        }
        if let Some(collector) = &mut state.search {
            collector.observe(kind, v);
        }
    }

    fn failed(&self, error: &AiError) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.fault = Some(match error {
            AiError::Http {
                status: Some(status),
                message,
            } => {
                state.status = Some(*status);
                let raw = serde_json::from_str::<Value>(message).unwrap_or_default();
                if self.turn.shared.target.config.provider == "zai"
                    && zai_quota_code(&raw).is_some()
                {
                    state.reason = Some(format!("Z.ai quota unavailable (HTTP {status})"));
                    Fault::Terminal
                } else {
                    Fault::classify(Some(*status), &raw)
                }
            }
            AiError::Http { status: None, .. } => Fault::Retryable,
            AiError::Provider { code, message } => {
                let raw =
                    serde_json::from_str::<Value>(message).unwrap_or_else(|_| json!({"code":code}));
                Fault::classify(None, &raw)
            }
            _ => Fault::Terminal,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fault_classification_ignores_provider_prose() {
        assert_eq!(
            zai_quota_code(&json!({"error":{"code":"1113"}})),
            Some(1113)
        );
        assert_eq!(zai_quota_code(&json!({"error":{"code":1113}})), Some(1113));
        assert!(zai_quota_code(&json!({"error":{"message":"1113"}})).is_none());
        assert_eq!(
            Fault::classify(Some(403), &json!({"message":"429 overloaded"})),
            Fault::Terminal
        );
        assert_eq!(
            Fault::classify(Some(429), &json!({"error":{"code":"insufficient_quota"}})),
            Fault::Terminal
        );
        assert_eq!(
            Fault::classify(
                Some(400),
                &json!({"error":{"code":"context_length_exceeded"}})
            ),
            Fault::Overflow
        );
        assert_eq!(Fault::classify(Some(429), &Value::Null), Fault::Retryable);
    }
}
