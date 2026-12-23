// SPDX-License-Identifier: Apache-2.0
//! Prompt caching. Vendors bill a repeated request prefix at a fraction of the
//! input price, but some only cache what is marked, and some only find the cache
//! when every request of a conversation names it. This is the one place that
//! adds either. Vendors not listed here cache without being asked.
use crate::{catalog, config::Config};
use rpi_ai::Api;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CacheRetention {
    None,
    #[default]
    Short,
    Long,
}

impl Config {
    /// Names the conversation without exposing the host's session ID.
    /// OpenAI accepts at most 64 characters, the length of this digest.
    fn cache_key(&self) -> String {
        format!("{:x}", Sha256::digest(self.session_id.as_bytes()))
    }

    /// Chat endpoints that route by header instead of a body field.
    pub(crate) fn cache_headers(&self) -> Option<BTreeMap<String, String>> {
        if self.cache_retention == CacheRetention::None {
            return None;
        }
        let name = match (self.provider.as_str(), &self.api) {
            ("xai", Api::OpenaiCompletions) => "x-grok-conv-id",
            ("openrouter", _) => "x-session-id",
            ("opencode-go", _) => "x-session-affinity",
            _ => return None,
        };
        Some(BTreeMap::from([(name.into(), self.cache_key())]))
    }

    /// Runs before native search adds its own tools: their limits can change
    /// between requests, and the mark must stay on the host's stable tools.
    pub(crate) fn cache_request(&self, body: &mut Value) {
        if self.cache_retention == CacheRetention::None {
            return;
        }
        match self.api {
            Api::AnthropicMessages => mark(body, &self.cache_control()),
            Api::OpenaiCompletions
                if self.provider == "openrouter"
                    && (self.model.starts_with("anthropic/")
                        || self.model.starts_with("qwen/")) =>
            {
                mark(body, &self.cache_control())
            }
            Api::OpenaiCompletions
                if matches!(
                    self.provider.as_str(),
                    "openai"
                        | "azure-openai"
                        | "moonshot"
                        | "moonshot-cn"
                        | "mistral"
                        | "fireworks"
                        | "together"
                        | "volcengine"
                ) =>
            {
                body["prompt_cache_key"] = json!(self.cache_key())
            }
            Api::OpenaiResponses => body["prompt_cache_key"] = json!(self.cache_key()),
            _ => {}
        }
    }

    // Direct vendors other than Claude's document only the default lifetime.
    // A gateway or custom endpoint is the host's own knowledge.
    fn cache_control(&self) -> Value {
        let hour = match self.provider.as_str() {
            "anthropic" => true,
            "openrouter" => self.model.starts_with("anthropic/"),
            provider => catalog::preset(provider, self.plan.as_deref())
                .is_none_or(|p| p.access != catalog::Access::Api),
        };
        if self.cache_retention == CacheRetention::Long && hour {
            json!({"type":"ephemeral","ttl":"1h"})
        } else {
            json!({"type":"ephemeral"})
        }
    }
}

/// Four marks, the most a request may carry: tools, system prompt, the end of
/// the conversation, and the end of the previous request. The vendor looks back
/// only 20 blocks from a mark for an earlier entry. A reply with many search
/// blocks is longer than that, so the previous end is marked again.
fn mark(body: &mut Value, control: &Value) {
    if let Some(tool) = body
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .and_then(|tools| tools.last_mut())
    {
        tool["cache_control"] = control.clone();
    }
    if let Some(system) = body.get_mut("system") {
        mark_content(system, control);
    }
    let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    if let Some(first) = messages
        .first_mut()
        .filter(|m| matches!(m["role"].as_str(), Some("system" | "developer")))
    {
        mark_content(&mut first["content"], control);
    }
    let input = |m: &Value| matches!(m["role"].as_str(), Some("user" | "tool"));
    let end = messages.iter().rposition(input);
    let previous = messages
        .iter()
        .rposition(|m| m["role"] == "assistant")
        .and_then(|reply| messages[..reply].iter().rposition(input));
    for i in [end, previous].into_iter().flatten() {
        mark_content(&mut messages[i]["content"], control);
    }
}

fn mark_content(content: &mut Value, control: &Value) {
    if let Some(text) = content.as_str().filter(|text| !text.is_empty()) {
        *content = json!([{"type":"text","text":text,"cache_control":control}]);
    } else if let Some(block) = content.as_array_mut().and_then(|blocks| {
        // An empty text block cannot be marked.
        blocks.iter_mut().rfind(|b| b["text"] != "")
    }) {
        block["cache_control"] = control.clone();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(provider: &str, api: &str, model: &str, retention: &str) -> Config {
        serde_json::from_value(json!({
            "sessionDir":"/tmp/s","sessionId":"s".repeat(128),"provider":provider,"api":api,
            "baseUrl":"https://example.org","model":model,"contextWindow":32000,"maxTokens":2048,
            "cacheRetention":retention
        }))
        .unwrap()
    }

    fn request(config: &Config) -> Value {
        let mut body = json!({"tools":[{"name":"a"},{"name":"b"}],"messages":[
            {"role":"system","content":"rules"},{"role":"user","content":"goal"},
            {"role":"assistant","content":"working"},
            {"role":"tool","content":"one"},{"role":"tool","content":"two"}]});
        config.cache_request(&mut body);
        body
    }

    #[test]
    fn vendors_get_only_the_hint_they_document() {
        const CHAT: &str = "openai-completions";
        for (provider, api, key, header) in [
            ("openai", CHAT, true, None),
            ("moonshot", CHAT, true, None),
            ("mistral", CHAT, true, None),
            ("deepseek", CHAT, false, None),
            ("zai", CHAT, false, None),
            ("my-server", CHAT, false, None),
            ("openai", "openai-responses", true, None),
            ("xai", "openai-responses", true, None),
            ("xai", CHAT, false, Some("x-grok-conv-id")),
            ("openrouter", CHAT, false, Some("x-session-id")),
            ("opencode-go", CHAT, false, Some("x-session-affinity")),
            ("google", "google-generative-ai", false, None),
        ] {
            let on = config(provider, api, "m", "short");
            let body = request(&on);
            assert!(!body.to_string().contains("cache_control"), "{provider}");
            let sent = body["prompt_cache_key"].as_str();
            assert_eq!(sent.map(str::len), key.then_some(64), "{provider}/{api}");
            let headers = on.cache_headers().unwrap_or_default();
            assert_eq!(headers.keys().next().map(String::as_str), header);

            let off = config(provider, api, "m", "none");
            assert!(request(&off).get("prompt_cache_key").is_none());
            assert!(off.cache_headers().is_none());
        }
    }

    #[test]
    fn openrouter_marks_this_request_and_the_end_of_the_previous_one() {
        let body = request(&config(
            "openrouter",
            "openai-completions",
            "anthropic/claude",
            "long",
        ));
        let control = json!({"type":"ephemeral","ttl":"1h"});
        let text = |t: &str| json!([{"type":"text","text":t,"cache_control":control}]);
        assert_eq!(body["tools"][1]["cache_control"], control);
        assert_eq!(body["messages"][0]["content"], text("rules"));
        assert_eq!(body["messages"][1]["content"], text("goal"));
        assert_eq!(body["messages"][3]["content"], "one");
        assert_eq!(body["messages"][4]["content"], text("two"));
        assert_eq!(body.to_string().matches("cache_control").count(), 4);

        let qwen = config("openrouter", "openai-completions", "qwen/q", "long");
        assert!(!request(&qwen).to_string().contains("ttl"));
    }

    #[test]
    fn an_hour_is_asked_only_where_it_is_known_to_work() {
        for (provider, hour) in [("anthropic", true), ("magpie", true), ("minimax", false)] {
            let control = config(provider, "anthropic-messages", "m", "long").cache_control();
            assert_eq!(control["ttl"] == "1h", hour, "{provider}");
        }
    }
}
