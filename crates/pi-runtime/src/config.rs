// SPDX-License-Identifier: Apache-2.0
//! Explicit host input only. No discovery of cwd, provider files or shell state.
use crate::{cache::CacheRetention, catalog, search::SearchConfig, Result};
use rpi_ai::model::{OpenaiCompletionsCompat, OpenaiThinkingFormat};
use rpi_ai::providers::{
    anthropic::AnthropicProvider, openai_completions::OpenAiCompletionsProvider,
    openai_responses::OpenAiResponsesProvider,
};
use rpi_ai::{Api, InputModality, Model, Provider, StreamingProtocolCompat, ThinkingLevel};
use serde::Deserialize;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use zeroize::Zeroizing;

pub(crate) type SecretKey = Arc<Zeroizing<String>>;

pub fn read_credential() -> Option<String> {
    let mut stdout = std::io::stdout().lock();
    writeln!(
        stdout,
        "{{\"type\":\"startup_credential_request\",\"protocol\":\"rpi\",\"version\":1}}"
    )
    .ok()?;
    stdout.flush().ok()?;
    drop(stdout);
    let mut input = std::io::stdin().lock();
    let mut n = [0u8; 4];
    input.read_exact(&mut n).ok()?;
    let length = u32::from_be_bytes(n) as usize;
    if !(1..=65536).contains(&length) {
        return None;
    }
    let mut bytes = Zeroizing::new(vec![0; length]);
    input.read_exact(&mut bytes).ok()?;
    let key = String::from_utf8(std::mem::take(&mut *bytes)).ok()?;
    if !key.trim().is_empty() && !key.chars().any(char::is_control) {
        Some(key)
    } else {
        let mut rejected = key;
        zeroize::Zeroize::zeroize(&mut rejected);
        None
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Config {
    pub session_dir: PathBuf,
    pub session_id: String,
    #[serde(default)]
    pub allow_model_change: bool,
    pub provider: String,
    pub plan: Option<String>,
    pub api: Api,
    pub base_url: String,
    pub model: String,
    pub context_window: u64,
    pub max_tokens: u64,
    #[serde(default)]
    pub local: bool,
    #[serde(default)]
    pub system_prompt: String,
    #[serde(default)]
    pub skills: Vec<Skill>,
    pub thinking: Option<ThinkingLevel>,
    pub thinking_format: Option<OpenaiThinkingFormat>,
    pub supports_reasoning_effort: Option<bool>,
    #[serde(default)]
    pub cache_retention: CacheRetention,
    pub compact_at: Option<u64>,
    pub token_limit: Option<u64>,
    pub max_retries: Option<u32>,
    pub timeout_ms: Option<u64>,
    pub stream_idle_timeout_ms: Option<u64>,
    pub input_modalities: Option<Vec<InputModality>>,
    #[serde(default)]
    pub stream_reasoning: bool,
    pub proxy_url: Option<String>,
    #[serde(default)]
    pub use_system_proxy: bool,
    pub search: Option<SearchConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Skill {
    pub name: String,
    pub content: String,
}

pub(crate) struct Target {
    pub model: Model,
    pub provider: Arc<dyn Provider>,
    pub search_client: reqwest::Client,
    pub config: Config,
    pub key: Option<SecretKey>,
}

pub(crate) fn endpoint(url: &str, local: bool) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(url).map_err(|_| "invalid endpoint")?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host().is_none()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !(parsed.scheme() == "https"
            || (local && parsed.scheme() == "http" && is_loopback(&parsed)))
    {
        return Err("endpoints require HTTPS except explicitly local loopback HTTP; credentials, query and fragments are not permitted".into());
    }
    Ok(parsed)
}

pub(crate) fn is_loopback(url: &reqwest::Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

pub(crate) fn startup_key(handoff: bool) -> Result<Option<SecretKey>> {
    if handoff {
        Ok(Some(Arc::new(Zeroizing::new(
            read_credential().ok_or("invalid startup credential")?,
        ))))
    } else {
        Ok(None)
    }
}

pub(crate) fn http_client() -> Result<reqwest::Client> {
    http_client_for("", None, false)
}

pub(crate) fn http_client_for(
    base_url: &str,
    proxy_url: Option<&str>,
    use_system_proxy: bool,
) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if let Some(raw) = proxy_url {
        let parsed = reqwest::Url::parse(raw).map_err(|_| "invalid proxyUrl")?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
            return Err("proxyUrl must use http:// or https:// with a host".into());
        }
        let proxy = reqwest::Proxy::all(parsed.as_str()).map_err(|_| "invalid proxyUrl")?;
        builder = builder.proxy(proxy);
    } else if use_system_proxy {
        match rpi_ai::http::resolve_http_proxy_url_for_target(base_url, None)? {
            Some(proxy_url) => {
                let proxy =
                    reqwest::Proxy::all(proxy_url.as_str()).map_err(|_| "invalid system proxy")?;
                builder = builder.proxy(proxy);
            }
            None => builder = builder.no_proxy(),
        }
    } else {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|_| "cannot create HTTP client".into())
}

impl Config {
    pub(crate) fn read(path: &Path) -> Result<serde_json::Value> {
        if !path.is_absolute() {
            return Err("--host-config requires an absolute path".into());
        }
        let mut input = Vec::new();
        std::fs::File::open(path)
            .map_err(|_| "cannot open host configuration")?
            .take(1_048_577)
            .read_to_end(&mut input)
            .map_err(|_| "cannot read host configuration")?;
        if input.len() > 1_048_576 {
            return Err("host configuration exceeds 1 MiB".into());
        }
        let doc: serde_json::Value = serde_json::from_slice(&input)?;
        if !doc.is_object() {
            return Err("host configuration must be an object".into());
        }
        Ok(doc)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        endpoint(&self.base_url, self.local)?;
        if self.provider.trim().is_empty()
            || self.model.trim().is_empty()
            || self.context_window <= self.max_tokens
            || self.context_window > i32::MAX as u64
            || self.max_tokens == 0
            || self.compact_at == Some(0)
            || self.max_retries.is_some_and(|n| n > 10)
            || self.timeout_ms == Some(0)
            || self.stream_idle_timeout_ms == Some(0)
        {
            return Err(
                "invalid model, context window, token limit, retry or timeout settings".into(),
            );
        }
        if let Some(modalities) = &self.input_modalities {
            if modalities.is_empty() || !modalities.contains(&InputModality::Text) {
                return Err("inputModalities must be non-empty and include 'text'".into());
            }
        }
        if self.proxy_url.is_some() && self.use_system_proxy {
            return Err("specify either proxyUrl or useSystemProxy, not both".into());
        }
        if let Some(raw) = &self.proxy_url {
            let parsed = reqwest::Url::parse(raw).map_err(|_| "invalid proxyUrl")?;
            if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
                return Err("proxyUrl must use http:// or https:// with a host".into());
            }
        }
        if self.use_system_proxy {
            rpi_ai::http::resolve_http_proxy_url_for_target(&self.base_url, None)?;
        }
        if !matches!(
            self.api,
            Api::OpenaiCompletions
                | Api::OpenaiResponses
                | Api::AnthropicMessages
                | Api::GoogleGenerativeAi
        ) {
            return Err("unsupported model protocol".into());
        }
        if self.thinking_format.is_some() && self.api != Api::OpenaiCompletions {
            return Err("thinkingFormat requires openai-completions".into());
        }
        if let Some(config) = &self.search {
            config.validate(self)?;
        }
        Ok(())
    }

    pub(crate) fn access(&self) -> catalog::Access {
        catalog::preset(&self.provider, self.plan.as_deref())
            .map(|s| s.access)
            .unwrap_or(if self.local {
                catalog::Access::Local
            } else {
                catalog::Access::Api
            })
    }

    pub(crate) fn shape_request(&self, body: &mut serde_json::Value) {
        use serde_json::json;
        if self.api == Api::OpenaiCompletions {
            let enabled = self.thinking.is_some_and(|t| t != ThinkingLevel::Off);
            match self.provider.as_str() {
                "qwen" | "qwen-cn" | "siliconflow" | "siliconflow-cn"
                    if self.thinking.is_some() && self.plan.is_none() =>
                {
                    body["enable_thinking"] = json!(enabled)
                }
                "fireworks" if enabled => body["reasoning_history"] = json!("preserved"),
                "cerebras" if enabled => body["reasoning_format"] = json!("parsed"),
                _ => {}
            }
        }
        // Requests are not stored, so the vendor must return its reasoning for
        // the next request to repeat it. xAI reasons without being asked.
        if self.api == Api::OpenaiResponses
            && (self.provider == "xai" || self.thinking.is_some_and(|t| t != ThinkingLevel::Off))
        {
            body["include"] = json!(["reasoning.encrypted_content"]);
        }
    }

    pub(crate) fn prompt(&self) -> String {
        let mut prompt = self.system_prompt.clone();
        for skill in &self.skills {
            prompt.push_str(&format!("\n\n## {}\n{}", skill.name, skill.content));
        }
        prompt
    }

    pub(crate) fn bind(self, key: Option<SecretKey>) -> Result<Target> {
        if key.is_none()
            && self.search.as_ref().is_some_and(|config| {
                matches!(
                    config.mode,
                    crate::search::Mode::Independent | crate::search::Mode::CodingPlan
                ) && config.max_searches != Some(0)
            })
        {
            return Err("independent search needs an explicitly supplied credential".into());
        }
        if key.is_none() && !self.local {
            return Err("use --rpc-startup-credential for this endpoint".into());
        }
        let client = http_client_for(
            &self.base_url,
            self.proxy_url.as_deref(),
            self.use_system_proxy,
        )?;
        let mut model = Model::new(
            &self.model,
            &self.model,
            self.api.clone(),
            &self.provider,
            &self.base_url,
        );
        if let Some(modalities) = &self.input_modalities {
            let mut deduped = Vec::new();
            for modality in modalities {
                if !deduped.contains(modality) {
                    deduped.push(*modality);
                }
            }
            model.input = deduped;
        }
        let plain_key = key.as_ref().map(|k| k.as_str().to_owned());
        model.context_window = self.context_window;
        model.max_tokens = self.max_tokens;
        model.reasoning = self.thinking.is_some_and(|t| t != ThinkingLevel::Off);
        if self.api == Api::OpenaiCompletions {
            let direct = catalog::preset(&self.provider, self.plan.as_deref())
                .is_some_and(|p| p.access == catalog::Access::Api);
            let thinking_format = self
                .thinking_format
                .or_else(|| match self.provider.as_str() {
                    "deepseek" | "volcengine" if self.thinking.is_some() => {
                        Some(OpenaiThinkingFormat::Deepseek)
                    }
                    "zai" | "zhipu" if self.thinking.is_some() => Some(OpenaiThinkingFormat::Zai),
                    _ => None,
                });
            let replay = matches!(
                thinking_format,
                Some(OpenaiThinkingFormat::Deepseek | OpenaiThinkingFormat::Zai)
            );
            model.compat = Some(StreamingProtocolCompat::OpenaiCompletions(
                OpenaiCompletionsCompat {
                    thinking_format,
                    requires_reasoning_content: Some(
                        replay && model.reasoning
                            || matches!(
                                self.provider.as_str(),
                                "moonshot" | "moonshot-cn" | "minimax" | "minimax-cn" | "fireworks"
                            ),
                    ),
                    supports_reasoning_effort: self.supports_reasoning_effort.or(
                        match self.provider.as_str() {
                            "qwen" | "qwen-cn" | "siliconflow" | "siliconflow-cn"
                            | "volcengine" | "minimax" | "minimax-cn" => Some(false),
                            _ => None,
                        },
                    ),
                    supports_usage_in_streaming: Some(self.provider != "cohere"),
                    max_tokens_field: (direct
                        && !matches!(
                            self.provider.as_str(),
                            "openai" | "azure-openai" | "opencode-go" | "groq"
                        ))
                    .then_some(rpi_ai::model::MaxTokensField::MaxTokens),
                    ..Default::default()
                },
            ));
        }
        let models = vec![model.clone()];
        let provider: Arc<dyn Provider> = match self.api {
            Api::OpenaiCompletions if key.is_none() => {
                Arc::new(OpenAiCompletionsProvider::with_models_without_auth(
                    &self.provider,
                    client.clone(),
                    models,
                ))
            }
            Api::OpenaiCompletions => {
                Arc::new(OpenAiCompletionsProvider::with_models_without_env_api_key(
                    &self.provider,
                    plain_key.clone(),
                    client.clone(),
                    models,
                ))
            }
            Api::OpenaiResponses => {
                Arc::new(OpenAiResponsesProvider::with_models_without_env_api_key(
                    &self.provider,
                    plain_key.clone(),
                    client.clone(),
                    models,
                ))
            }
            Api::AnthropicMessages => Arc::new(AnthropicProvider::with_models_without_env_api_key(
                plain_key.clone(),
                client.clone(),
                models,
            )),
            Api::GoogleGenerativeAi => Arc::new(rpi_ai::providers::google::GoogleProvider::new(
                model.clone(),
                client.clone(),
                plain_key.clone(),
            )),
            _ => return Err("unsupported provider".into()),
        };
        drop(plain_key);
        // Loading native roots can outlast a short ledger lookup. Prepare the
        // client at startup and never route loopback queries via a model proxy.
        let search_client = if (self.proxy_url.is_some() || self.use_system_proxy)
            && self
                .search
                .as_ref()
                .and_then(|s| s.magpie_origin(&self))
                .is_some()
        {
            http_client()?
        } else {
            client
        };
        Ok(Target {
            provider,
            model,
            config: self,
            search_client,
            key,
        })
    }
}

pub(crate) fn includes_secret(value: &serde_json::Value, secret: &str) -> bool {
    match value {
        serde_json::Value::String(s) => s.contains(secret),
        serde_json::Value::Object(obj) => obj
            .iter()
            .any(|(k, v)| k.contains(secret) || includes_secret(v, secret)),
        serde_json::Value::Array(items) => items.iter().any(|v| includes_secret(v, secret)),
        _ => false,
    }
}

impl Target {
    /// What remains for the input beside the largest reply.
    pub(crate) fn input_window(&self) -> u64 {
        self.config.context_window - self.config.max_tokens
    }

    pub(crate) fn contains_secret(&self, value: &serde_json::Value) -> bool {
        self.key
            .as_ref()
            .is_some_and(|secret| includes_secret(value, secret.as_str()))
    }

    /// A provider may quote a part of the credential where a code belongs, or
    /// behind a prefix of its own.
    pub(crate) fn quotes_credential(&self, code: &str) -> bool {
        self.key.as_ref().is_some_and(|key| {
            let secret = key.as_str();
            let run = secret.len().min(6);
            code.as_bytes()
                .windows(run)
                .any(|part| secret.as_bytes().windows(run).any(|s| s == part))
        })
    }

    /// Check the assembled stream as well as individual frames: an echoed
    /// credential may straddle chunks or be escaped in a tool argument.
    pub(crate) fn reveals_credential(&self, message: &rpi_ai::AssistantMessage) -> bool {
        self.key.as_ref().is_some_and(|key| {
            let secret = key.as_str();
            message
                .error_message
                .as_deref()
                .is_some_and(|m| m.contains(secret))
                || message.content.iter().any(|block| match block {
                    rpi_ai::Content::Text(t) => t.text.contains(secret),
                    rpi_ai::Content::Thinking(t) => t.thinking.contains(secret),
                    rpi_ai::Content::ToolCall(call) => {
                        call.id.contains(secret)
                            || call.name.contains(secret)
                            || self.contains_secret(&call.arguments)
                    }
                    rpi_ai::Content::Image(_) => false,
                })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_requires_loopback_for_local_http() {
        assert!(endpoint("https://api.example.com/v1", false).is_ok());
        assert!(endpoint("http://127.0.0.1:8080/v1", true).is_ok());
        assert!(endpoint("http://[::1]:8080/v1", true).is_ok());
        assert!(endpoint("http://localhost:8080/v1", true).is_ok());
        assert!(endpoint("http://example.invalid/v1", true).is_err());
        assert!(endpoint("http://192.168.1.5:8080/v1", true).is_err());
        assert!(endpoint("http://127.0.0.1:8080/v1", false).is_err());
    }

    #[test]
    fn reveals_credential_checks_tool_name_id_and_error_message() {
        let secret = Arc::new(Zeroizing::new("sk-\"a\\b".to_owned()));
        let cfg: Config = serde_json::from_value(serde_json::json!({
            "sessionDir": "/tmp/s",
            "sessionId": "s",
            "provider": "local",
            "api": "openai-completions",
            "baseUrl": "http://127.0.0.1:8080/v1",
            "model": "m",
            "contextWindow": 4096,
            "maxTokens": 512,
            "local": true
        }))
        .unwrap();
        let target = cfg.bind(Some(secret.clone())).unwrap();
        assert!(target.contains_secret(&serde_json::json!({"k": "sk-\"a\\b"})));
        let mut err_msg = rpi_ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        err_msg.error_message = Some(secret.as_str().to_owned());
        let mut id_msg = rpi_ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        id_msg.content.push(rpi_ai::Content::tool_call(
            secret.as_str(),
            "ok",
            serde_json::json!({}),
        ));
        let mut name_msg = rpi_ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        name_msg.content.push(rpi_ai::Content::tool_call(
            "id",
            secret.as_str(),
            serde_json::json!({}),
        ));
        for msg in [err_msg, id_msg, name_msg] {
            assert!(target.reveals_credential(&msg));
        }
    }

    #[test]
    fn proxy_and_modality_validation_fail_closed() {
        let base = |extra: serde_json::Value| {
            let mut v = serde_json::json!({
                "sessionDir": "/tmp/s",
                "sessionId": "s",
                "provider": "local",
                "api": "openai-completions",
                "baseUrl": "https://api.example.com/v1",
                "model": "m",
                "contextWindow": 4096,
                "maxTokens": 512
            });
            for (k, val) in extra.as_object().unwrap() {
                v[k] = val.clone();
            }
            serde_json::from_value::<Config>(v).unwrap().validate()
        };
        assert!(base(serde_json::json!({"proxyUrl": "socks5://127.0.0.1:1080"})).is_err());
        assert!(base(serde_json::json!({
            "proxyUrl": "http://127.0.0.1:8080",
            "useSystemProxy": true
        }))
        .is_err());
        assert!(base(serde_json::json!({"inputModalities": ["image"]})).is_err());
        assert!(base(serde_json::json!({"streamIdleTimeoutMs": 0})).is_err());
        assert!(base(serde_json::json!({
            "proxyUrl": "http://127.0.0.1:8080",
            "inputModalities": ["text", "image"],
            "streamIdleTimeoutMs": 1500
        }))
        .is_ok());
    }

    #[test]
    fn http_client_supports_tls_1_3() {
        assert!(reqwest::Client::builder()
            .min_tls_version(reqwest::tls::Version::TLS_1_3)
            .build()
            .is_ok());
    }
}
