// SPDX-License-Identifier: Apache-2.0
//! Explicit host input only. No discovery of cwd, provider files or shell state.
use crate::{search::SearchConfig, Result};
use rpi_ai::model::{OpenaiCompletionsCompat, OpenaiThinkingFormat};
use rpi_ai::providers::{
    anthropic::AnthropicProvider, openai_completions::OpenAiCompletionsProvider,
    openai_responses::OpenAiResponsesProvider,
};
use rpi_ai::{Api, Model, Provider, StreamingProtocolCompat, ThinkingLevel};
use serde::Deserialize;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes).ok()?;
    let key = String::from_utf8(bytes).ok()?;
    (!key.trim().is_empty() && !key.chars().any(char::is_control)).then_some(key)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Config {
    pub session_dir: PathBuf,
    pub session_id: String,
    pub provider: String,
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
    pub compact_at: Option<u64>,
    pub token_limit: Option<u64>,
    pub max_retries: Option<u32>,
    pub timeout_ms: Option<u64>,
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
    pub client: reqwest::Client,
    pub config: Config,
    pub key: Option<String>,
}

pub(crate) fn endpoint(url: &str, local: bool) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(url).map_err(|_| "invalid endpoint")?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host().is_none()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !(parsed.scheme() == "https" || local && parsed.scheme() == "http")
    {
        return Err("endpoints require HTTPS except explicitly local HTTP; credentials, query and fragments are not permitted".into());
    }
    Ok(parsed)
}

impl Config {
    pub(crate) fn load(path: &Path) -> Result<Self> {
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
        let config: Self = serde_json::from_slice(&input)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        endpoint(&self.base_url, self.local)?;
        if self.provider.trim().is_empty()
            || self.model.trim().is_empty()
            || self.context_window <= self.max_tokens
            || self.context_window > i32::MAX as u64
            || self.max_tokens == 0
            || self.compact_at == Some(0)
            || self.max_retries.is_some_and(|n| n > 10)
            || self.timeout_ms == Some(0)
        {
            return Err(
                "invalid model, context window, token limit, retry or timeout settings".into(),
            );
        }
        if !matches!(
            self.api,
            Api::OpenaiCompletions | Api::OpenaiResponses | Api::AnthropicMessages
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

    pub(crate) fn prompt(&self) -> String {
        let mut prompt = self.system_prompt.clone();
        for skill in &self.skills {
            prompt.push_str(&format!("\n\n## {}\n{}", skill.name, skill.content));
        }
        prompt
    }

    pub(crate) fn bind(self, key: Option<String>) -> Result<Target> {
        if key.is_none()
            && self.search.as_ref().is_some_and(|config| {
                config.mode != crate::search::Mode::Native && config.max_searches != Some(0)
            })
        {
            return Err("independent search needs an explicitly supplied credential".into());
        }
        if key.is_none() && !self.local {
            return Err("use --rpc-startup-credential for this endpoint".into());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|_| "cannot create HTTP client")?;
        let mut model = Model::new(
            &self.model,
            &self.model,
            self.api.clone(),
            &self.provider,
            &self.base_url,
        );
        model.context_window = self.context_window;
        model.max_tokens = self.max_tokens;
        model.reasoning = self.thinking.is_some_and(|t| t != ThinkingLevel::Off);
        if self.api == Api::OpenaiCompletions {
            let replay = matches!(
                self.thinking_format,
                Some(OpenaiThinkingFormat::Deepseek | OpenaiThinkingFormat::Zai)
            );
            model.compat = Some(StreamingProtocolCompat::OpenaiCompletions(
                OpenaiCompletionsCompat {
                    thinking_format: self.thinking_format,
                    requires_reasoning_content: Some(replay && model.reasoning),
                    supports_reasoning_effort: self.supports_reasoning_effort,
                    supports_usage_in_streaming: Some(true),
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
                    key.clone(),
                    client.clone(),
                    models,
                ))
            }
            Api::OpenaiResponses => {
                Arc::new(OpenAiResponsesProvider::with_models_without_env_api_key(
                    &self.provider,
                    key.clone(),
                    client.clone(),
                    models,
                ))
            }
            Api::AnthropicMessages => Arc::new(AnthropicProvider::with_models_without_env_api_key(
                key.clone(),
                client.clone(),
                models,
            )),
            _ => return Err("unsupported provider".into()),
        };
        Ok(Target {
            provider,
            model,
            config: self,
            client,
            key,
        })
    }
}

impl Target {
    pub(crate) fn contains_secret(&self, value: &serde_json::Value) -> bool {
        fn includes(value: &serde_json::Value, secret: &str) -> bool {
            match value {
                serde_json::Value::String(s) => s.contains(secret),
                serde_json::Value::Object(obj) => obj
                    .iter()
                    .any(|(k, v)| k.contains(secret) || includes(v, secret)),
                serde_json::Value::Array(items) => items.iter().any(|v| includes(v, secret)),
                _ => false,
            }
        }
        self.key
            .as_deref()
            .is_some_and(|secret| includes(value, secret))
    }

    /// Check the assembled stream as well as individual frames: an echoed
    /// credential may straddle chunks or be escaped in a tool argument.
    pub(crate) fn reveals_credential(&self, message: &rpi_ai::AssistantMessage) -> bool {
        self.key.as_ref().is_some_and(|key| {
            message.content.iter().any(|block| match block {
                rpi_ai::Content::Text(t) => t.text.contains(key),
                rpi_ai::Content::Thinking(t) => t.thinking.contains(key),
                rpi_ai::Content::ToolCall(call) => self.contains_secret(&call.arguments),
                rpi_ai::Content::Image(_) => false,
            })
        })
    }
}
