// SPDX-License-Identifier: Apache-2.0
//! Explicit host input only. No discovery of cwd, provider files or shell state.
use crate::ai::model::{
    AnthropicMessagesCompat, MaxTokensField, OpenaiCompletionsCompat, OpenaiThinkingFormat,
};
use crate::ai::providers::{
    anthropic::AnthropicProvider, openai_completions::OpenAiCompletionsProvider,
    openai_responses::OpenAiResponsesProvider,
};
use crate::ai::{
    Api, InputModality, Model, Provider, StreamingProtocolCompat, ThinkingLevel, ThinkingLevelMap,
};
use crate::{cache::CacheRetention, catalog, search::SearchConfig, Result};
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use zeroize::Zeroizing;

pub(crate) type SecretKey = Arc<Zeroizing<String>>;
pub(crate) type SearchCredentials = BTreeMap<String, Vec<SecretKey>>;

const MAX_SEARCH_CREDENTIAL_SLOTS: usize = 32;
const MAX_KEYS_PER_SEARCH_SLOT: usize = 16;

const MAX_CUSTOM_HEADERS: usize = 32;
const MAX_HEADER_NAME_BYTES: usize = 128;
const MAX_HEADER_VALUE_BYTES: usize = 4096;
const MAX_CA_CERT_BYTES: usize = 1_048_576;

const FORBIDDEN_CUSTOM_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "x-goog-api-key",
    "cf-aig-authorization",
    "cookie",
    "set-cookie",
    "host",
    "content-length",
    "content-type",
    "transfer-encoding",
    "connection",
    "te",
    "upgrade",
    "anthropic-version",
    "anthropic-beta",
    "x-magpie-session",
];

fn valid_secret_value(key: &str) -> bool {
    !key.trim().is_empty() && !key.chars().any(char::is_control)
}

pub(crate) fn valid_credential_slot(slot: &str) -> bool {
    (1..=64).contains(&slot.len())
        && slot
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// Major and minor version in a model ID: `claude-opus-4-7`, `gemini-3.6-flash`.
/// A longer number is a release date.
fn model_version(id: &str) -> Option<(u32, u32)> {
    let number = |part: &str| {
        let end = part
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(part.len());
        (1..=2)
            .contains(&end)
            .then(|| part[..end].parse().ok())
            .flatten()
    };
    let mut parts = id.split(['-', '.']);
    let major = parts.find_map(number)?;
    Some((major, parts.next().and_then(number).unwrap_or(0)))
}

/// Whether the vendor documents that the model rejects or ignores a custom
/// temperature. A gateway may serve the model over any protocol and drop the
/// value without an error, so this looks at the model ID alone. An ID without
/// a version follows the newest models.
/// - Claude 4.7 and later: <https://platform.claude.com/docs/en/build-with-claude/thinking/reference/configuration#sampling-parameters>
/// - Gemini 3.5 and later: <https://ai.google.dev/gemini-api/docs/whats-new-gemini-3.6#sampling-parameter-deprecation>
/// - Gemini 2.5 Pro and Flash, now served by later models: <https://ai.google.dev/gemini-api/docs/changelog>
fn model_refuses_temperature(model: &str) -> bool {
    let id = model.to_ascii_lowercase();
    if let Some(name) = name_in_family(&id, "claude-") {
        return model_version(name).is_none_or(|version| version >= (4, 7));
    }
    if let Some(name) = name_in_family(&id, "gemini-") {
        return matches!(name, "2.5-pro" | "2.5-flash")
            || model_version(name).is_none_or(|version| version >= (3, 5));
    }
    false
}

/// The rest of a model ID after its family. A route may precede the family. A
/// model distilled from Claude only mentions it.
fn name_in_family<'a>(id: &'a str, family: &str) -> Option<&'a str> {
    id.match_indices(family)
        .find(|(at, _)| *at == 0 || id[..*at].ends_with(['/', '.', ':']))
        .map(|(at, _)| &id[at + family.len()..])
}

/// Whether the ID names a model of the DeepSeek API that thinks by default:
/// `deepseek-flash`, `deepseek-v4-pro`, and what gateways derive from them.
/// Open weights (`deepseek-ai/...`, `deepseek-r1:8b`), V3, `deepseek-prover-v2`
/// and `deepseek-vl-7b-chat` do not match.
/// <https://api-docs.deepseek.com/quick_start/pricing>
fn deepseek_api_model(model: &str) -> bool {
    let id = model.to_ascii_lowercase();
    name_in_family(&id, "deepseek-").is_some_and(|name| {
        matches!(
            name.split(['-', '.', ':', '@']).next(),
            Some("flash" | "pro")
        ) || name.strip_prefix('v').is_some_and(|version| {
            version.starts_with(|c: char| c.is_ascii_digit())
                && model_version(version) >= Some((4, 0))
        })
    })
}

fn read_stdin_frame(request_line: &str) -> Option<Zeroizing<Vec<u8>>> {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{request_line}").ok()?;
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
    Some(bytes)
}

pub fn read_credential() -> Option<String> {
    let mut bytes = read_stdin_frame(
        "{\"type\":\"startup_credential_request\",\"protocol\":\"rpi\",\"version\":1}",
    )?;
    let mut key = String::from_utf8(std::mem::take(&mut *bytes)).ok()?;
    if valid_secret_value(&key) {
        Some(key)
    } else {
        zeroize::Zeroize::zeroize(&mut key);
        None
    }
}

pub(crate) fn parse_search_credentials_json(bytes: &[u8]) -> Result<SearchCredentials> {
    let raw: serde_json::Value = serde_json::from_slice(bytes)?;
    let serde_json::Value::Object(map) = raw else {
        return Err("search credentials must be a JSON object".into());
    };
    if map.is_empty() || map.len() > MAX_SEARCH_CREDENTIAL_SLOTS {
        return Err("search credentials must contain 1 to 32 slots".into());
    }
    let mut out = BTreeMap::new();
    for (slot, value) in map {
        if !valid_credential_slot(&slot) {
            return Err("invalid search credential slot name".into());
        }
        let keys = match value {
            serde_json::Value::String(mut s) => {
                if !valid_secret_value(&s) {
                    zeroize::Zeroize::zeroize(&mut s);
                    return Err("invalid search credential value".into());
                }
                vec![Arc::new(Zeroizing::new(s))]
            }
            serde_json::Value::Array(items) => {
                if items.is_empty() || items.len() > MAX_KEYS_PER_SEARCH_SLOT {
                    return Err("search credential slot must contain 1 to 16 keys".into());
                }
                let mut list = Vec::with_capacity(items.len());
                for item in items {
                    let serde_json::Value::String(mut s) = item else {
                        return Err("search credential entries must be strings".into());
                    };
                    if !valid_secret_value(&s) {
                        zeroize::Zeroize::zeroize(&mut s);
                        return Err("invalid search credential value".into());
                    }
                    list.push(Arc::new(Zeroizing::new(s)));
                }
                list
            }
            _ => return Err("search credential slot must be a string or array of strings".into()),
        };
        out.insert(slot, keys);
    }
    Ok(out)
}

pub(crate) fn startup_search_keys(handoff: bool) -> Result<SearchCredentials> {
    if !handoff {
        return Ok(BTreeMap::new());
    }
    let bytes = read_stdin_frame(
        "{\"type\":\"startup_search_credential_request\",\"protocol\":\"rpi\",\"version\":1}",
    )
    .ok_or("invalid startup search credential")?;
    parse_search_credentials_json(&bytes)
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
    pub temperature: Option<f64>,
    #[serde(default)]
    pub local: bool,
    #[serde(default)]
    pub allow_lan_http: bool,
    #[serde(default)]
    pub system_prompt: String,
    #[serde(default)]
    pub skills: Vec<Skill>,
    pub thinking: Option<ThinkingLevel>,
    pub thinking_format: Option<OpenaiThinkingFormat>,
    pub supports_reasoning_effort: Option<bool>,
    pub thinking_level_map: Option<ThinkingLevelMap>,
    pub force_adaptive_thinking: Option<bool>,
    pub thinking_budget: Option<u64>,
    pub max_tokens_field: Option<MaxTokensField>,
    pub supports_usage_in_streaming: Option<bool>,
    pub supports_finish_reason: Option<bool>,
    pub requires_reasoning_content: Option<bool>,
    pub reasoning_counts_toward_max_tokens: Option<bool>,
    pub supports_developer_role: Option<bool>,
    #[serde(default)]
    pub cache_retention: CacheRetention,
    pub compact_at: Option<u64>,
    pub token_limit: Option<u64>,
    pub max_retries: Option<u32>,
    pub max_turns: Option<u32>,
    #[serde(default)]
    pub stop_on_tool_loop: bool,
    pub timeout_ms: Option<u64>,
    pub stream_idle_timeout_ms: Option<u64>,
    pub semantic_idle_timeout_ms: Option<u64>,
    pub input_modalities: Option<Vec<InputModality>>,
    #[serde(default)]
    pub stream_reasoning: bool,
    pub proxy_url: Option<String>,
    #[serde(default)]
    pub use_system_proxy: bool,
    pub ca_cert_path: Option<PathBuf>,
    pub headers: Option<BTreeMap<String, String>>,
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
    pub loopback_search_client: reqwest::Client,
    pub search_keys: SearchCredentials,
    pub search_pool: Arc<crate::search::SearchPoolState>,
    pub searcher: Option<Arc<crate::search::BoundSearcher>>,
    pub config: Config,
    pub key: Option<SecretKey>,
}

pub(crate) fn build_provider_instance(
    provider_id: &str,
    api: &Api,
    model: Model,
    client: reqwest::Client,
    key: Option<&SecretKey>,
) -> Result<Arc<dyn Provider>> {
    let plain_key = key.map(|k| Zeroizing::new(k.as_str().to_owned()));
    let key_str = plain_key.as_ref().map(|k| k.as_str().to_owned());
    let reasoning = model.reasoning;
    let model_id = model.id.clone();
    let models = vec![model.clone()];
    let provider: Arc<dyn Provider> = match api {
        Api::OpenaiCompletions if key.is_none() => Arc::new(
            OpenAiCompletionsProvider::with_models_without_auth(provider_id, client, models),
        ),
        Api::OpenaiCompletions => {
            Arc::new(OpenAiCompletionsProvider::with_models_without_env_api_key(
                provider_id,
                key_str,
                client,
                models,
            ))
        }
        Api::OpenaiResponses => {
            let mut provider = OpenAiResponsesProvider::with_models_without_env_api_key(
                provider_id,
                key_str,
                client,
                models,
            );
            if reasoning {
                provider = provider.with_reasoning_summary_models(HashSet::from([model_id]));
            }
            Arc::new(provider)
        }
        Api::AnthropicMessages => Arc::new(AnthropicProvider::with_models_without_env_api_key(
            key_str, client, models,
        )),
        Api::GoogleGenerativeAi => Arc::new(crate::ai::providers::google::GoogleProvider::new(
            model, client, key_str,
        )),
        _ => return Err("unsupported provider".into()),
    };
    drop(plain_key);
    Ok(provider)
}

pub(crate) fn endpoint(url: &str, local: bool) -> Result<reqwest::Url> {
    endpoint_with_lan(url, local, false)
}

pub(crate) fn endpoint_with_lan(
    url: &str,
    local: bool,
    allow_lan_http: bool,
) -> Result<reqwest::Url> {
    if allow_lan_http && !local {
        return Err("allowLanHttp requires local: true".into());
    }
    let parsed = reqwest::Url::parse(url).map_err(|_| "invalid endpoint")?;
    let http_allowed = local
        && parsed.scheme() == "http"
        && (is_loopback(&parsed) || (allow_lan_http && is_lan_host(&parsed)));
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host().is_none()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !(parsed.scheme() == "https" || http_allowed)
    {
        return Err("endpoints require HTTPS except explicitly local loopback HTTP (or LAN HTTP with allowLanHttp); credentials, query and fragments are not permitted".into());
    }
    Ok(parsed)
}

pub(crate) fn is_loopback(url: &reqwest::Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn is_lan_ipv4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    // RFC 1918 private, RFC 3927 link-local, or RFC 6598 Tailscale CGNAT (100.64.0.0/10).
    ip.is_private() || ip.is_link_local() || (o[0] == 100 && (64..=127).contains(&o[1]))
}

fn is_lan_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_lan_ipv4(v4);
    }
    let first = ip.segments()[0];
    // Unique local (fc00::/7, including Tailscale fd7a:115c:a1e0::/48) or link-local (fe80::/10).
    (first & 0xfe00) == 0xfc00 || (first & 0xffc0) == 0xfe80
}

pub(crate) fn is_lan_host(url: &reqwest::Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => is_lan_ipv4(v4),
            IpAddr::V6(v6) => is_lan_ipv6(v6),
        };
    }
    let trimmed = host.trim_end_matches('.');
    let lower = trimmed.to_ascii_lowercase();
    let has_valid_prefix = |suffix: &str| {
        lower.strip_suffix(suffix).is_some_and(|prefix| {
            !prefix.is_empty()
                && !prefix.starts_with('.')
                && !prefix.ends_with('.')
                && !prefix.contains("..")
        })
    };
    has_valid_prefix(".local") || has_valid_prefix(".ts.net")
}

pub(crate) fn validate_headers(
    headers: &BTreeMap<String, String>,
    secret: Option<&str>,
) -> Result<()> {
    if headers.len() > MAX_CUSTOM_HEADERS {
        return Err("too many custom headers".into());
    }
    let mut seen = HashSet::with_capacity(headers.len());
    for (name, value) in headers {
        if name.is_empty()
            || name.len() > MAX_HEADER_NAME_BYTES
            || value.len() > MAX_HEADER_VALUE_BYTES
        {
            return Err("invalid custom header size".into());
        }
        let parsed_name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| "invalid custom header name")?;
        reqwest::header::HeaderValue::from_str(value).map_err(|_| "invalid custom header value")?;
        let lower = parsed_name.as_str().to_owned();
        if !seen.insert(lower.clone()) {
            return Err("duplicate custom header name".into());
        }
        if FORBIDDEN_CUSTOM_HEADERS.contains(&lower.as_str()) {
            return Err(format!("custom header '{name}' is not permitted").into());
        }
        if let Some(secret) = secret {
            if name.contains(secret) || value.contains(secret) {
                return Err("custom headers must not contain credential material".into());
            }
        }
    }
    Ok(())
}

pub(crate) fn load_ca_certificates(path: &Path) -> Result<Vec<reqwest::Certificate>> {
    if !path.is_absolute() {
        return Err("caCertPath requires an absolute path".into());
    }
    let mut input = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| "cannot open caCertPath")?
        .take((MAX_CA_CERT_BYTES + 1) as u64)
        .read_to_end(&mut input)
        .map_err(|_| "cannot read caCertPath")?;
    if input.len() > MAX_CA_CERT_BYTES {
        return Err("caCertPath exceeds 1 MiB".into());
    }
    let certs = reqwest::Certificate::from_pem_bundle(&input)
        .map_err(|_| "invalid PEM certificate in caCertPath")?;
    if certs.is_empty() {
        return Err("caCertPath contains no PEM certificate".into());
    }
    Ok(certs)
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

pub(crate) fn validate_proxy(
    base_url: &str,
    proxy_url: Option<&str>,
    use_system_proxy: bool,
) -> Result<()> {
    if proxy_url.is_some() && use_system_proxy {
        return Err("specify either proxyUrl or useSystemProxy, not both".into());
    }
    if let Some(raw) = proxy_url {
        let parsed = reqwest::Url::parse(raw).map_err(|_| "invalid proxyUrl")?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
            return Err("proxyUrl must use http:// or https:// with a host".into());
        }
    }
    if use_system_proxy {
        crate::ai::http::resolve_http_proxy_url_for_target(base_url, None)?;
    }
    Ok(())
}

pub(crate) fn http_client_for(
    base_url: &str,
    proxy_url: Option<&str>,
    use_system_proxy: bool,
    ca_cert_path: Option<&Path>,
) -> Result<reqwest::Client> {
    validate_proxy(base_url, proxy_url, use_system_proxy)?;
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if let Some(raw) = proxy_url {
        let parsed = reqwest::Url::parse(raw).map_err(|_| "invalid proxyUrl")?;
        let proxy = reqwest::Proxy::all(parsed.as_str()).map_err(|_| "invalid proxyUrl")?;
        builder = builder.proxy(proxy);
    } else if use_system_proxy {
        match crate::ai::http::resolve_http_proxy_url_for_target(base_url, None)? {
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
    if let Some(path) = ca_cert_path {
        for cert in load_ca_certificates(path)? {
            builder = builder.add_root_certificate(cert);
        }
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

    fn effective_thinking_format(&self) -> Option<OpenaiThinkingFormat> {
        if self.api != Api::OpenaiCompletions {
            return None;
        }
        self.thinking_format
            .or_else(|| match self.provider.as_str() {
                "deepseek" | "volcengine" if self.thinking.is_some() => {
                    Some(OpenaiThinkingFormat::Deepseek)
                }
                "zai" | "zhipu" if self.thinking.is_some() => Some(OpenaiThinkingFormat::Zai),
                "qwen" | "qwen-cn" | "siliconflow" | "siliconflow-cn"
                    if self.thinking.is_some() =>
                {
                    Some(OpenaiThinkingFormat::Qwen)
                }
                _ => None,
            })
    }

    fn has_vendor_thinking_syntax(&self) -> bool {
        if self.api != Api::OpenaiCompletions {
            return false;
        }
        matches!(
            self.effective_thinking_format(),
            Some(
                OpenaiThinkingFormat::Deepseek
                    | OpenaiThinkingFormat::Zai
                    | OpenaiThinkingFormat::Qwen
                    | OpenaiThinkingFormat::QwenChatTemplate
            )
        )
    }

    fn effective_supports_reasoning_effort(&self) -> Option<bool> {
        self.supports_reasoning_effort.or_else(|| {
            if self.api != Api::OpenaiCompletions {
                return None;
            }
            if matches!(
                self.thinking_format,
                Some(OpenaiThinkingFormat::Qwen | OpenaiThinkingFormat::QwenChatTemplate)
            ) {
                return Some(false);
            }
            match self.provider.as_str() {
                "qwen" | "qwen-cn" | "siliconflow" | "siliconflow-cn" | "volcengine"
                | "minimax" | "minimax-cn" => Some(false),
                _ => None,
            }
        })
    }

    fn off_mapped_to_null(&self) -> bool {
        matches!(
            self.thinking_level_map
                .as_ref()
                .and_then(|map| map.get(&ThinkingLevel::Off)),
            Some(None)
        )
    }

    /// Other vendors and local servers run the open weights themselves, and
    /// nothing documents that they ignore a temperature.
    fn reaches_deepseek_api(&self) -> bool {
        self.provider == "deepseek"
            || deepseek_api_model(&self.model)
                && catalog::preset(&self.provider, self.plan.as_deref()).is_none_or(|preset| {
                    preset.access == catalog::Access::Gateway
                        || matches!(self.provider.as_str(), "openrouter" | "opencode-go")
                })
    }

    /// DeepSeek thinks unless the request says otherwise, and then ignores the
    /// temperature without an error. Returns what is missing to turn it off.
    /// <https://api-docs.deepseek.com/guides/thinking_mode>
    ///
    /// On Chat Completions DeepSeek itself reads `thinking` and
    /// `reasoning_effort`. OpenRouter documents only the second, and Magpie
    /// reads only that when it translates to another protocol:
    /// <https://openrouter.ai/docs/guides/best-practices/reasoning-tokens>
    fn deepseek_keeps_thinking(&self) -> Option<&'static str> {
        if self.thinking != Some(ThinkingLevel::Off) {
            return Some("set thinking \"off\"");
        }
        if self.off_mapped_to_null() {
            return Some("thinkingLevelMap.off cannot be null");
        }
        match self.api {
            Api::AnthropicMessages => None,
            Api::OpenaiCompletions => {
                let sends_effort_none = self.effective_supports_reasoning_effort() == Some(true)
                    && self
                        .thinking_level_map
                        .as_ref()
                        .and_then(|map| map.get(&ThinkingLevel::Off))
                        .and_then(Option::as_deref)
                        == Some("none");
                let sends_disabled = matches!(
                    self.effective_thinking_format(),
                    Some(OpenaiThinkingFormat::Deepseek | OpenaiThinkingFormat::Zai)
                );
                (!sends_effort_none && !(self.provider == "deepseek" && sends_disabled))
                    .then_some("set supportsReasoningEffort true and thinkingLevelMap.off \"none\"")
            }
            _ => {
                Some("this protocol cannot send that, use openai-completions or anthropic-messages")
            }
        }
    }

    /// A temperature that would not take effect is an error, never dropped.
    /// The configuration is fixed while the process runs, so this covers every
    /// request of the session. Reopening it with another model runs it again.
    fn validate_temperature(&self) -> Result<()> {
        let Some(temperature) = self.temperature else {
            return Ok(());
        };
        let maximum = if self.api == Api::AnthropicMessages {
            1.0
        } else {
            2.0
        };
        if !(0.0..=maximum).contains(&temperature) {
            return Err(format!(
                "temperature must be between 0 and {maximum} for {}",
                self.api.as_str()
            )
            .into());
        }
        if model_refuses_temperature(&self.model) {
            return Err(format!("model '{}' does not support temperature", self.model).into());
        }
        if self.reaches_deepseek_api() {
            if let Some(remedy) = self.deepseek_keeps_thinking() {
                return Err(format!(
                    "DeepSeek ignores temperature unless the request turns thinking off: {remedy}"
                )
                .into());
            }
        }
        // Chat Completions is left out: many servers of that protocol accept
        // both, and OpenAI answers an unsupported combination with an error.
        if matches!(self.api, Api::AnthropicMessages | Api::OpenaiResponses)
            && self.thinking.is_some_and(|t| t != ThinkingLevel::Off)
        {
            return Err(format!(
                "temperature cannot be used with thinking on {}",
                self.api.as_str()
            )
            .into());
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        endpoint_with_lan(&self.base_url, self.local, self.allow_lan_http)?;
        if self.provider.trim().is_empty()
            || self.model.trim().is_empty()
            || self.context_window <= self.max_tokens
            || self.context_window > i32::MAX as u64
            || self.max_tokens == 0
            || self.compact_at == Some(0)
            || self.max_retries.is_some_and(|n| n > 10)
            || self.max_turns == Some(0)
            || self.timeout_ms == Some(0)
            || self.stream_idle_timeout_ms == Some(0)
            || self.semantic_idle_timeout_ms == Some(0)
        {
            return Err(
                "invalid model, context window, token limit, retry, turn or timeout settings"
                    .into(),
            );
        }
        self.validate_temperature()?;
        if let Some(modalities) = &self.input_modalities {
            if modalities.is_empty() || !modalities.contains(&InputModality::Text) {
                return Err("inputModalities must be non-empty and include 'text'".into());
            }
        }
        validate_proxy(
            &self.base_url,
            self.proxy_url.as_deref(),
            self.use_system_proxy,
        )?;
        if let Some(path) = &self.ca_cert_path {
            load_ca_certificates(path)?;
        }
        if let Some(headers) = &self.headers {
            validate_headers(headers, None)?;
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
        if (self.max_tokens_field.is_some()
            || self.supports_usage_in_streaming.is_some()
            || self.supports_finish_reason.is_some()
            || self.requires_reasoning_content.is_some()
            || self.reasoning_counts_toward_max_tokens.is_some()
            || self.supports_developer_role.is_some())
            && self.api != Api::OpenaiCompletions
        {
            return Err(
                "Chat Completions compatibility overrides require openai-completions".into(),
            );
        }
        if self.force_adaptive_thinking.is_some() && self.api != Api::AnthropicMessages {
            return Err("forceAdaptiveThinking requires anthropic-messages".into());
        }
        if let Some(budget) = self.thinking_budget {
            let allows_budget = self.api == Api::GoogleGenerativeAi
                || (self.api == Api::OpenaiCompletions
                    && matches!(
                        self.effective_thinking_format(),
                        Some(OpenaiThinkingFormat::Qwen | OpenaiThinkingFormat::QwenChatTemplate)
                    ));
            if !allows_budget {
                return Err(
                    "thinkingBudget requires google-generative-ai or openai-completions with qwen or qwen-chat-template thinkingFormat"
                        .into(),
                );
            }
            if budget == 0 {
                return Err("thinkingBudget must be positive".into());
            }
        }
        if let Some(map) = &self.thinking_level_map {
            for mapped in map.values().flatten() {
                if mapped.trim().is_empty() || mapped.chars().any(char::is_control) {
                    return Err(
                        "thinkingLevelMap values must be non-empty strings without control characters"
                            .into(),
                    );
                }
            }
        }
        if self.thinking.is_some_and(|t| t != ThinkingLevel::Off)
            && self.effective_supports_reasoning_effort() == Some(false)
            && !self.has_vendor_thinking_syntax()
        {
            return Err(
                "thinking is not supported when supportsReasoningEffort is false without a vendor thinking format"
                    .into(),
            );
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
        if self.api == Api::AnthropicMessages
            && self.thinking == Some(ThinkingLevel::Off)
            && !self.off_mapped_to_null()
        {
            body["thinking"] = json!({"type": "disabled"});
        }
        if self.api == Api::GoogleGenerativeAi
            && self.stream_reasoning
            && body["generationConfig"].get("thinkingConfig").is_some()
        {
            body["generationConfig"]["thinkingConfig"]["includeThoughts"] = json!(true);
        }
    }

    pub(crate) fn prompt(&self) -> String {
        let mut prompt = self.system_prompt.clone();
        for skill in &self.skills {
            prompt.push_str(&format!("\n\n## {}\n{}", skill.name, skill.content));
        }
        prompt
    }

    pub(crate) fn bind(
        self,
        key: Option<SecretKey>,
        search_keys: SearchCredentials,
    ) -> Result<Target> {
        self.bind_inner(key, search_keys, false)
    }

    /// Build a `Target` solely for offline request-body preparation without
    /// requiring credentials, reading CA files, or initializing network searchers.
    pub(crate) fn bind_for_prepare(self) -> Result<Target> {
        self.bind_inner(None, BTreeMap::new(), true)
    }

    fn bind_inner(
        self,
        key: Option<SecretKey>,
        search_keys: SearchCredentials,
        for_prepare: bool,
    ) -> Result<Target> {
        if !for_prepare {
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
            if let Some(headers) = &self.headers {
                for secret in key
                    .iter()
                    .chain(search_keys.values().flatten())
                    .map(|k| k.as_str())
                {
                    validate_headers(headers, Some(secret))?;
                }
            }
        }
        let client = if for_prepare {
            reqwest::Client::builder()
                .no_proxy()
                .build()
                .map_err(|_| "failed to build offline HTTP client")?
        } else {
            http_client_for(
                &self.base_url,
                self.proxy_url.as_deref(),
                self.use_system_proxy,
                self.ca_cert_path.as_deref(),
            )?
        };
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
        model.context_window = self.context_window;
        model.max_tokens = self.max_tokens;
        model.reasoning = self.thinking.is_some_and(|t| t != ThinkingLevel::Off);
        model.thinking_level_map = self.thinking_level_map.clone();
        model.headers = self.headers.clone();
        if self.api == Api::OpenaiCompletions {
            let direct = catalog::preset(&self.provider, self.plan.as_deref())
                .is_some_and(|p| p.access == catalog::Access::Api);
            let thinking_format = self.effective_thinking_format();
            let replay = matches!(
                thinking_format,
                Some(OpenaiThinkingFormat::Deepseek | OpenaiThinkingFormat::Zai)
            );
            let default_max_tokens_field = (!(direct
                && matches!(
                    self.provider.as_str(),
                    "openai" | "azure-openai" | "opencode-go" | "groq"
                )))
            .then_some(MaxTokensField::MaxTokens);
            model.compat = Some(StreamingProtocolCompat::OpenaiCompletions(
                OpenaiCompletionsCompat {
                    thinking_format,
                    requires_reasoning_content: self.requires_reasoning_content.or(Some(
                        replay && model.reasoning
                            || matches!(
                                self.provider.as_str(),
                                "moonshot" | "moonshot-cn" | "minimax" | "minimax-cn" | "fireworks"
                            ),
                    )),
                    supports_reasoning_effort: self.effective_supports_reasoning_effort(),
                    supports_usage_in_streaming: self
                        .supports_usage_in_streaming
                        .or(Some(self.provider != "cohere")),
                    supports_finish_reason: self.supports_finish_reason,
                    reasoning_counts_toward_max_tokens: self.reasoning_counts_toward_max_tokens,
                    supports_developer_role: self.supports_developer_role,
                    max_tokens_field: self.max_tokens_field.or(default_max_tokens_field),
                    ..Default::default()
                },
            ));
        } else if self.api == Api::AnthropicMessages {
            model.compat = Some(StreamingProtocolCompat::AnthropicMessages(
                AnthropicMessagesCompat {
                    force_adaptive_thinking: self.force_adaptive_thinking,
                    supports_eager_tool_input_streaming: Some(self.provider == "anthropic"),
                    ..Default::default()
                },
            ));
        }
        let provider = build_provider_instance(
            &self.provider,
            &self.api,
            model.clone(),
            client.clone(),
            key.as_ref(),
        )?;
        // Loading native roots can outlast a short ledger lookup. Prepare the
        // client at startup and never route loopback queries via a model proxy.
        let loopback_search_client =
            if !for_prepare && (self.proxy_url.is_some() || self.use_system_proxy) {
                http_client_for("", None, false, self.ca_cert_path.as_deref())?
            } else {
                client.clone()
            };
        let search_client = if (self.proxy_url.is_some() || self.use_system_proxy)
            && self
                .search
                .as_ref()
                .and_then(|s| s.magpie_origin(&self))
                .is_some()
        {
            loopback_search_client.clone()
        } else {
            client
        };
        let mut searcher = None;
        if !for_prepare {
            if let Some(search) = self.search.as_ref().filter(|s| s.max_searches != Some(0)) {
                if search.mode == crate::search::Mode::Tool {
                    if let Some(tool) = &search.tool {
                        for ep in tool.endpoints()? {
                            if ep.provider.requires_key()
                                && search_keys
                                    .get(ep.credential_slot())
                                    .is_none_or(Vec::is_empty)
                            {
                                return Err(format!(
                                    "missing search credential for slot '{}'; use --rpc-startup-search-credential",
                                    ep.credential_slot()
                                )
                                .into());
                            }
                        }
                    }
                } else if search.mode == crate::search::Mode::Searcher {
                    if let Some(cfg) = &search.searcher {
                        searcher = Some(Arc::new(crate::search::bind_searcher(
                            cfg,
                            self.allow_lan_http,
                            &search_keys,
                            &search_client,
                            &loopback_search_client,
                        )?));
                    }
                }
            }
        }
        Ok(Target {
            provider,
            model,
            config: self,
            search_client,
            loopback_search_client,
            search_keys,
            search_pool: Arc::new(crate::search::SearchPoolState::default()),
            searcher,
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

    pub(crate) fn client_for_url(&self, url: &reqwest::Url) -> &reqwest::Client {
        if is_loopback(url) {
            &self.loopback_search_client
        } else {
            &self.search_client
        }
    }

    pub(crate) fn all_secrets(&self) -> Vec<SecretKey> {
        let mut out = Vec::with_capacity(
            usize::from(self.key.is_some())
                + self.search_keys.values().map(Vec::len).sum::<usize>(),
        );
        if let Some(key) = &self.key {
            out.push(key.clone());
        }
        for list in self.search_keys.values() {
            out.extend(list.iter().cloned());
        }
        out
    }

    pub(crate) fn contains_secret(&self, value: &serde_json::Value) -> bool {
        self.key
            .iter()
            .chain(self.search_keys.values().flatten())
            .any(|secret| includes_secret(value, secret.as_str()))
    }

    /// A provider may quote a part of the credential where a code belongs, or
    /// behind a prefix of its own.
    pub(crate) fn quotes_credential(&self, code: &str) -> bool {
        self.key
            .iter()
            .chain(self.search_keys.values().flatten())
            .any(|key| {
                let secret = key.as_str();
                let run = secret.len().min(6);
                run > 0
                    && code
                        .as_bytes()
                        .windows(run)
                        .any(|part| secret.as_bytes().windows(run).any(|s| s == part))
            })
    }

    /// Check the assembled stream as well as individual frames: an echoed
    /// credential may straddle chunks or be escaped in a tool argument.
    pub(crate) fn reveals_credential(&self, message: &crate::ai::AssistantMessage) -> bool {
        self.key
            .iter()
            .chain(self.search_keys.values().flatten())
            .any(|key| {
                let secret = key.as_str();
                message
                    .error_message
                    .as_deref()
                    .is_some_and(|m| m.contains(secret))
                    || message.content.iter().any(|block| match block {
                        crate::ai::Content::Text(t) => t.text.contains(secret),
                        crate::ai::Content::Thinking(t) => t.thinking.contains(secret),
                        crate::ai::Content::ToolCall(call) => {
                            call.id.contains(secret)
                                || call.name.contains(secret)
                                || self.contains_secret(&call.arguments)
                        }
                        crate::ai::Content::Image(_) => false,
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
    fn endpoint_with_lan_accepts_only_explicit_private_local_hosts() {
        assert!(endpoint_with_lan("http://192.168.1.5:8080/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://10.0.0.8:11434/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://172.16.4.2:8000/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://169.254.1.9:8080/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://100.64.2.3:8000/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://[fd7a:115c:a1e0::1]:8000/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://[fe80::1]:8000/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://studio.local:11434/v1", true, true).is_ok());
        assert!(endpoint_with_lan("http://gpu.tail123.ts.net:8000/v1", true, true).is_ok());
        // Public hosts and missing local:true remain rejected.
        assert!(endpoint_with_lan("http://192.168.1.5:8080/v1", false, true).is_err());
        assert!(endpoint_with_lan("http://8.8.8.8:8080/v1", true, true).is_err());
        assert!(endpoint_with_lan("http://example.com:8080/v1", true, true).is_err());
        assert!(endpoint_with_lan("http://.local:8080/v1", true, true).is_err());
        assert!(endpoint_with_lan("http://100.128.0.1:8080/v1", true, true).is_err());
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
        let target = cfg.bind(Some(secret.clone()), BTreeMap::new()).unwrap();
        assert!(target.contains_secret(&serde_json::json!({"k": "sk-\"a\\b"})));
        let mut err_msg =
            crate::ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        err_msg.error_message = Some(secret.as_str().to_owned());
        let mut id_msg =
            crate::ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        id_msg.content.push(crate::ai::Content::tool_call(
            secret.as_str(),
            "ok",
            serde_json::json!({}),
        ));
        let mut name_msg =
            crate::ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        name_msg.content.push(crate::ai::Content::tool_call(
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
        assert!(base(serde_json::json!({"maxTurns": 0})).is_err());
        assert!(base(serde_json::json!({
            "thinking": "high",
            "supportsReasoningEffort": false
        }))
        .is_err());
        assert!(base(serde_json::json!({
            "thinking": "high",
            "supportsReasoningEffort": false,
            "thinkingFormat": "deepseek"
        }))
        .is_ok());
        assert!(base(serde_json::json!({
            "headers": {"Authorization": "Bearer leak"}
        }))
        .is_err());
        assert!(base(serde_json::json!({
            "headers": {"HTTP-Referer": "https://app.example", "X-Title": "App"}
        }))
        .is_ok());
        assert!(base(serde_json::json!({
            "proxyUrl": "http://127.0.0.1:8080",
            "inputModalities": ["text", "image"],
            "streamIdleTimeoutMs": 1500,
            "maxTurns": 4
        }))
        .is_ok());
    }

    #[test]
    fn multi_secret_detection_covers_model_and_search_credentials() {
        let model_key = Arc::new(Zeroizing::new("model-secret-123456".to_owned()));
        let search_key = Arc::new(Zeroizing::new("tvly-search-secret-987".to_owned()));
        let mut search_keys = SearchCredentials::new();
        search_keys.insert("tavily".into(), vec![search_key.clone()]);
        let parsed =
            parse_search_credentials_json(br#"{"tavily":["k1","k2"],"exa":"k3"}"#).unwrap();
        assert_eq!(parsed["tavily"].len(), 2);
        assert_eq!(parsed["exa"].len(), 1);
        assert!(parse_search_credentials_json(br#"{}"#).is_err());
        assert!(parse_search_credentials_json(br#"{"bad slot":"k"}"#).is_err());
        assert!(parse_search_credentials_json(br#"{"tavily":""}"#).is_err());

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
        let target = cfg.bind(Some(model_key.clone()), search_keys).unwrap();
        assert!(target.contains_secret(&serde_json::json!({"ok": "tvly-search-secret-987"})));
        assert!(target.quotes_credential("err search-secret"));
        let mut msg = crate::ai::AssistantMessage::empty(Api::OpenaiCompletions, "local", "m", 0);
        msg.content
            .push(crate::ai::Content::text("leak tvly-search-secret-987"));
        assert!(target.reveals_credential(&msg));
    }

    #[test]
    fn http_client_supports_tls_1_3() {
        assert!(reqwest::Client::builder()
            .min_tls_version(reqwest::tls::Version::TLS_1_3)
            .build()
            .is_ok());
    }
}
