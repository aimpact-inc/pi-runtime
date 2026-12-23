// SPDX-License-Identifier: Apache-2.0
use super::{Api, Chat, Connection, Gemini, Messages, Responses};
use crate::{config, protocol::MAX_FRAME_BYTES, Result};
use futures::stream::{self, StreamExt};
use rpi_ai::InputModality;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

const MAX_OLLAMA_SHOW_MODELS: usize = 64;
const OLLAMA_SHOW_CONCURRENCY: usize = 4;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Row {
    pub id: String,
    name: Option<String>,
    pub context_window: Option<u64>,
    pub max_tokens: Option<u64>,
    supports_tools: Option<bool>,
    input_modalities: Option<Vec<InputModality>>,
    supports_reasoning: Option<bool>,
    native_apis: Vec<Api>,
    pub recommended: Option<Api>,
}

fn endpoint_api(path: &str) -> Option<Api> {
    match path {
        "/v1/messages" => Some(Messages),
        "/v1/responses" => Some(Responses),
        "/v1/chat/completions" => Some(Chat),
        _ => None,
    }
}

fn parse_modalities(value: &Value) -> Option<Vec<InputModality>> {
    let items = value.as_array()?;
    let mut modalities = Vec::new();
    for item in items {
        let modality = match item.as_str() {
            Some("text") => InputModality::Text,
            Some("image") => InputModality::Image,
            _ => continue,
        };
        if !modalities.contains(&modality) {
            modalities.push(modality);
        }
    }
    (!modalities.is_empty()).then_some(modalities)
}

fn parse_ollama_show_metadata(
    show: &Value,
) -> (
    Option<u64>,
    Option<bool>,
    Option<Vec<InputModality>>,
    Option<bool>,
) {
    let context_window = show
        .get("model_info")
        .and_then(Value::as_object)
        .and_then(|info| {
            info.get("general.architecture")
                .and_then(Value::as_str)
                .and_then(|arch| info.get(&format!("{arch}.context_length")))
                .and_then(Value::as_u64)
                .or_else(|| {
                    info.iter()
                        .find(|(k, _)| k.ends_with(".context_length"))
                        .and_then(|(_, v)| v.as_u64())
                })
                .filter(|&n| n > 0)
        });
    let caps = show.get("capabilities").and_then(Value::as_array);
    let (supports_tools, input_modalities, supports_reasoning) = if let Some(caps) = caps {
        let has = |needle: &str| caps.iter().any(|v| v.as_str() == Some(needle));
        let modalities = if has("vision") {
            vec![InputModality::Text, InputModality::Image]
        } else {
            vec![InputModality::Text]
        };
        (Some(has("tools")), Some(modalities), Some(has("thinking")))
    } else {
        (None, None, None)
    };
    (
        context_window,
        supports_tools,
        input_modalities,
        supports_reasoning,
    )
}

fn parse_ollama(tags: &Value, details: &HashMap<String, Value>, api: &Api) -> Result<Vec<Row>> {
    let raw = tags["models"].as_array().ok_or("model list is missing")?;
    let mut ids = HashSet::new();
    let mut models = Vec::with_capacity(raw.len());
    for item in raw {
        let id = item["name"]
            .as_str()
            .or_else(|| item["model"].as_str())
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            .ok_or("invalid model id in catalogue")?;
        if !ids.insert(id) {
            return Err("ambiguous model id in catalogue".into());
        }
        let (context_window, supports_tools, input_modalities, supports_reasoning) = details
            .get(id)
            .map(parse_ollama_show_metadata)
            .unwrap_or((None, None, None, None));
        models.push(Row {
            id: id.to_owned(),
            name: item["model"]
                .as_str()
                .filter(|&m| m != id)
                .map(str::to_owned),
            context_window,
            max_tokens: None,
            supports_tools,
            input_modalities,
            supports_reasoning,
            native_apis: vec![],
            recommended: Some(api.clone()),
        });
    }
    Ok(models)
}

fn parse(value: &Value, provider: &str, api: &Api) -> Result<Vec<Row>> {
    let magpie = provider == "magpie";
    let lm_studio = provider == "lm-studio";
    let google = *api == Gemini && !magpie;
    // CC Switch exposes the active Codex catalogue verbatim. The Messages
    // client selects its distinct, Anthropic-shaped list via anthropic-version.
    let codex = provider == "cc-switch" && matches!(api, Chat | Responses);
    let raw = value[if google || codex { "models" } else { "data" }]
        .as_array()
        .ok_or("model list is missing")?;
    let mut ids = HashSet::new();
    let mut models = Vec::with_capacity(raw.len());
    for item in raw {
        let text = |key: &str| item[key].as_str().map(str::to_owned);
        if lm_studio && item["type"].as_str() == Some("embeddings") {
            continue;
        }
        let (id, name, context_window, max_tokens) = if google {
            if item["supportedGenerationMethods"]
                .as_array()
                .is_some_and(|methods| {
                    !methods
                        .iter()
                        .any(|m| m == "generateContent" || m == "streamGenerateContent")
                })
            {
                continue;
            }
            let id = item["name"]
                .as_str()
                .and_then(|v| v.strip_prefix("models/"));
            (
                id,
                text("displayName"),
                item["inputTokenLimit"].as_u64(),
                item["outputTokenLimit"].as_u64(),
            )
        } else if codex {
            (
                item["slug"].as_str(),
                text("display_name"),
                item["context_window"].as_u64(),
                item["max_output_tokens"].as_u64(),
            )
        } else {
            let context_window = item["context_window"]
                .as_u64()
                .or_else(|| item["context_length"].as_u64())
                .or_else(|| item["top_provider"]["context_length"].as_u64())
                .or_else(|| item["max_model_len"].as_u64())
                .or_else(|| item["meta"]["n_ctx_train"].as_u64())
                .or_else(|| item["loaded_context_length"].as_u64())
                .or_else(|| item["max_context_length"].as_u64())
                .filter(|&n| n > 0);
            let max_tokens = item["max_output_tokens"]
                .as_u64()
                .or_else(|| item["top_provider"]["max_completion_tokens"].as_u64())
                .or_else(|| item["max_completion_tokens"].as_u64())
                .filter(|&n| n > 0);
            (
                item["id"].as_str(),
                text("display_name").or_else(|| text("name")),
                context_window,
                max_tokens,
            )
        };
        let id = id
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            .ok_or("invalid model id in catalogue")?;
        if !ids.insert(id) {
            return Err("ambiguous model id in catalogue".into());
        }
        let supported_params = item["supported_parameters"].as_array();
        let capabilities = item["capabilities"].as_array();
        let supports_tools = item["tool_call"]
            .as_bool()
            .or_else(|| {
                supported_params.map(|params| params.iter().any(|p| p.as_str() == Some("tools")))
            })
            .or_else(|| {
                capabilities.map(|caps| {
                    caps.iter()
                        .any(|c| matches!(c.as_str(), Some("tool_use" | "tools")))
                })
            });
        let input_modalities = parse_modalities(&item["architecture"]["input_modalities"])
            .or_else(|| parse_modalities(&item["input_modalities"]))
            .or_else(|| {
                if lm_studio {
                    match item["type"].as_str() {
                        Some("vlm") => Some(vec![InputModality::Text, InputModality::Image]),
                        Some("llm") => Some(vec![InputModality::Text]),
                        _ => None,
                    }
                } else {
                    None
                }
            });
        let supports_reasoning = item["reasoning"]
            .as_bool()
            .or_else(|| google.then(|| item["thinking"].as_bool()).flatten())
            .or_else(|| {
                supported_params.map(|params| {
                    params
                        .iter()
                        .any(|p| matches!(p.as_str(), Some("reasoning" | "include_reasoning")))
                })
            })
            .or_else(|| {
                capabilities.and_then(|caps| {
                    caps.iter()
                        .any(|c| matches!(c.as_str(), Some("reasoning" | "thinking")))
                        .then_some(true)
                })
            });

        let mut native_apis = vec![];
        let recommended = if magpie {
            if let Some(endpoints) = item.get("native_endpoints") {
                for path in endpoints
                    .as_array()
                    .ok_or("invalid Magpie native endpoints")?
                {
                    if let Some(wire) = path.as_str().and_then(endpoint_api) {
                        if !native_apis.contains(&wire) {
                            native_apis.push(wire);
                        }
                    }
                }
            }
            let preferred = item["magpie_prefers"].as_str().and_then(endpoint_api);
            // Magpie documents native_endpoints as a set, not a priority list.
            preferred
                .filter(|a| native_apis.is_empty() || native_apis.contains(a))
                .or_else(|| match native_apis.as_slice() {
                    [only] => Some(only.clone()),
                    choices if choices.contains(&Chat) => Some(Chat),
                    _ => None,
                })
        } else {
            Some(api.clone())
        };
        models.push(Row {
            id: id.to_owned(),
            name,
            context_window,
            max_tokens,
            supports_tools,
            input_modalities,
            supports_reasoning,
            native_apis,
            recommended,
        });
    }
    Ok(models)
}

async fn read_json_response(mut res: reqwest::Response, key: Option<&str>) -> Result<Value> {
    if !res.status().is_success() {
        return Err(format!("model discovery HTTP {}", res.status().as_u16()).into());
    }
    let mut data = Vec::new();
    while let Some(chunk) = res.chunk().await.map_err(|_| "model list interrupted")? {
        if data.len().saturating_add(chunk.len()) > MAX_FRAME_BYTES {
            return Err("model list exceeds RPC limit".into());
        }
        data.extend_from_slice(&chunk);
    }
    let v: Value = serde_json::from_slice(&data)?;
    if key.is_some_and(|k| config::includes_secret(&v, k)) {
        return Err("catalogue echoed credential material".into());
    }
    Ok(v)
}

fn apply_discovery_headers(
    mut req: reqwest::RequestBuilder,
    c: &Connection,
    api: &Api,
    key: Option<&str>,
) -> reqwest::RequestBuilder {
    let magpie = c.provider == "magpie";
    if let Some(headers) = &c.headers {
        for (name, value) in headers {
            req = req.header(name, value);
        }
    }
    if !magpie && *api == Messages && c.provider != "ollama" {
        req = req.header("anthropic-version", "2023-06-01");
    }
    if let Some(key) = key {
        req = match (api, c.provider.as_str()) {
            (_, "azure-openai") => req.header("api-key", key),
            (_, "magpie") => req.bearer_auth(key),
            (Gemini, _) => req.header("x-goog-api-key", key),
            (Messages, _) => req.header("x-api-key", key),
            _ => req.bearer_auth(key),
        };
    }
    req
}

async fn fetch_ollama(
    c: &Connection,
    api: &Api,
    base: &str,
    key: Option<&str>,
    timeout: Duration,
) -> Result<Vec<Row>> {
    let root = base.strip_suffix("/v1").unwrap_or(base);
    let tags_url = format!("{root}/api/tags");
    let client = config::http_client_for(
        &tags_url,
        c.proxy_url.as_deref(),
        c.use_system_proxy,
        c.ca_cert_path.as_deref(),
    )?;
    let deadline = Instant::now() + timeout;
    let req = apply_discovery_headers(client.get(&tags_url).timeout(timeout), c, api, key);
    let res = req
        .send()
        .await
        .map_err(|_| "model catalogue unavailable")?;
    let tags = read_json_response(res, key).await?;
    let names: Vec<String> = tags["models"]
        .as_array()
        .ok_or("model list is missing")?
        .iter()
        .filter_map(|item| {
            item["name"]
                .as_str()
                .or_else(|| item["model"].as_str())
                .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
                .map(str::to_owned)
        })
        .take(MAX_OLLAMA_SHOW_MODELS)
        .collect();
    let show_url = format!("{root}/api/show");
    let key_owned = key.map(str::to_owned);
    let mut details = HashMap::new();
    let fetched = stream::iter(names)
        .map(|name| {
            let client = client.clone();
            let show_url = show_url.clone();
            let key_owned = key_owned.clone();
            async move {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok::<Option<(String, Value)>, crate::Error>(None);
                }
                let req = apply_discovery_headers(
                    client
                        .post(&show_url)
                        .timeout(remaining)
                        .json(&json!({"model": name})),
                    c,
                    api,
                    key_owned.as_deref(),
                );
                let Ok(res) = req.send().await else {
                    return Ok(None);
                };
                if !res.status().is_success() {
                    return Ok(None);
                }
                let value = read_json_response(res, key_owned.as_deref()).await?;
                Ok(Some((name, value)))
            }
        })
        .buffer_unordered(OLLAMA_SHOW_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    for entry in fetched {
        if let Some((name, value)) = entry? {
            details.insert(name, value);
        }
    }
    parse_ollama(&tags, &details, api)
}

pub(super) async fn fetch(c: &Connection, key: Option<&str>) -> Result<Vec<Row>> {
    let (api, base, local) = c.endpoint()?;
    if !local && key.is_none() {
        return Err("supply a startup credential for remote model discovery".into());
    }
    if let Some(headers) = &c.headers {
        config::validate_headers(headers, key)?;
    }
    let timeout_ms = c.timeout_ms.unwrap_or(10000);
    if timeout_ms == 0 {
        return Err("invalid discovery timeout".into());
    }
    let timeout = Duration::from_millis(timeout_ms.min(60000));
    if c.provider == "ollama" {
        return fetch_ollama(c, &api, &base, key, timeout).await;
    }
    let magpie = c.provider == "magpie";
    let url = match (&api, magpie) {
        (_, true) => format!(
            "{}/v1/models",
            base.strip_suffix("/v1beta").unwrap_or(&base)
        ),
        _ if c.provider == "lm-studio" => format!(
            "{}/api/v0/models",
            base.strip_suffix("/v1").unwrap_or(&base)
        ),
        (Gemini, false) => format!("{base}/models"),
        (Messages, false) => format!("{base}/v1/models"),
        _ if c.provider == "cc-switch" => format!("{base}/v1/models"),
        _ => format!("{base}/models"),
    };
    let client = config::http_client_for(
        &url,
        c.proxy_url.as_deref(),
        c.use_system_proxy,
        c.ca_cert_path.as_deref(),
    )?;
    let req = apply_discovery_headers(client.get(url).timeout(timeout), c, &api, key);
    let res = req
        .send()
        .await
        .map_err(|_| "model catalogue unavailable")?;
    let v = read_json_response(res, key).await?;
    parse(&v, &c.provider, &api)
}

pub(crate) async fn list_models(doc: Value, handoff: bool) -> Result<Value> {
    let c: Connection = serde_json::from_value(doc)?;
    c.endpoint()?;
    if let Some(headers) = &c.headers {
        config::validate_headers(headers, None)?;
    }
    if let Some(path) = &c.ca_cert_path {
        config::load_ca_certificates(path)?;
    }
    if c.proxy_url.is_some() && c.use_system_proxy {
        return Err("specify either proxyUrl or useSystemProxy, not both".into());
    }
    let key = config::startup_key(handoff)?;
    let models = fetch(&c, key.as_deref().map(|v| v.as_str())).await?;
    let result =
        json!({"type":"models","version":1,"provider":c.provider,"plan":c.plan,"models":models});
    if serde_json::to_vec(&result)?.len() >= MAX_FRAME_BYTES {
        return Err("projected model list exceeds RPC limit".into());
    }
    Ok(result)
}
