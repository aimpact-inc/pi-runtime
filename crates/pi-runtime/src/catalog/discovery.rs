// SPDX-License-Identifier: Apache-2.0
use super::{Api, Chat, Connection, Gemini, Messages, Responses};
use crate::{config, protocol::MAX_FRAME_BYTES, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::HashSet, time::Duration};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Row {
    pub id: String,
    name: Option<String>,
    pub context_window: Option<u64>,
    pub max_tokens: Option<u64>,
    supports_tools: Option<bool>,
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

fn parse(value: &Value, provider: &str, api: &Api) -> Result<Vec<Row>> {
    let magpie = provider == "magpie";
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
            (
                item["id"].as_str(),
                text("display_name"),
                item["context_window"].as_u64(),
                item["max_output_tokens"].as_u64(),
            )
        };
        let id = id
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            .ok_or("invalid model id in catalogue")?;
        if !ids.insert(id) {
            return Err("ambiguous model id in catalogue".into());
        }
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
            supports_tools: item["tool_call"].as_bool(),
            native_apis,
            recommended,
        });
    }
    Ok(models)
}

pub(super) async fn fetch(c: &Connection, key: Option<&str>) -> Result<Vec<Row>> {
    let (api, base, local) = c.endpoint()?;
    if !local && key.is_none() {
        return Err("supply a startup credential for remote model discovery".into());
    }
    let magpie = c.provider == "magpie";
    let url = match (&api, magpie) {
        (_, true) => format!(
            "{}/v1/models",
            base.strip_suffix("/v1beta").unwrap_or(&base)
        ),
        (Gemini, false) => format!("{base}/models"),
        (Messages, false) => format!("{base}/v1/models"),
        _ if c.provider == "cc-switch" => format!("{base}/v1/models"),
        _ => format!("{base}/models"),
    };
    let timeout = c.timeout_ms.unwrap_or(10000);
    if timeout == 0 {
        return Err("invalid discovery timeout".into());
    }
    let client = config::http_client()?;
    let mut req = client
        .get(url)
        .timeout(Duration::from_millis(timeout.min(60000)));
    if !magpie && api == Messages {
        req = req.header("anthropic-version", "2023-06-01");
    }
    if let Some(key) = key {
        req = match (&api, c.provider.as_str()) {
            (_, "azure-openai") => req.header("api-key", key),
            (_, "magpie") => req.bearer_auth(key),
            (Gemini, _) => req.header("x-goog-api-key", key),
            (Messages, _) => req.header("x-api-key", key),
            _ => req.bearer_auth(key),
        };
    }
    let mut res = req
        .send()
        .await
        .map_err(|_| "model catalogue unavailable")?;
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
    parse(&v, &c.provider, &api)
}

pub(crate) async fn list_models(doc: Value, handoff: bool) -> Result<Value> {
    let c: Connection = serde_json::from_value(doc)?;
    c.endpoint()?;
    let key = config::startup_key(handoff)?;
    let models = fetch(&c, key.as_deref().map(|v| v.as_str())).await?;
    let result =
        json!({"type":"models","version":1,"provider":c.provider,"plan":c.plan,"models":models});
    if serde_json::to_vec(&result)?.len() >= MAX_FRAME_BYTES {
        return Err("projected model list exceeds RPC limit".into());
    }
    Ok(result)
}
