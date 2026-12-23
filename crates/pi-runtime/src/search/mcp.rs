// SPDX-License-Identifier: Apache-2.0
use super::{bounded, Activity};
use crate::Result;
use serde_json::{json, Value};

pub(super) enum Service<'a> {
    CodingPlan { key: &'a str, read: bool },
    Magpie { attempt: &'a str },
}

pub(super) async fn call(
    client: &reqwest::Client,
    url: &str,
    service: Service<'_>,
    item: &str,
    activity: &mut Activity,
) -> Result<Value> {
    let (names, arguments): (&[&str], Value) = match service {
        Service::CodingPlan { read: true, .. } => {
            (&["webReader", "web_reader"], json!({"url":item}))
        }
        Service::CodingPlan { read: false, .. } => (
            &["webSearchPrime", "web_search_prime"],
            json!({"search_query":item}),
        ),
        Service::Magpie { .. } => (&["web_search"], json!({"query":item})),
    };
    let mut session = None;
    let mut tool_name = None;
    for id in 1..=4 {
        let body = match id {
            1 => {
                json!({"jsonrpc":"2.0","id":id,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"rpi","version":env!("CARGO_PKG_VERSION")}}})
            }
            2 => json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            3 => json!({"jsonrpc":"2.0","id":id,"method":"tools/list","params":{}}),
            _ => {
                json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":tool_name,"arguments":arguments}})
            }
        };
        let mut req = client
            .post(url)
            .header("Accept", "application/json, text/event-stream")
            .json(&body);
        req = match service {
            Service::CodingPlan { key, .. } => req.bearer_auth(key),
            Service::Magpie { attempt } => req.header("X-Magpie-Session", attempt),
        };
        if let Some(token) = session.as_ref() {
            req = req.header("Mcp-Session-Id", token);
        }
        if id != 1 {
            req = req.header("MCP-Protocol-Version", "2025-06-18");
        }
        // Initialization and discovery reserve the operation but do not search.
        if id == 4 && !matches!(service, Service::CodingPlan { read: true, .. }) {
            activity.observed_calls = Some(1);
        }
        let response = req.send().await.map_err(|_| "MCP transport error")?;
        if id == 1 {
            session = response.headers().get("mcp-session-id").cloned();
        }
        let sse = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.starts_with("text/event-stream"));
        if id == 2 && response.status().is_success() {
            continue;
        }
        let data = bounded(response).await?;
        let msg: Value = if sse {
            std::str::from_utf8(&data)
                .map_err(|_| "invalid MCP encoding")?
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .filter_map(|s| serde_json::from_str::<Value>(s).ok())
                .find(|m| m["id"] == id)
                .ok_or("missing MCP response")?
        } else {
            serde_json::from_slice(&data)?
        };
        if msg["id"] != id || msg["jsonrpc"] != "2.0" || msg.get("error").is_some() {
            return Err("invalid MCP response".into());
        }
        let result = &msg["result"];
        if id == 1 && result["protocolVersion"] != "2025-06-18" {
            return Err("unsupported MCP version".into());
        }
        if id == 3 {
            tool_name = Some(
                result["tools"]
                    .as_array()
                    .ok_or("missing MCP tools")?
                    .iter()
                    .filter_map(|t| t["name"].as_str())
                    .find(|s| names.contains(s))
                    .ok_or("search tool unavailable")?
                    .to_owned(),
            );
        }
        if id == 4 {
            if !matches!(result.get("isError"), None | Some(Value::Bool(false))) {
                return Err("MCP tool failed".into());
            }
            if matches!(service, Service::Magpie { .. }) {
                let blocks = result["content"]
                    .as_array()
                    .filter(|blocks| !blocks.is_empty())
                    .ok_or("missing Magpie content")?;
                let mut text = Vec::new();
                for block in blocks {
                    if block["type"] != "text" {
                        return Err("unsupported Magpie result".into());
                    }
                    text.push(
                        block["text"]
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .ok_or("empty Magpie result")?,
                    );
                }
                return Ok(Value::String(text.join("\n")));
            }
            let raw = result["content"][0]["text"]
                .as_str()
                .ok_or("missing MCP content")?;
            return Ok(serde_json::from_str(raw)?);
        }
    }
    Err("missing MCP result".into())
}
