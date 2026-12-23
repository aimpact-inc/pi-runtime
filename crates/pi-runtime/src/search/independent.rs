// SPDX-License-Identifier: Apache-2.0
//! Explicit same-vendor HTTP or Coding Plan search.
use super::{bounded, mcp, web_url, Activity, Mode, SearchConfig, SearchTerms, Source, Vendor};
use crate::{config::Target, Result};
use serde_json::{json, Value};

pub(super) async fn query(
    target: &Target,
    cfg: &SearchConfig,
    read: bool,
    item: &str,
    activity: &mut Activity,
) -> Result<Value> {
    let url = if read {
        cfg.read_endpoint.as_deref()
    } else {
        cfg.endpoint.as_deref()
    }
    .ok_or("endpoint not granted")?;
    let key = target
        .key
        .as_deref()
        .ok_or("search credential unavailable")?;
    match (cfg.mode, cfg.vendor()?) {
        (Mode::Independent, Vendor::Deepseek) => {
            let body = if read {
                json!({"url":item})
            } else {
                json!({"query":item})
            };
            post(&target.search_client, url, key, body).await
        }
        (Mode::Independent, Vendor::Zai) => {
            post(
                &target.search_client,
                url,
                key,
                json!({"search_query":item,"search_engine":"search-prime"}),
            )
            .await
        }
        (Mode::CodingPlan, Vendor::Zai) => {
            mcp::call(
                &target.search_client,
                url,
                mcp::Service::CodingPlan { key, read },
                item,
                activity,
            )
            .await
        }
        _ => Err("unsupported search route".into()),
    }
}

pub(super) fn results(
    cfg: &SearchConfig,
    attempt: &str,
    call_id: &str,
    read: bool,
    item: &str,
    result: Value,
) -> Result<(Value, Vec<Source>)> {
    let vendor = cfg.vendor()?;
    let values = if read {
        if !result["content"].is_string() {
            return Err("missing page content".into());
        }
        vec![result]
    } else if cfg.mode == Mode::CodingPlan {
        result.as_array().ok_or("missing MCP result list")?.clone()
    } else {
        result[if vendor == Vendor::Zai {
            "search_result"
        } else {
            "results"
        }]
        .as_array()
        .ok_or("missing search results")?
        .clone()
    };
    let terms = (!read).then(|| SearchTerms::single(item));
    let sources = values
        .iter()
        .map(|v| {
            let mut src = Source::from_item(vendor, cfg.mode, attempt, call_id, terms.as_ref(), v);
            if read {
                src.snippet = None;
                if vendor == Vendor::Zai {
                    src.url = v["url"].as_str().filter(|s| web_url(s)).map(str::to_owned);
                }
            }
            src
        })
        .collect::<Vec<_>>();

    Ok((Value::Array(values), sources))
}

async fn post(client: &reqwest::Client, url: &str, key: &str, body: Value) -> Result<Value> {
    let response = client
        .post(url)
        .bearer_auth(key)
        .json(&body)
        .send()
        .await
        .map_err(|_| "search request failed")?;
    Ok(serde_json::from_slice(&bounded(response).await?)?)
}
