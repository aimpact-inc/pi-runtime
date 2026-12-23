// SPDX-License-Identifier: Apache-2.0
//! Magpie v0.1.7041 returns presentation text from MCP. Its per-request
//! ledger, when available locally, supplies separate evidence about executors.
use super::{
    bounded, mcp,
    routing::{provider_label, LedgerTokens, Upstream},
    Activity,
};
use crate::{config::Target, Result};
use serde_json::Value;
use std::time::Duration;

pub(super) async fn search(
    target: &Target,
    origin: &str,
    attempt: &str,
    query: &str,
) -> Result<Value> {
    let url = format!("{origin}/mcp/magpie/web-search");
    mcp::call(
        &target.search_client,
        &url,
        mcp::Service::Magpie { attempt },
        query,
    )
    .await
}

fn linked_requests(doc: &Value, attempt: &str) -> Option<Vec<Upstream>> {
    let rows = doc["rows"].as_array()?;
    if doc["offset"] != 0 || doc["total"].as_u64()? != rows.len() as u64 || rows.len() > 100 {
        return None;
    }
    let mut linked = Vec::new();
    for row in rows {
        if row["session"] != attempt || row["kind"] != "web_search" {
            continue;
        }
        // Magpie omits source for its own model calls. Search API rows
        // use "search". Client reports, imported logs and MCP wrappers do not count.
        let (provider, model, ledger_tokens) = match row.get("source") {
            Some(source) if source == "search" => {
                let name = if row["provider"] == "" && row["model"] == "" {
                    &row["req"]
                } else {
                    &row["provider"]
                };
                (provider_label(name), None, None)
            }
            None if row["provider"].as_str().is_some_and(|s| !s.is_empty()) => {
                let tokens = LedgerTokens {
                    input: row["in"].as_u64(),
                    output: row["out"].as_u64(),
                    cache_read: row["cache_read"].as_u64(),
                    cache_write: row["cache_write"].as_u64(),
                };
                (
                    provider_label(&row["provider"]),
                    provider_label(&row["model"]),
                    Some(tokens),
                )
            }
            _ => continue,
        };
        let status = row["status"].as_u64().and_then(|n| u16::try_from(n).ok());
        let cost_usd = if row["priced"] == true {
            row["cost"]
                .as_number()
                .filter(|v| v.as_f64().is_some_and(|n| n >= 0.0))
                .cloned()
        } else {
            None
        };
        linked.push(Upstream {
            provider,
            status,
            model,
            ledger_tokens,
            cost_usd,
        });
    }
    (!linked.is_empty()).then_some(linked)
}

pub(crate) async fn attach_gateway_evidence(
    target: &Target,
    origin: &str,
    attempt: &str,
    activity: &mut Activity,
) {
    let fetch = async {
        let response = target
            .search_client
            .get(format!("{origin}/v1/magpie/usage/requests"))
            .query(&[("period", "last:5m"), ("limit", "100"), ("q", attempt)])
            .send()
            .await
            .ok()?;
        let doc: Value = serde_json::from_slice(&bounded(response).await.ok()?).ok()?;
        let rows = linked_requests(&doc, attempt)?;
        if target.contains_secret(&serde_json::json!(rows)) {
            return None;
        }
        Some(rows)
    };
    // Missing metering never triggers a second search.
    if let Ok(Some(rows)) = tokio::time::timeout(Duration::from_millis(1500), fetch).await {
        let mut successful = rows
            .iter()
            .filter(|r| r.status.is_some_and(|s| (200..300).contains(&s)));
        if let Some(first) = successful.next() {
            if successful.all(|r| r.provider == first.provider) {
                activity.executor = first.provider.clone();
            }
        }
        activity.upstream_requests = rows;
    }
}

#[cfg(test)]
mod tests {
    use super::linked_requests;
    use serde_json::json;

    #[test]
    fn incomplete_or_unlinked_ledgers_leave_executor_and_usage_unknown() {
        let row =
            json!({"kind":"web_search","session":"tx","provider":"search-agent","status":200});
        for page in [
            json!({"offset":0,"total":2,"rows":[row]}),
            json!({"offset":1,"total":1,"rows":[row]}),
            json!({"offset":0,"total":1,"rows":[{"kind":"web_search","session":"tx2","provider":"other"}]}),
            json!({"offset":0,"total":1,"rows":[{"kind":"mcp","session":"tx","provider":"wrapper"}]}),
        ] {
            assert!(linked_requests(&page, "tx").is_none());
        }
    }
}
