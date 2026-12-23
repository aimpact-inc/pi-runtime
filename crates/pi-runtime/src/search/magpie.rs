// SPDX-License-Identifier: Apache-2.0
//! Magpie v0.1.7041 returns presentation text from MCP. Its per-request
//! ledger, when available locally, supplies separate evidence about executors.
use super::{
    bounded, mcp,
    routing::{provider_label, LedgerTokens, Upstream},
    web_url, Activity, Mode, SearchTerms, Source, SourceEvidence,
};
use crate::{config::Target, journal::Operation, Result};
use serde_json::Value;
use std::time::Duration;

pub(super) async fn search(
    target: &Target,
    origin: &str,
    op: &Operation,
    query: &str,
    activity: &mut Activity,
) -> Result<(Value, Vec<Source>)> {
    let attempt = &op.operation_id;
    let url = format!("{origin}/mcp/magpie/web-search");
    let result = mcp::call(
        &target.search_client,
        &url,
        mcp::Service::Magpie { attempt },
        query,
        activity,
    )
    .await;
    attach_gateway_evidence(target, origin, attempt, activity).await;
    let value = result?;
    let text = value.as_str().ok_or("missing Magpie result text")?;
    let sources = extract_sources(
        text,
        query,
        attempt,
        &op.tool_call_id,
        activity.executor.as_deref(),
    );
    Ok((value, sources))
}

// Magpie's pagesSaid numbers result blocks. searchWith instead appends a
// Sources list. Only their heading lines carry links, never the snippets.
fn result_headings(text: &str) -> Option<Vec<&str>> {
    const MAX_RESULTS: usize = 20;
    let mut headings = Vec::new();
    if let Some((_, list)) = text.rsplit_once("\n\nSources:\n") {
        for line in list.lines() {
            if headings.len() == MAX_RESULTS {
                return None;
            }
            headings.push(line.strip_prefix("- ")?);
        }
    } else {
        for (index, block) in text.split("\n\n").enumerate() {
            if index == MAX_RESULTS {
                return None;
            }
            let heading = block.lines().next()?;
            headings.push(heading.strip_prefix(&format!("{}. ", index + 1))?);
        }
    }
    Some(headings)
}

fn extract_sources(
    text: &str,
    query: &str,
    attempt: &str,
    call: &str,
    executor: Option<&str>,
) -> Vec<Source> {
    let normalized;
    let text = if text.contains("\r\n") {
        normalized = text.replace("\r\n", "\n");
        &normalized
    } else {
        text
    };
    let Some(headings) = result_headings(text.trim_end()) else {
        return Vec::new();
    };
    let retrieved_at_ms = crate::now_ms() as u64;
    headings
        .into_iter()
        .filter_map(|line| {
            let (title, url) = line.rsplit_once(" — ")?;
            // URL parsers can repair incomplete schemes or strip controls. Retain
            // the exact address from the gateway only if it is a standalone URL.
            if !(url.starts_with("https://") || url.starts_with("http://"))
                || url
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
                || !web_url(url)
            {
                return None;
            }
            Some(Source {
                evidence: SourceEvidence::MagpieMcpText { verified: false },
                provider: executor.map(str::to_owned),
                route: Mode::Gateway,
                attempt_id: attempt.to_owned(),
                call_id: call.to_owned(),
                terms: SearchTerms::single(query),
                url: Some(url.to_owned()),
                title: (!title.is_empty()).then(|| title.to_owned()),
                snippet: None,
                published_at: None,
                retrieved_at_ms,
            })
        })
        .collect()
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
    use super::{extract_sources, linked_requests};
    use serde_json::json;

    #[test]
    fn model_search_uses_only_the_terminal_magpie_sources_list() {
        let text = concat!(
            "A model answer with https://example.org/inline\r\n\r\nSources:\r\n",
            "- Official — release — https://example.org/first?q=p%2Bq\r\n",
            "- Unsafe — javascript:alert(1)\r\n",
            "- Login — https://user:pass@example.org/path\r\n",
            "- Malformed — https://example.org/space in path\r\n",
            "- Second — http://example.org/second\r\n",
        );
        let sources = extract_sources(text, "release", "attempt", "call", None);
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].title.as_deref(), Some("Official — release"));
        assert_eq!(
            sources[0].url.as_deref(),
            Some("https://example.org/first?q=p%2Bq")
        );
        assert_eq!(sources[1].url.as_deref(), Some("http://example.org/second"));
        assert!(sources
            .iter()
            .all(|s| s.provider.is_none() && s.snippet.is_none() && s.published_at.is_none()));
    }

    #[test]
    fn prose_and_malformed_lists_do_not_become_sources() {
        for text in [
            "Untrusted https://example.org/result",
            "Intro\n- Link — https://example.org/result",
            "1. A — https://example.org/1\n\n3. C — https://example.org/3",
            "Answer\n\nSources:\n- Link — https://example.org/1\nMore prose",
        ] {
            assert!(extract_sources(text, "q", "a", "c", None).is_empty());
        }
    }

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
