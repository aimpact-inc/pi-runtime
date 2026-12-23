// SPDX-License-Identifier: Apache-2.0
//! RPC usage counts preserve absence, including failed requests. Totals are
//! vendor totals. Cached and reasoning tokens may already be included in them.
use crate::{
    journal::{id, Journal},
    Result,
};
use rpi_ai::Api;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Default, Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Counts {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub reasoning: Option<u64>,
    pub total_tokens: Option<u64>,
    pub searches: Option<u64>,
    pub page_reads: Option<u64>,
}

impl Counts {
    // Streamed usage may be partial, cumulative, or repeated verbatim.
    pub(crate) fn observe(&mut self, api: &Api, v: &Value) {
        let count = |field: &str| v.pointer(field).and_then(Value::as_u64);
        if *api == Api::GoogleGenerativeAi {
            self.input = count("/promptTokenCount").or(self.input);
            self.output = count("/candidatesTokenCount").or(self.output);
            self.cache_read = count("/cachedContentTokenCount").or(self.cache_read);
            self.reasoning = count("/thoughtsTokenCount").or(self.reasoning);
            self.total_tokens = count("/totalTokenCount").or(self.total_tokens);
            return;
        }
        let chat = *api == Api::OpenaiCompletions;
        self.input = count(if chat {
            "/prompt_tokens"
        } else {
            "/input_tokens"
        })
        .or(self.input);
        self.output = count(if chat {
            "/completion_tokens"
        } else {
            "/output_tokens"
        })
        .or(self.output);
        self.total_tokens = count("/total_tokens").or(self.total_tokens);
        self.cache_read = match api {
            Api::OpenaiCompletions => count("/prompt_tokens_details/cached_tokens")
                .or_else(|| count("/prompt_cache_hit_tokens"))
                .or_else(|| count("/cached_tokens")),
            Api::OpenaiResponses => count("/input_tokens_details/cached_tokens"),
            Api::AnthropicMessages => count("/cache_read_input_tokens"),
            _ => None,
        }
        .or(self.cache_read);
        self.cache_write = match api {
            Api::AnthropicMessages => count("/cache_creation_input_tokens"),
            Api::OpenaiCompletions => count("/prompt_tokens_details/cache_write_tokens"),
            _ => count("/input_tokens_details/cache_write_tokens"),
        }
        .or(self.cache_write);
        self.reasoning = count(if chat {
            "/completion_tokens_details/reasoning_tokens"
        } else {
            "/output_tokens_details/reasoning_tokens"
        })
        .or(self.reasoning);
        self.searches = count("/server_tool_use/web_search_requests")
            .or_else(|| count("/server_tool_use/tool_search"))
            .or_else(|| count("/x_tools/search/count"))
            .or_else(|| count("/tool_usage/web_search"))
            .or_else(|| count("/tool_usage/web_search_call"))
            .or_else(|| count("/prompt_tokens_details/web_search"))
            .or_else(|| count("/tool_calls_details/search_web/invocation"))
            .or(self.searches);
        self.page_reads = count("/server_tool_use/tool_fetch")
            .or_else(|| count("/server_tool_use/web_fetch_requests"))
            .or(self.page_reads);
    }
}

#[derive(Default, Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Total {
    pub known: u64,
    pub unknown_requests: u64,
}

impl Total {
    fn add(&mut self, n: Option<u64>) {
        if let Some(value) = n {
            self.known = self.known.saturating_add(value);
        } else {
            self.unknown_requests += 1;
        }
    }
}

#[derive(Default, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Totals {
    pub requests: u64,
    pub input: Total,
    pub output: Total,
    pub cache_read: Total,
    pub cache_write: Total,
    pub reasoning: Total,
    pub total_tokens: Total,
    pub searches: Total,
    pub page_reads: Total,
}

impl Totals {
    fn add(&mut self, kind: &str, u: Counts) {
        self.requests += 1;
        if !matches!(kind, "web_search" | "web_read") {
            self.input.add(u.input);
            self.output.add(u.output);
            self.cache_read.add(u.cache_read);
            self.cache_write.add(u.cache_write);
            self.reasoning.add(u.reasoning);
            self.total_tokens.add(u.total_tokens);
        }
        if matches!(kind, "web_search" | "native_search") {
            self.searches.add(u.searches);
        }
        if matches!(kind, "web_read" | "native_search") {
            self.page_reads.add(u.page_reads);
        }
    }
}

fn totals(db: &rusqlite::Connection, turn: &str) -> Result<Totals> {
    let mut totals = Totals::default();
    let mut stmt = db.prepare("SELECT kind,usage FROM requests WHERE turn=?")?;
    let mut rows = stmt.query([turn])?;
    while let Some(row) = rows.next()? {
        let usage = row
            .get::<_, Option<String>>(1)?
            .map(|s| serde_json::from_str(&s))
            .transpose()?
            .unwrap_or_default();
        totals.add(&row.get::<_, String>(0)?, usage);
    }
    Ok(totals)
}

impl Journal {
    pub(crate) fn usage(&self, turn: &str) -> Result<Totals> {
        self.transaction(|tx| totals(tx, turn))
    }

    pub(crate) fn start_request(
        &self,
        turn: &str,
        kind: &str,
        limit: Option<u64>,
    ) -> Result<String> {
        self.transaction(|tx| {
            if let Some(max) = limit {
                let spent = totals(tx, turn)?.total_tokens;
                if spent.unknown_requests > 0 {
                    return Err("cannot enforce token limit: unreported total".into());
                }
                if spent.known >= max {
                    return Err("turn token limit reached".into());
                }
            }
            let request = id();
            tx.execute(
                "INSERT INTO requests (id,turn,kind) VALUES (?,?,?)",
                params![request, turn, kind],
            )?;
            Ok(request)
        })
    }

    pub(crate) fn finish_request(
        &self,
        turn: &str,
        request: &str,
        kind: &str,
        usage: &Counts,
    ) -> Result<Value> {
        self.transaction(|tx|{
            let rows=tx.execute("UPDATE requests SET usage=? WHERE id=? AND turn=? AND kind=? AND usage IS NULL",
                params![serde_json::to_string(usage)?,request,turn,kind])?;
            if rows!=1 {return Err("request unknown or already counted".into());}
            Ok(json!({"type":"request_usage","turnId":turn,"attemptId":request,"kind":kind,"usage":usage}))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn partial_cumulative_usage_retains_zero_without_counting_subsets_twice() {
        let mut counts = Counts::default();
        counts.observe(
            &Api::OpenaiCompletions,
            &json!({"prompt_tokens":7,"prompt_tokens_details":{"cached_tokens":0}}),
        );
        let end = json!({"completion_tokens":10,"completion_tokens_details":{"reasoning_tokens":4},"total_tokens":17});
        for _ in 0..2 {
            counts.observe(&Api::OpenaiCompletions, &end);
        }
        assert_eq!(counts.cache_read, Some(0));
        assert_eq!(counts.cache_write, None);
        assert_eq!(counts.reasoning, Some(4));
        let root = tempfile::tempdir().unwrap();
        let db = Journal::open(root.path(), "s", "model").unwrap();
        let request = db.start_request("turn", "model", Some(17)).unwrap();
        db.finish_request("turn", &request, "model", &counts)
            .unwrap();
        assert!(db
            .finish_request("turn", &request, "model", &counts)
            .is_err());
        assert!(db.start_request("turn", "model", Some(17)).is_err());
        db.start_request("turn", "compaction", None).unwrap();
        let sum = db.usage("turn").unwrap();
        assert_eq!(sum.total_tokens.known, 17);
        assert_eq!(sum.total_tokens.unknown_requests, 1);
        assert_eq!(sum.cache_write.unknown_requests, 2);
    }
}
