// SPDX-License-Identifier: Apache-2.0
//! RPC usage counts preserve absence, including failed requests. Totals use
//! vendor-reported totals when present and derive protocol-defined totals when
//! input and output are known. Cached and reasoning tokens preserve vendor
//! inclusion rules.
use crate::ai::{provider::RateLimits, Api};
use crate::{
    journal::{id, Journal, Operation},
    search::{Activity, Route, SearchConfig, Vendor},
    Result,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Counts {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub reasoning: Option<u64>,
    pub total_tokens: Option<u64>,
    pub searches: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_attempts: Option<u64>,
    pub page_reads: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<Activity>,
    #[serde(skip)]
    pub(crate) explicit_total: bool,
    #[serde(skip)]
    pub(crate) google_tool_use_prompt: Option<u64>,
}

impl PartialEq for Counts {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.output == other.output
            && self.cache_read == other.cache_read
            && self.cache_write == other.cache_write
            && self.reasoning == other.reasoning
            && self.total_tokens == other.total_tokens
            && self.searches == other.searches
            && self.search_attempts == other.search_attempts
            && self.page_reads == other.page_reads
            && self.search == other.search
    }
}

impl Counts {
    // Streamed usage may be partial, cumulative, or repeated verbatim.
    pub(crate) fn observe(&mut self, api: &Api, v: &Value, vendor: Option<Vendor>) {
        let count = |field: &str| v.pointer(field).and_then(Value::as_u64);
        if *api == Api::GoogleGenerativeAi {
            self.input = count("/promptTokenCount").or(self.input);
            self.output = count("/candidatesTokenCount").or(self.output);
            self.cache_read = count("/cachedContentTokenCount").or(self.cache_read);
            self.reasoning = count("/thoughtsTokenCount").or(self.reasoning);
            self.google_tool_use_prompt =
                count("/toolUsePromptTokenCount").or(self.google_tool_use_prompt);
            if let Some(total) = count("/totalTokenCount") {
                self.total_tokens = Some(total);
                self.explicit_total = true;
            } else if !self.explicit_total {
                // Gemini promptTokenCount already includes cachedContentTokenCount;
                // thoughtsTokenCount and toolUsePromptTokenCount are disjoint.
                self.total_tokens = self.input.zip(self.output).map(|(input, output)| {
                    input
                        .saturating_add(output)
                        .saturating_add(self.reasoning.unwrap_or(0))
                        .saturating_add(self.google_tool_use_prompt.unwrap_or(0))
                });
            }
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
        if let Some(total) = count("/total_tokens") {
            self.total_tokens = Some(total);
            self.explicit_total = true;
        }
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
        if !self.explicit_total {
            self.total_tokens = match api {
                // Anthropic input_tokens excludes cache_read and cache_creation tokens.
                Api::AnthropicMessages => self.input.zip(self.output).map(|(input, output)| {
                    input
                        .saturating_add(output)
                        .saturating_add(self.cache_read.unwrap_or(0))
                        .saturating_add(self.cache_write.unwrap_or(0))
                }),
                // OpenAI prompt/input and completion/output totals already include
                // cached and reasoning token subsets.
                Api::OpenaiCompletions | Api::OpenaiResponses => self
                    .input
                    .zip(self.output)
                    .map(|(input, output)| input.saturating_add(output)),
                _ => self.total_tokens,
            };
        }
        // DeepSeek Messages includes rejected and empty attempts in
        // web_search_requests. Only tool_search reports non-empty successes.
        if vendor == Some(Vendor::Deepseek) && *api == Api::AnthropicMessages {
            self.search_attempts =
                count("/server_tool_use/web_search_requests").or(self.search_attempts);
            self.searches = count("/server_tool_use/tool_search").or(self.searches);
        } else {
            self.searches = count("/server_tool_use/web_search_requests")
                .or_else(|| count("/server_tool_use/tool_search"))
                .or_else(|| count("/x_tools/search/count"))
                .or_else(|| count("/tool_usage/web_search"))
                .or_else(|| count("/tool_usage/web_search_call"))
                .or_else(|| count("/prompt_tokens_details/web_search"))
                .or_else(|| count("/tool_calls_details/search_web/invocation"))
                .or(self.searches);
        }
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

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SearchUsage {
    attempt_id: String,
    search: Activity,
    searches: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    search_attempts: Option<u64>,
    page_reads: Option<u64>,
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
    pub search_dispatches: u64,
    pub gateway_search_requests: Total,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub search_activity: Vec<SearchUsage>,
    #[serde(skip)]
    pub budget_used: u64,
    #[serde(skip)]
    pub execution_reported: bool,
}

impl Totals {
    pub(crate) fn rejected_host_search(&self) -> Option<&str> {
        self.search_activity
            .iter()
            .find(|entry| entry.search.exceeds_host_grant())
            .map(|entry| entry.attempt_id.as_str())
    }

    fn add(&mut self, attempt: &str, kind: &str, u: Counts) {
        self.requests += 1;
        if !matches!(kind, "web_search" | "web_read") {
            self.input.add(u.input);
            self.output.add(u.output);
            self.cache_read.add(u.cache_read);
            self.cache_write.add(u.cache_write);
            self.reasoning.add(u.reasoning);
            self.total_tokens.add(u.total_tokens);
        }
        if kind == "web_search" {
            self.search_dispatches += 1;
        }
        // Keep a rejected host's count for budgeting without treating an
        // unidentified executor as proof that a search happened.
        self.execution_reported |= u.searches.is_some_and(|n| n > 0)
            && (kind != "web_search" || u.search.as_ref().is_some_and(|s| s.executor.is_some()));
        let observed = u
            .search
            .as_ref()
            .and_then(|a| a.observed_calls)
            .unwrap_or(0);
        if let Some(activity) = u.search {
            if activity.route.gateway.is_some()
                && (activity.observed_calls != Some(0)
                    || activity.reported_searches.is_some_and(|n| n > 0))
            {
                let n = activity.upstream_requests.len();
                self.gateway_search_requests
                    .add((n > 0).then_some(n as u64));
            }
            self.search_activity.push(SearchUsage {
                attempt_id: attempt.to_owned(),
                search: activity,
                searches: u.searches,
                search_attempts: u.search_attempts,
                page_reads: u.page_reads,
            });
        }
        if matches!(kind, "web_search" | "native_search" | "gateway_search")
            || observed > 0
            || u.searches.is_some_and(|n| n > 0)
        {
            self.budget_used = self.budget_used.saturating_add(
                u.searches
                    .unwrap_or(0)
                    .max(u.search_attempts.unwrap_or(0))
                    .max(observed)
                    .max(u64::from(kind == "web_search")),
            );
            self.searches.add(u.searches);
        }
        if matches!(kind, "web_read" | "native_search" | "gateway_search") {
            self.page_reads.add(u.page_reads);
        }
    }
}

fn totals(db: &rusqlite::Connection, turn: &str) -> Result<Totals> {
    let mut totals = Totals::default();
    let mut stmt = db.prepare(
        "SELECT r.kind,r.usage,r.id,CASE WHEN r.usage IS NULL THEN g.route END
        FROM requests r LEFT JOIN search_grants g ON g.turn=r.turn WHERE r.turn=? ORDER BY r.rowid",
    )?;
    let mut rows = stmt.query([turn])?;
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let mut usage: Counts = row
            .get::<_, Option<String>>(1)?
            .map(|s| serde_json::from_str(&s))
            .transpose()?
            .unwrap_or_default();
        if matches!(
            kind.as_str(),
            "web_search" | "web_read" | "native_search" | "gateway_search"
        ) {
            if let Some(raw) = row.get::<_, Option<String>>(3)? {
                let route: Route = serde_json::from_str(&raw)?;
                let mut pending = route.activity(0, None);
                pending.observed_calls = None;
                usage.search = Some(pending);
            }
        }
        totals.add(&row.get::<_, String>(2)?, &kind, usage);
    }
    Ok(totals)
}

impl Journal {
    pub(crate) fn usage(&self, turn: &str) -> Result<Totals> {
        self.transaction(|tx| totals(tx, turn))
    }

    // A paid read is reserved with its durable operation. An interrupted
    // dispatch cannot get a fresh allowance by starting the process again.
    pub(crate) fn start_search(
        &self,
        turn: &str,
        op: &Operation,
        policy: &SearchConfig,
    ) -> Result<()> {
        self.transaction(|tx| {
            if policy.remaining(&totals(tx, turn)?)? == Some(0) {
                return Err("search limit reached".into());
            }
            Self::mark_dispatched(tx, op)?;
            tx.execute(
                "INSERT INTO requests (id,turn,kind) VALUES (?,?,?)",
                params![op.operation_id, turn, op.tool_name],
            )?;
            Ok(())
        })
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
        self.finish_request_with_rate_limits(turn, request, kind, usage, None)
    }

    pub(crate) fn finish_request_with_rate_limits(
        &self,
        turn: &str,
        request: &str,
        kind: &str,
        usage: &Counts,
        rate_limits: Option<&RateLimits>,
    ) -> Result<Value> {
        self.transaction(|tx| {
            let rows = tx.execute(
                "UPDATE requests SET usage=? WHERE id=? AND turn=? AND kind=? AND usage IS NULL",
                params![serde_json::to_string(usage)?, request, turn, kind],
            )?;
            if rows != 1 {
                return Err("request unknown or already counted".into());
            }
            let mut event = json!({
                "type": "request_usage",
                "turnId": turn,
                "attemptId": request,
                "kind": kind,
                "usage": usage,
            });
            if let Some(rate_limits) = rate_limits.filter(|rl| !rl.is_empty()) {
                event["rateLimits"] = serde_json::to_value(rate_limits)?;
            }
            Ok(event)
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
            None,
        );
        let end = json!({"completion_tokens":10,"completion_tokens_details":{"reasoning_tokens":4},"total_tokens":17});
        for _ in 0..2 {
            counts.observe(&Api::OpenaiCompletions, &end, None);
        }
        assert_eq!(counts.cache_read, Some(0));
        assert_eq!(counts.cache_write, None);
        assert_eq!(counts.reasoning, Some(4));
        let root = tempfile::tempdir().unwrap();
        let db = Journal::open(root.path(), "s", "model", false).unwrap();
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

    #[test]
    fn derives_protocol_totals_when_raw_total_omitted_and_fails_closed_when_incomplete() {
        // Anthropic Messages: total = input + output + cache_read + cache_write, updated across chunks.
        let mut anthropic = Counts::default();
        anthropic.observe(
            &Api::AnthropicMessages,
            &json!({
                "input_tokens": 10,
                "output_tokens": 0,
                "cache_read_input_tokens": 40,
                "cache_creation_input_tokens": 5
            }),
            None,
        );
        assert_eq!(anthropic.total_tokens, Some(55));
        anthropic.observe(&Api::AnthropicMessages, &json!({"output_tokens": 20}), None);
        assert_eq!(anthropic.total_tokens, Some(75));

        // Partial Anthropic usage without output_tokens fails closed.
        let mut partial = Counts::default();
        partial.observe(
            &Api::AnthropicMessages,
            &json!({"input_tokens": 10, "cache_read_input_tokens": 40}),
            None,
        );
        assert_eq!(partial.total_tokens, None);

        // OpenAI Completions / Responses: subsets already included in prompt/input and completion/output.
        let mut openai = Counts::default();
        openai.observe(
            &Api::OpenaiCompletions,
            &json!({
                "prompt_tokens": 50,
                "completion_tokens": 30,
                "prompt_tokens_details": {"cached_tokens": 20, "cache_write_tokens": 5},
                "completion_tokens_details": {"reasoning_tokens": 12}
            }),
            None,
        );
        assert_eq!(openai.total_tokens, Some(80));
        // Explicit vendor total_tokens takes precedence over derived values.
        openai.observe(&Api::OpenaiCompletions, &json!({"total_tokens": 82}), None);
        openai.observe(
            &Api::OpenaiCompletions,
            &json!({"completion_tokens": 31}),
            None,
        );
        assert_eq!(openai.total_tokens, Some(82));

        // Google Gemini: promptTokenCount includes cachedContentTokenCount; thoughtsTokenCount is separate.
        let mut gemini = Counts::default();
        gemini.observe(
            &Api::GoogleGenerativeAi,
            &json!({
                "promptTokenCount": 16,
                "cachedContentTokenCount": 4,
                "candidatesTokenCount": 9,
                "thoughtsTokenCount": 3
            }),
            None,
        );
        assert_eq!(gemini.total_tokens, Some(28));
        // Explicit totalTokenCount is preserved verbatim.
        let mut gemini_explicit = Counts::default();
        gemini_explicit.observe(
            &Api::GoogleGenerativeAi,
            &json!({
                "promptTokenCount": 16,
                "candidatesTokenCount": 9,
                "totalTokenCount": 30
            }),
            None,
        );
        assert_eq!(gemini_explicit.total_tokens, Some(30));
    }

    #[test]
    fn finish_request_with_rate_limits_omits_absent_and_preserves_ledger() {
        use crate::ai::provider::RateLimitWindow;

        let root = tempfile::tempdir().unwrap();
        let db = Journal::open(root.path(), "s", "model", false).unwrap();
        let mut counts = Counts::default();
        counts.observe(
            &Api::OpenaiCompletions,
            &json!({"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}),
            None,
        );

        let r1 = db.start_request("turn", "model", None).unwrap();
        let ev1 = db.finish_request("turn", &r1, "model", &counts).unwrap();
        assert!(ev1.get("rateLimits").is_none());

        let r2 = db.start_request("turn", "model", None).unwrap();
        let empty = RateLimits::default();
        let ev2 = db
            .finish_request_with_rate_limits("turn", &r2, "model", &counts, Some(&empty))
            .unwrap();
        assert!(ev2.get("rateLimits").is_none());

        let r3 = db.start_request("turn", "model", None).unwrap();
        let limits = RateLimits {
            requests: Some(RateLimitWindow {
                limit: Some(100),
                remaining: Some(97),
                reset_at: None,
                reset_after_seconds: Some(1.5),
            }),
            ..Default::default()
        };
        let ev3 = db
            .finish_request_with_rate_limits("turn", &r3, "model", &counts, Some(&limits))
            .unwrap();
        assert_eq!(
            ev3["rateLimits"],
            json!({"requests":{"limit":100,"remaining":97,"resetAfterSeconds":1.5}})
        );
        assert!(db
            .finish_request_with_rate_limits("turn", &r3, "model", &counts, Some(&limits))
            .is_err());

        let sum = db.usage("turn").unwrap();
        assert_eq!(sum.requests, 3);
        assert_eq!(sum.total_tokens.known, 21);
        assert_eq!(sum.total_tokens.unknown_requests, 0);
    }
}
