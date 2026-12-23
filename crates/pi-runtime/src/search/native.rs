// SPDX-License-Identifier: Apache-2.0
use super::{SearchTerms, Source, Vendor};
use crate::{writer::RpcWriter, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};

/// Keeps opaque wire material separate from the UI projection. In particular,
/// streaming search progress is not the signed history required on the next turn.
pub(crate) struct Collector {
    vendor: Vendor,
    turn: String,
    attempt: String,
    writer: RpcWriter,
    started: HashSet<String>,
    closed: HashSet<String>,
    queries: BTreeMap<String, SearchTerms>,
    final_reasoning: Option<String>,
    sources: Vec<Source>,
    citations: Vec<Value>,
    replay: Value,
    blocks: BTreeMap<u64, Value>,
    inputs: BTreeMap<u64, String>,
    pub searches: u64,
    pub reads: u64,
    pub paused: bool,
    pub failed: bool,
}

impl Collector {
    pub fn new(vendor: Vendor, turn: &str, attempt: &str, writer: RpcWriter) -> Self {
        Self {
            vendor,
            turn: turn.into(),
            attempt: attempt.into(),
            writer,
            started: HashSet::new(),
            closed: HashSet::new(),
            queries: BTreeMap::new(),
            final_reasoning: None,
            sources: Vec::new(),
            citations: Vec::new(),
            replay: Value::Null,
            blocks: BTreeMap::new(),
            inputs: BTreeMap::new(),
            searches: 0,
            reads: 0,
            paused: false,
            failed: false,
        }
    }

    fn event(&self, kind: &str, id: &str, extra: Value) {
        self.writer
            .try_write_line(&json!({"type":kind,"provider":self.vendor,
            "turnId":self.turn,"attemptId":self.attempt,"callId":id,"data":extra}));
    }

    fn start(&mut self, id: &str, read: bool, terms: Option<SearchTerms>) {
        if let Some(terms) = terms {
            self.queries.insert(id.into(), terms);
        }
        if self.started.insert(id.into()) {
            if read {
                self.reads += 1;
            } else {
                self.searches += 1;
            }
            let mut data = json!(self.queries.get(id).unwrap_or(&SearchTerms::default()));
            data["operation"] = json!(if read { "read" } else { "search" });
            self.event("search_started", id, data);
        }
    }

    fn finish(&mut self, id: &str, items: &[Value], failed: bool) {
        if !self.closed.insert(id.into()) {
            return;
        }
        if failed {
            self.failed = true;
            self.event(
                "search_failed",
                id,
                json!({"reason":"provider_search_failed"}),
            );
            return;
        }
        let sources = items
            .iter()
            .map(|item| Source::from_item(self.vendor, id, self.queries.get(id), item))
            .collect::<Vec<_>>();
        self.event("search_sources", id, json!({"sources":sources}));
        self.event("search_completed", id, json!({"count":sources.len()}));
        self.sources.extend(sources);
    }

    fn action(&mut self, item: &Value, terminal: bool) {
        let Some(id) = item["id"].as_str() else {
            self.failed = true;
            return;
        };
        let action = &item["action"];
        let read = matches!(
            action["type"].as_str(),
            Some("open_page" | "find_in_page" | "read_link")
        );
        let Ok(terms) = SearchTerms::from_action(action) else {
            self.failed = true;
            return;
        };
        self.start(id, read, terms);
        if !terminal {
            return;
        }
        if self.vendor == Vendor::Openai && item["status"] != "completed" {
            self.finish(id, &[], true);
            return;
        }
        if let Some(items) = item["sources"]
            .as_array()
            .or_else(|| action["sources"].as_array())
        {
            self.finish(
                id,
                items,
                item.get("error").is_some_and(|v| !v.is_null()) || item["status"] == "failed",
            );
        } else if item["page"].is_object() {
            self.finish(id, std::slice::from_ref(&item["page"]), false);
        } else if read && action["url"].is_string() {
            self.finish(id, std::slice::from_ref(action), item["status"] == "failed");
        } else {
            self.finish(
                id,
                &[],
                item["status"] == "failed" || item.get("error").is_some_and(|v| !v.is_null()),
            );
        }
    }

    fn annotations(&mut self, items: &Value) {
        for item in items.as_array().into_iter().flatten() {
            if item["type"] != "url_citation" {
                continue;
            }
            let value = item.get("url_citation").unwrap_or(item);
            self.citations
                .push(json!({"url":value["url"],"title":value["title"],
                "start":value["start_index"],"end":value["end_index"]}));
        }
    }

    fn responses(&mut self, kind: &str, v: &Value) {
        let item = &v["item"];
        if item["type"] == "web_search_call" {
            if kind == "response.output_item.done" {
                self.action(item, true);
            } else if item["action"].is_object() {
                self.action(item, false);
            }
        }
        if kind == "response.completed" {
            if let Some(items) = v["response"]["output"].as_array() {
                for item in items {
                    if item["type"] == "web_search_call" {
                        self.action(item, true);
                    }
                    if let Some(blocks) = item["content"].as_array() {
                        for block in blocks {
                            self.annotations(&block["annotations"]);
                        }
                    }
                }
            }
        }
    }

    fn deepseek(&mut self, v: &Value) {
        let choice = &v["choices"][0];
        let event = &choice["server_tool_event"];
        match event["type"].as_str() {
            Some("step_reasoning_done") => self.final_reasoning = Some(String::new()),
            Some("call_started") => self.action(&event["call"], false),
            Some("call_completed") => self.action(&event["call"], true),
            _ => {}
        }
        let delta = &choice["delta"];
        if let (Some(tail), Some(part)) = (
            &mut self.final_reasoning,
            delta["reasoning_content"].as_str(),
        ) {
            tail.push_str(part);
        }
        if let Some(steps) = delta["server_tool_calls"].as_array() {
            self.replay = delta["server_tool_calls"].clone();
            for step in steps {
                if let Some(calls) = step["calls"].as_array() {
                    for call in calls {
                        self.action(call, true);
                    }
                }
            }
        }
        self.annotations(&delta["annotations"]);
    }

    fn finish_deepseek(&mut self, message: &mut rpi_ai::AssistantMessage) -> Result<()> {
        let steps = self
            .replay
            .as_array()
            .ok_or("missing DeepSeek server tool history")?;
        let recorded: HashSet<_> = steps
            .iter()
            .filter_map(|s| s["calls"].as_array())
            .flatten()
            .filter_map(|call| call["id"].as_str())
            .collect();
        if self
            .started
            .iter()
            .any(|id| !recorded.contains(id.as_str()))
        {
            return Err("missing server tool history for a DeepSeek call".into());
        }
        // The Chat adapter has one thinking block for the entire stream.
        // Earlier steps already travel in server_tool_calls, so only the final
        // step belongs in the assistant's top-level reasoning_content.
        if let Some(last) = self.final_reasoning.take() {
            for block in &mut message.content {
                if let rpi_ai::Content::Thinking(t) = block {
                    t.thinking = last;
                    break;
                }
            }
        }
        Ok(())
    }

    fn anthropic(&mut self, kind: &str, v: &Value) {
        if kind == "message_delta" {
            self.paused = v["delta"]["stop_reason"] == "pause_turn";
        }
        let Some(i) = v["index"].as_u64() else {
            return;
        };
        let delta = &v["delta"];
        match kind {
            "content_block_start" => {
                let b = &v["content_block"];
                if b["type"] == "server_tool_use" {
                    if let Some(id) = b["id"].as_str() {
                        self.start(
                            id,
                            b["name"] == "web_fetch",
                            b["input"]["query"].as_str().map(SearchTerms::single),
                        );
                    }
                }
                if matches!(
                    b["type"].as_str(),
                    Some("web_search_tool_result" | "web_fetch_tool_result")
                ) {
                    if let Some(id) = b["tool_use_id"].as_str() {
                        let content = &b["content"];
                        let read = b["type"] == "web_fetch_tool_result";
                        self.start(id, read, None);
                        if let Some(results) = content.as_array() {
                            self.finish(id, results, false);
                        } else if read && content["url"].is_string() {
                            self.finish(id, std::slice::from_ref(content), false);
                        } else {
                            self.finish(id, &[], true);
                        }
                    }
                }
                self.blocks.insert(i, b.clone());
            }
            "content_block_delta" => {
                let Some(block) = self.blocks.get_mut(&i) else {
                    return;
                };
                let field = match delta["type"].as_str() {
                    Some("input_json_delta") => {
                        if let Some(part) = delta["partial_json"].as_str() {
                            self.inputs.entry(i).or_default().push_str(part);
                        }
                        return;
                    }
                    Some("citations_delta") => {
                        let citation = &delta["citation"];
                        if !block["citations"].is_array() {
                            block["citations"] = json!([]);
                        }
                        if let Some(out) = block["citations"].as_array_mut() {
                            out.push(citation.clone());
                        }
                        self.citations.push(json!({"blockIndex":i,"url":citation["url"],"title":citation["title"],"citedText":citation["cited_text"]}));
                        return;
                    }
                    Some("text_delta") => "text",
                    Some("thinking_delta") => "thinking",
                    Some("signature_delta") => "signature",
                    _ => return,
                };
                if let Some(part) = delta[field].as_str() {
                    if !block[field].is_string() {
                        block[field] = Value::String(String::new());
                    }
                    if let Value::String(text) = &mut block[field] {
                        text.push_str(part);
                    }
                }
            }
            "content_block_stop" => {
                if let Some(block) = self.blocks.get_mut(&i) {
                    if let Some(raw) = self.inputs.remove(&i).filter(|s| !s.is_empty()) {
                        match serde_json::from_str::<Value>(&raw) {
                            Ok(input) if input.is_object() => block["input"] = input,
                            _ => {
                                self.failed = true;
                                return;
                            }
                        }
                    }
                    if block["type"] == "server_tool_use" {
                        if let (Some(id), Some(q)) =
                            (block["id"].as_str(), block["input"]["query"].as_str())
                        {
                            self.queries.insert(id.into(), SearchTerms::single(q));
                        }
                    }
                }
            }
            _ => {}
        }
    }

    pub fn observe(&mut self, kind: &str, v: &Value) {
        match self.vendor {
            Vendor::Openai => self.responses(kind, v),
            Vendor::Deepseek => self.deepseek(v),
            Vendor::Anthropic => self.anthropic(kind, v),
            Vendor::Zai => {
                if let Some(items) = v["web_search"].as_array() {
                    let id = self.attempt.clone();
                    self.start(&id, false, None);
                    self.finish(&id, items, false);
                }
            }
        }
    }

    pub fn close(&mut self, reply: Option<&mut rpi_ai::AssistantMessage>) -> Result<Value> {
        let success = reply.is_some();
        // A terminal model response does not prove that a search finished.
        if !success || matches!(self.vendor, Vendor::Openai | Vendor::Deepseek) {
            for id in self.started.difference(&self.closed) {
                let reason = if success {
                    "missing_search_result"
                } else {
                    "request_interrupted"
                };
                self.event("search_failed", id, json!({"reason":reason}));
                self.failed |= success;
            }
        }
        if self.failed {
            return Err("provider search failed or returned an invalid result".into());
        }
        if let Some(message) =
            reply.filter(|_| self.vendor == Vendor::Deepseek && !self.started.is_empty())
        {
            self.finish_deepseek(message)?;
        }
        if self.vendor == Vendor::Anthropic
            && (!self.started.is_empty() || !self.citations.is_empty() || self.paused)
        {
            self.replay = Value::Array(self.blocks.values().cloned().collect());
        }
        for citation in &mut self.citations {
            let url = citation["url"].as_str();
            citation["verified"] =
                json!(url.is_some() && self.sources.iter().any(|s| s.url.as_deref() == url));
        }
        if !self.citations.is_empty() {
            self.event(
                "search_citations",
                &self.attempt,
                json!({"citations":self.citations}),
            );
        }
        Ok(
            json!({"provider":self.vendor,"searches":self.searches,"pageReads":self.reads,
            "sources":self.sources,"citations":self.citations,"replay":self.replay}),
        )
    }
}
