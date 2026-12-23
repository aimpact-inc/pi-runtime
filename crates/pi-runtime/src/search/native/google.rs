// SPDX-License-Identifier: Apache-2.0
use super::{Collector, SearchTerms};
use crate::Result;
use serde_json::{json, Value};

#[derive(Default)]
pub(super) struct Grounding {
    queries: Vec<String>,
    chunks: Vec<Value>,
    supports: Vec<Value>,
    executed: bool,
    pub(super) entry: Option<Value>,
}

impl Collector {
    pub(super) fn google(&mut self, frame: &Value) {
        let candidate = &frame["candidates"][0];
        let metadata = &candidate["groundingMetadata"];
        let grounding = &mut self.grounding;
        if let Some(queries) = metadata["webSearchQueries"].as_array() {
            for q in queries {
                if let Some(q) = q.as_str().filter(|s| !s.is_empty()) {
                    grounding.queries.push(q.to_owned());
                }
            }
        }
        if let Some(chunks) = metadata["groundingChunks"].as_array() {
            grounding.chunks.extend(chunks.iter().cloned());
        }
        if let Some(supports) = metadata["groundingSupports"].as_array() {
            grounding.supports.extend(supports.iter().cloned());
        }
        if let Some(entry) = metadata.get("searchEntryPoint").filter(|v| v.is_object()) {
            grounding.entry = Some(entry.clone());
        }
        for part in candidate["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if part["toolResponse"]["toolType"] == "GOOGLE_SEARCH_WEB" {
                grounding.executed = true;
            }
        }
        if let Some(reads) = candidate["urlContextMetadata"]["urlMetadata"].as_array() {
            for (index, read) in reads.iter().enumerate() {
                let id = format!("{}-page-{index}", self.attempt);
                self.start(&id, true, None);
                let page = json!({"uri":read["retrievedUrl"]});
                self.finish(
                    &id,
                    &[page],
                    read["urlRetrievalStatus"] != "URL_RETRIEVAL_STATUS_SUCCESS",
                );
            }
        }
    }

    pub(super) fn finish_google(&mut self) -> Result<()> {
        let chunks = std::mem::take(&mut self.grounding.chunks);
        let sources = chunks
            .iter()
            .filter_map(|c| c.get("web").filter(|web| web.is_object()))
            .cloned()
            .collect::<Vec<_>>();
        if self.grounding.executed || !self.grounding.queries.is_empty() || !sources.is_empty() {
            let id = self.attempt.clone();
            let terms = SearchTerms::from_action(&json!({"queries":self.grounding.queries}))?;
            self.start(&id, false, terms);
            self.finish(&id, &sources, false);
            if let Some(entry) = &self.grounding.entry {
                self.event("search_entry_point", &id, json!({"searchEntryPoint":entry}));
            }
        }
        // Indices address the cumulative chunk array, including non-web chunks.
        for support in &self.grounding.supports {
            for n in support["groundingChunkIndices"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let web = n
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .and_then(|i| chunks.get(i))
                    .and_then(|c| c.get("web"))
                    .unwrap_or(&Value::Null);
                let seg = &support["segment"];
                self.citations.push(json!({"url":web["uri"],"title":web["title"],"chunkIndex":n,
                    "partIndex":seg["partIndex"],"start":seg["startIndex"],"end":seg["endIndex"],"unit":"utf8Bytes"}));
            }
        }
        Ok(())
    }
}
