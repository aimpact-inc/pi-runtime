// SPDX-License-Identifier: Apache-2.0
use super::{Collector, SearchTerms, Vendor};
use serde_json::Value;

impl Collector {
    pub(super) fn compatible(&mut self, frame: &Value) {
        let Some(vendor) = self.route.protocol_provider else {
            return;
        };
        let delta = &frame["choices"][0]["delta"];
        let id = self.attempt.clone();
        let items = match vendor {
            Vendor::Zai => frame["web_search"].as_array(),
            Vendor::Tokenhub | Vendor::Qianfan => delta["search_results"].as_array(),
            Vendor::Openrouter => {
                self.annotations(&delta["annotations"]);
                None
            }
            _ => None,
        };
        if let Some(items) = items {
            self.start(&id, false, None);
            self.finish(&id, items, false);
        }
        // A usage counter can establish execution even when the streaming
        // endpoint offers no source list. Never extract URLs from answer text.
        let usage = &frame["usage"];
        let n = match vendor {
            Vendor::Qwen => usage.pointer("/x_tools/search/count"),
            Vendor::Qianfan => usage.pointer("/prompt_tokens_details/web_search"),
            Vendor::Tokenhub => usage.pointer("/tool_usage/web_search_call"),
            Vendor::Openrouter => usage.pointer("/server_tool_use/web_search_requests"),
            _ => None,
        };
        if n.and_then(Value::as_u64).is_some_and(|n| n > 0) && !self.started.contains(&id) {
            self.start(&id, false, None);
            self.finish(&id, &[], false);
        }
    }

    pub(super) fn perplexity_results(&mut self, item: &Value, index: usize) {
        let id = item["id"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{}-{index}", self.attempt));
        let Ok(terms) = SearchTerms::from_action(item) else {
            self.failed = true;
            return;
        };
        self.start(&id, false, terms);
        if let Some(results) = item["results"].as_array() {
            self.finish(&id, results, false);
        } else {
            self.finish(&id, &[], true);
        }
    }
}
