// SPDX-License-Identifier: Apache-2.0
//! The history as the current model may see it. A session can change its model
//! (`allowModelChange`). The journal keeps what each provider returned. What
//! only the previous endpoint can read is left out when a request is built.
use super::Shared;
use crate::journal::Record;
use rpi_agent::AgentMessage;
use rpi_ai::{Api, AssistantMessage, Content, InputModality, UserContent};
use serde_json::{json, Value};
use std::collections::HashMap;

pub(super) fn visible(shared: &Shared, records: Vec<Record>) -> Vec<Record> {
    let through = shared.journal.carried_through;
    if through == 0 {
        return records;
    }
    let model = &shared.target.model;
    project(
        records,
        through,
        &model.api,
        model.input.contains(&InputModality::Image),
    )
}

fn project(mut records: Vec<Record>, through: i64, api: &Api, images: bool) -> Vec<Record> {
    // Vendors disagree on the form of a call ID, and one may repeat across
    // replies. The place of the result is unique, and nine digits suit them all.
    let mut ids = HashMap::new();
    for i in (0..records.len()).rev() {
        let record = &mut records[i];
        let carried = record.seq <= through;
        match &mut record.message {
            // Queued input can carry an image that was accepted for the previous model.
            AgentMessage::User(user) => {
                if let UserContent::Blocks(blocks) = &mut user.content {
                    if !images {
                        omit_images(blocks);
                    }
                }
            }
            AgentMessage::ToolResult(result) if carried => {
                // Gemini takes only text in a function result.
                if !images || *api == Api::GoogleGenerativeAi {
                    omit_images(&mut result.content);
                }
                let id = format!("{:09}", record.seq);
                ids.insert(std::mem::replace(&mut result.tool_call_id, id.clone()), id);
            }
            AgentMessage::Assistant(reply) if carried => {
                strip(reply, &mut ids, api);
                if let Some(meta) = record.metadata.as_object_mut() {
                    meta.remove("providerReplay");
                    // Only a signed exchange has to stay as it was.
                    meta.remove("paused");
                    if let Some(search) = meta.get_mut("search").and_then(Value::as_object_mut) {
                        search.remove("replay");
                    }
                    // Gemini history is sent from its parts.
                    if *api == Api::GoogleGenerativeAi {
                        meta.insert("providerReplay".into(), gemini_parts(&reply.content));
                    }
                }
            }
            _ => {}
        }
    }
    // A reply can consist of private data alone. No protocol accepts it empty.
    records.retain(|r| {
        r.seq > through
            || r.message.as_assistant().is_none_or(|a| {
                a.content
                    .iter()
                    .any(|block| !matches!(block, Content::Thinking(_)))
            })
    });
    records
}

fn omit_images(blocks: &mut [Content]) {
    for block in blocks {
        if matches!(block, Content::Image(_)) {
            *block = Content::text("(image omitted: model does not support images here)");
        }
    }
}

fn strip(reply: &mut AssistantMessage, ids: &mut HashMap<String, String>, api: &Api) {
    reply.content.retain_mut(|block| match block {
        Content::Text(text) => {
            text.text_signature = None;
            !text.text.trim().is_empty()
        }
        // Chat endpoints that ask for earlier reasoning accept any readable
        // text. Elsewhere it would pass for something the model had answered.
        Content::Thinking(thinking) => {
            thinking.thinking_signature = None;
            *api == Api::OpenaiCompletions && !thinking.redacted
        }
        Content::ToolCall(call) => {
            call.thought_signature = None;
            let Some(id) = ids.remove(&call.id) else {
                return false;
            };
            call.id = id;
            true
        }
        Content::Image(_) => false,
    });
}

fn gemini_parts(content: &[Content]) -> Value {
    content
        .iter()
        .filter_map(|block| match block {
            Content::Text(text) => Some(json!({"text":text.text})),
            Content::ToolCall(call) => {
                Some(json!({"functionCall":{"name":call.name,"args":call.arguments}}))
            }
            _ => None,
        })
        .collect()
}
