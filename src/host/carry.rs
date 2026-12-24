// SPDX-License-Identifier: Apache-2.0
//! The history as the current model may see it. A session can change its model
//! (`allowModelChange`). The journal keeps what each provider returned. What
//! only the previous endpoint can read is left out when a request is built.
use super::Shared;
use crate::agent::AgentMessage;
use crate::ai::{Api, AssistantMessage, Content, InputModality, UserContent};
use crate::{journal::Record, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub(super) fn visible(shared: &Shared, mut records: Vec<Record>) -> Result<Vec<Record>> {
    let through = shared.journal.carried_through;
    let model = &shared.target.model;
    let images = model.input.contains(&InputModality::Image);
    let tool_images = images && model.api != Api::GoogleGenerativeAi;
    // A follow-up can be queued before the first message, or the same model can
    // be reopened with downgraded modalities. Enforce active image support across
    // all records even when the carry boundary is zero.
    for record in &mut records {
        match &mut record.message {
            AgentMessage::User(user) if !images => {
                if let UserContent::Blocks(blocks) = &mut user.content {
                    omit_images(blocks);
                }
            }
            AgentMessage::ToolResult(result) if !tool_images => {
                omit_images(&mut result.content);
            }
            _ => {}
        }
    }
    if through == 0 {
        return Ok(records);
    }
    project(records, through, &model.api)
}

fn project(mut records: Vec<Record>, through: i64, api: &Api) -> Result<Vec<Record>> {
    // The target may itself issue a numeric ID matching a carried result's
    // ordinal. Keep target IDs and allocate replacements outside that range.
    let boundary = records.partition_point(|r| r.seq <= through);
    let (carried, local) = records.split_at_mut(boundary);
    let current: HashSet<&str> = local
        .iter()
        .filter_map(|r| match &r.message {
            AgentMessage::ToolResult(result) => Some(result.tool_call_id.as_str()),
            _ => None,
        })
        .collect();
    let mut spare = through;
    let mut fresh_id = || loop {
        spare += 1;
        let id = format!("{spare:09}");
        if !current.contains(id.as_str()) {
            break id;
        }
    };
    let mut ids = HashMap::new();
    for record in carried.iter_mut().rev() {
        match &mut record.message {
            AgentMessage::User(user) if record.metadata["summary"] == true => {
                if let Some(receipts) = record.metadata["receipts"]
                    .as_array_mut()
                    .filter(|r| !r.is_empty())
                {
                    // Replace only the exact suffix generated from the stored
                    // receipts. Never parse model prose as tool history.
                    let old = super::model::outcomes(receipts);
                    let UserContent::Text(text) = &mut user.content else {
                        return Err("unexpected summary content".into());
                    };
                    let prefix = text.strip_suffix(&old).ok_or("summary receipt mismatch")?;
                    text.truncate(prefix.len());
                    for receipt in receipts.iter_mut() {
                        receipt["toolCallId"] = json!(fresh_id());
                    }
                    text.push_str(&super::model::outcomes(receipts));
                }
            }
            AgentMessage::ToolResult(result) => {
                let mut id = format!("{:09}", record.seq);
                if current.contains(id.as_str()) {
                    id = fresh_id();
                }
                ids.insert(std::mem::replace(&mut result.tool_call_id, id.clone()), id);
            }
            AgentMessage::Assistant(reply) => {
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
    Ok(records)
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
