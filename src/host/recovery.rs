// SPDX-License-Identifier: Apache-2.0
use super::{text_field, tool_image_policy, Registry, Shared, Turn};
use crate::agent::{AgentError, AgentMessage, AgentTool, AgentToolResult};
use crate::ai::types::{ToolResultMessage, ToolResultRole};
use crate::external::ExternalToolBackend;
use crate::{
    external_tools::decode_result_with_policy, journal::Operation, writer::write_line, Result,
};
use serde_json::{json, Value};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[async_trait::async_trait]
impl ExternalToolBackend for Turn {
    async fn execute(
        &self,
        call_id: &str,
        name: &str,
        args: Value,
        timeout: Duration,
        cancel: CancellationToken,
    ) -> std::result::Result<AgentToolResult, AgentError> {
        if cancel.is_cancelled() || self.signal.is_cancelled() {
            return Err(AgentError::Abort);
        }
        let _slot = self.slots.acquire().await.map_err(|_| AgentError::Abort)?;
        let reserved = self
            .shared
            .journal
            .pending_call(call_id, name, &args)
            .and_then(|op| {
                self.shared.journal.reserve_dispatch(&op)?;
                Ok(op)
            });
        let op = reserved.map_err(|e| {
            self.fail(&e.to_string());
            AgentError::Abort
        })?;
        let result = self
            .shared
            .external
            .invoke(name, args, timeout, cancel, Some(&op))
            .await;
        if result.is_err()
            && !op.replay_safe
            && !matches!(result, Err(AgentError::StructuredTool(_)))
        {
            self.interrupted.store(true, Ordering::Release);
            self.fail("external write not confirmed; reconcile before resuming");
        }
        result
    }
}

pub(super) fn tool_result_metadata(
    operation_id: &str,
    turn_id: &str,
    recovered: bool,
    result: &ToolResultMessage,
) -> Value {
    let mut meta = json!({"operationId": operation_id});
    if !turn_id.is_empty() {
        meta["turnId"] = json!(turn_id);
    }
    if recovered {
        meta["recovered"] = json!(true);
    }
    if let Some(search) = result.details.as_ref().and_then(|d| d.get("search")) {
        meta["search"] = search.clone();
    }
    meta
}

fn tool_result(
    op: &Operation,
    result: std::result::Result<AgentToolResult, AgentError>,
) -> AgentMessage {
    let (output, is_error) = match result {
        Ok(value) => (value, false),
        Err(AgentError::StructuredTool(value)) => (*value, true),
        Err(err) => (AgentToolResult::error_text(err.to_string()), true),
    };
    AgentMessage::ToolResult(Box::new(result_message(op, output, is_error)))
}

pub(super) fn result_message(
    op: &Operation,
    output: AgentToolResult,
    is_error: bool,
) -> ToolResultMessage {
    ToolResultMessage {
        role: ToolResultRole,
        tool_call_id: op.tool_call_id.clone(),
        tool_name: op.tool_name.clone(),
        timestamp: crate::now_ms(),
        details: Some(output.details.clone()),
        content: output.into_content(),
        is_error,
        usage: None,
        added_tool_names: vec![],
    }
}

pub(super) fn resolve(shared: &Shared, registry: &Registry, msg: &Value) -> Result<Value> {
    let id = text_field(msg, "operationId")?;
    let op = shared
        .journal
        .pending()?
        .into_iter()
        .find(|op| op.operation_id == id)
        .ok_or("no matching pending operation")?;
    if msg["toolName"].as_str() != Some(op.tool_name.as_str())
        || op.arguments_sha256 != text_field(msg, "argumentsSha256")?
    {
        return Err("operation identity mismatch".into());
    }
    // A pre-migration search reservation can be acknowledged without granting
    // permission to run it. Resume still checks the original search grant.
    let acknowledge_only =
        op.never_offered() || (op.is_search() && !op.dispatched && op.offered.is_none());
    if op.is_search() && !acknowledge_only {
        return Err("resume built-in search operations without replay".into());
    }
    let status = text_field(msg, "status")?;
    if status != "completed" && msg.get("result").is_some() {
        return Err("only a completed operation may carry a result".into());
    }
    match status {
        "unknown" | "running" => {
            return Ok(json!({"resolved":false,"operationId":op.operation_id}))
        }
        "completed" => {
            if !op.dispatched {
                return Err("operation was not dispatched".into());
            }
            let image_policy = tool_image_policy(&shared.target.model);
            let decoded = match decode_result_with_policy(msg["result"].clone(), image_policy) {
                Err(AgentError::Validation(detail)) => return Err(detail.into()),
                Err(AgentError::Tool(message)) => Err(AgentError::StructuredTool(Box::new(
                    AgentToolResult::error_text(message),
                ))),
                other => other,
            };
            let result = tool_result(&op, decoded);
            let turn_id = shared.journal.active_turn()?.unwrap_or_default();
            let meta = match &result {
                AgentMessage::ToolResult(tr) => {
                    tool_result_metadata(&op.operation_id, &turn_id, true, tr)
                }
                _ => json!({"operationId": op.operation_id, "recovered": true}),
            };
            shared.journal.append(&result, &meta, |_| None, None)?;
        }
        // Resuming answers the call itself, so there is no tool to authorize.
        "notExecuted" if acknowledge_only => {}
        "notExecuted" | "replaySafe" => {
            if !registry
                .definitions
                .iter()
                .any(|def| def.name == op.tool_name)
            {
                return Err("host must reauthorize this tool before dispatch".into());
            }
            if status == "replaySafe" && !(op.replay_safe && registry.safe.contains(&op.tool_name))
            {
                return Err("replay safety must be declared at both dispatches".into());
            }
            shared.journal.authorize_replay(&op)?;
        }
        _ => return Err("invalid operation status".into()),
    }
    Ok(json!({"resolved":true,"operationId":op.operation_id}))
}

pub(super) async fn discard_turn(shared: &Shared, msg: &Value) -> Result<Value> {
    let expected_turn = match msg.get("turnId") {
        None | Some(Value::Null) => None,
        Some(_) => Some(text_field(msg, "turnId")?),
    };
    let outcome = shared.journal.discard_turn(expected_turn, |op, turn_id| {
        let reason = if op.dispatched {
            "interrupted turn discarded: tool operation outcome is unknown"
        } else {
            "interrupted turn discarded: tool operation was not executed"
        };
        let message = tool_result(op, Err(AgentError::Tool(reason.into())));
        let mut meta = match &message {
            AgentMessage::ToolResult(tr) => {
                tool_result_metadata(&op.operation_id, turn_id.unwrap_or_default(), true, tr)
            }
            _ => json!({"operationId": op.operation_id, "recovered": true}),
        };
        meta["discarded"] = json!(true);
        (message, meta)
    })?;
    for qid in outcome.unapplied_steers {
        write_line(
            &shared.writer,
            &json!({"type":"steering_unapplied","entryId":qid,"turnId":outcome.turn_id}),
        )
        .await;
    }
    Ok(json!({
        "discarded": outcome.discarded,
        "turnId": outcome.turn_id,
        "discardedOperations": outcome.operations,
    }))
}

// A recorded overrun terminates the whole batch. Run this on settlement,
// including after a crash between saving the receipt and closing the turn.
pub(super) fn retire_rejected_batch(
    turn: &Turn,
    pending: &[Operation],
    rejected: &str,
) -> Result<()> {
    let journal = &turn.shared.journal;
    for op in pending {
        if op.dispatched && (op.operation_id != rejected || !op.is_search()) {
            return Err("cannot cancel an unconfirmed host write".into());
        }
        let reason = if op.operation_id == rejected {
            "host exceeded the one-search grant"
        } else {
            "not dispatched because a prior search exceeded its grant"
        };
        let message = tool_result(op, Err(AgentError::Tool(reason.into())));
        let meta = json!({"operationId":op.operation_id, "turnId":turn.id});
        journal.append(&message, &meta, |_| None, None)?;
    }
    Ok(())
}

pub(super) async fn dispatch_reserved(turn: &Turn, tools: &[Arc<dyn AgentTool>]) -> Result<()> {
    if turn
        .shared
        .journal
        .usage(&turn.id)?
        .rejected_host_search()
        .is_some()
    {
        return Err("host exceeded the one-search grant".into());
    }
    for op in turn.shared.journal.pending()? {
        if op.dispatched && !op.is_search() {
            return Err("operation outcome is unknown".into());
        }
        // A tool registered since then does not make an invented call real.
        let tool = tools
            .iter()
            .find(|t| t.schema().name == op.tool_name)
            .filter(|_| !op.never_offered());
        // The search grant is unchanged, so a missing search tool was never given.
        // Any other missing tool may be one the host has yet to register.
        if tool.is_none() && !op.never_offered() && !op.is_search() {
            return Err("tool is not currently authorized".into());
        }
        if turn.signal.is_cancelled() {
            return Err("recovery cancelled".into());
        }
        write_line(
            &turn.shared.writer,
            &json!({
                "type": "tool_execution_start",
                "turnId": turn.id,
                "toolCallId": op.tool_call_id,
                "toolName": op.tool_name,
                "args": op.arguments,
            }),
        )
        .await;
        let result = if op.dispatched {
            // A paid read may have completed before the process died. Preserve
            // its reservation and let the model know the output is unavailable.
            Err(AgentError::Tool(
                "interrupted search was not repeated; result unavailable".into(),
            ))
        } else if let Some(tool) = tool {
            tool.execute(
                &op.tool_call_id,
                op.arguments.clone(),
                turn.signal.child_token(),
                Arc::new(|_| {}),
            )
            .await
        } else {
            // The answer an uninterrupted run gives.
            Err(AgentError::StructuredTool(Box::new(
                AgentToolResult::error_text(crate::agent::agent_loop::unavailable_tool_message(
                    &op.tool_name,
                )),
            )))
        };
        if turn.signal.is_cancelled() {
            return Err("recovery interrupted".into());
        }
        let message = tool_result(&op, result);
        let meta = match &message {
            AgentMessage::ToolResult(tr) => {
                tool_result_metadata(&op.operation_id, &turn.id, true, tr)
            }
            _ => json!({"operationId": op.operation_id, "turnId": turn.id, "recovered": true}),
        };
        turn.shared
            .journal
            .append(&message, &meta, |_| None, None)?;
        turn.publish_committed_search(&meta).await;
        if let AgentMessage::ToolResult(tr) = &message {
            let result_json = serde_json::to_value(tr.as_ref()).unwrap_or(Value::Null);
            write_line(
                &turn.shared.writer,
                &json!({
                    "type": "tool_execution_end",
                    "turnId": turn.id,
                    "toolCallId": op.tool_call_id,
                    "toolName": op.tool_name,
                    "isError": tr.is_error,
                    "result": result_json,
                }),
            )
            .await;
            let mut end_msg = json!({"type": "message_end", "turnId": turn.id, "message": serde_json::to_value(&message).unwrap_or(Value::Null)});
            super::drive::strip_private(&mut end_msg["message"], false);
            write_line(&turn.shared.writer, &end_msg).await;
        }
    }
    Ok(())
}
