// SPDX-License-Identifier: Apache-2.0
use super::{text_field, Registry, Shared, Turn};
use crate::external::ExternalToolBackend;
use crate::{
    external_tools::decode_result,
    journal::{digest, Operation},
    Result,
};
use rpi_agent::{AgentError, AgentMessage, AgentTool, AgentToolResult};
use rpi_ai::types::{ToolResultMessage, ToolResultRole};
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
        let reserved = self.shared.journal.pending().and_then(|pending| {
            let op = pending
                .into_iter()
                .next()
                .ok_or("missing tool reservation")?;
            if op.tool_call_id != call_id
                || op.tool_name != name
                || op.arguments_sha256 != digest(&args)
            {
                return Err("tool does not match the pending operation".into());
            }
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

fn tool_result(
    op: &Operation,
    result: std::result::Result<AgentToolResult, AgentError>,
) -> AgentMessage {
    let (output, is_error) = match result {
        Ok(value) => (value, false),
        Err(AgentError::StructuredTool(value)) => (*value, true),
        Err(err) => (AgentToolResult::error_text(err.to_string()), true),
    };
    let details = Some(output.details.clone());
    AgentMessage::ToolResult(Box::new(ToolResultMessage {
        role: ToolResultRole,
        tool_call_id: op.tool_call_id.clone(),
        tool_name: op.tool_name.clone(),
        timestamp: crate::now_ms(),
        content: output.into_content(),
        is_error,
        details,
        usage: None,
        added_tool_names: vec![],
    }))
}

pub(super) fn resolve(shared: &Shared, registry: &Registry, msg: &Value) -> Result<Value> {
    let op = shared
        .journal
        .pending()?
        .into_iter()
        .next()
        .ok_or("no pending operation")?;
    if op.operation_id != text_field(msg, "operationId")?
        || op.tool_name != text_field(msg, "toolName")?
        || op.arguments_sha256 != text_field(msg, "argumentsSha256")?
    {
        return Err("operation identity mismatch".into());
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
            let decoded = decode_result(msg["result"].clone());
            if matches!(decoded, Err(AgentError::Validation(_))) {
                return Err("invalid result".into());
            }
            let result = tool_result(&op, decoded);
            shared.journal.append(
                &result,
                &json!({"operationId":op.operation_id,"recovered":true}),
                |_| false,
                None,
            )?;
        }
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

pub(super) async fn dispatch_reserved(turn: &Turn, tools: &[Arc<dyn AgentTool>]) -> Result<()> {
    for op in turn.shared.journal.pending()? {
        if op.dispatched {
            return Err("operation outcome is unknown".into());
        }
        let tool = tools
            .iter()
            .find(|t| t.schema().name == op.tool_name)
            .ok_or("tool is not currently authorized")?;
        if turn.signal.is_cancelled() {
            return Err("recovery cancelled".into());
        }
        let result = tool
            .execute(
                &op.tool_call_id,
                op.arguments.clone(),
                turn.signal.child_token(),
                Arc::new(|_| {}),
            )
            .await;
        if turn.signal.is_cancelled() {
            return Err("recovery interrupted".into());
        }
        let message = tool_result(&op, result);
        turn.shared.journal.append(
            &message,
            &json!({"operationId":op.operation_id,"recovered":true}),
            |_| false,
            None,
        )?;
    }
    Ok(())
}
