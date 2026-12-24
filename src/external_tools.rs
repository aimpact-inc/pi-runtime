// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
//! Native-owned external tool execution; no backend protocol lives here.
use super::{client_requests::ClientRequestBroker, writer::RpcWriter};
use crate::agent::{
    error::AgentError,
    types::{AgentToolResult, TextContentOrImage},
};
use crate::ai::types::Content;
use crate::external::ExternalToolBackend;
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

const ALLOWED_IMAGE_MIME_TYPES: &[&str] = &["image/png", "image/jpeg", "image/gif", "image/webp"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ImagePolicy {
    Allow,
    RejectModality,
    RejectProtocolToolImages,
}

impl ImagePolicy {
    pub(crate) fn from_allow_images(allow_images: bool) -> Self {
        if allow_images {
            Self::Allow
        } else {
            Self::RejectModality
        }
    }
}

pub struct ExternalTools {
    pub broker: ClientRequestBroker,
    writer: std::sync::Mutex<Option<RpcWriter>>,
    stop: CancellationToken,
    image_policy: ImagePolicy,
}
impl ExternalTools {
    pub fn new(writer: RpcWriter) -> Arc<Self> {
        Self::new_with_image_support(writer, true)
    }
    pub fn new_with_image_support(writer: RpcWriter, allow_images: bool) -> Arc<Self> {
        Self::new_with_image_policy(writer, ImagePolicy::from_allow_images(allow_images))
    }
    pub(crate) fn new_with_image_policy(writer: RpcWriter, image_policy: ImagePolicy) -> Arc<Self> {
        Arc::new(Self {
            broker: ClientRequestBroker::default(),
            writer: std::sync::Mutex::new(Some(writer)),
            stop: CancellationToken::new(),
            image_policy,
        })
    }
    pub fn abort(&self) {
        self.broker.cancel_all();
    }
    pub fn shutdown(&self) {
        self.stop.cancel();
        self.abort();
        // Registry entries can outlive RPC. They must not keep its writer open.
        self.writer.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
    pub fn respond(&self, message: &Value) -> Result<bool, String> {
        let id = message
            .get("requestId")
            .and_then(Value::as_str)
            .ok_or("external_tool_response requires requestId")?;
        if message
            .get("cancelled")
            .is_some_and(|value| value != &Value::Bool(true))
        {
            return Err("cancelled must be true when present".into());
        }
        let forms = usize::from(message.get("result").is_some())
            + usize::from(message.get("error").is_some())
            + usize::from(message.get("cancelled") == Some(&Value::Bool(true)));
        if forms != 1 {
            return Err(
                "external_tool_response requires exactly one result, error, or cancelled:true"
                    .into(),
            );
        }
        let reply = if message.get("cancelled") == Some(&Value::Bool(true)) {
            Err("external tool cancelled".into())
        } else if let Some(error) = message.get("error") {
            let text = error.as_str().ok_or("external error must be a string")?;
            Ok(json!({"isError":true,"content":[{"type":"text","text":text}]}))
        } else {
            let result = message["result"].clone();
            validate_result_with_policy(&result, self.image_policy).map_err(|e| e.to_string())?;
            Ok(result)
        };
        Ok(self.broker.resolve(id, reply))
    }
}

// Preserve the complete unmodified result alongside its model-facing native
// content. Unknown backend metadata is never truncated or converted to text.
fn validate_result_with_policy(raw: &Value, image_policy: ImagePolicy) -> Result<(), AgentError> {
    if raw.get("isError").is_some_and(|value| !value.is_boolean()) {
        return Err(AgentError::Validation(
            "external result isError must be boolean".into(),
        ));
    }
    if raw
        .get("structuredContent")
        .is_some_and(|value| !value.is_object())
    {
        return Err(AgentError::Validation(
            "external result structuredContent must be an object".into(),
        ));
    }
    decode_content_with_policy(raw, image_policy).map(|_| ())
}

pub(crate) fn decode_content_with_policy(
    raw: &Value,
    image_policy: ImagePolicy,
) -> Result<Vec<TextContentOrImage>, AgentError> {
    let blocks = raw
        .get("content")
        .and_then(Value::as_array)
        .ok_or_else(|| AgentError::Validation("external result requires a content array".into()))?;
    let mut content = Vec::with_capacity(blocks.len());
    for block in blocks {
        let parsed: Content = serde_json::from_value(block.clone())
            .map_err(|e| AgentError::Validation(e.to_string()))?;
        content.push(match parsed {
            Content::Text(mut t) => {
                // Signatures and annotations are controller metadata, not
                // provider authority. Keep them only in the raw details.
                t.text_signature = None;
                TextContentOrImage::Text(t)
            }
            Content::Image(i) => {
                match image_policy {
                    ImagePolicy::Allow => {}
                    ImagePolicy::RejectModality => {
                        return Err(AgentError::Validation(
                            "image input requires inputModalities including 'image'".into(),
                        ));
                    }
                    ImagePolicy::RejectProtocolToolImages => {
                        return Err(AgentError::Validation(
                            "tool results cannot include images on google-generative-ai".into(),
                        ));
                    }
                }
                if !ALLOWED_IMAGE_MIME_TYPES.contains(&i.mime_type.as_str()) {
                    return Err(AgentError::Validation(
                        "unsupported image MIME type; expected image/png, image/jpeg, image/gif, or image/webp"
                            .into(),
                    ));
                }
                use base64::Engine;
                if i.data.is_empty()
                    || base64::engine::general_purpose::STANDARD
                        .decode(&*i.data)
                        .is_err()
                {
                    return Err(AgentError::Validation(
                        "external image requires non-empty base64 data".into(),
                    ));
                }
                TextContentOrImage::Image(i)
            }
            _ => {
                return Err(AgentError::Validation(
                    "external tool content must be native text or image blocks".into(),
                ));
            }
        });
    }
    Ok(content)
}

#[cfg(test)]
pub(crate) fn decode_result(raw: Value) -> Result<AgentToolResult, AgentError> {
    decode_result_with_policy(raw, ImagePolicy::Allow)
}

pub(crate) fn decode_result_with_policy(
    raw: Value,
    image_policy: ImagePolicy,
) -> Result<AgentToolResult, AgentError> {
    validate_result_with_policy(&raw, image_policy)?;
    let mut content = decode_content_with_policy(&raw, image_policy)?;
    if raw.get("isError") == Some(&Value::Bool(true)) {
        // AgentToolResult has no error flag: the native execution boundary
        // carries errors through AgentError, never through a successful result.
        // AgentError has no details channel. Only explicit result content is
        // projected on errors; unknown raw metadata must not leak to providers.
        let blocks = content
            .iter()
            .map(|block| match block {
                TextContentOrImage::Text(text) => json!({"type":"text", "text":text.text}),
                TextContentOrImage::Image(image) => {
                    json!({"type":"image", "data":image.data, "mimeType":image.mime_type})
                }
            })
            .collect::<Vec<_>>();
        let mut error = json!({"content": blocks, "isError": true});
        if let Some(structured) = raw.get("structuredContent") {
            error["structuredContent"] = structured.clone();
        }
        return Err(AgentError::Tool(error.to_string()));
    }
    if let Some(structured) = raw.get("structuredContent") {
        // Details do not reach providers. Project only the explicit structured
        // result, never backend metadata, and avoid repeating equivalent JSON.
        let represented = content.iter().any(|block| match block {
            TextContentOrImage::Text(text) => {
                serde_json::from_str::<Value>(&text.text).is_ok_and(|value| value == *structured)
            }
            _ => false,
        });
        if !represented {
            content.push(TextContentOrImage::text(structured.to_string()));
        }
    }
    Ok(AgentToolResult {
        structured_content: raw.get("structuredContent").cloned().map(Arc::new),
        content,
        details: json!({"externalToolResult":raw}),
        ..Default::default()
    })
}

#[async_trait]
impl ExternalToolBackend for ExternalTools {
    async fn execute(
        &self,
        _call_id: &str,
        name: &str,
        arguments: Value,
        timeout: Duration,
        cancel: CancellationToken,
    ) -> Result<AgentToolResult, AgentError> {
        self.invoke(name, arguments, timeout, cancel, None).await
    }
}

impl ExternalTools {
    pub(crate) async fn invoke(
        &self,
        name: &str,
        arguments: Value,
        timeout: Duration,
        cancel: CancellationToken,
        operation: Option<&crate::journal::Operation>,
    ) -> Result<AgentToolResult, AgentError> {
        if cancel.is_cancelled() || self.stop.is_cancelled() {
            return Err(AgentError::Abort);
        }
        // Child requests have no trusted session routing in the external bridge.
        // Host task-local provenance, never caller arguments, controls this gate.
        // Fail before allocating a request or emitting any external event.
        if crate::agent::tool_execution_scope::is_child_execution() {
            return Err(AgentError::Tool(
                "external tools are unsupported in child agents: the external bridge does not support child-session routing".into(),
            ));
        }
        let writer = self
            .writer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or(AgentError::Abort)?;
        let request = self
            .broker
            .register(operation.map(|op| op.operation_id.as_str()))
            .map_err(AgentError::Tool)?;
        let mut close = CloseRequest {
            writer: writer.clone(),
            id: request.id.clone(),
            closed: false,
        };
        let mut event = json!({"type":"external_tool_request", "requestId":request.id, "toolName":name, "arguments":arguments});
        if let Some(op) = operation {
            event["operationId"] = json!(op.operation_id);
            event["argumentsSha256"] = json!(op.arguments_sha256);
            event["toolCallId"] = json!(op.tool_call_id);
            if op.is_search() {
                event["search"] = json!({"route":"host","maxSearches":1});
            }
        }
        if event.to_string().len() + 1 > super::protocol::MAX_FRAME_BYTES {
            close.close_async().await;
            if writer.failure().is_cancelled() {
                self.stop.cancel();
            }
            return Err(AgentError::Validation(
                "external arguments exceed frame limit".into(),
            ));
        }
        let failure = writer.failure();
        let tracked = operation.is_some();
        let operation = async {
            if writer
                .write_bounded_timeout(&event, Duration::from_secs(5))
                .await
                .is_err()
            {
                self.stop.cancel();
                return Err(AgentError::Abort);
            }
            request
                .wait(timeout, &cancel)
                .await
                .map_err(AgentError::Tool)
        };
        let operation = tokio::time::timeout(timeout, operation);
        tokio::pin!(operation);
        let raw = tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(AgentError::Abort),
            _ = cancel.cancelled() => Err(AgentError::Abort),
            _ = failure.cancelled() => {
                self.stop.cancel();
                Err(AgentError::Abort)
            },
            result = &mut operation => result.unwrap_or_else(|_| Err(AgentError::Tool("external tool timed out".into()))),
        };
        close.close_async().await;
        if failure.is_cancelled() {
            self.stop.cancel();
            return Err(AgentError::Abort);
        }
        // A confirmed host error has a known outcome. A timeout, cancellation
        // or broken pipe above leaves the operation open for reconciliation.
        match decode_result_with_policy(raw?, self.image_policy) {
            Err(AgentError::Tool(message)) if tracked => Err(AgentError::StructuredTool(Box::new(
                AgentToolResult::error_text(message),
            ))),
            result => result,
        }
    }
}
struct CloseRequest {
    writer: RpcWriter,
    id: String,
    closed: bool,
}
impl CloseRequest {
    async fn close_async(&mut self) {
        if !self.closed {
            self.closed = true;
            let event = json!({"type":"external_tool_request_closed", "requestId":self.id});
            crate::writer::write_line(&self.writer, &event).await;
        }
    }
    fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            let event = json!({"type":"external_tool_request_closed", "requestId":self.id});
            self.writer.try_write_best_effort(&event);
        }
    }
}
impl Drop for CloseRequest {
    fn drop(&mut self) {
        // Best effort for externally cancelled futures. Normal exits close
        // explicitly and await foreground abort on authoritative queue failure.
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn raw_result_is_preserved_and_unsupported_content_rejected() {
        let raw = json!({"content":[{"type":"text","text":"a","annotations":{"x":1}},{"type":"image","data":"AA==","mimeType":"image/png"}],"structuredContent":{"x":2}});
        let result = decode_result(raw.clone()).unwrap();
        assert_eq!(result.content.len(), 3);
        assert_eq!(result.content[2], TextContentOrImage::text(r#"{"x":2}"#));
        assert_eq!(result.details["externalToolResult"], raw);
        assert!(decode_result(json!({"content":[{"type":"resource"}]})).is_err());
    }

    include!("external_tools_result_tests.rs");
    include!("external_tools_broker_tests.rs");
    include!("external_tools_child_tests.rs");
}
