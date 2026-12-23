// SPDX-License-Identifier: Apache-2.0
//! Gemini Developer API. Signed model parts stay in the exchange journal. Only
//! functionCall requests reach the host, never Google's server-side toolCall.
use super::anthropic::{retry::retry_provider_request, sse::SseEventStream};
use super::request::PreparedJsonRequest;
use crate::event_stream::create_assistant_message_event_stream_with_cancellation;
use crate::{
    AiError, AssistantMessage, AssistantMessageEvent as Event, AssistantMessageEventStream,
    AssistantMessageEventStreamProducer as Producer, Content, Context, DoneReason, ErrorReason,
    Message, Model, Provider, SimpleStreamOptions, StopReason, ThinkingLevel, UserContent,
};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::Arc;

pub struct GoogleProvider {
    model: Model,
    http: reqwest::Client,
    key: Option<String>,
}

impl GoogleProvider {
    pub fn new(model: Model, http: reqwest::Client, key: Option<String>) -> Self {
        Self { model, http, key }
    }
}

fn invalid(message: &str) -> AiError {
    AiError::Provider {
        code: "invalid_gemini_message".into(),
        message: message.into(),
    }
}

fn parts_for_user(blocks: &[Content]) -> Result<Vec<Value>, AiError> {
    blocks
        .iter()
        .map(|part| match part {
            Content::Text(t) => Ok(json!({"text":t.text})),
            Content::Image(i) => Ok(json!({"inlineData":{"mimeType":i.mime_type,"data":i.data}})),
            _ => Err(invalid("invalid user content for Gemini")),
        })
        .collect()
}

fn request(model: &Model, ctx: &Context, opts: &SimpleStreamOptions) -> Result<Value, AiError> {
    let mut contents = Vec::<Value>::new();
    let mut assistant_index = 0;
    let mut pending = std::collections::VecDeque::new();
    let mut results = vec![];
    for message in &ctx.messages {
        if !pending.is_empty() && !matches!(message, Message::ToolResult(_)) {
            return Err(invalid("Gemini function results must follow their calls"));
        }
        match message {
            Message::User(u) => {
                let parts = match &u.content {
                    UserContent::Text(text) => vec![json!({"text":text})],
                    UserContent::Blocks(items) => parts_for_user(items)?,
                };
                contents.push(json!({"role":"user","parts":parts}));
            }
            Message::Assistant(a) => {
                let parts = opts
                    .exchange
                    .as_ref()
                    .and_then(|e| e.assistant_replay(assistant_index))
                    .and_then(Value::as_array)
                    .ok_or_else(|| invalid("missing signed Gemini history"))?;
                assistant_index += 1;
                let mut wire = parts.iter().filter_map(|p| p.get("functionCall"));
                for part in &a.content {
                    if let Content::ToolCall(c) = part {
                        let call = wire
                            .next()
                            .ok_or_else(|| invalid("missing Gemini function call"))?;
                        if call["name"] != c.name
                            || call["id"].as_str().is_some_and(|id| id != c.id)
                        {
                            return Err(invalid(
                                "Gemini function history does not match the session",
                            ));
                        }
                        pending.push_back((&c.id, &c.name, call["id"].as_str()));
                    }
                }
                if wire.next().is_some() {
                    return Err(invalid("unmatched Gemini function call"));
                }
                contents.push(json!({"role":"model","parts":parts}));
            }
            Message::ToolResult(t) => {
                let (id, name, wire_id) = pending
                    .pop_front()
                    .ok_or_else(|| invalid("unexpected Gemini function result"))?;
                if *id != t.tool_call_id || *name != t.tool_name {
                    return Err(invalid("out-of-order Gemini function result"));
                }
                let field = if t.is_error { "error" } else { "result" };
                let mut response =
                    json!({"name":name,"response":{(field):Content::text_only(&t.content,"\n")}});
                if let Some(id) = wire_id {
                    response["id"] = json!(id);
                }
                if t.content.iter().any(|v| !matches!(v, Content::Text(_))) {
                    return Err(invalid("Gemini host tool results require text"));
                }
                results.push(json!({"functionResponse":response}));
                if pending.is_empty() {
                    contents.push(json!({"role":"user","parts":std::mem::take(&mut results)}));
                }
            }
        }
    }
    if !pending.is_empty() {
        return Err(invalid("incomplete Gemini function batch"));
    }
    let mut body = json!({"contents":contents,"generationConfig":{"maxOutputTokens":opts.max_tokens.unwrap_or(model.max_tokens)}});
    if let Some(text) = ctx.system_prompt.as_deref().filter(|t| !t.is_empty()) {
        body["systemInstruction"] = json!({"parts":[{"text":text}]});
    }
    if !ctx.tools.is_empty() {
        let declarations:Vec<_>=ctx.tools.iter().map(|tool|json!({
            "name":tool.name,"description":tool.description,
            "parametersJsonSchema":crate::schema::wire_parameters(tool.parameters.as_value())
        })).collect();
        body["tools"] = json!([{"functionDeclarations":declarations}]);
    }
    if model.reasoning && opts.reasoning_level() != ThinkingLevel::Off {
        let level = match opts.reasoning_level() {
            ThinkingLevel::Minimal => "MINIMAL",
            ThinkingLevel::Low => "LOW",
            ThinkingLevel::Medium => "MEDIUM",
            ThinkingLevel::High => "HIGH",
            _ => return Err(invalid("unsupported Gemini thinking level")),
        };
        body["generationConfig"]["thinkingConfig"] = json!({"thinkingLevel":level});
    }
    if let Some(exchange) = &opts.exchange {
        exchange.prepare(&mut body).map_err(|e| invalid(&e))?;
    }
    Ok(body)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[async_trait]
impl Provider for GoogleProvider {
    fn id(&self) -> &str {
        self.model.provider.as_str()
    }
    fn models(&self) -> &[Model] {
        std::slice::from_ref(&self.model)
    }
    async fn stream_simple(
        &self,
        model: &Model,
        ctx: &Context,
        opts: &SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        let (mut out, stream) =
            create_assistant_message_event_stream_with_cancellation(&opts.signal);
        let body = request(model, ctx, opts);
        let http = self.http.clone();
        let key = self.key.clone();
        let model = model.clone();
        let mut opts = opts.clone();
        opts.signal = out.cancellation_token();
        tokio::spawn(async move {
            if let Err(err) = run(&mut out, &model, &opts, http, key, body).await {
                if let Some(exchange) = &opts.exchange {
                    exchange.failed(&err);
                }
                let (reason, stop) = if err.is_abort() {
                    (ErrorReason::Aborted, StopReason::Aborted)
                } else {
                    (ErrorReason::Error, StopReason::Error)
                };
                let detail = match err {
                    AiError::Provider {
                        ref code,
                        ref message,
                    } if code == "invalid_gemini_message" => message.as_str(),
                    _ => "Gemini request failed",
                };
                let error = AssistantMessage::terminal(
                    model.api,
                    model.provider,
                    model.id,
                    stop,
                    detail,
                    now_ms(),
                );
                out.push(Event::Error { reason, error }).await;
            }
        });
        stream
    }
}

async fn run(
    out: &mut Producer,
    model: &Model,
    opts: &SimpleStreamOptions,
    http: reqwest::Client,
    key: Option<String>,
    body: Result<Value, AiError>,
) -> Result<(), AiError> {
    let body = body?;
    let mut url =
        reqwest::Url::parse(&model.base_url).map_err(|_| invalid("invalid Gemini URL"))?;
    url.path_segments_mut()
        .map_err(|_| invalid("invalid Gemini URL"))?
        .pop_if_empty()
        .push("models")
        .push(&format!("{}:streamGenerateContent", model.id));
    url.query_pairs_mut().append_pair("alt", "sse");
    let mut builder = http.post(url).timeout(opts.request_timeout());
    if let Some(key) = key {
        builder = if model.provider == "magpie" {
            builder.bearer_auth(key)
        } else {
            builder.header("x-goog-api-key", key)
        };
    } else if !opts
        .exchange
        .as_ref()
        .is_some_and(|x| x.permits_anonymous())
    {
        return Err(invalid("Gemini requires an API key"));
    }
    let request = PreparedJsonRequest::new(builder, &body)
        .map_err(|_| invalid("cannot encode Gemini request"))?;
    let idle = opts.stream_idle_timeout();
    let response = retry_provider_request(
        || request.send(idle),
        opts.max_retries,
        opts.max_retry_delay,
        &opts.signal,
    )
    .await?;
    let mut frames = SseEventStream::new(response, opts.signal.clone()).with_idle_timeout(idle);
    let mut message = AssistantMessage::empty(
        model.api.clone(),
        model.provider.clone(),
        model.id.clone(),
        now_ms(),
    );
    let mut ids = HashSet::new();
    let mut stop = None;
    out.push(Event::Start {
        partial: Arc::new(message.clone()),
    })
    .await;
    while let Some(event) = frames.next_event().await? {
        if event.data.trim().is_empty() {
            continue;
        }
        let value: Value =
            serde_json::from_str(&event.data).map_err(|_| invalid("malformed Gemini stream"))?;
        if let Some(exchange) = &opts.exchange {
            exchange.observe("gemini", &value);
        }
        if let Some(e) = value.get("error").filter(|v| !v.is_null()) {
            return Err(AiError::Provider {
                code: e["status"].as_str().unwrap_or("error").into(),
                message: value.to_string(),
            });
        }
        if value["promptFeedback"]["blockReason"].is_string() {
            return Err(invalid("Gemini declined this request"));
        }
        if let Some(u) = value.get("usageMetadata") {
            if let Some(n) = u["promptTokenCount"].as_i64() {
                message.usage.input = n;
            }
            if let Some(n) = u["candidatesTokenCount"].as_i64() {
                message.usage.output = n;
            }
            if let Some(n) = u["cachedContentTokenCount"].as_i64() {
                message.usage.cache_read = n;
            }
            if let Some(n) = u["thoughtsTokenCount"].as_i64() {
                message.usage.reasoning = Some(n);
            }
            if let Some(n) = u["totalTokenCount"].as_i64() {
                message.usage.total_tokens = n;
            }
        }
        let candidate = &value["candidates"][0];
        for part in candidate["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if stop.is_some() {
                return Err(invalid("Gemini content arrived after completion"));
            }
            if let Some(call) = part.get("functionCall") {
                let name = call["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid("missing Gemini function name"))?;
                if call["willContinue"] == true || call.get("partialArgs").is_some() {
                    return Err(invalid("incomplete Gemini function arguments"));
                }
                let args = call.get("args").cloned().unwrap_or_else(|| json!({}));
                if !args.is_object() {
                    return Err(invalid("invalid Gemini function arguments"));
                }
                let i = message.content.len();
                let id = match call.get("id") {
                    Some(Value::String(id)) if !id.is_empty() => id.clone(),
                    None => format!("gemini-{}-{i}", message.timestamp),
                    _ => return Err(invalid("invalid Gemini function id")),
                };
                if !ids.insert(id.clone()) {
                    return Err(invalid("duplicate Gemini function id"));
                }
                let delta = args.to_string();
                let content = Content::tool_call(id, name, args);
                let Content::ToolCall(tool_call) = content.clone() else {
                    return Err(invalid("missing tool call"));
                };
                message.content.push(content);
                let partial = Arc::new(message.clone());
                out.push(Event::ToolCallStart {
                    content_index: i,
                    partial: partial.clone(),
                })
                .await;
                out.push(Event::ToolCallDelta {
                    content_index: i,
                    delta,
                    partial: partial.clone(),
                })
                .await;
                out.push(Event::ToolCallEnd {
                    content_index: i,
                    tool_call,
                    partial,
                })
                .await;
            } else if let Some(text) = part["text"]
                .as_str()
                .filter(|s| !s.is_empty() && part["thought"] != true)
            {
                if !matches!(message.content.last(), Some(Content::Text(_))) {
                    let i = message.content.len();
                    message.content.push(Content::text(""));
                    out.push(Event::TextStart {
                        content_index: i,
                        partial: Arc::new(message.clone()),
                    })
                    .await;
                }
                let index = message.content.len() - 1;
                if let Some(Content::Text(t)) = message.content.last_mut() {
                    t.text.push_str(text);
                }
                out.push(Event::TextDelta {
                    content_index: index,
                    delta: text.to_owned(),
                    partial: Arc::new(message.clone()),
                })
                .await;
            }
        }
        if let Some(reason) = candidate["finishReason"].as_str() {
            if stop.is_some() {
                return Err(invalid("duplicate Gemini finish reason"));
            }
            message.raw_stop_reason = Some(reason.to_owned());
            stop = Some(match reason {
                "STOP" if !ids.is_empty() => DoneReason::ToolUse,
                "STOP" => DoneReason::Stop,
                "MAX_TOKENS" if !ids.is_empty() => {
                    return Err(invalid("Gemini truncated a function call"));
                }
                "MAX_TOKENS" => DoneReason::Length,
                _ => return Err(invalid("Gemini returned a blocked or incomplete response")),
            });
        }
    }
    let reason = stop.ok_or_else(|| AiError::Interrupted {
        message: "Gemini stream ended before completion".into(),
    })?;
    if message.content.is_empty() {
        return Err(invalid("Gemini returned no text or host calls"));
    }
    for (i, content) in message.content.iter().enumerate() {
        if let Content::Text(t) = content {
            out.push(Event::TextEnd {
                content_index: i,
                content: t.text.clone(),
                partial: Arc::new(message.clone()),
            })
            .await;
        }
    }
    message.stop_reason = reason.into();
    out.push(Event::Done { reason, message }).await;
    Ok(())
}
