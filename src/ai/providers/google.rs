// SPDX-License-Identifier: Apache-2.0
//! Gemini Developer API. Signed model parts stay in the exchange journal. Only
//! functionCall requests reach the host, never Google's server-side toolCall.
use super::anthropic::{retry::retry_provider_request, sse::SseEventStream};
use super::request::PreparedJsonRequest;
use crate::ai::event_stream::create_assistant_message_event_stream_with_cancellation;
use crate::ai::types::ThinkingContentType;
use crate::ai::{
    AiError, AssistantMessage, AssistantMessageEvent as Event, AssistantMessageEventStream,
    AssistantMessageEventStreamProducer as Producer, Content, Context, DoneReason, ErrorReason,
    Message, Model, Provider, SimpleStreamOptions, StopReason, ThinkingContent, ThinkingLevel,
    UserContent,
};
use async_trait::async_trait;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};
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

#[derive(Debug, PartialEq, Eq)]
enum JsonPathSegment {
    Field(String),
    Index(usize),
}

const MAX_PARTIAL_ARG_DEPTH: usize = 32;
const MAX_PARTIAL_ARG_INDEX: usize = 10_000;

fn parse_partial_arg_path(path: &str) -> Result<Vec<JsonPathSegment>, AiError> {
    let bytes = path.as_bytes();
    if bytes.first() != Some(&b'$') {
        return Err(invalid("invalid Gemini partialArg jsonPath"));
    }
    let mut i = 1;
    let mut segments = Vec::new();
    while i < bytes.len() {
        if segments.len() >= MAX_PARTIAL_ARG_DEPTH {
            return Err(invalid("Gemini partialArg jsonPath too deep"));
        }
        match bytes[i] {
            b'.' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                    i += 1;
                }
                if i == start {
                    return Err(invalid("invalid Gemini partialArg jsonPath"));
                }
                segments.push(JsonPathSegment::Field(path[start..i].to_owned()));
            }
            b'[' => {
                i += 1;
                if i >= bytes.len() {
                    return Err(invalid("invalid Gemini partialArg jsonPath"));
                }
                if bytes[i] == b'\'' || bytes[i] == b'"' {
                    let quote = bytes[i];
                    i += 1;
                    let mut field = String::new();
                    let mut closed = false;
                    while i < bytes.len() {
                        if bytes[i] == b'\\' && i + 1 < bytes.len() {
                            i += 1;
                            let ch = path[i..]
                                .chars()
                                .next()
                                .ok_or_else(|| invalid("invalid Gemini partialArg jsonPath"))?;
                            field.push(ch);
                            i += ch.len_utf8();
                        } else if bytes[i] == quote {
                            i += 1;
                            closed = true;
                            break;
                        } else {
                            let ch = path[i..]
                                .chars()
                                .next()
                                .ok_or_else(|| invalid("invalid Gemini partialArg jsonPath"))?;
                            field.push(ch);
                            i += ch.len_utf8();
                        }
                    }
                    if !closed || bytes.get(i) != Some(&b']') {
                        return Err(invalid("invalid Gemini partialArg jsonPath"));
                    }
                    i += 1;
                    segments.push(JsonPathSegment::Field(field));
                } else {
                    let start = i;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    if i == start || bytes.get(i) != Some(&b']') {
                        return Err(invalid("invalid Gemini partialArg jsonPath"));
                    }
                    let index: usize = path[start..i]
                        .parse()
                        .map_err(|_| invalid("invalid Gemini partialArg index"))?;
                    if index > MAX_PARTIAL_ARG_INDEX {
                        return Err(invalid("Gemini partialArg array index out of bounds"));
                    }
                    i += 1;
                    segments.push(JsonPathSegment::Index(index));
                }
            }
            _ => return Err(invalid("invalid Gemini partialArg jsonPath")),
        }
    }
    if segments.is_empty() {
        return Err(invalid("invalid Gemini partialArg jsonPath"));
    }
    Ok(segments)
}

fn apply_partial_arg(
    root: &mut Value,
    arg: &Value,
    continuing: &mut HashSet<String>,
) -> Result<(), AiError> {
    let path = arg
        .get("jsonPath")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("missing Gemini partialArg jsonPath"))?;
    let will_continue = arg["willContinue"] == true;
    let has_string = arg.get("stringValue").is_some();
    let has_number = arg.get("numberValue").is_some();
    let has_bool = arg.get("boolValue").is_some();
    let has_null = arg.get("nullValue").is_some();
    let value_count = usize::from(has_string)
        + usize::from(has_number)
        + usize::from(has_bool)
        + usize::from(has_null);
    if value_count > 1 {
        return Err(invalid("ambiguous Gemini partialArg value"));
    }
    if value_count == 0 {
        if !will_continue {
            continuing.remove(path);
        }
        return Ok(());
    }

    let segments = parse_partial_arg_path(path)?;
    let mut cursor = root;
    for idx in 0..segments.len() {
        let is_last = idx + 1 == segments.len();
        let next_is_index = matches!(segments.get(idx + 1), Some(JsonPathSegment::Index(_)));
        match &segments[idx] {
            JsonPathSegment::Field(name) => {
                if !cursor.is_object() {
                    *cursor = Value::Object(Map::new());
                }
                let map = cursor
                    .as_object_mut()
                    .ok_or_else(|| invalid("invalid Gemini partialArg container"))?;
                if is_last {
                    cursor = map.entry(name.clone()).or_insert(Value::Null);
                } else {
                    cursor = map.entry(name.clone()).or_insert_with(|| {
                        if next_is_index {
                            Value::Array(Vec::new())
                        } else {
                            Value::Object(Map::new())
                        }
                    });
                }
            }
            JsonPathSegment::Index(position) => {
                if !cursor.is_array() {
                    *cursor = Value::Array(Vec::new());
                }
                let arr = cursor
                    .as_array_mut()
                    .ok_or_else(|| invalid("invalid Gemini partialArg array"))?;
                if arr.len() <= *position {
                    arr.resize(*position + 1, Value::Null);
                }
                if !is_last && arr[*position].is_null() {
                    arr[*position] = if next_is_index {
                        Value::Array(Vec::new())
                    } else {
                        Value::Object(Map::new())
                    };
                }
                cursor = &mut arr[*position];
            }
        }
    }

    if let Some(text) = arg.get("stringValue") {
        let s = text
            .as_str()
            .ok_or_else(|| invalid("invalid Gemini partialArg stringValue"))?;
        super::check_tool_argument_bytes(0, s.len())?;
        if continuing.contains(path) {
            if let Value::String(existing) = cursor {
                super::check_tool_argument_bytes(existing.len(), s.len())?;
                existing.push_str(s);
            } else {
                *cursor = Value::String(s.to_owned());
            }
        } else {
            *cursor = Value::String(s.to_owned());
        }
        if will_continue {
            continuing.insert(path.to_owned());
        } else {
            continuing.remove(path);
        }
    } else if let Some(num) = arg.get("numberValue") {
        if !num.is_number() {
            return Err(invalid("invalid Gemini partialArg numberValue"));
        }
        *cursor = num.clone();
        continuing.remove(path);
    } else if let Some(flag) = arg.get("boolValue") {
        let b = flag
            .as_bool()
            .ok_or_else(|| invalid("invalid Gemini partialArg boolValue"))?;
        *cursor = Value::Bool(b);
        continuing.remove(path);
    } else if has_null {
        *cursor = Value::Null;
        continuing.remove(path);
    }
    Ok(())
}

fn apply_partial_args(
    args: &mut Value,
    call: &Value,
    continuing: &mut HashSet<String>,
) -> Result<(), AiError> {
    if let Some(partial_args) = call.get("partialArgs") {
        let items = partial_args
            .as_array()
            .ok_or_else(|| invalid("invalid Gemini partialArgs"))?;
        for item in items {
            apply_partial_arg(args, item, continuing)?;
            super::check_tool_argument_json(args)?;
        }
    } else if let Some(explicit) = call.get("args") {
        if !explicit.is_object() {
            return Err(invalid("invalid Gemini function arguments"));
        }
        super::check_tool_argument_json(explicit)?;
        *args = explicit.clone();
    }
    Ok(())
}

/// Coalesce streamed `functionCall` parts (`willContinue`/`partialArgs`) from
/// recorded SSE frames into complete `functionCall` replay parts for Turn 2+.
fn coalesce_replay_parts(parts: &[Value]) -> Result<Vec<Value>, AiError> {
    struct PendingReplayCall {
        name: String,
        id: Option<String>,
        thought_signature: Option<Value>,
        args: Value,
        continuing: HashSet<String>,
    }

    let mut out = Vec::with_capacity(parts.len());
    let mut active: Option<PendingReplayCall> = None;

    for part in parts {
        if let Some(call) = part.get("functionCall") {
            let is_streamed = active.is_some()
                || call["willContinue"] == true
                || call.get("partialArgs").is_some();
            if !is_streamed {
                out.push(part.clone());
                continue;
            }
            if active.is_none() {
                let name = call["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid("missing Gemini function name"))?
                    .to_owned();
                let id = call
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                active = Some(PendingReplayCall {
                    name,
                    id,
                    thought_signature: part.get("thoughtSignature").cloned(),
                    args: Value::Object(Map::new()),
                    continuing: HashSet::new(),
                });
            }
            let current = active.as_mut().expect("active call initialized");
            if current.thought_signature.is_none() {
                current.thought_signature = part.get("thoughtSignature").cloned();
            }
            if let Some(name) = call["name"].as_str().filter(|s| !s.is_empty()) {
                if name != current.name {
                    return Err(invalid(
                        "Gemini function history does not match the session",
                    ));
                }
            }
            apply_partial_args(&mut current.args, call, &mut current.continuing)?;
            if call["willContinue"] != true {
                let done = active.take().expect("active call");
                let mut fc = json!({"name": done.name, "args": done.args});
                if let Some(id) = done.id {
                    fc["id"] = json!(id);
                }
                let mut merged = json!({"functionCall": fc});
                if let Some(sig) = done.thought_signature {
                    merged["thoughtSignature"] = sig;
                }
                out.push(merged);
            }
        } else {
            if active.is_some() {
                return Err(invalid("incomplete Gemini function arguments"));
            }
            out.push(part.clone());
        }
    }
    if active.is_some() {
        return Err(invalid("incomplete Gemini function arguments"));
    }
    Ok(out)
}

fn is_gemini_2_5(model_id: &str) -> bool {
    model_id.to_ascii_lowercase().contains("gemini-2.5")
}

fn gemini_budget_for_level(
    model: &Model,
    opts: &SimpleStreamOptions,
    level: ThinkingLevel,
) -> Option<u64> {
    if let Some(budgets) = opts.thinking_budgets {
        let explicit = match level {
            ThinkingLevel::Minimal => budgets.minimal,
            ThinkingLevel::Low => budgets.low,
            ThinkingLevel::Medium => budgets.medium,
            ThinkingLevel::High => budgets.high,
            ThinkingLevel::Xhigh => budgets.xhigh,
            ThinkingLevel::Max => budgets.max,
            ThinkingLevel::Off | ThinkingLevel::Provider(_) => None,
        };
        if explicit.is_some() {
            return explicit;
        }
    }
    if let Some(Some(mapped)) = model
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(&level))
    {
        if let Ok(budget) = mapped.parse::<u64>() {
            return Some(budget);
        }
    }
    if is_gemini_2_5(&model.id) {
        return match level {
            ThinkingLevel::Minimal => Some(1024),
            ThinkingLevel::Low => Some(2048),
            ThinkingLevel::Medium => Some(8192),
            ThinkingLevel::High | ThinkingLevel::Xhigh | ThinkingLevel::Max => Some(24576),
            ThinkingLevel::Off | ThinkingLevel::Provider(_) => None,
        };
    }
    None
}

fn gemini_thinking_config(
    model: &Model,
    opts: &SimpleStreamOptions,
) -> Result<Option<Value>, AiError> {
    let requested = opts.reasoning_level();
    if !model.reasoning || requested == ThinkingLevel::Off {
        return Ok(None);
    }
    let level = super::request_reasoning_level(model, requested);
    if level == ThinkingLevel::Off {
        return Ok(None);
    }
    if let Some(budget) = gemini_budget_for_level(model, opts, level) {
        return Ok(Some(json!({"thinkingBudget": budget})));
    }
    if let Some(mapped) = model
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(&level))
    {
        return match mapped {
            Some(value) => Ok(Some(json!({"thinkingLevel": value.to_ascii_uppercase()}))),
            None => Err(invalid("unsupported Gemini thinking level")),
        };
    }
    let wire_level = match level {
        ThinkingLevel::Minimal => "MINIMAL",
        ThinkingLevel::Low => "LOW",
        ThinkingLevel::Medium => "MEDIUM",
        ThinkingLevel::High => "HIGH",
        _ => return Err(invalid("unsupported Gemini thinking level")),
    };
    Ok(Some(json!({"thinkingLevel": wire_level})))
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
                let raw_parts = opts
                    .exchange
                    .as_ref()
                    .and_then(|e| e.assistant_replay(assistant_index))
                    .and_then(Value::as_array)
                    .ok_or_else(|| invalid("missing signed Gemini history"))?;
                let parts = coalesce_replay_parts(raw_parts)?;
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
                        pending.push_back((&c.id, &c.name, call["id"].as_str().map(str::to_owned)));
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
    if let Some(temperature) = opts.temperature {
        if !temperature.is_finite() {
            return Err(invalid("invalid Gemini temperature"));
        }
        body["generationConfig"]["temperature"] = json!(temperature);
    }
    if let Some(text) = ctx.system_prompt.as_deref().filter(|t| !t.is_empty()) {
        body["systemInstruction"] = json!({"parts":[{"text":text}]});
    }
    if !ctx.tools.is_empty() {
        let declarations: Vec<_> = ctx
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "name":tool.name,"description":tool.description,
                    "parametersJsonSchema":crate::ai::schema::wire_parameters(tool.parameters.as_value())
                })
            })
            .collect();
        body["tools"] = json!([{"functionDeclarations":declarations}]);
    }
    if let Some(thinking_config) = gemini_thinking_config(model, opts)? {
        body["generationConfig"]["thinkingConfig"] = thinking_config;
    }
    if let Some(exchange) = &opts.exchange {
        exchange.prepare(&mut body).map_err(|e| invalid(&e))?;
    }
    Ok(body)
}

fn gemini_auth_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("x-goog-api-key") || name.eq_ignore_ascii_case("authorization")
}

fn build_headers(
    model: &Model,
    opts: &SimpleStreamOptions,
    key: Option<&str>,
) -> Result<BTreeMap<String, String>, AiError> {
    let mut headers = BTreeMap::new();
    for extra in [model.headers.as_ref(), opts.headers.as_ref()]
        .into_iter()
        .flatten()
    {
        for (name, value) in extra {
            crate::ai::provider::set_http_header(&mut headers, name, Some(value));
        }
    }
    if let Some(key) = key {
        headers.retain(|name, _| !gemini_auth_header(name));
        if model.provider == "magpie" {
            headers.insert("authorization".into(), format!("Bearer {key}"));
        } else {
            headers.insert("x-goog-api-key".into(), key.to_owned());
        }
    } else if !headers.keys().any(|name| gemini_auth_header(name))
        && !opts
            .exchange
            .as_ref()
            .is_some_and(|x| x.permits_anonymous())
    {
        return Err(invalid("Gemini requires an API key"));
    }
    crate::ai::http::ensure_user_agent(&mut headers);
    Ok(headers)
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
                    AiError::Sse { ref message } if message == super::TOOL_ARGUMENTS_TOO_LARGE => {
                        message.as_str()
                    }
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

struct ActiveFunctionCall {
    content_index: usize,
    id: String,
    name: String,
    args: Value,
    continuing: HashSet<String>,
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
    let include_thoughts = body
        .pointer("/generationConfig/thinkingConfig/includeThoughts")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let headers = build_headers(model, opts, key.as_deref())?;
    let mut url =
        reqwest::Url::parse(&model.base_url).map_err(|_| invalid("invalid Gemini URL"))?;
    url.path_segments_mut()
        .map_err(|_| invalid("invalid Gemini URL"))?
        .pop_if_empty()
        .push("models")
        .push(&format!("{}:streamGenerateContent", model.id));
    url.query_pairs_mut().append_pair("alt", "sse");
    let mut builder = http.post(url).timeout(opts.request_timeout());
    for (name, value) in &headers {
        builder = builder.header(name, value);
    }
    let request = PreparedJsonRequest::new(builder, &body)
        .map_err(|_| invalid("cannot encode Gemini request"))?;
    let idle = opts.stream_idle_timeout();
    let response = retry_provider_request(
        || request.send_with_exchange(idle, opts.exchange.as_deref()),
        opts.max_retries,
        opts.max_retry_delay,
        &opts.signal,
    )
    .await?;
    let mut frames = SseEventStream::new(response, opts.signal.clone())
        .with_idle_timeout(idle)
        .with_semantic_idle_timeout(opts.semantic_idle_timeout);
    let mut message = AssistantMessage::empty(
        model.api.clone(),
        model.provider.clone(),
        model.id.clone(),
        now_ms(),
    );
    let mut ids = HashSet::new();
    let mut active_call: Option<ActiveFunctionCall> = None;
    let mut stop = None;
    let track_progress = opts.semantic_idle_timeout.is_some_and(|ms| !ms.is_zero());
    let mut last_signature = None::<String>;
    let mut last_grounding = None::<Value>;
    out.push(Event::Start {
        partial: Arc::new(message.clone()),
    })
    .await;
    while let Some(event) = frames.next_event().await? {
        if event.data.trim().is_empty() || event.is_keepalive() {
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
        let mut progress = false;
        let grounding = &candidate["groundingMetadata"];
        if track_progress
            && (super::nonempty_array(&grounding["groundingChunks"])
                || super::nonempty_array(&grounding["webSearchQueries"]))
            && last_grounding.as_ref() != Some(grounding)
        {
            last_grounding = Some(grounding.clone());
            progress = true;
        }
        for part in candidate["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if stop.is_some() {
                return Err(invalid("Gemini content arrived after completion"));
            }
            if let Some(signature) = part["thoughtSignature"].as_str().filter(|s| !s.is_empty()) {
                if last_signature.as_deref() != Some(signature) {
                    last_signature = Some(signature.to_owned());
                    progress = true;
                }
            }
            if let Some(call) = part.get("functionCall") {
                let will_continue = call["willContinue"] == true;
                let has_partial_args = call.get("partialArgs").is_some();
                if active_call.is_some() || will_continue || has_partial_args {
                    if active_call.is_none() {
                        let name = call["name"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| invalid("missing Gemini function name"))?
                            .to_owned();
                        let i = message.content.len();
                        let id = match call.get("id") {
                            Some(Value::String(id)) if !id.is_empty() => id.clone(),
                            None => format!("gemini-{}-{i}", message.timestamp),
                            _ => return Err(invalid("invalid Gemini function id")),
                        };
                        if !ids.insert(id.clone()) {
                            return Err(invalid("duplicate Gemini function id"));
                        }
                        message.content.push(Content::tool_call(
                            id.clone(),
                            name.clone(),
                            json!({}),
                        ));
                        out.push(Event::ToolCallStart {
                            content_index: i,
                            partial: Arc::new(message.clone()),
                        })
                        .await;
                        progress = true;
                        active_call = Some(ActiveFunctionCall {
                            content_index: i,
                            id,
                            name,
                            args: Value::Object(Map::new()),
                            continuing: HashSet::new(),
                        });
                    }
                    let current = active_call.as_mut().expect("active call initialized");
                    if let Some(name) = call["name"].as_str().filter(|s| !s.is_empty()) {
                        if name != current.name {
                            return Err(invalid("mismatched Gemini streamed function name"));
                        }
                    }
                    if let Some(id) = call["id"].as_str().filter(|s| !s.is_empty()) {
                        if id != current.id {
                            return Err(invalid("mismatched Gemini streamed function id"));
                        }
                    }
                    apply_partial_args(&mut current.args, call, &mut current.continuing)?;
                    if let Some(Content::ToolCall(tc)) =
                        message.content.get_mut(current.content_index)
                    {
                        if tc.arguments != current.args {
                            tc.arguments = current.args.clone();
                            progress = true;
                        }
                    }
                    if let Some(partial_args) = call.get("partialArgs") {
                        let delta = partial_args.to_string();
                        if !delta.is_empty() {
                            out.push(Event::ToolCallDelta {
                                content_index: current.content_index,
                                delta,
                                partial: Arc::new(message.clone()),
                            })
                            .await;
                        }
                    }
                    if !will_continue {
                        progress = true;
                        let done = active_call.take().expect("active call");
                        if !done.args.is_object() {
                            return Err(invalid("invalid Gemini function arguments"));
                        }
                        let content = Content::tool_call(done.id, done.name, done.args);
                        let Content::ToolCall(tool_call) = content.clone() else {
                            return Err(invalid("missing tool call"));
                        };
                        if let Some(slot) = message.content.get_mut(done.content_index) {
                            *slot = content;
                        }
                        out.push(Event::ToolCallEnd {
                            content_index: done.content_index,
                            tool_call,
                            partial: Arc::new(message.clone()),
                        })
                        .await;
                    }
                } else {
                    let name = call["name"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| invalid("missing Gemini function name"))?;
                    if let Some(args) = call.get("args") {
                        super::check_tool_argument_json(args)?;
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
                    progress = true;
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
                }
            } else {
                if active_call.is_some() {
                    return Err(invalid("incomplete Gemini function arguments"));
                }
                progress |= super::nonempty_text(&part["text"]);
                if part["thought"] == true {
                    if include_thoughts {
                        if let Some(text) = part["text"].as_str().filter(|s| !s.is_empty()) {
                            if !matches!(message.content.last(), Some(Content::Thinking(_))) {
                                let i = message.content.len();
                                message.content.push(Content::Thinking(ThinkingContent {
                                    kind: ThinkingContentType,
                                    thinking: String::new(),
                                    thinking_signature: part["thoughtSignature"]
                                        .as_str()
                                        .map(str::to_owned),
                                    redacted: false,
                                }));
                                out.push(Event::ThinkingStart {
                                    content_index: i,
                                    partial: Arc::new(message.clone()),
                                })
                                .await;
                            }
                            let index = message.content.len() - 1;
                            if let Some(Content::Thinking(t)) = message.content.last_mut() {
                                t.thinking.push_str(text);
                                if t.thinking_signature.is_none() {
                                    t.thinking_signature =
                                        part["thoughtSignature"].as_str().map(str::to_owned);
                                }
                            }
                            out.push(Event::ThinkingDelta {
                                content_index: index,
                                delta: text.to_owned(),
                                partial: Arc::new(message.clone()),
                            })
                            .await;
                        }
                    }
                } else if let Some(text) = part["text"].as_str().filter(|s| !s.is_empty()) {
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
        }
        if let Some(reason) = candidate["finishReason"].as_str() {
            progress = true;
            if stop.is_some() {
                return Err(invalid("duplicate Gemini finish reason"));
            }
            if active_call.is_some() {
                return Err(invalid(if reason == "MAX_TOKENS" {
                    "Gemini truncated a function call"
                } else {
                    "incomplete Gemini function arguments"
                }));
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
        if progress {
            frames.record_progress();
        }
    }
    if active_call.is_some() {
        return Err(invalid("incomplete Gemini function arguments"));
    }
    let reason = stop.ok_or_else(|| AiError::Interrupted {
        message: "Gemini stream ended before completion".into(),
    })?;
    if message.content.is_empty() {
        return Err(invalid("Gemini returned no text or host calls"));
    }
    for (i, content) in message.content.iter().enumerate() {
        match content {
            Content::Text(t) => {
                out.push(Event::TextEnd {
                    content_index: i,
                    content: t.text.clone(),
                    partial: Arc::new(message.clone()),
                })
                .await;
            }
            Content::Thinking(t) => {
                out.push(Event::ThinkingEnd {
                    content_index: i,
                    content: t.thinking.clone(),
                    partial: Arc::new(message.clone()),
                })
                .await;
            }
            _ => {}
        }
    }
    message.stop_reason = reason.into();
    out.push(Event::Done { reason, message }).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ai::types::{Api, ThinkingBudgets};

    fn test_model(id: &str) -> Model {
        let mut model = Model::new(
            id,
            id,
            Api::GoogleGenerativeAi,
            "google",
            "https://generativelanguage.googleapis.com/v1beta",
        );
        model.max_tokens = 4096;
        model.reasoning = true;
        model
    }

    #[test]
    fn gemini_2_5_uses_thinking_budget_and_gemini_3_uses_thinking_level() {
        let ctx = Context::new(vec![Message::User(crate::ai::UserMessage::new("hi", 0))]);
        let opts = SimpleStreamOptions {
            reasoning: Some(ThinkingLevel::Medium),
            temperature: Some(0.25),
            ..Default::default()
        };
        let body_25 = request(&test_model("gemini-2.5-pro"), &ctx, &opts).unwrap();
        assert_eq!(
            body_25["generationConfig"]["thinkingConfig"],
            json!({"thinkingBudget": 8192})
        );
        assert_eq!(body_25["generationConfig"]["temperature"], json!(0.25));

        let body_3 = request(&test_model("gemini-3-pro-preview"), &ctx, &opts).unwrap();
        assert_eq!(
            body_3["generationConfig"]["thinkingConfig"],
            json!({"thinkingLevel": "MEDIUM"})
        );

        let custom_opts = SimpleStreamOptions {
            reasoning: Some(ThinkingLevel::High),
            thinking_budgets: Some(ThinkingBudgets {
                high: Some(3072),
                ..Default::default()
            }),
            ..Default::default()
        };
        let body_custom = request(&test_model("gemini-3-pro-preview"), &ctx, &custom_opts).unwrap();
        assert_eq!(
            body_custom["generationConfig"]["thinkingConfig"],
            json!({"thinkingBudget": 3072})
        );
    }

    #[test]
    fn headers_forward_custom_values_and_protect_api_key() {
        let mut model = test_model("gemini-2.5-flash");
        model.headers = Some(BTreeMap::from([
            ("X-Custom".into(), "from-model".into()),
            ("x-goog-api-key".into(), "spoofed".into()),
        ]));
        let opts = SimpleStreamOptions {
            headers: Some(BTreeMap::from([("X-Opt".into(), "from-opts".into())])),
            ..Default::default()
        };
        let headers = build_headers(&model, &opts, Some("real-key")).unwrap();
        assert_eq!(
            headers.get("X-Custom").map(String::as_str),
            Some("from-model")
        );
        assert_eq!(headers.get("X-Opt").map(String::as_str), Some("from-opts"));
        assert_eq!(
            headers.get("x-goog-api-key").map(String::as_str),
            Some("real-key")
        );
    }

    #[test]
    fn coalesce_replay_parts_merges_streamed_partial_args() {
        let parts = vec![
            json!({
                "thoughtSignature": "sig-1",
                "functionCall": {
                    "id": "call-1",
                    "name": "edit",
                    "willContinue": true,
                    "partialArgs": [
                        {"jsonPath": "$.path", "stringValue": "src/main.rs"},
                        {"jsonPath": "$.content", "stringValue": "fn ", "willContinue": true}
                    ]
                }
            }),
            json!({
                "functionCall": {
                    "willContinue": true,
                    "partialArgs": [
                        {"jsonPath": "$.content", "stringValue": "main() {}", "willContinue": false},
                        {"jsonPath": "$.lines[0]", "numberValue": 1},
                        {"jsonPath": "$.lines[1]", "numberValue": 2},
                        {"jsonPath": "$.dryRun", "boolValue": false}
                    ]
                }
            }),
            json!({
                "functionCall": {
                    "willContinue": false
                }
            }),
        ];
        let merged = coalesce_replay_parts(&parts).unwrap();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0]["thoughtSignature"], "sig-1");
        assert_eq!(
            merged[0]["functionCall"],
            json!({
                "id": "call-1",
                "name": "edit",
                "args": {
                    "path": "src/main.rs",
                    "content": "fn main() {}",
                    "lines": [1, 2],
                    "dryRun": false
                }
            })
        );
    }

    #[test]
    fn parse_partial_arg_path_handles_escaped_multibyte_utf8() {
        let mut root = Value::Object(Map::new());
        let mut continuing = HashSet::new();
        apply_partial_arg(
            &mut root,
            &json!({"jsonPath": "$['\\é']", "stringValue": "ok"}),
            &mut continuing,
        )
        .unwrap();
        assert_eq!(root["é"], json!("ok"));
    }
}
