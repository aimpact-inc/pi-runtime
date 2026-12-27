// SPDX-License-Identifier: Apache-2.0
//! Host profile shared by the standalone binary and the full CLI.
use crate::agent::AgentTool;
use crate::external::{
    create_external_tool, validate_external_tool_definitions, ExternalToolDefinition,
};
use crate::{
    client_requests::MAX_PENDING,
    config::{Config, Target},
    constraints::{Snapshot, SNAPSHOT},
    exchange::{Failure, Fault},
    external_tools::{ExternalTools, ImagePolicy},
    framing::read_frame,
    journal::{id, Journal, PromptAdmission},
    protocol::{
        build_identity, response, MAX_CLIENT_PROMPT_BYTES, MAX_FRAME_BYTES, RPC_CONTRACT_VERSION,
    },
    search::SearchConfig,
    writer::{start_rpc_writer_with_secrets, write_line, RpcWriter},
    Result, RpcMessageUpdates,
};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{atomic::AtomicBool, Arc, Mutex},
};
use tokio::{sync::Semaphore, task::JoinHandle};
use tokio_util::sync::CancellationToken;

mod carry;
mod drive;
mod model;
mod recovery;

pub(crate) struct Shared {
    pub target: Target,
    pub journal: Journal,
    pub writer: RpcWriter,
    pub(crate) external: Arc<ExternalTools>,
}

#[derive(Clone, Default)]
struct Registry {
    definitions: Vec<ExternalToolDefinition>,
    safe: HashSet<String>,
    prompt: Option<String>,
}

impl Registry {
    fn configure(msg: &Value) -> Result<Self> {
        let mut safe = HashSet::new();
        let mut definitions = Vec::new();
        for mut raw in msg["tools"]
            .as_array()
            .ok_or("expected tools array")?
            .iter()
            .cloned()
        {
            let name = raw["name"].clone();
            let named = |e: crate::Error| format!("external tool {name}: {e}");
            let replay = raw
                .as_object_mut()
                .ok_or("invalid tool definition")?
                .remove("replaySafe")
                .map(serde_json::from_value::<bool>)
                .transpose()
                .map_err(|e| named(e.into()))?
                .unwrap_or(false);
            let definition: ExternalToolDefinition =
                serde_json::from_value(raw).map_err(|e| named(e.into()))?;
            if replay {
                safe.insert(definition.name.clone());
            }
            definitions.push(definition);
        }
        sort_tools(&mut definitions);
        let reserved = crate::search::TOOL_NAMES.map(str::to_owned);
        validate_external_tool_definitions(&definitions, &reserved).map_err(|e| e.to_string())?;
        let prompt = msg
            .get("appendSystemPrompt")
            .map(|v| {
                v.as_str()
                    .filter(|s| !s.trim().is_empty() && s.len() <= MAX_CLIENT_PROMPT_BYTES)
                    .map(str::to_owned)
                    .ok_or("invalid appendSystemPrompt")
            })
            .transpose()?;
        Ok(Self {
            definitions,
            safe,
            prompt,
        })
    }

    fn names(&self) -> Vec<&str> {
        self.definitions.iter().map(|d| d.name.as_str()).collect()
    }
}

/// Tools open the cached prefix. A host that lists them in another order after
/// a restart must not pay for the whole conversation again. Tools that differ
/// between sessions come last, so the others stay a shared prefix.
fn sort_tools(definitions: &mut [ExternalToolDefinition]) {
    definitions.sort_by(|a, b| (a.varies_by_session, &a.name).cmp(&(b.varies_by_session, &b.name)));
}

/// Every tool of a request, in the order the provider reads them. Turns and
/// prepared input both take it from here, so their digests agree.
fn offered_tools(config: &Config, registry: &Registry) -> Vec<ExternalToolDefinition> {
    let mut tools = config
        .search
        .as_ref()
        .map(crate::search::tool_definitions)
        .unwrap_or_default();
    tools.extend(registry.definitions.iter().cloned());
    // Saved Messages sessions have their search tools among the host's tools.
    // Moving them to the front would invalidate every one of those caches.
    if config.api == crate::ai::Api::AnthropicMessages {
        sort_tools(&mut tools);
    }
    tools
}

#[derive(Default)]
struct ReplyMetadata {
    metadata: Value,
    // Only the tools sent with this request, after search budget filtering.
    replay_safe: HashMap<String, bool>,
}

pub(crate) struct Turn {
    pub shared: Arc<Shared>,
    pub id: String,
    pub signal: CancellationToken,
    pub searched: AtomicBool,
    pub(crate) search_in_flight: AtomicBool,
    registry: Registry,
    expected_digest: Mutex<Option<String>>,
    reply: Mutex<ReplyMetadata>,
    failure: Mutex<Option<String>>,
    blamed: Mutex<Option<Failure>>,
    injecting: Mutex<Option<String>>,
    interrupted: AtomicBool,
    // A reply with more calls than the host can be asked at once waits here.
    slots: Semaphore,
}

impl Turn {
    pub fn search(&self) -> Option<&SearchConfig> {
        self.shared.target.config.search.as_ref()
    }
    fn new(
        shared: Arc<Shared>,
        registry: Registry,
        id: String,
        expected_digest: Option<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            shared,
            registry,
            id,
            signal: CancellationToken::new(),
            searched: AtomicBool::new(false),
            search_in_flight: AtomicBool::new(false),
            expected_digest: Mutex::new(expected_digest),
            reply: Mutex::default(),
            failure: Mutex::new(None),
            blamed: Mutex::new(None),
            injecting: Mutex::new(None),
            interrupted: AtomicBool::new(false),
            slots: Semaphore::new(MAX_PENDING),
        })
    }
    pub(crate) fn expected_request_digest(&self) -> Option<String> {
        self.expected_digest
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }
    pub(crate) fn clear_expected_request_digest(&self) {
        if let Ok(mut slot) = self.expected_digest.lock() {
            *slot = None;
        }
    }
    fn search_state(&self) -> Result<Value> {
        let enabled = self.search().is_some_and(|c| c.max_searches != Some(0));
        let mut sources = 0usize;
        let mut executed = self.searched.load(std::sync::atomic::Ordering::Acquire);
        if enabled {
            for r in self.shared.journal.history()? {
                if r.metadata["turnId"] != self.id {
                    continue;
                }
                let evidence = &r.metadata["search"];
                executed |= evidence["searches"].as_u64().is_some_and(|n| n > 0);
                sources += evidence["sources"].as_array().map_or(0, Vec::len);
            }
        }
        Ok(json!({"enabled":enabled,"executed":executed,"sourceCount":sources}))
    }
    /// Concurrent tool failures share one terminal reason. A failed overflow
    /// recovery restores its original provider error in compact_for_request.
    pub(crate) fn blame(&self, failure: Failure) {
        if let Ok(mut blamed) = self.blamed.lock() {
            blamed.get_or_insert(failure);
        }
    }
    pub(crate) fn fail(&self, error: &str) {
        self.blame(Fault::Terminal.into());
        if let Ok(mut f) = self.failure.lock() {
            f.get_or_insert_with(|| error.to_owned());
        }
        self.signal.cancel();
    }
    fn tools(self: &Arc<Self>) -> Vec<Arc<dyn AgentTool>> {
        let search = crate::search::backend(self);
        offered_tools(&self.shared.target.config, &self.registry)
            .into_iter()
            .map(|def| {
                if crate::search::TOOL_NAMES.contains(&def.name.as_str()) {
                    create_external_tool(def, search.clone())
                } else {
                    create_external_tool(def, self.clone())
                }
            })
            .collect()
    }
}

struct Active {
    turn: Arc<Turn>,
    job: JoinHandle<Result<&'static str>>,
}
struct Host {
    shared: Arc<Shared>,
    registry: Registry,
    active: Option<Active>,
}

fn text_field<'a>(msg: &'a Value, key: &str) -> Result<&'a str> {
    msg[key]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("invalid {key}").into())
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum HistoryRole {
    User,
    Assistant,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryEntry {
    role: HistoryRole,
    text: String,
}

fn parse_history(value: Option<&Value>, required: bool) -> Result<Vec<HistoryEntry>> {
    let Some(value) = value else {
        return if required {
            Err("expected messages array".into())
        } else {
            Ok(Vec::new())
        };
    };
    let entries: Vec<HistoryEntry> = serde_json::from_value(value.clone())?;
    for entry in &entries {
        if entry.text.trim().is_empty() {
            return Err("history message text must not be empty".into());
        }
    }
    Ok(entries)
}

fn build_history_messages(
    entries: Vec<HistoryEntry>,
    model: &crate::ai::Model,
) -> Vec<crate::agent::AgentMessage> {
    entries
        .into_iter()
        .map(|entry| match entry.role {
            HistoryRole::User => {
                crate::agent::AgentMessage::User(crate::ai::UserMessage::new(entry.text, 0))
            }
            HistoryRole::Assistant => {
                let mut msg = crate::ai::AssistantMessage::empty(
                    model.api.clone(),
                    model.provider.clone(),
                    model.id.clone(),
                    0,
                );
                msg.content.push(crate::ai::Content::text(entry.text));
                msg.stop_reason = crate::ai::StopReason::Stop;
                crate::agent::AgentMessage::Assistant(Box::new(msg))
            }
        })
        .collect()
}

fn parse_sha256_digest(value: &Value) -> Result<String> {
    value
        .as_str()
        .filter(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .map(str::to_owned)
        .ok_or_else(|| "invalid expectedRequestBodySha256".into())
}

fn definition_to_tool(def: ExternalToolDefinition) -> crate::ai::Tool {
    crate::ai::Tool {
        name: def.name,
        description: def.description,
        parameters: crate::ai::Schema::new(def.input_schema),
        constrained_sampling: None,
    }
}

fn seed_history(shared: &Shared, msg: &Value) -> Result<Value> {
    let entries = parse_history(msg.get("messages"), true)?;
    let count = entries.len();
    let messages = build_history_messages(entries, &shared.target.model);
    let metadata = serde_json::to_string(&json!({"seeded": true}))?;
    shared.journal.transaction(|tx| {
        for check in [
            "SELECT 1 FROM messages LIMIT 1",
            "SELECT 1 FROM summaries LIMIT 1",
            "SELECT 1 FROM operations LIMIT 1",
            "SELECT 1 FROM turn_state WHERE turn IS NOT NULL LIMIT 1",
        ] {
            if tx.prepare(check)?.exists([])? {
                return Err("cannot seed history: session is not empty".into());
            }
        }
        for (idx, message) in messages.iter().enumerate() {
            tx.execute(
                "INSERT INTO messages(seq,body,metadata,active) VALUES (?,?,?,1)",
                rusqlite::params![(idx + 1) as i64, serde_json::to_string(message)?, metadata],
            )?;
        }
        Ok(())
    })?;
    Ok(json!({"seeded": count}))
}

pub(super) fn tool_image_policy(model: &crate::ai::Model) -> ImagePolicy {
    if !model.input.contains(&crate::ai::InputModality::Image) {
        ImagePolicy::RejectModality
    } else if model.api == crate::ai::Api::GoogleGenerativeAi {
        ImagePolicy::RejectProtocolToolImages
    } else {
        ImagePolicy::Allow
    }
}

fn parse_user_content(msg: &Value, allow_images: bool) -> Result<crate::ai::UserContent> {
    if msg.get("content").is_some() {
        if msg.get("message").is_some() {
            return Err("specify either message or content, not both".into());
        }
        let decoded = crate::external_tools::decode_content_with_policy(
            msg,
            ImagePolicy::from_allow_images(allow_images),
        )
        .map_err(|e| e.to_string())?;
        if decoded.is_empty() {
            return Err("content must not be empty".into());
        }
        let has_meaningful = decoded.iter().any(|block| match block {
            crate::agent::types::TextContentOrImage::Text(t) => !t.text.trim().is_empty(),
            crate::agent::types::TextContentOrImage::Image(_) => true,
        });
        if !has_meaningful {
            return Err("content must contain non-empty text or an image".into());
        }
        let blocks = decoded
            .into_iter()
            .map(|block| match block {
                crate::agent::types::TextContentOrImage::Text(t) => crate::ai::Content::Text(t),
                crate::agent::types::TextContentOrImage::Image(i) => crate::ai::Content::Image(i),
            })
            .collect();
        Ok(crate::ai::UserContent::Blocks(blocks))
    } else {
        Ok(crate::ai::UserContent::Text(
            text_field(msg, "message")?.into(),
        ))
    }
}

impl Host {
    async fn answer(&self, msg: &Value, result: Result<Value>) {
        let mut value = response(
            msg.get("id").cloned(),
            msg["type"].as_str().unwrap_or("invalid"),
            result.map(Some).map_err(|e| e.to_string()),
        );
        if self.shared.target.contains_secret(&value) {
            value = response(None, "invalid", Err("credential material rejected".into()));
        }
        write_line(&self.shared.writer, &value).await;
    }

    fn begin(&mut self, turn: Arc<Turn>, action: drive::Action) {
        let task = turn.clone();
        self.active = Some(Active {
            turn,
            job: tokio::spawn(async move { task.drive(action).await }),
        });
    }

    async fn launch(&mut self, msg: &Value) -> Result<()> {
        use drive::Action;
        let db = &self.shared.journal;
        if self.active.is_some() {
            return Err("a run is already active".into());
        }
        if msg["type"] != "prompt" && msg.get(SNAPSHOT).is_some() {
            return Err("constraintSnapshot requires prompt".into());
        }
        let pending = db.active_turn()?;
        let mut turn_id = id();
        let mut expected_digest = None;
        let action = match msg["type"].as_str() {
            Some("resume_pending") => {
                let Some(saved) = pending else {
                    self.answer(msg, Ok(json!({"resumed":false}))).await;
                    return Ok(());
                };
                if db
                    .pending()?
                    .iter()
                    .any(|op| op.dispatched && !op.is_search())
                {
                    return Err("resolve pending operations before resuming".into());
                }
                db.check_search_grant(&saved, self.shared.target.config.search.as_ref())?;
                turn_id = saved;
                Action::Resume
            }
            Some("resume_queue") => {
                if pending.is_some() {
                    return Err("interrupted turn must be resolved first".into());
                }
                let (qid, text) = db.next_queued("followUp")?.ok_or("no follow-up queued")?;
                db.admit_prompt(
                    &turn_id,
                    text,
                    Some(&qid),
                    None,
                    &self.shared.target.config,
                    None,
                )?;
                db.pause(false)?;
                Action::Prompt
            }
            Some("compact") => {
                if pending.is_some() {
                    return Err("finish interrupted turn before compaction".into());
                }
                Action::Compact
            }
            _ => {
                let request_id = match msg.get("requestId") {
                    None => None,
                    Some(v) => Some(
                        v.as_str()
                            .filter(|s| {
                                !s.trim().is_empty()
                                    && s.len() <= 128
                                    && !s.chars().any(char::is_control)
                            })
                            .ok_or("invalid requestId")?,
                    ),
                };
                if request_id.is_none() && pending.is_some() {
                    return Err("interrupted turn must be resolved first".into());
                }
                expected_digest = msg
                    .get("expectedRequestBodySha256")
                    .map(parse_sha256_digest)
                    .transpose()?;
                let allow_images = self
                    .shared
                    .target
                    .model
                    .input
                    .contains(&crate::ai::InputModality::Image);
                let content = parse_user_content(msg, allow_images)?;
                let snapshot = msg.get(SNAPSHOT).map(Snapshot::parse).transpose()?;
                match db.admit_prompt(
                    &turn_id,
                    content,
                    None,
                    request_id,
                    &self.shared.target.config,
                    snapshot,
                )? {
                    PromptAdmission::Started => Action::Prompt,
                    PromptAdmission::DuplicateSettled { turn_id, settled } => {
                        self.answer(
                            msg,
                            Ok(json!({
                                "accepted": true,
                                "duplicate": true,
                                "turnId": turn_id,
                                "resumed": false,
                                "settled": {
                                    "outcome": settled.outcome,
                                    "error": settled.error,
                                    "failure": settled.failure,
                                }
                            })),
                        )
                        .await;
                        return Ok(());
                    }
                }
            }
        };
        let turn = Turn::new(
            self.shared.clone(),
            self.registry.clone(),
            turn_id.clone(),
            expected_digest,
        );
        let resume = matches!(action, Action::Resume);
        if resume && turn.search_state()?["executed"] == true {
            turn.searched
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.answer(
            msg,
            Ok(json!({"accepted":true,"turnId":turn_id,"resumed":resume})),
        )
        .await;
        self.begin(turn, action);
        Ok(())
    }

    async fn command(&mut self, msg: &Value) -> Result<Value> {
        let db = &self.shared.journal;
        let idle = self.active.is_none();
        match text_field(msg, "type")? {
            "ping" => Ok(json!({"pong":true})),
            "get_state" => Ok(json!({"sessionId":self.shared.target.config.session_id,
                "running":!idle,"turnId":db.active_turn()?,"pendingOperations":db.pending()?,"queuePaused":db.paused()?,
                "tools":self.registry.names()})),
            "get_messages" => Ok(
                json!({"messages":db.history()?.into_iter().map(|r|drive::project_record(&r)).collect::<Vec<_>>()}),
            ),
            "get_usage" => {
                Ok(json!({"turnId":msg["turnId"],"usage":db.usage(text_field(msg,"turnId")?)?}))
            }
            "get_pending_operations" => Ok(json!({"operations":db.pending()?})),
            "resolve_external_tool" if idle => recovery::resolve(&self.shared, &self.registry, msg),
            "discard_turn" if idle => recovery::discard_turn(&self.shared, msg).await,
            "seed_history" if idle => seed_history(&self.shared, msg),
            "configure_external_tools" if idle => {
                let registry = Registry::configure(msg)?;
                self.registry = registry;
                Ok(json!({"tools":self.registry.names(),"activeTools":self.registry.names()}))
            }
            "external_tool_progress" => {
                let request = text_field(msg, "requestId")?;
                let value = msg.get("progress").ok_or("missing progress")?;
                let Some(active) = &self.active else {
                    return Ok(json!({"accepted":false}));
                };
                let Some(id) = self.shared.external.broker.waiting_operation(request) else {
                    return Ok(json!({"accepted":false}));
                };
                let op = db
                    .pending()?
                    .into_iter()
                    .find(|op| op.operation_id == id)
                    .ok_or("no pending tool")?;
                write_line(&self.shared.writer, &json!({"type":"tool_execution_update","turnId":active.turn.id,
                    "operationId":op.operation_id,"toolName":op.tool_name,"toolCallId":op.tool_call_id,"partialResult":value})).await;
                Ok(json!({"accepted":true}))
            }
            "external_tool_response" => Ok(json!({"accepted":self.shared.external.respond(msg)?})),
            "abort" | "stop_run" => {
                db.pause(true)?;
                if let Some(active) = self.active.as_ref() {
                    active.turn.signal.cancel();
                    self.shared.external.abort();
                }
                Ok(json!({"aborted":!idle,"queuePaused":true}))
            }
            "queue_message" => {
                if msg.get(SNAPSHOT).is_some() {
                    return Err("constraintSnapshot requires prompt".into());
                }
                let kind = match msg
                    .get("deliverAs")
                    .and_then(Value::as_str)
                    .unwrap_or("followUp")
                {
                    "steer"
                        if self.active.as_ref().is_some_and(|a| {
                            !a.job.is_finished() && !a.turn.signal.is_cancelled()
                        }) =>
                    {
                        "steer"
                    }
                    "steer" => return Err("no active run to steer".into()),
                    "followUp" => "followUp",
                    _ => return Err("invalid queue".into()),
                };
                let allow_images = self
                    .shared
                    .target
                    .model
                    .input
                    .contains(&crate::ai::InputModality::Image);
                let content = parse_user_content(msg, allow_images)?;
                let qid = db.enqueue(kind, &content)?;
                Ok(json!({"accepted":true,"entryId":qid,"queue":kind}))
            }
            "cancel_queued" => {
                Ok(json!({"cancelled":db.cancel_queued(text_field(msg,"entryId")?)?}))
            }
            "configure_external_tools"
            | "resolve_external_tool"
            | "discard_turn"
            | "seed_history" => Err("not permitted during a run".into()),
            _ => Err("unsupported host command".into()),
        }
    }

    async fn finish(&mut self, outcome: Result<&'static str>) -> Result<()> {
        let active = self.active.take().ok_or("missing active turn")?;
        let turn = &active.turn;
        let db = &self.shared.journal;
        let totals = db.usage(&turn.id)?;
        let mut pending = db.pending()?;
        let rejected = totals.rejected_host_search();
        if turn
            .search_in_flight
            .load(std::sync::atomic::Ordering::Acquire)
        {
            if let Some(op) = pending.first().filter(|op| op.dispatched && op.is_search()) {
                let reason = if rejected.is_some() {
                    "host exceeded the one-search grant"
                } else {
                    "search cancelled"
                };
                turn.search_failed(op, reason).await;
            }
        }
        let outcome = if let Some(attempt) = rejected {
            recovery::retire_rejected_batch(turn, &pending, attempt)?;
            pending.clear();
            Err("host exceeded the one-search grant".into())
        } else {
            outcome
        };
        let (result, error) = match outcome {
            Ok(status) => (status, None),
            Err(error) => ("failed", Some(error.to_string())),
        };
        let failure = error.is_some().then(|| {
            let blamed = turn.blamed.lock().ok().and_then(|mut f| f.take());
            blamed.unwrap_or_else(|| Fault::Terminal.into())
        });
        let failure_value = failure.as_ref().map(|f| json!(f));
        db.settle(
            &turn.id,
            !pending.is_empty() || result != "completed",
            result,
            error.as_deref(),
            failure_value.as_ref(),
        )?;
        while let Some((qid, _)) = db.next_queued("steer")? {
            db.cancel_queued(&qid)?;
            write_line(
                &self.shared.writer,
                &json!({"type":"steering_unapplied","entryId":qid,"turnId":turn.id}),
            )
            .await;
        }
        let mut search = turn.search_state()?;
        // Provider-reported execution survives even when an over-limit
        // response cannot be committed as assistant history.
        if totals.execution_reported {
            search["executed"] = json!(true);
        }
        write_line(
            &self.shared.writer,
            &json!({"type":"turn_usage","turnId":turn.id,"usage":totals}),
        )
        .await;
        write_line(
            &self.shared.writer,
            &json!({"type":"agent_settled","turnId":turn.id,"outcome":result,
            "error":error,"failure":failure,"queuePaused":db.paused()?,"pendingOperations":pending,"search":search}),
        )
        .await;
        if result == "completed" && !db.paused()? {
            if let Some((qid, text)) = db.next_queued("followUp")? {
                let next = id();
                db.admit_prompt(
                    &next,
                    text,
                    Some(&qid),
                    None,
                    &self.shared.target.config,
                    None,
                )?;
                self.begin(
                    Turn::new(self.shared.clone(), self.registry.clone(), next, None),
                    drive::Action::Prompt,
                );
            }
        }
        Ok(())
    }
}

pub async fn run(args: &[String]) -> i32 {
    match serve(args).await {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("pi-runtime: {error}");
            1
        }
    }
}

async fn run_prepare(input: Value) -> Result<()> {
    // Reject implicit Magpie discovery before catalog::resolve so prepare stays strictly offline.
    if input.get("provider").and_then(Value::as_str) == Some("magpie")
        && (input.get("api").is_none()
            || input.get("contextWindow").is_none()
            || input.get("maxTokens").is_none())
    {
        return Err(
            "prepare mode requires explicit api, contextWindow, and maxTokens for magpie".into(),
        );
    }
    let (config, _, _) = crate::catalog::resolve(input, false, false).await?;
    let target = Arc::new(config.bind_for_prepare()?);
    let mut stdin = tokio::io::BufReader::new(tokio::io::stdin());
    let raw = read_frame(&mut stdin)
        .await
        .map_err(|_| "invalid RPC frame")?
        .ok_or("missing prepare input frame")?;
    let msg: Value = serde_json::from_slice(&raw)?;
    let obj = msg
        .as_object()
        .ok_or("prepare input must be a JSON object")?;
    for key in obj.keys() {
        if !matches!(
            key.as_str(),
            "tools" | "appendSystemPrompt" | "history" | "message" | "content" | SNAPSHOT
        ) {
            return Err(format!("unexpected prepare field: {key}").into());
        }
    }
    let mut registry_msg = json!({
        "tools": obj.get("tools").cloned().unwrap_or_else(|| json!([])),
    });
    if let Some(append) = obj.get("appendSystemPrompt") {
        registry_msg["appendSystemPrompt"] = append.clone();
    }
    let registry = Registry::configure(&registry_msg)?;
    let history = parse_history(obj.get("history"), false)?;
    let allow_images = target
        .model
        .input
        .contains(&crate::ai::InputModality::Image);
    let mut content = parse_user_content(&msg, allow_images)?;
    if let Some(snapshot) = msg.get(SNAPSHOT) {
        Snapshot::parse(snapshot)?.project(&mut content)?;
    }
    let mut messages = build_history_messages(history, &target.model);
    messages.push(crate::agent::AgentMessage::User(crate::ai::UserMessage {
        role: crate::ai::types::UserRole,
        content,
        timestamp: 0,
    }));
    let tools = offered_tools(&target.config, &registry)
        .into_iter()
        .map(definition_to_tool)
        .collect();
    let system_prompt = drive::assemble_system_prompt(&target.config, &registry);
    let ctx = crate::ai::Context {
        system_prompt: (!system_prompt.is_empty()).then_some(system_prompt),
        messages: crate::agent::hooks::default_convert_to_llm(messages),
        tools,
    };
    let exchange = Arc::new(crate::exchange::PrepareExchange::new(target.clone()));
    let mut opts = crate::ai::SimpleStreamOptions::default();
    drive::apply_turn_stream_options(&target.config, &mut opts, true);
    opts.exchange = Some(exchange.clone());
    let mut stream = target
        .provider
        .stream_simple(&target.model, &ctx, &opts)
        .await;
    let mut last_error = None;
    while let Some(event) = stream.next().await {
        if let crate::ai::AssistantMessageEvent::Error { error, .. } = event {
            last_error = error.error_message;
        }
    }
    let Some((body_sha256, body_bytes)) = exchange.take_captured() else {
        return Err(last_error
            .unwrap_or_else(|| "failed to prepare request body".into())
            .into());
    };
    println!(
        "{}",
        json!({
            "type": "prepared_request",
            "protocol": "rpi",
            "version": 1,
            "contractVersion": RPC_CONTRACT_VERSION,
            "bodySha256": body_sha256,
            "bodyBytes": body_bytes,
        })
    );
    Ok(())
}

async fn serve(args: &[String]) -> Result<()> {
    if args.len() == 1 && args[0] == "--list-providers" {
        println!("{}", crate::catalog::describe());
        return Ok(());
    }
    let mut path = None;
    let mut list_models = false;
    let mut rpc_mode = false;
    let mut prepare_mode = false;
    let mut handoff = false;
    let mut search_handoff = false;
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--list-models" if !list_models => list_models = true,
            "--mode" if !rpc_mode && !prepare_mode => match args.next().map(String::as_str) {
                Some("rpc") => rpc_mode = true,
                Some("prepare") => prepare_mode = true,
                _ => {
                    return Err(
                        "expected --mode rpc|prepare --host-config <absolute path> [--rpc-startup-credential] [--rpc-startup-search-credential]"
                            .into(),
                    )
                }
            },
            "--host-config" if path.is_none() => path = args.next(),
            "--rpc-startup-credential" if !handoff => handoff = true,
            "--rpc-startup-search-credential" if !search_handoff => search_handoff = true,
            _ => {
                return Err(
                    "expected --mode rpc|prepare --host-config <absolute path> [--rpc-startup-credential] [--rpc-startup-search-credential]"
                        .into(),
                )
            }
        }
    }
    if usize::from(list_models) + usize::from(rpc_mode) + usize::from(prepare_mode) != 1 {
        return Err(
            "expected exactly one of --mode rpc, --mode prepare, or --list-models with --host-config <absolute path>"
                .into(),
        );
    }
    if prepare_mode && (handoff || search_handoff) {
        return Err("startup credential flags are not permitted with --mode prepare".into());
    }
    if list_models && search_handoff {
        return Err("--rpc-startup-search-credential is only valid with --mode rpc".into());
    }
    let input = Config::read(Path::new(path.ok_or("--host-config is required")?))?;
    if prepare_mode {
        return run_prepare(input).await;
    }
    if list_models {
        println!("{}", crate::catalog::list_models(input, handoff).await?);
        return Ok(());
    }
    let (config, key, search_keys) =
        crate::catalog::resolve(input, handoff, search_handoff).await?;
    let mut identity = json!([config.provider, config.api, config.model, config.base_url]);
    if let Some(plan) = &config.plan {
        identity
            .as_array_mut()
            .ok_or("invalid session binding")?
            .push(json!(plan));
    }
    let binding = identity.to_string();
    let target = config.bind(key, search_keys)?;
    let journal = Journal::open(
        &target.config.session_dir,
        &target.config.session_id,
        &binding,
        target.config.allow_model_change,
    )?;
    let (writer, task, failed) = start_rpc_writer_with_secrets(
        std::io::stdout(),
        RpcMessageUpdates::CompactDeltas,
        target.all_secrets(),
    );
    let external =
        ExternalTools::new_with_image_policy(writer.clone(), tool_image_policy(&target.model));
    let shared = Arc::new(Shared {
        target,
        journal,
        writer: writer.clone(),
        external,
    });
    let ready = json!({
        "type": "ready",
        "protocol": "rpi",
        "profile": "host",
        "version": 1,
        "contractVersion": RPC_CONTRACT_VERSION,
        "build": build_identity(),
        "sessionId": shared.target.config.session_id,
        "route":{"access":shared.target.config.access(),"provider":shared.target.config.provider,"plan":shared.target.config.plan,"api":shared.target.config.api,
            "model":shared.target.config.model,"contextWindow":shared.target.config.context_window,"maxTokens":shared.target.config.max_tokens},
        "modelChanged": shared.journal.model_changed,
        "searchRoute": shared.target.config.search.as_ref().map(|s| s.route(&shared.target.config)),
        "pendingOperations": shared.journal.pending()?,
        "pendingResume": shared.journal.active_turn()?.is_some(),
        "queuePaused": shared.journal.paused()?,
        "externalTools": {
            "operationId": true,
            "defaultTimeoutMs": crate::external::DEFAULT_EXTERNAL_TOOL_TIMEOUT_MS,
            "maxTimeoutMs": crate::external::MAX_EXTERNAL_TOOL_TIMEOUT_MS,
            "maxAppendSystemPromptBytes": MAX_CLIENT_PROMPT_BYTES
        },
        "limits": {"frameBytes": MAX_FRAME_BYTES, "maxConcurrentPrompts": 1},
        "promptRequestId": true,
        "supportedCommands": [
            "ping", "get_state", "get_messages", "seed_history", "prompt", "resume_pending", "discard_turn",
            "compact", "queue_message", "resume_queue", "cancel_queued",
            "configure_external_tools", "external_tool_response", "external_tool_progress",
            "get_pending_operations", "resolve_external_tool", "get_usage", "abort", "stop_run",
            "stop"
        ]
    });
    write_line(&writer, &ready).await;
    let mut host = Host {
        shared,
        registry: Registry::default(),
        active: None,
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    // Keep an in-progress frame alive across a run-completion notification.
    let reader = tokio::spawn(async move {
        let mut input = tokio::io::BufReader::new(tokio::io::stdin());
        loop {
            let frame = read_frame(&mut input).await;
            let end = !matches!(frame, Ok(Some(_)));
            if tx.send(frame).await.is_err() || end {
                break;
            }
        }
    });
    let result = async {
        loop {
            tokio::select! {
                biased;
                _ = failed.cancelled() => return Err("stdout transport failed".into()),
                settled = async {
                    match &mut host.active {
                        Some(active) => (&mut active.job).await,
                        None => std::future::pending().await,
                    }
                } => {
                    host.finish(settled.map_err(|_| "turn task failed")?).await?;
                }
                frame = rx.recv() => {
                    let Some(raw) = frame.ok_or("stdin reader stopped")?
                        .map_err(|_| "invalid RPC frame")? else { break };
                    let Ok(msg) = serde_json::from_slice::<Value>(&raw) else {
                        host.answer(&Value::Null, Err("invalid JSON".into())).await;
                        continue;
                    };
                    if host.shared.target.contains_secret(&msg) {
                        host.answer(&Value::Null, Err("credential material rejected".into())).await;
                        continue;
                    }
                    match msg["type"].as_str() {
                        Some("stop") => {
                            host.answer(&msg, Ok(json!({"stopping":true}))).await;
                            break;
                        }
                        Some("prompt" | "resume_pending" | "resume_queue" | "compact") => {
                            if let Err(e) = host.launch(&msg).await {
                                host.answer(&msg, Err(e)).await;
                            }
                        }
                        _ => {
                            let answer = host.command(&msg).await;
                            host.answer(&msg, answer).await;
                        }
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    reader.abort();
    if let Some(active) = host.active.take() {
        active.turn.signal.cancel();
        host.shared.external.abort();
        let _ = active.job.await;
    }
    host.shared.external.shutdown();
    drop(host);
    drop(writer);
    task.await
        .map_err(|_| "writer stopped")?
        .map_err(|_| "stdout transport failed")?;
    result
}
