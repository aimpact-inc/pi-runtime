// SPDX-License-Identifier: Apache-2.0
//! One RPC child and loopback SSE endpoint per case. The same outcome checks
//! exercise each protocol's own tool, error and completion frames.
use serde_json::{json, Value};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    time::{sleep, timeout, Instant},
};

const WAIT: Duration = Duration::from_secs(10);
const SSE_HEADER: &str =
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";

#[derive(Clone, Copy, Debug)]
enum Protocol {
    Completions,
    Responses,
    Messages,
    Gemini,
}

impl Protocol {
    const ALL: [Self; 4] = [
        Self::Completions,
        Self::Responses,
        Self::Messages,
        Self::Gemini,
    ];

    fn api(self) -> &'static str {
        match self {
            Self::Completions => "openai-completions",
            Self::Responses => "openai-responses",
            Self::Messages => "anthropic-messages",
            Self::Gemini => "google-generative-ai",
        }
    }

    fn endpoint(self) -> &'static str {
        match self {
            Self::Completions => "/v1/chat/completions",
            Self::Responses => "/v1/responses",
            Self::Messages => "/v1/messages",
            Self::Gemini => "/v1/models/fault-fixture:streamGenerateContent?alt=sse",
        }
    }

    fn body(self, reply: Reply) -> String {
        use Protocol::*;
        use Reply::*;
        match (self, reply) {
            (Completions, Tool { id, args }) => {
                let delta = chat_tool(json!(format!("call_{id}")), args.to_string());
                sse(&[chat(delta, "tool_calls")]) + "data: [DONE]\n\n"
            }
            (Completions, ParallelPair { id }) => {
                let first = chat_tool(json!(format!("call_{id}_a")), r#"{"n":1}"#.into());
                let mut second = chat_tool(json!(format!("call_{id}_b")), r#"{"n":2}"#.into());
                second["tool_calls"][0]["index"] = json!(1);
                let mut start = chat(first, "tool_calls");
                start["choices"][0]["finish_reason"] = Value::Null;
                sse(&[start, chat(second, "tool_calls")]) + "data: [DONE]\n\n"
            }
            (Completions, Answer) => {
                sse(&[chat(json!({"content":"finished"}), "stop")]) + "data: [DONE]\n\n"
            }
            (Completions, ProviderError) => sse(&[json!({"error":{
                "message":"fixture rejection", "code":"invalid_request_error"
            }})]),
            (Completions, LengthLimitedToolCall) => {
                let delta = chat_tool(json!("length-limit"), r#"{"n":1}"#.into());
                sse(&[chat(delta, "length")]) + "data: [DONE]\n\n"
            }
            (Completions, CutOff) => {
                sse(&[chat(
                    chat_tool(json!("cut"), "{\"n\":".into()),
                    "tool_calls",
                )]) + "data: [DONE]\n\n"
            }
            (Responses, Tool { id, args }) => response(json!({
                "type":"function_call", "name":"lookup", "id":format!("fc_{id}"),
                "call_id":format!("call_{id}"), "arguments":args.to_string(), "status":"completed"
            })),
            (Responses, Answer) => response(json!({
                "type":"message", "role":"assistant",
                "content":[{"type":"output_text","text":"finished"}]
            })),
            (Responses, ProviderError) => sse(&[json!({
                "type":"error", "message":"fixture rejection", "code":"invalid_request_error"
            })]),
            (Responses, CutOff) => sse(&[
                json!({"type":"response.output_item.added","output_index":0,
                       "item":{"type":"function_call","name":"lookup","id":"fc_cut",
                               "call_id":"call_cut","arguments":""}}),
                json!({"type":"response.function_call_arguments.delta",
                       "item_id":"fc_cut","output_index":0,"delta":"{\"n\":"}),
            ]),
            (Messages, Tool { id, args }) => anthropic(
                json!({"type":"tool_use","name":"lookup","input":args,"id":format!("toolu_{id}")}),
                "tool_use",
            ),
            (Messages, Answer) => anthropic(json!({"type":"text","text":"finished"}), "end_turn"),
            (Messages, ProviderError) => sse(&[json!({"type":"error","error":{
                "type":"invalid_request_error","message":"fixture rejection"
            }})]),
            (Messages, CutOff) => sse(&[
                anthropic_start(),
                anthropic_block(
                    json!({"type":"tool_use","name":"lookup","input":{},"id":"toolu_cut"}),
                ),
                json!({"type":"content_block_delta","index":0,
                       "delta":{"type":"input_json_delta","partial_json":"{\"n\":"}}),
            ]),
            (Gemini, Tool { id, args }) => gemini(
                json!({"functionCall":{
                "name":"lookup", "id":format!("call_{id}"), "args":args
            }, "thoughtSignature":"fixture-signature"}),
                true,
            ),
            (Gemini, Answer) => gemini(json!({"text":"finished"}), true),
            (Gemini, ProviderError) => sse(&[
                json!({"error":{"code":400,"status":"INVALID_ARGUMENT","message":"fixture rejection"}}),
            ]),
            (Gemini, CutOff) => gemini(
                json!({"functionCall":{
                    "name":"lookup","id":"call_cut","willContinue":true,
                    "partialArgs":[{"jsonPath":"$.n","numberValue":1}]
                }}),
                false,
            ),
            (_, ParallelPair { .. } | LengthLimitedToolCall) => {
                unreachable!("this fixture uses Completions")
            }
        }
    }
}

enum Reply {
    Tool { id: usize, args: Value },
    ParallelPair { id: usize },
    Answer,
    ProviderError,
    CutOff,
    LengthLimitedToolCall,
}

fn sse(frames: &[Value]) -> String {
    let mut body = String::new();
    for frame in frames {
        if let Some(kind) = frame["type"].as_str() {
            body.push_str(&format!("event: {kind}\n"));
        }
        body.push_str(&format!("data: {frame}\n\n"));
    }
    body
}

fn chat(delta: Value, finish_reason: &str) -> Value {
    json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]})
}

fn chat_tool(id: Value, args: String) -> Value {
    json!({"tool_calls":[{"index":0,"type":"function","id":id,
        "function":{"name":"lookup","arguments":args}}]})
}

fn response(item: Value) -> String {
    sse(&[
        json!({"type":"response.completed","response":{"id":"resp_fixture",
        "status":"completed","output":[item]}}),
    ])
}

fn anthropic_start() -> Value {
    json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}})
}

fn anthropic_block(block: Value) -> Value {
    json!({"type":"content_block_start","index":0,"content_block":block})
}

fn anthropic(block: Value, stop: &str) -> String {
    sse(&[
        anthropic_start(),
        anthropic_block(block),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop}}),
        json!({"type":"message_stop"}),
    ])
}

fn gemini(part: Value, done: bool) -> String {
    let mut candidate = json!({"content":{"parts":[part]}});
    if done {
        candidate["finishReason"] = json!("STOP");
    }
    sse(&[json!({"candidates":[candidate]})])
}

struct Fixture {
    api: Protocol,
    _root: tempfile::TempDir,
    listener: TcpListener,
    child: Child,
    stdout: Lines<BufReader<ChildStdout>>,
    next_id: usize,
    events: Vec<Value>,
}

impl Fixture {
    async fn new(api: Protocol, overrides: Value) -> Self {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config_path = root.path().join("fixture.json");
        let base_path = if matches!(api, Protocol::Messages) {
            ""
        } else {
            "/v1"
        };
        let mut config = json!({
            "provider":"local","local":true,"api":api.api(),"model":"fault-fixture",
            "baseUrl":format!("http://{}{base_path}",listener.local_addr().unwrap()),
            "sessionDir":root.path().join("session"),"sessionId":"fixture",
            "contextWindow":128000,"maxTokens":1024,"maxRetries":0
        });
        config
            .as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        std::fs::write(&config_path, config.to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
            .args(["--mode", "rpc", "--host-config"])
            .arg(config_path)
            .current_dir(root.path())
            .env("HOME", root.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut fixture = Self {
            api,
            _root: root,
            listener,
            child,
            stdout,
            next_id: 0,
            events: vec![],
        };
        fixture.wait_kind("ready").await;
        fixture
            .command(json!({"type":"configure_external_tools","tools":[{
                "name":"lookup","description":"Read a fixture value","inputSchema":{"type":"object"},
            "parallel":true
            }]}))
            .await;
        fixture
    }

    async fn wait_kind(&mut self, kind: &str) -> Value {
        timeout(
            if kind == "ready" {
                Duration::from_secs(60)
            } else {
                WAIT
            },
            async {
                loop {
                    let line =
                        self.stdout.next_line().await.unwrap().unwrap_or_else(|| {
                            panic!("{:?}: child exited before {kind}", self.api)
                        });
                    let event: Value = serde_json::from_str(&line).unwrap();
                    self.events.push(event.clone());
                    if event["type"] == kind {
                        return event;
                    }
                    if kind == "external_tool_request" {
                        assert_ne!(event["type"], "agent_settled", "{:?}: {event}", self.api);
                    }
                }
            },
        )
        .await
        .unwrap_or_else(|_| panic!("{:?}: no {kind}", self.api))
    }

    async fn command(&mut self, mut payload: Value) -> Value {
        self.next_id += 1;
        payload["id"] = json!(self.next_id);
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(format!("{payload}\n").as_bytes())
            .await
            .unwrap();
        let response = self.wait_kind("response").await;
        assert_eq!(response["id"], payload["id"], "{response}");
        assert_eq!(response["success"], true, "{response}");
        response["data"].clone()
    }

    async fn prompt(&mut self) {
        self.command(json!({"type":"prompt","message":"Read lookup values."}))
            .await;
    }

    async fn stop(mut self) {
        self.command(json!({"type":"stop"})).await;
        let status = timeout(WAIT, self.child.wait()).await.unwrap().unwrap();
        assert!(status.success());
    }

    async fn request(&self) -> (TcpStream, Value) {
        timeout(WAIT, async {
            let (socket, _) = self.listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut head = String::new();
            socket.read_line(&mut head).await.unwrap();
            assert!(
                head.starts_with(&format!("POST {} ", self.api.endpoint())),
                "{:?}: {head}",
                self.api
            );
            let mut length = None;
            loop {
                let mut line = String::new();
                assert!(socket.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':') {
                    if k.eq_ignore_ascii_case("content-length") {
                        length = Some(v.trim().parse::<usize>().unwrap());
                    }
                }
            }
            let mut body = vec![0; length.expect("HTTP request body length")];
            socket.read_exact(&mut body).await.unwrap();
            (socket.into_inner(), serde_json::from_slice(&body).unwrap())
        })
        .await
        .unwrap_or_else(|_| panic!("{:?}: no provider request", self.api))
    }

    async fn reply(&self, reply: Reply) {
        let (socket, _) = self.request().await;
        self.respond(socket, reply).await;
    }

    async fn respond(&self, mut socket: TcpStream, reply: Reply) {
        socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
        socket
            .write_all(self.api.body(reply).as_bytes())
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
    }

    async fn settle_read(&mut self, tool_request: Value, result: Value, sequence: usize) {
        // _meta varies every time and remains private. structuredContent is
        // projected to the model, so all of its nested values count.
        let response = self
            .command(json!({"type":"external_tool_response",
                "requestId":tool_request["requestId"],
                "result":{"content":[],"structuredContent":result,"_meta":{"sequence":sequence}}
            }))
            .await;
        assert_eq!(response["accepted"], true, "{response}");
    }

    fn warnings(&self) -> Vec<(usize, &str, u64)> {
        let mut settled_tools = 0;
        let mut warnings = Vec::new();
        for event in &self.events {
            if event["type"] == "tool_execution_end" {
                settled_tools += 1;
            } else if event["type"] == "tool_loop_warning" {
                assert!(event["turnId"].is_string(), "{event}");
                warnings.push((
                    settled_tools,
                    event["pattern"].as_str().unwrap(),
                    event["count"].as_u64().unwrap(),
                ));
            }
        }
        warnings
    }

    async fn settled(&mut self, outcome: &str) -> Value {
        let end = self.wait_kind("agent_settled").await;
        assert_eq!(end["outcome"], outcome, "{:?}: {end}", self.api);
        assert_eq!(end["pendingOperations"], json!([]), "{:?}: {end}", self.api);
        end
    }
}

#[tokio::test]
async fn repeated_receipts_report_once_and_only_stop_when_enabled() {
    for api in Protocol::ALL {
        for stop in [false, true] {
            let overrides = if stop {
                json!({"stopOnToolLoop":true})
            } else {
                json!({})
            };
            let mut f = Fixture::new(api, overrides).await;
            f.prompt().await;
            let total = if stop { 20 } else { 22 };
            let mut steer_id = Value::Null;
            for n in 1..=total {
                // A different object key order is the same model invocation.
                let nested = if n % 2 == 0 {
                    json!({"b":2,"a":1})
                } else {
                    json!({"a":1,"b":2})
                };
                let args = json!({"nested":nested});
                f.reply(Reply::Tool {
                    id: n,
                    args: args.clone(),
                })
                .await;
                let request = f.wait_kind("external_tool_request").await;
                assert_eq!(request["arguments"], args);
                if stop && n == total {
                    let queued = f
                        .command(json!({"type":"queue_message","deliverAs":"steer",
                        "message":"do not acknowledge this as delivered"}))
                        .await;
                    assert_eq!(queued["accepted"], true);
                    steer_id = queued["entryId"].clone();
                    assert!(steer_id.is_string());
                }
                f.settle_read(request, json!({"job":{"progress":1}}), n)
                    .await;
            }
            if stop {
                let end = f.settled("failed").await;
                assert_eq!(
                    end["error"],
                    "Tool loop detected. Stopped before the next model request."
                );
                assert_eq!(end["failure"]["retryable"], false, "{end}");
                let unapplied: Vec<_> = f
                    .events
                    .iter()
                    .filter(|e| e["type"] == "steering_unapplied")
                    .collect();
                assert_eq!(unapplied.len(), 1, "{api:?}");
                assert_eq!(unapplied[0]["entryId"], steer_id, "{api:?}");
                assert_eq!(unapplied[0]["turnId"], end["turnId"], "{api:?}");
                assert_eq!(
                    f.events
                        .iter()
                        .filter(|e| e["type"] == "message_end" && e["message"]["role"] == "user")
                        .count(),
                    1,
                    "{api:?}: only the original prompt entered the conversation"
                );
                assert!(
                    timeout(Duration::from_millis(50), f.listener.accept())
                        .await
                        .is_err(),
                    "{api:?}: a provider request escaped after the threshold"
                );
            } else {
                f.reply(Reply::Answer).await;
                f.settled("completed").await;
            }
            assert_eq!(f.warnings(), [(20, "repeated", 20)], "{api:?}");
            f.stop().await;
        }
    }
}

#[tokio::test]
async fn tool_results_keep_nested_progress_and_a_steer_restarts_alternating_detection() {
    for api in Protocol::ALL {
        let mut f = Fixture::new(api, json!({})).await;
        f.prompt().await;
        for n in 1..=22 {
            f.reply(Reply::Tool {
                id: n,
                args: json!({"n":1}),
            })
            .await;
            let request = f.wait_kind("external_tool_request").await;
            f.settle_read(request, json!({"job":{"progress":n}}), n)
                .await;
        }
        f.reply(Reply::Answer).await;
        f.settled("completed").await;
        assert!(f.warnings().is_empty(), "{api:?}");

        f.prompt().await;
        for n in 1..=41 {
            let (socket, body) = f.request().await;
            if n == 20 {
                assert!(
                    body.to_string().contains("verify-a-different-scope"),
                    "{api:?}"
                );
            }
            f.respond(
                socket,
                Reply::Tool {
                    id: 100 + n,
                    args: json!({"n":n%2}),
                },
            )
            .await;
            let request = f.wait_kind("external_tool_request").await;
            if n == 19 {
                f.command(json!({"type":"queue_message","deliverAs":"steer",
                    "message":"verify-a-different-scope"}))
                    .await;
            }
            f.settle_read(request, json!({"job":{"progress":1}}), n)
                .await;
        }
        f.reply(Reply::Answer).await;
        f.settled("completed").await;
        assert_eq!(f.warnings(), [(22 + 19 + 20, "alternating", 20)], "{api:?}");
        f.stop().await;
    }
}

#[tokio::test]
async fn a_length_limited_tool_batch_breaks_a_repeat_streak() {
    let mut f = Fixture::new(Protocol::Completions, json!({"stopOnToolLoop":true})).await;
    f.prompt().await;
    for n in 1..=20 {
        if n == 20 {
            f.reply(Reply::LengthLimitedToolCall).await;
        }
        f.reply(Reply::Tool {
            id: n,
            args: json!({"n":1}),
        })
        .await;
        let request = f.wait_kind("external_tool_request").await;
        assert_eq!(request["toolCallId"], format!("call_{n}"));
        let first_result_event = f.events.len();
        f.settle_read(request, json!({"ready":true}), n).await;
        if n == 20
            && !f.events[first_result_event..]
                .iter()
                .any(|e| e["type"] == "turn_end")
        {
            f.wait_kind("turn_end").await;
        }
    }
    assert!(f.warnings().is_empty(), "{:?}", f.warnings());
    f.reply(Reply::Answer).await;
    f.settled("completed").await;
    assert_eq!(
        f.events
            .iter()
            .filter(|e| e["type"] == "external_tool_request")
            .count(),
        20
    );
    let rejected = f
        .events
        .iter()
        .find(|e| e["type"] == "tool_execution_end" && e["toolCallId"] == "length-limit")
        .expect("the excluded call's lifecycle still settles");
    assert_eq!(rejected["isError"], true);
    assert!(rejected["result"]
        .to_string()
        .contains("output token limit"));
    f.stop().await;
}

#[tokio::test]
async fn malformed_or_rejected_streams_never_dispatch_tools() {
    for api in Protocol::ALL {
        for reply in [Reply::ProviderError, Reply::CutOff] {
            let mut f = Fixture::new(api, json!({})).await;
            f.prompt().await;
            f.reply(reply).await;
            f.settled("failed").await;
            assert!(
                !f.events
                    .iter()
                    .any(|e| e["type"] == "external_tool_request"),
                "{api:?}"
            );
            assert!(f.warnings().is_empty());
            f.stop().await;
        }
    }
}

#[tokio::test]
async fn keepalives_extend_byte_idle_but_the_request_deadline_remains_binding() {
    let idle = Duration::from_millis(320);
    let deadline = Duration::from_millis(1100);
    for api in Protocol::ALL {
        for slow_answer in [false, true] {
            let mut f = Fixture::new(
                api,
                json!({
                    "streamIdleTimeoutMs":idle.as_millis(), "timeoutMs":deadline.as_millis()
                }),
            )
            .await;
            f.prompt().await;
            let (mut socket, _) = f.request().await;
            socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
            let start = Instant::now();
            let beats = async {
                loop {
                    if socket.write_all(b": heartbeat\n\n").await.is_err() {
                        return;
                    }
                    if slow_answer && start.elapsed() >= idle * 2 {
                        socket
                            .write_all(api.body(Reply::Answer).as_bytes())
                            .await
                            .unwrap();
                        socket.shutdown().await.unwrap();
                        return;
                    }
                    sleep(Duration::from_millis(40)).await;
                }
            };
            let end = if slow_answer {
                let (end, ()) = tokio::join!(f.settled("completed"), beats);
                end
            } else {
                tokio::select! {
                    biased;
                    end = f.settled("failed") => end,
                    () = beats => f.settled("failed").await,
                }
            };
            if !slow_answer {
                assert_eq!(end["failure"]["kind"], "timeout", "{api:?}: {end}");
                assert!(
                    start.elapsed() >= deadline - idle,
                    "{api:?}: timed out after {:?}",
                    start.elapsed()
                );
            }
            f.stop().await;
        }
    }
}

#[tokio::test]
async fn parallel_tools_count_in_model_order_after_the_batch_settles() {
    let mut f = Fixture::new(Protocol::Completions, json!({"stopOnToolLoop":true})).await;
    f.prompt().await;
    for n in 1..=10 {
        f.reply(Reply::ParallelPair { id: n }).await;
        let a = f.wait_kind("external_tool_request").await;
        let b = f.wait_kind("external_tool_request").await;
        assert_eq!(a["arguments"]["n"], 1);
        assert_eq!(b["arguments"]["n"], 2);
        // Interleave A and B in completion order so only model order forms
        // the uninterrupted sequence. Both operations were already sent.
        let (first, second) = if n % 2 == 0 { (a, b) } else { (b, a) };
        f.settle_read(first, json!({"ready":true}), n).await;
        // Wait for the durable receipt before releasing the second result.
        if f.events
            .iter()
            .filter(|event| event["type"] == "tool_execution_end")
            .count()
            < n * 2 - 1
        {
            f.wait_kind("tool_execution_end").await;
        }
        assert!(f.warnings().is_empty());
        f.settle_read(second, json!({"ready":true}), n).await;
    }
    f.settled("failed").await;
    assert_eq!(f.warnings(), [(20, "alternating", 20)]);
    f.stop().await;
}

#[tokio::test]
async fn semantic_idle_ignores_comments_pings_and_empty_frames() {
    for api in Protocol::ALL {
        let mut f = Fixture::new(
            api,
            json!({"streamIdleTimeoutMs":200,"semanticIdleTimeoutMs":450,"timeoutMs":3000}),
        )
        .await;
        f.prompt().await;
        let (mut socket, _) = f.request().await;
        socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
        let started = Instant::now();
        let beats = async {
            loop {
                if socket
                    .write_all(b": heartbeat\n\nevent: ping\ndata: {\"type\":\"ping\"}\n\nevent: keepalive\ndata:\n\n")
                    .await
                    .is_err()
                {
                    return;
                }
                sleep(Duration::from_millis(40)).await;
            }
        };
        let end = tokio::select! {
            biased;
            end = f.settled("failed") => end,
            () = beats => f.settled("failed").await,
        };
        assert_eq!(end["failure"]["kind"], "timeout", "{api:?}: {end}");
        assert_eq!(
            end["error"],
            "provider stream timed out waiting for model progress"
        );
        assert!(started.elapsed() >= Duration::from_millis(400), "{api:?}");
        f.stop().await;
    }
}

#[tokio::test]
async fn reasoning_progress_extends_opt_in_deadline() {
    use Protocol::*;
    for api in Protocol::ALL {
        let mut f = Fixture::new(
            api,
            json!({"streamIdleTimeoutMs":1000,"semanticIdleTimeoutMs":500,"timeoutMs":3500}),
        )
        .await;
        f.prompt().await;
        let (mut socket, _) = f.request().await;
        socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();

        let produce = async {
            if matches!(api, Messages) {
                socket
                    .write_all(
                        sse(&[
                            anthropic_start(),
                            anthropic_block(json!({
                                "type":"thinking","thinking":"","signature":""
                            })),
                        ])
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
            for n in 1..=5 {
                sleep(Duration::from_millis(175)).await;
                let progress = match api {
                    Completions => {
                        sse(&[json!({"choices":[{"delta":{"reasoning_content":"thinking"}}]})])
                    }
                    Responses => sse(&[
                        json!({"type":"response.reasoning_text.delta","output_index":0,"delta":"thinking","sequence_number":n}),
                    ]),
                    Messages => sse(&[json!({"type":"content_block_delta","index":0,
                        "delta":{"type":"signature_delta","signature":"abc"}})]),
                    Gemini => gemini(json!({"thought":true,"text":"thinking"}), false),
                };
                socket.write_all(progress.as_bytes()).await.unwrap();
            }
            let finish = if matches!(api, Messages) {
                sse(&[
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":"finished"}}),
                    json!({"type":"content_block_stop","index":1}),
                    json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
                    json!({"type":"message_stop"}),
                ])
            } else {
                api.body(Reply::Answer)
            };
            socket.write_all(finish.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        };
        tokio::join!(produce, f.settled("completed"));
        f.stop().await;
    }
}

fn oversized_fragments(api: Protocol) -> String {
    // Count UTF-8 bytes, not Unicode scalar values.
    let half = "界".repeat(750_000);
    let start = format!("{{\"text\":\"{half}");
    let end = format!("{half}\"}}");
    match api {
        Protocol::Completions => {
            sse(&[
                json!({"choices":[{"delta":chat_tool(json!("large"), start)}]}),
                chat(chat_tool(json!("large"), end), "tool_calls"),
            ]) + "data: [DONE]\n\n"
        }
        Protocol::Responses => sse(&[
            json!({"type":"response.output_item.added","output_index":0,
                "item":{"type":"function_call","name":"lookup","id":"fc_big","call_id":"big","arguments":start}}),
            json!({"type":"response.function_call_arguments.delta","output_index":0,
                "item_id":"fc_big","delta":end}),
        ]),
        Protocol::Messages => sse(&[
            anthropic_start(),
            anthropic_block(json!({"type":"tool_use","name":"lookup","id":"large","input":{}})),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":start}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":end}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
            json!({"type":"message_stop"}),
        ]),
        Protocol::Gemini => {
            gemini(
                json!({"functionCall":{"name":"lookup","id":"large",
                    "willContinue":true,"partialArgs":[{"jsonPath":"$.text","stringValue":half,"willContinue":true}]
                }}),
                false,
            ) + &gemini(
                json!({"functionCall":{"id":"large",
                    "partialArgs":[{"jsonPath":"$.text","stringValue":half}]
                }}),
                true,
            )
        }
    }
}

#[tokio::test]
async fn oversized_tool_arguments_are_terminal_before_any_tool_runs() {
    for api in Protocol::ALL {
        for fragmented in [false, true] {
            let mut f = Fixture::new(api, json!({})).await;
            f.prompt().await;
            let (mut socket, _) = f.request().await;
            let body = if fragmented {
                oversized_fragments(api)
            } else {
                api.body(Reply::Tool {
                    id: 1,
                    args: json!({"text":"界".repeat(1_500_000)}),
                })
            };
            let serve = async {
                socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
                let _ = socket.write_all(body.as_bytes()).await;
                let _ = socket.shutdown().await;
            };
            let (end, ()) = tokio::join!(f.settled("failed"), serve);
            assert_eq!(
                end["error"], "provider tool arguments exceed 4 MiB",
                "{api:?}: {end}"
            );
            assert_eq!(end["failure"]["retryable"], false, "{api:?}: {end}");
            assert!(
                !f.events
                    .iter()
                    .any(|e| e["type"] == "external_tool_request"),
                "{api:?}"
            );
            f.stop().await;
        }
    }
}

#[tokio::test]
async fn periodic_json_arguments_within_the_cap_run_normally() {
    let text = "time".repeat(6000);
    for api in Protocol::ALL {
        let mut f = Fixture::new(api, json!({})).await;
        f.prompt().await;
        f.reply(Reply::Tool {
            id: 1,
            args: json!({"text":text}),
        })
        .await;
        let request = f.wait_kind("external_tool_request").await;
        assert_eq!(request["arguments"]["text"], text);
        f.settle_read(request, json!({"ok":true}), 1).await;
        f.reply(Reply::Answer).await;
        f.settled("completed").await;
        f.stop().await;
    }
}

#[tokio::test]
async fn semantic_timeout_keeps_the_existing_retry_budget() {
    let api = Protocol::Completions;
    for published in [false, true] {
        let mut f = Fixture::new(
            api,
            json!({"streamIdleTimeoutMs":1200,"semanticIdleTimeoutMs":300,"timeoutMs":3500,"maxRetries":5}),
        )
        .await;
        f.prompt().await;
        let (mut socket, _) = f.request().await;
        socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
        if published {
            socket
                .write_all(b"data: {\"choices\":[{\"delta\":{\"content\":\"visible\"}}]}\n\n")
                .await
                .unwrap();
            f.wait_kind("message_update").await;
        } else {
            socket.write_all(b": heartbeat\n\n").await.unwrap();
            f.wait_kind("retry_scheduled").await;
            let (retry, _) = f.request().await;
            socket = retry;
            socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
            socket.write_all(b": heartbeat\n\n").await.unwrap();
        }
        let end = f.settled("failed").await;
        assert_eq!(end["failure"]["kind"], "timeout");
        assert_eq!(
            f.events
                .iter()
                .filter(|e| e["type"] == "retry_scheduled")
                .count(),
            usize::from(!published)
        );
        assert!(timeout(Duration::from_millis(100), f.listener.accept())
            .await
            .is_err());
        drop(socket);
        f.stop().await;
    }
}

#[tokio::test]
async fn responses_argument_limit_covers_final_replacements_and_custom_input() {
    let api = Protocol::Responses;
    for frame in [
        json!({"type":"response.function_call_arguments.done","name":"lookup","output_index":0,
            "arguments":json!({"text":"x".repeat(4 * 1024 * 1024)}).to_string()}),
        json!({"type":"response.completed","response":{"status":"completed","output":[
            {"id":"fc_big","arguments":"x".repeat(4 * 1024 * 1024 + 1)}]}}),
        json!({"type":"response.output_item.done","output_index":0,
            "item":{"type":"custom_tool_call","name":"lookup","id":"fc_big","call_id":"big",
                "input":"\"".repeat(2 * 1024 * 1024)}}),
    ] {
        let mut f = Fixture::new(api, json!({})).await;
        f.prompt().await;
        let (mut socket, _) = f.request().await;
        let serve = async {
            socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
            let _ = socket.write_all(sse(&[frame]).as_bytes()).await;
            let _ = socket.shutdown().await;
        };
        let (end, ()) = tokio::join!(f.settled("failed"), serve);
        assert_eq!(
            end["error"], "provider tool arguments exceed 4 MiB",
            "{end}"
        );
        assert!(!f
            .events
            .iter()
            .any(|e| e["type"] == "external_tool_request"));
        f.stop().await;
    }
}

#[tokio::test]
async fn gemini_inert_function_continuations_do_not_extend_semantic_idle() {
    let api = Protocol::Gemini;
    let mut f = Fixture::new(
        api,
        json!({"semanticIdleTimeoutMs":250,"streamIdleTimeoutMs":300,"timeoutMs":2000}),
    )
    .await;
    f.prompt().await;
    let (mut socket, _) = f.request().await;
    let serve = async {
        socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
        let start = gemini(
            json!({"functionCall":{"name":"lookup","id":"inert",
                "willContinue":true,"partialArgs":[{"jsonPath":"$.n","numberValue":1}]}
            }),
            false,
        );
        socket.write_all(start.as_bytes()).await.unwrap();
        let idle = gemini(json!({"functionCall":{"willContinue":true}}), false);
        for _ in 0..9 {
            sleep(Duration::from_millis(90)).await;
            if socket.write_all(idle.as_bytes()).await.is_err() {
                return;
            }
        }
        let _ = socket
            .write_all(gemini(json!({"functionCall":{"willContinue":false}}), true).as_bytes())
            .await;
        let _ = socket.shutdown().await;
    };
    let (end, ()) = tokio::join!(f.settled("failed"), serve);
    assert_eq!(
        end["error"],
        "provider stream timed out waiting for model progress"
    );
    assert!(!f
        .events
        .iter()
        .any(|e| e["type"] == "external_tool_request"));
    f.stop().await;
}

#[tokio::test]
async fn responses_repeated_tool_input_completions_do_not_extend_semantic_idle() {
    let api = Protocol::Responses;
    let mut errors = Vec::new();
    for custom in [false, true] {
        let mut fixture = Fixture::new(
            api,
            json!({"semanticIdleTimeoutMs":275,"streamIdleTimeoutMs":350,"timeoutMs":1400}),
        )
        .await;
        fixture.prompt().await;
        let (mut socket, _) = fixture.request().await;

        let serve = async {
            let (item_type, done_type, field, input) = if custom {
                (
                    "custom_tool_call",
                    "response.custom_tool_call_input.done",
                    "input",
                    "literal",
                )
            } else {
                (
                    "function_call",
                    "response.function_call_arguments.done",
                    "arguments",
                    r#"{"n":1}"#,
                )
            };
            let mut item =
                json!({"type":item_type,"name":"lookup","id":"item_1","call_id":"call_1"});
            item[field] = json!(input);
            let start = json!({"type":"response.output_item.added","output_index":0,"item":item});
            let mut done = json!({"type":done_type,"output_index":0,"item_id":"item_1"});
            done[field] = json!(input);

            socket.write_all(SSE_HEADER.as_bytes()).await.unwrap();
            socket.write_all(sse(&[start]).as_bytes()).await.unwrap();
            for seq in 1.. {
                if custom {
                    // A provider can repeat a snapshot with a new wire sequence.
                    done["sequence_number"] = json!(seq);
                }
                if socket
                    .write_all(sse(std::slice::from_ref(&done)).as_bytes())
                    .await
                    .is_err()
                {
                    return;
                }
                sleep(Duration::from_millis(70)).await;
            }
        };
        let end = tokio::select! {
            end = fixture.settled("failed") => end,
            () = serve => fixture.settled("failed").await,
        };
        assert_eq!(end["failure"]["kind"], "timeout", "{end}");
        errors.push(end["error"].clone());
        assert!(!fixture
            .events
            .iter()
            .any(|e| e["type"] == "external_tool_request"));
        fixture.stop().await;
    }
    assert_eq!(
        errors,
        vec![json!("provider stream timed out waiting for model progress"); 2]
    );
}
