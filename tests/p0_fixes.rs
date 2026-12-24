// SPDX-License-Identifier: Apache-2.0
//! Regression tests for P0 runtime fixes and RPC recovery improvements.
use serde_json::{json, Value};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    time::timeout,
};

const KEY: &str = "p0-isolated-fixture-token";
const WAIT: Duration = Duration::from_secs(10);
const START: Duration = Duration::from_secs(60);

struct Peer {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    seen: Vec<Value>,
}

impl Peer {
    async fn spawn(root: &Fixture, auth: bool) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-runtime"));
        cmd.current_dir(root.root.path().join("cwd"))
            .env("HOME", root.root.path().join("user"))
            .args(["--mode", "rpc", "--host-config"])
            .arg(root.path());
        if auth {
            cmd.arg("--rpc-startup-credential");
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut peer = Self {
            child,
            lines,
            seen: vec![],
        };
        if auth {
            peer.wait("startup_credential_request").await;
            let input = peer.child.stdin.as_mut().unwrap();
            input
                .write_all(&(KEY.len() as u32).to_be_bytes())
                .await
                .unwrap();
            input.write_all(KEY.as_bytes()).await.unwrap();
            input.flush().await.unwrap();
        }
        peer.wait("ready").await;
        peer
    }

    fn ready(&self) -> &Value {
        self.seen.iter().find(|e| e["type"] == "ready").unwrap()
    }

    async fn wait(&mut self, kind: &str) -> Value {
        let read = async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                assert!(!line.contains(KEY), "credential leaked: {line}");
                let event: Value = serde_json::from_str(&line).unwrap();
                self.seen.push(event.clone());
                if event["type"] == kind {
                    return Some(event);
                }
            }
            None
        };
        let limit = if matches!(kind, "ready" | "startup_credential_request") {
            START
        } else {
            WAIT
        };
        match timeout(limit, read).await {
            Ok(Some(event)) => event,
            Ok(None) => panic!("stdout closed before {kind}: {:?}", self.seen),
            Err(_) => panic!("no {kind} within {limit:?}: {:?}", self.seen),
        }
    }

    async fn command(&mut self, mut msg: Value) -> Value {
        msg["id"] = json!(self.seen.len() + 1);
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
        let reply = self.wait("response").await;
        assert_eq!(reply["id"], msg["id"]);
        reply
    }

    async fn ok(&mut self, msg: Value) -> Value {
        let reply = self.command(msg).await;
        assert_eq!(reply["success"], true, "{reply}");
        reply["data"].clone()
    }

    async fn register(&mut self) {
        self.ok(json!({
            "type": "configure_external_tools",
            "tools": [{
                "name": "apply",
                "description": "host action",
                "inputSchema": {
                    "type": "object",
                    "properties": {"n": {"type": "integer"}},
                    "required": ["n"]
                }
            }]
        }))
        .await;
    }

    async fn prompt(&mut self, text: &str) {
        self.ok(json!({"type": "prompt", "message": text})).await;
    }

    async fn stop(&mut self) {
        self.ok(json!({"type": "stop"})).await;
        let status = timeout(WAIT, self.child.wait()).await.unwrap().unwrap();
        assert!(status.success());
    }
}

struct Fixture {
    root: tempfile::TempDir,
    listener: TcpListener,
    config: Value,
}

impl Fixture {
    async fn new(api: &str, provider: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("cwd")).unwrap();
        std::fs::create_dir(root.path().join("user")).unwrap();
        let base_url = match api {
            "anthropic-messages" => format!("http://{}", listener.local_addr().unwrap()),
            "google-generative-ai" => format!("http://{}/v1beta", listener.local_addr().unwrap()),
            _ => format!("http://{}/v1", listener.local_addr().unwrap()),
        };
        let config = json!({
            "api": api,
            "provider": provider,
            "local": true,
            "baseUrl": base_url,
            "model": "fixture",
            "sessionDir": root.path().join("state"),
            "sessionId": "p0",
            "contextWindow": 32000,
            "maxTokens": 2048,
            "systemPrompt": "fixture-instructions"
        });
        Self {
            root,
            listener,
            config,
        }
    }

    fn path(&self) -> PathBuf {
        let p = self.root.path().join("config.json");
        std::fs::write(&p, self.config.to_string()).unwrap();
        p
    }

    async fn request(&self) -> (TcpStream, String, Value) {
        let (socket, _) = timeout(WAIT, self.listener.accept())
            .await
            .expect("provider request")
            .unwrap();
        let mut reader = BufReader::new(socket);
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            headers += &line;
        }
        let length: usize = headers
            .lines()
            .filter_map(|s| s.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .unwrap()
            .1
            .trim()
            .parse()
            .unwrap();
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        (
            reader.into_inner(),
            headers,
            serde_json::from_slice(&body).unwrap(),
        )
    }
}

async fn respond_with_headers(
    mut socket: TcpStream,
    status: u16,
    content_type: &str,
    extra_headers: &[(&str, &str)],
    body: &str,
) {
    let mut head = format!(
        "HTTP/1.1 {status} response\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

async fn reply(socket: TcpStream, status: u16, body: &str) {
    respond_with_headers(socket, status, "text/event-stream", &[], body).await;
}

fn sse(frames: &[Value]) -> String {
    frames
        .iter()
        .map(|v| format!("event: {}\ndata: {v}\n\n", v["type"].as_str().unwrap()))
        .collect()
}

fn chunk(delta: Value, reason: Value) -> Value {
    json!({"choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
}

fn chat_tool_call(id: &str, n: i64) -> Value {
    chunk(
        json!({"role":"assistant","tool_calls":[{
            "index":0,"type":"function","id":id,"function":{"name":"apply","arguments":format!(r#"{{"n":{n}}}"#)}
        }]}),
        json!("tool_calls"),
    )
}

async fn chat(socket: TcpStream, frames: Vec<Value>) {
    let mut data = frames
        .iter()
        .map(|v| format!("data: {v}\n\n"))
        .collect::<String>();
    data += "data: [DONE]\n\n";
    reply(socket, 200, &data).await;
}

async fn chat_finish(socket: TcpStream, answer: &str) {
    chat(
        socket,
        vec![chunk(json!({"content": answer}), json!("stop"))],
    )
    .await;
}

async fn gemini_stream(socket: TcpStream, frames: &[Value]) {
    let body: String = frames.iter().map(|f| format!("data: {f}\n\n")).collect();
    reply(socket, 200, &body).await;
}

// ---------------------------------------------------------------------------
// 1. Anthropic / non-total_tokens tokenLimit bug
// ---------------------------------------------------------------------------

#[tokio::test]
async fn anthropic_token_limit_derives_total_with_cache_and_enforces_cap() {
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    f.config["tokenLimit"] = json!(100);
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("run two tool steps").await;

    // Request 1: Anthropic Messages omits `total_tokens`; derived = 10 + 15 + 30 + 5 = 60 (< 100).
    let (sock, _, _) = f.request().await;
    reply(
        sock,
        200,
        &sse(&[
            json!({"type":"message_start","message":{"id":"m1","role":"assistant","type":"message","content":[],
                "usage":{"input_tokens":10,"output_tokens":0,"cache_read_input_tokens":30,"cache_creation_input_tokens":5}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu1","name":"apply","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":r#"{"n":1}"#}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":15}}),
            json!({"type":"message_stop"}),
        ]),
    )
    .await;

    let req1 = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req1["requestId"],
        "result": {"content": [{"type": "text", "text": "step 1 done"}]}
    }))
    .await;

    // Request 2 MUST succeed (not fail with "unreported total").
    // Derived = 20 + 10 + 20 = 50 -> cumulative = 110 >= 100.
    let (sock2, _, _) = f.request().await;
    reply(
        sock2,
        200,
        &sse(&[
            json!({"type":"message_start","message":{"id":"m2","role":"assistant","type":"message","content":[],
                "usage":{"input_tokens":20,"output_tokens":0,"cache_read_input_tokens":20}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu2","name":"apply","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":r#"{"n":2}"#}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":10}}),
            json!({"type":"message_stop"}),
        ]),
    )
    .await;

    let req2 = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req2["requestId"],
        "result": {"content": [{"type": "text", "text": "step 2 done"}]}
    }))
    .await;

    // Request 3 must be blocked because cumulative derived total (110) >= tokenLimit (100).
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed", "{settled}");
    assert!(
        settled["error"]
            .as_str()
            .unwrap()
            .contains("turn token limit reached"),
        "{settled}"
    );
    let turn_usage = p.seen.iter().find(|e| e["type"] == "turn_usage").unwrap();
    assert_eq!(turn_usage["usage"]["totalTokens"]["known"], 110);
    assert_eq!(turn_usage["usage"]["totalTokens"]["unknownRequests"], 0);
    assert!(timeout(Duration::from_millis(150), f.listener.accept())
        .await
        .is_err());
    p.stop().await;
}

#[tokio::test]
async fn local_openai_omitting_total_tokens_and_incomplete_usage_fail_closed() {
    // Part A: Local OpenAI endpoint omits total_tokens; subsets are not double-counted.
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["tokenLimit"] = json!(100);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("step").await;
    let (sock, _, _) = f.request().await;
    chat(
        sock,
        vec![
            chat_tool_call("c1", 1),
            json!({
                "choices": [],
                "usage": {
                    "prompt_tokens": 40,
                    "completion_tokens": 20,
                    "prompt_tokens_details": {"cached_tokens": 15},
                    "completion_tokens_details": {"reasoning_tokens": 10}
                }
            }),
        ],
    )
    .await;
    let req = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req["requestId"],
        "result": {"content": [{"type": "text", "text": "ok"}]}
    }))
    .await;
    // 2nd request must proceed (40 + 20 = 60 < 100, NOT 85 or unreported).
    let (sock2, _, _) = f.request().await;
    chat_finish(sock2, "done").await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let u1 = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert_eq!(u1["usage"]["totalTokens"], 60);
    p.stop().await;

    // Part B: Missing output_tokens still fails closed with unreported total.
    f.config["sessionId"] = json!("p0-incomplete");
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("incomplete").await;
    let (sock, _, _) = f.request().await;
    chat(
        sock,
        vec![
            chat_tool_call("c2", 2),
            json!({"choices": [], "usage": {"prompt_tokens": 40}}),
        ],
    )
    .await;
    let req = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req["requestId"],
        "result": {"content": [{"type": "text", "text": "ok"}]}
    }))
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed", "{settled}");
    assert!(
        settled["error"]
            .as_str()
            .unwrap()
            .contains("unreported total"),
        "{settled}"
    );
    p.stop().await;
}

// ---------------------------------------------------------------------------
// 2. Gemini + tool-result image poisoning & same-model modality downgrade
// ---------------------------------------------------------------------------

#[tokio::test]
async fn gemini_allows_user_images_but_rejects_tool_result_images_without_poisoning() {
    let mut f = Fixture::new("google-generative-ai", "google").await;
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;

    // User prompt with PNG image is accepted and forwarded to Gemini as inlineData.
    p.ok(json!({
        "type": "prompt",
        "content": [
            {"type": "text", "text": "inspect chart"},
            {"type": "image", "data": "AA==", "mimeType": "image/png"}
        ]
    }))
    .await;
    let (sock, _, body) = f.request().await;
    assert!(
        body.to_string().contains(r#""inlineData""#) && body.to_string().contains(r#""AA==""#),
        "{body}"
    );
    gemini_stream(
        sock,
        &[json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"functionCall": {"id": "g1", "name": "apply", "args": {"n": 3}}}]},
                "finishReason": "STOP"
            }]
        })],
    )
    .await;

    let call = p.wait("external_tool_request").await;
    // Tool result carrying an image MUST be rejected before committing to SQLite.
    let bad = p
        .command(json!({
            "type": "external_tool_response",
            "requestId": call["requestId"],
            "result": {"content": [{"type": "image", "data": "AQ==", "mimeType": "image/png"}]}
        }))
        .await;
    assert_eq!(bad["success"], false, "{bad}");
    assert!(
        bad["error"]
            .as_str()
            .unwrap()
            .contains("google-generative-ai"),
        "{bad}"
    );

    // Waiter stays open so host can submit text fallback without poisoning session.
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": call["requestId"],
        "result": {"content": [{"type": "text", "text": "image read unsupported in tool result"}]}
    }))
    .await;
    let (sock2, _, body2) = f.request().await;
    assert!(
        body2
            .to_string()
            .contains("image read unsupported in tool result"),
        "{body2}"
    );
    gemini_stream(
        sock2,
        &[json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": "handled cleanly"}]},
                "finishReason": "STOP"
            }]
        })],
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");

    // Also verify resolve_external_tool rejects image tool results on Gemini.
    p.prompt("second call").await;
    let (sock3, _, _) = f.request().await;
    gemini_stream(
        sock3,
        &[json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"functionCall": {"id": "g2", "name": "apply", "args": {"n": 4}}}]},
                "finishReason": "STOP"
            }]
        })],
    )
    .await;
    let call2 = p.wait("external_tool_request").await;
    p.child.kill().await.unwrap();

    let mut p = Peer::spawn(&f, true).await;
    let bad_resolve = p
        .command(json!({
            "type": "resolve_external_tool",
            "operationId": call2["operationId"],
            "toolName": call2["toolName"],
            "argumentsSha256": call2["argumentsSha256"],
            "status": "completed",
            "result": {"content": [{"type": "image", "data": "AQ==", "mimeType": "image/png"}]}
        }))
        .await;
    assert_eq!(bad_resolve["success"], false, "{bad_resolve}");
    assert!(
        bad_resolve["error"]
            .as_str()
            .unwrap()
            .contains("google-generative-ai"),
        "{bad_resolve}"
    );
    p.ok(json!({
        "type": "resolve_external_tool",
        "operationId": call2["operationId"],
        "toolName": call2["toolName"],
        "argumentsSha256": call2["argumentsSha256"],
        "status": "completed",
        "result": {"content": [{"type": "text", "text": "recovered text"}]}
    }))
    .await;
    p.ok(json!({"type": "resume_pending"})).await;
    let (sock4, _, _) = f.request().await;
    gemini_stream(
        sock4,
        &[json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": "still healthy"}]},
                "finishReason": "STOP"
            }]
        })],
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn same_model_restart_with_downgraded_input_modalities_strips_tool_result_images() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.ok(json!({
        "type": "prompt",
        "content": [
            {"type": "text", "text": "see prompt"},
            {"type": "image", "data": "AA==", "mimeType": "image/png"}
        ]
    }))
    .await;
    chat(f.request().await.0, vec![chat_tool_call("c1", 1)]).await;
    let call = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": call["requestId"],
        "result": {"content": [{"type": "image", "data": "AQ==", "mimeType": "image/png"}]}
    }))
    .await;
    chat_finish(f.request().await.0, "saw both").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // Reopen SAME model (allowModelChange stays false, carried_through == 0) with text-only.
    f.config["inputModalities"] = json!(["text"]);
    let mut p = Peer::spawn(&f, false).await;
    assert_eq!(p.ready()["modelChanged"], false);
    p.prompt("follow up").await;
    let (sock, _, body) = f.request().await;
    let wire = body.to_string();
    assert!(!wire.contains("AA=="), "user image leaked: {wire}");
    assert!(!wire.contains("AQ=="), "tool-result image leaked: {wire}");
    assert_eq!(
        wire.matches("image omitted").count(),
        2,
        "expected both user and tool-result images omitted: {wire}"
    );
    chat_finish(sock, "ok").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

// ---------------------------------------------------------------------------
// 3. Base64 image token-estimation blowup & compaction safety
// ---------------------------------------------------------------------------

#[tokio::test]
async fn large_base64_images_do_not_overflow_and_compaction_omits_base64_payloads() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["contextWindow"] = json!(10_000);
    f.config["maxTokens"] = json!(1_000);
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;

    // 160 KiB base64 string (~120 KiB binary): old byte/4 estimator gave ~40k tokens (> 9k window!).
    let large_b64 = "AAAA".repeat(40_000);
    p.ok(json!({
        "type": "prompt",
        "content": [
            {"type": "text", "text": "analyze first screenshot"},
            {"type": "image", "data": large_b64, "mimeType": "image/png"}
        ]
    }))
    .await;
    let (sock1, _, body1) = f.request().await;
    assert!(body1.to_string().contains("data:image/png;base64,AAAA"));
    chat(sock1, vec![chat_tool_call("img1", 1)]).await;

    let call = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": call["requestId"],
        "result": {
            "content": [
                {"type": "text", "text": "tool returned screenshot"},
                {"type": "image", "data": large_b64, "mimeType": "image/webp"}
            ]
        }
    }))
    .await;
    let (sock2, _, body2) = f.request().await;
    assert!(body2.to_string().contains("data:image/webp;base64,AAAA"));
    chat_finish(sock2, "analysis complete").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(
        !p.seen.iter().any(|e| e["type"] == "compaction_start"),
        "large images must not trigger false proactive compaction"
    );

    // Add a latest prompt so the image tool group is compactable, then compact manually.
    p.prompt("next question").await;
    chat_finish(f.request().await.0, "answering next").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");

    p.ok(json!({"type": "compact"})).await;
    let (summary_sock, _, summary_body) = f.request().await;
    let summary_wire = summary_body.to_string();
    assert!(
        summary_wire.contains("[image (image/webp) omitted from compaction summary]"),
        "{summary_wire}"
    );
    assert!(
        !summary_wire.contains("AAAAAAAAAAAAAAAA"),
        "base64 payload leaked into compaction summary request"
    );
    chat_finish(summary_sock, "User analyzed a screenshot via apply tool.").await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    p.stop().await;
}

// ---------------------------------------------------------------------------
// 4. Image MIME allowlist
// ---------------------------------------------------------------------------

#[tokio::test]
async fn image_mime_allowlist_accepts_supported_types_and_rejects_disallowed_ones() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;

    for bad_mime in [
        "image/svg+xml",
        "image/tiff",
        "image/bmp",
        "IMAGE/PNG",
        "image/",
    ] {
        let res = p
            .command(json!({
                "type": "prompt",
                "content": [{"type": "image", "data": "AA==", "mimeType": bad_mime}]
            }))
            .await;
        assert_eq!(res["success"], false, "should reject {bad_mime}: {res}");
    }
    let empty_data = p
        .command(json!({
            "type": "prompt",
            "content": [{"type": "image", "data": "", "mimeType": "image/png"}]
        }))
        .await;
    assert_eq!(empty_data["success"], false, "{empty_data}");

    // All 4 provider-supported MIME types succeed in prompt and tool result.
    p.ok(json!({
        "type": "prompt",
        "content": [
            {"type": "image", "data": "AA==", "mimeType": "image/png"},
            {"type": "image", "data": "AA==", "mimeType": "image/jpeg"},
            {"type": "image", "data": "AA==", "mimeType": "image/gif"},
            {"type": "image", "data": "AA==", "mimeType": "image/webp"}
        ]
    }))
    .await;
    chat(f.request().await.0, vec![chat_tool_call("m1", 1)]).await;
    let call = p.wait("external_tool_request").await;
    for bad_mime in ["image/svg+xml", "image/tiff"] {
        let bad = p
            .command(json!({
                "type": "external_tool_response",
                "requestId": call["requestId"],
                "result": {"content": [{"type": "image", "data": "AA==", "mimeType": bad_mime}]}
            }))
            .await;
        assert_eq!(
            bad["success"], false,
            "tool result should reject {bad_mime}: {bad}"
        );
    }
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": call["requestId"],
        "result": {"content": [{"type": "image", "data": "AQ==", "mimeType": "image/jpeg"}]}
    }))
    .await;
    chat_finish(f.request().await.0, "all four valid").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

// ---------------------------------------------------------------------------
// 5. Clean discard_turn RPC command
// ---------------------------------------------------------------------------

#[tokio::test]
async fn discard_turn_cleans_interrupted_ops_without_dispatch_or_http_and_unblocks_session() {
    let mut f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;

    // Advertised in ready.supportedCommands.
    let commands = p.ready()["supportedCommands"].as_array().unwrap();
    assert!(commands.iter().any(|c| c == "discard_turn"), "{commands:?}");

    // Idempotent when already idle with no interrupted turn.
    let noop = p.ok(json!({"type": "discard_turn"})).await;
    assert_eq!(
        noop,
        json!({"discarded": false, "turnId": null, "discardedOperations": []})
    );

    p.register().await;
    p.prompt("two sequential tools").await;
    // Two sequential calls: first gets dispatched, second stays undispatched when process dies.
    chat(
        f.request().await.0,
        vec![chunk(
            json!({"role":"assistant","tool_calls":[
                {"index":0,"type":"function","id":"call_1","function":{"name":"apply","arguments":r#"{"n":1}"#}},
                {"index":1,"type":"function","id":"call_2","function":{"name":"apply","arguments":r#"{"n":2}"#}}
            ]}),
            json!("tool_calls"),
        )],
    )
    .await;
    let op1 = p.wait("external_tool_request").await;

    // Refused while a run is active.
    let busy = p.command(json!({"type": "discard_turn"})).await;
    assert_eq!(busy["success"], false, "{busy}");
    assert!(
        busy["error"].as_str().unwrap().contains("during a run"),
        "{busy}"
    );

    // Kill process mid-tool-execution.
    p.child.kill().await.unwrap();

    // Restart WITHOUT registering any tools.
    let mut p = Peer::spawn(&f, false).await;
    assert_eq!(p.ready()["pendingResume"], true);
    let pending = p.ready()["pendingOperations"].as_array().unwrap().clone();
    assert_eq!(pending.len(), 2, "{pending:?}");
    let state_before = p.ok(json!({"type": "get_state"})).await;
    let interrupted_turn = state_before["turnId"].as_str().unwrap().to_owned();

    // Mismatched turnId guard fails closed.
    let wrong = p
        .command(json!({"type": "discard_turn", "turnId": "wrong-turn-id"}))
        .await;
    assert_eq!(wrong["success"], false, "{wrong}");

    // Discard with matching turnId cleanly closes both ops without tool dispatch or HTTP.
    let discarded = p
        .ok(json!({"type": "discard_turn", "turnId": interrupted_turn}))
        .await;
    assert_eq!(discarded["discarded"], true, "{discarded}");
    assert_eq!(discarded["turnId"], interrupted_turn);
    let ops = discarded["discardedOperations"].as_array().unwrap();
    assert_eq!(ops.len(), 2, "{ops:?}");
    assert_eq!(ops[0]["operationId"], op1["operationId"]);
    assert_eq!(ops[0]["toolCallId"], "call_1");
    assert_eq!(ops[0]["toolName"], "apply");
    assert_eq!(ops[0]["dispatched"], true);
    assert_eq!(ops[1]["toolCallId"], "call_2");
    assert_eq!(ops[1]["dispatched"], false);

    // Zero tool dispatches and zero LLM HTTP requests occurred.
    assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
    assert!(timeout(Duration::from_millis(150), f.listener.accept())
        .await
        .is_err());

    // State is completely clean and idempotent.
    let state_after = p.ok(json!({"type": "get_state"})).await;
    assert_eq!(state_after["running"], false);
    assert_eq!(state_after["turnId"], Value::Null);
    assert_eq!(state_after["pendingOperations"], json!([]));
    assert_eq!(
        p.ok(json!({"type": "resume_pending"})).await,
        json!({"resumed": false})
    );
    assert_eq!(
        p.ok(json!({"type": "discard_turn"})).await,
        json!({"discarded": false, "turnId": null, "discardedOperations": []})
    );

    // Journal contains explicit error tool results distinguishing dispatched vs undispatched.
    let messages = p.ok(json!({"type": "get_messages"})).await["messages"].clone();
    let tr1 = &messages[2];
    let tr2 = &messages[3];
    assert_eq!(tr1["role"], "toolResult");
    assert_eq!(tr1["isError"], true);
    assert!(tr1["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("outcome is unknown"));
    assert_eq!(tr2["role"], "toolResult");
    assert_eq!(tr2["isError"], true);
    assert!(tr2["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("was not executed"));

    // Subsequent prompt succeeds with clean history.
    p.prompt("continue fresh").await;
    let (sock, _, body) = f.request().await;
    let wire = body.to_string();
    assert!(wire.contains("outcome is unknown"), "{wire}");
    assert!(wire.contains("was not executed"), "{wire}");
    assert!(wire.contains("continue fresh"), "{wire}");
    chat_finish(sock, "fresh reply").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // allowModelChange also works after discard_turn.
    f.config["model"] = json!("new-model");
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    assert_eq!(p.ready()["modelChanged"], true);
    p.stop().await;
}

// ---------------------------------------------------------------------------
// 6. Retry-After / retry-after-ms headers & retry_scheduled wire alignment
// ---------------------------------------------------------------------------

#[tokio::test]
async fn retry_after_headers_honored_and_retry_scheduled_emits_max_retries_and_sanitized_error() {
    // Part A: retry-after-ms on OpenAI + wire-aligned retry_scheduled fields.
    let mut f = Fixture::new("openai-completions", "openai").await;
    f.config["maxRetries"] = json!(2);
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("retry with ms").await;

    let (sock1, _, _) = f.request().await;
    respond_with_headers(
        sock1,
        429,
        "application/json",
        &[("retry-after-ms", "120")],
        r#"{"error":{"code":"rate_limit_exceeded","message":"raw-provider-prose http://internal.local/secret"}}"#,
    )
    .await;
    let scheduled = p.wait("retry_scheduled").await;
    assert_eq!(scheduled["attempt"], 1, "{scheduled}");
    assert_eq!(scheduled["maxRetries"], 2, "{scheduled}");
    assert_eq!(scheduled["delayMs"], 120, "{scheduled}");
    let err_text = scheduled["error"].as_str().unwrap();
    assert!(
        err_text.contains("429") && err_text.contains("rate_limit_exceeded"),
        "{scheduled}"
    );
    assert!(
        !err_text.contains("raw-provider-prose") && !err_text.contains("internal.local"),
        "{scheduled}"
    );
    // Deserializes cleanly as wire::RemoteEvent::RetryScheduled.
    let parsed: pi_runtime::wire::RemoteEvent = serde_json::from_value(scheduled.clone()).unwrap();
    assert_eq!(parsed.type_tag(), "retry_scheduled");

    let (sock2, _, _) = f.request().await;
    chat_finish(sock2, "recovered after 120ms").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");

    // Part B: Retry-After exceeding 60s cap fails closed immediately without retrying.
    p.prompt("too long retry").await;
    let (sock3, _, _) = f.request().await;
    respond_with_headers(
        sock3,
        429,
        "application/json",
        &[("Retry-After", "120")],
        r#"{"error":{"code":"rate_limit_exceeded"}}"#,
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed", "{settled}");
    assert_eq!(settled["failure"]["kind"], "rate_limit", "{settled}");
    assert!(
        settled["error"].as_str().unwrap().contains("120s"),
        "{settled}"
    );
    assert_eq!(
        p.seen
            .iter()
            .filter(|e| e["type"] == "retry_scheduled")
            .count(),
        1,
        "must not schedule a retry when Retry-After exceeds 60s cap"
    );

    // Part C: 429 insufficient_quota with Retry-After still classifies as non-retryable quota.
    p.prompt("quota not retried").await;
    let (sock4, _, _) = f.request().await;
    respond_with_headers(
        sock4,
        429,
        "application/json",
        &[("Retry-After", "1")],
        r#"{"error":{"code":"insufficient_quota"}}"#,
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed", "{settled}");
    assert_eq!(settled["failure"]["kind"], "quota", "{settled}");
    assert_eq!(settled["failure"]["retryable"], false, "{settled}");
    p.stop().await;

    // Part D: Retry-After seconds also works on Gemini (end-to-end through exchange.failed).
    let mut gf = Fixture::new("google-generative-ai", "google").await;
    gf.config["maxRetries"] = json!(1);
    let mut gp = Peer::spawn(&gf, true).await;
    gp.prompt("gemini retry").await;
    let (gs1, _, _) = gf.request().await;
    respond_with_headers(
        gs1,
        503,
        "application/json",
        &[("Retry-After", "0.15")],
        r#"{"error":{"status":"UNAVAILABLE","message":"busy"}}"#,
    )
    .await;
    let g_sched = gp.wait("retry_scheduled").await;
    assert_eq!(g_sched["attempt"], 1, "{g_sched}");
    assert_eq!(g_sched["maxRetries"], 1, "{g_sched}");
    assert_eq!(g_sched["delayMs"], 150, "{g_sched}");
    assert!(
        g_sched["error"].as_str().unwrap().contains("503"),
        "{g_sched}"
    );
    let (gs2, _, _) = gf.request().await;
    gemini_stream(
        gs2,
        &[json!({
            "candidates": [{
                "content": {"role": "model", "parts": [{"text": "gemini recovered"}]},
                "finishReason": "STOP"
            }]
        })],
    )
    .await;
    assert_eq!(gp.wait("agent_settled").await["outcome"], "completed");
    gp.stop().await;
}

#[tokio::test]
async fn prompt_request_id_deduplicates_across_restarts_and_fails_closed_on_conflict() {
    let f = Fixture::new("openai-completions", "openai").await;
    let mut p = Peer::spawn(&f, true).await;
    assert_eq!(p.ready()["promptRequestId"], true);

    // Invalid requestId fails closed.
    let bad = p
        .command(json!({"type": "prompt", "requestId": "   ", "message": "hi"}))
        .await;
    assert_eq!(bad["success"], false, "{bad}");

    // First submission with requestId runs normally and settles.
    let first = p
        .ok(json!({"type": "prompt", "requestId": "req-1", "message": "hello once"}))
        .await;
    let turn_id = first["turnId"].as_str().unwrap().to_owned();
    assert_eq!(first["accepted"], true);
    let (sock, _, _) = f.request().await;
    let done = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        chunk(json!({"content": "answered once"}), json!("stop"))
    );
    reply(sock, 200, &done).await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed");
    assert_eq!(settled["turnId"], turn_id);

    // Same requestId + same content in same process replays settled result with zero new model calls.
    let dup_same = p
        .ok(json!({"type": "prompt", "requestId": "req-1", "message": "hello once"}))
        .await;
    assert_eq!(dup_same["duplicate"], true, "{dup_same}");
    assert_eq!(dup_same["turnId"], turn_id);
    assert_eq!(dup_same["settled"]["outcome"], "completed");

    // Same requestId + different content fails closed.
    let conflict = p
        .command(json!({"type": "prompt", "requestId": "req-1", "message": "different text"}))
        .await;
    assert_eq!(conflict["success"], false, "{conflict}");
    assert!(conflict["error"].as_str().unwrap().contains("different"));
    p.stop().await;

    // After restart, same requestId still returns settled outcome with zero model requests.
    let mut p = Peer::spawn(&f, true).await;
    let dup_restart = p
        .ok(json!({"type": "prompt", "requestId": "req-1", "message": "hello once"}))
        .await;
    assert_eq!(dup_restart["duplicate"], true, "{dup_restart}");
    assert_eq!(dup_restart["turnId"], turn_id);
    assert_eq!(dup_restart["settled"]["outcome"], "completed");

    // Crash mid-turn after tool dispatch: replaying the unfinished requestId fails closed
    // until resolved/discarded, and after discard_turn replays as settled("discarded").
    p.register().await;
    let second = p
        .ok(json!({"type": "prompt", "requestId": "req-2", "message": "run tool"}))
        .await;
    let turn2 = second["turnId"].as_str().unwrap().to_owned();
    let (sock2, _, _) = f.request().await;
    let tool_body = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        chat_tool_call("call-idem-1", 42)
    );
    reply(sock2, 200, &tool_body).await;
    p.wait("external_tool_request").await;
    p.child.kill().await.unwrap();
    let _ = p.child.wait().await;

    let mut p = Peer::spawn(&f, true).await;
    let unfinished = p
        .command(json!({"type": "prompt", "requestId": "req-2", "message": "run tool"}))
        .await;
    assert_eq!(unfinished["success"], false, "{unfinished}");
    assert!(
        unfinished["error"]
            .as_str()
            .unwrap()
            .contains("resume_pending"),
        "{unfinished}"
    );
    let discarded = p.ok(json!({"type": "discard_turn", "turnId": turn2})).await;
    assert_eq!(discarded["discarded"], true, "{discarded}");

    let after_discard = p
        .ok(json!({"type": "prompt", "requestId": "req-2", "message": "run tool"}))
        .await;
    assert_eq!(after_discard["duplicate"], true, "{after_discard}");
    assert_eq!(after_discard["turnId"], turn2);
    assert_eq!(after_discard["settled"]["outcome"], "discarded");

    // Confirm no extra HTTP connection was attempted during duplicate replays.
    assert!(
        timeout(Duration::from_millis(100), f.listener.accept())
            .await
            .is_err(),
        "duplicate prompt replays must not call the model"
    );
    p.stop().await;
}
