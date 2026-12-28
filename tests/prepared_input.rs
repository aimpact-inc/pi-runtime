// SPDX-License-Identifier: Apache-2.0
//! Loopback and offline tests for `seed_history`, `--mode prepare`, and pre-send digest checks.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fmt::Write, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(10);
const START: Duration = Duration::from_secs(60);

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

struct Peer {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    seen: Vec<Value>,
}

impl Peer {
    async fn spawn(fixture: &Fixture) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
            .current_dir(fixture.root.path().join("cwd"))
            .env("HOME", fixture.root.path().join("user"))
            .args(["--mode", "rpc", "--host-config"])
            .arg(fixture.path())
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
        peer.wait("ready").await;
        peer
    }

    async fn wait(&mut self, kind: &str) -> Value {
        let read = async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                let event: Value = serde_json::from_str(&line).unwrap();
                self.seen.push(event.clone());
                if event["type"] == kind {
                    return Some(event);
                }
            }
            None
        };
        let limit = if kind == "ready" { START } else { WAIT };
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

    async fn err(&mut self, msg: Value) -> String {
        let reply = self.command(msg).await;
        assert_eq!(reply["success"], false, "{reply}");
        reply["error"].as_str().unwrap().to_owned()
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
    async fn new(api: &str, session_id: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("cwd")).unwrap();
        std::fs::create_dir(root.path().join("user")).unwrap();
        let base_url = match api {
            "anthropic-messages" => format!("http://{}", listener.local_addr().unwrap()),
            _ => format!("http://{}/v1", listener.local_addr().unwrap()),
        };
        let config = json!({
            "api": api,
            "provider": "local",
            "local": true,
            "baseUrl": base_url,
            "model": "fixture",
            "sessionDir": root.path().join("state"),
            "sessionId": session_id,
            "contextWindow": 32000,
            "maxTokens": 2048,
            "systemPrompt": "prepared-system-prompt"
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

    async fn accept_raw(&self) -> (TcpStream, Vec<u8>) {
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
        (reader.into_inner(), body)
    }

    async fn assert_no_request(&self) {
        assert!(
            timeout(Duration::from_millis(200), self.listener.accept())
                .await
                .is_err(),
            "unexpected HTTP request received"
        );
    }
}

async fn run_prepare(fixture: &Fixture, input: &Value) -> Value {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
        .current_dir(fixture.root.path().join("cwd"))
        .env("HOME", fixture.root.path().join("user"))
        .args(["--mode", "prepare", "--host-config"])
        .arg(fixture.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(format!("{input}\n").as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    drop(stdin);
    let output = timeout(START, child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "prepare failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let line = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = line.lines().collect();
    assert_eq!(lines.len(), 1, "expected single JSON line: {line}");
    serde_json::from_str(lines[0]).unwrap()
}

async fn reply_sse(mut socket: TcpStream, body: &str) {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

fn chat_sse() -> String {
    let c1 = json!({"choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]});
    let c2 =
        json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}});
    format!("data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n")
}

fn responses_sse() -> String {
    let created = json!({
        "type": "response.created",
        "sequence_number": 0,
        "response": {"id": "resp_1", "model": "fixture", "status": "in_progress"}
    });
    let completed = json!({
        "type": "response.completed",
        "sequence_number": 1,
        "response": {
            "id": "resp_1",
            "model": "fixture",
            "status": "completed",
            "output": [{
                "type": "message",
                "id": "msg_1",
                "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "text": "ok", "annotations": []}]
            }],
            "usage": {"input_tokens": 10, "output_tokens": 2, "total_tokens": 12}
        }
    });
    format!(
        "event: response.created\ndata: {created}\n\nevent: response.completed\ndata: {completed}\n\n"
    )
}

fn anthropic_sse() -> String {
    let frames = [
        (
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": "msg_1",
                    "type": "message",
                    "role": "assistant",
                    "model": "fixture",
                    "content": [],
                    "usage": {"input_tokens": 10, "output_tokens": 0}
                }
            }),
        ),
        (
            "content_block_start",
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        ),
        (
            "content_block_delta",
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ok"}}),
        ),
        (
            "content_block_stop",
            json!({"type": "content_block_stop", "index": 0}),
        ),
        (
            "message_delta",
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}),
        ),
        ("message_stop", json!({"type": "message_stop"})),
    ];
    frames
        .iter()
        .map(|(ev, data)| format!("event: {ev}\ndata: {data}\n\n"))
        .collect()
}

fn sample_tools() -> Value {
    json!([{
        "name": "save",
        "description": "Save approved result",
        "inputSchema": {
            "type": "object",
            "properties": {"n": {"type": "integer"}},
            "required": ["n"],
            "additionalProperties": false
        }
    }])
}

fn sample_history() -> Value {
    json!([
        {"role": "user", "text": "earlier question"},
        {"role": "assistant", "text": "earlier answer"}
    ])
}

#[tokio::test]
async fn prepare_matches_first_wire_request_across_protocols_and_skips_compaction_and_persist() {
    for (api, sse) in [
        ("openai-completions", chat_sse()),
        ("openai-responses", responses_sse()),
        ("anthropic-messages", anthropic_sse()),
    ] {
        let mut f = Fixture::new(api, "prep-match").await;
        // Tiny compactAt proves pre-first-request auto-compaction is suppressed
        // when prompt carries expectedRequestBodySha256.
        f.config["compactAt"] = json!(1);
        if api != "openai-responses" {
            f.config["provider"] = json!("ollama");
            f.config["search"] =
                json!({"mode": "auto", "fallback": {"type": "host"}, "maxSearches": 1});
        }

        let input = json!({
            "tools": sample_tools(),
            "appendSystemPrompt": "append-note",
            "history": sample_history(),
            "message": "live prompt"
        });
        let prepared = run_prepare(&f, &input).await;
        assert_eq!(prepared["type"], "prepared_request", "{prepared}");
        let expected_sha = prepared["bodySha256"].as_str().unwrap().to_owned();
        let expected_bytes = prepared["bodyBytes"].as_u64().unwrap();
        assert_eq!(expected_sha.len(), 64);
        assert!(expected_sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        assert!(
            !f.root.path().join("state").exists(),
            "prepare must not persist sessionDir for {api}"
        );

        let mut p = Peer::spawn(&f).await;
        let seeded = p
            .ok(json!({"type": "seed_history", "messages": sample_history()}))
            .await;
        assert_eq!(seeded["seeded"], 2);
        p.ok(json!({
            "type": "configure_external_tools",
            "tools": sample_tools(),
            "appendSystemPrompt": "append-note"
        }))
        .await;
        p.ok(json!({
            "type": "prompt",
            "message": "live prompt",
            "expectedRequestBodySha256": expected_sha
        }))
        .await;
        let (sock, raw_body) = f.accept_raw().await;
        assert_eq!(
            sha256_hex(&raw_body),
            expected_sha,
            "digest mismatch for {api}"
        );
        assert_eq!(
            raw_body.len() as u64,
            expected_bytes,
            "byte length mismatch for {api}"
        );
        reply_sse(sock, &sse).await;
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "completed", "{api}: {settled}");
        p.stop().await;
    }
}

#[tokio::test]
async fn prepare_requires_no_api_key_network_or_session_persistence() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("cwd")).unwrap();
    std::fs::create_dir(root.path().join("user")).unwrap();
    let cfg_path = root.path().join("config.json");
    let config = json!({
        "api": "openai-responses",
        "provider": "openai",
        "local": false,
        "baseUrl": "https://api.openai.com/v1",
        "model": "gpt-4o-mini",
        "sessionDir": root.path().join("never-created"),
        "sessionId": "offline-prep",
        "contextWindow": 128000,
        "maxTokens": 1024,
        "systemPrompt": "offline"
    });
    std::fs::write(&cfg_path, config.to_string()).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
        .current_dir(root.path().join("cwd"))
        .env("HOME", root.path().join("user"))
        .args(["--mode", "prepare", "--host-config"])
        .arg(&cfg_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(br#"{"message":"hello offline"}"#)
        .await
        .unwrap();
    stdin.write_all(b"\n").await.unwrap();
    drop(stdin);
    let output = timeout(START, child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let prepared: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(prepared["type"], "prepared_request");
    assert_eq!(prepared["bodySha256"].as_str().unwrap().len(), 64);
    assert!(prepared["bodyBytes"].as_u64().unwrap() > 0);
    assert!(!root.path().join("never-created").exists());

    // Startup credential flags are rejected with --mode prepare.
    let bad = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
        .current_dir(root.path().join("cwd"))
        .env("HOME", root.path().join("user"))
        .args([
            "--mode",
            "prepare",
            "--rpc-startup-credential",
            "--host-config",
        ])
        .arg(&cfg_path)
        .output()
        .await
        .unwrap();
    assert!(!bad.status.success());
}

#[tokio::test]
async fn tampered_tools_history_or_config_abort_before_any_http_request() {
    let base_input = json!({
        "tools": sample_tools(),
        "history": sample_history(),
        "message": "check digest"
    });

    // 1. Tampered tools
    {
        let f = Fixture::new("openai-completions", "tamper-tools").await;
        let prepared = run_prepare(&f, &base_input).await;
        let expected_sha = prepared["bodySha256"].as_str().unwrap().to_owned();
        let mut p = Peer::spawn(&f).await;
        p.ok(json!({"type": "seed_history", "messages": sample_history()}))
            .await;
        p.ok(json!({
            "type": "configure_external_tools",
            "tools": [{
                "name": "tampered",
                "description": "Different tool",
                "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
            }]
        }))
        .await;
        p.ok(json!({
            "type": "prompt",
            "message": "check digest",
            "expectedRequestBodySha256": expected_sha
        }))
        .await;
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "failed", "{settled}");
        assert_eq!(settled["failure"]["kind"], "request_digest_mismatch");
        assert_eq!(settled["failure"]["retryable"], false);
        assert_eq!(settled["failure"]["expectedSha256"], expected_sha);
        assert_ne!(settled["failure"]["actualSha256"], expected_sha);
        assert!(settled["failure"]["actualBytes"].as_u64().unwrap() > 0);
        f.assert_no_request().await;
        p.stop().await;
    }

    // 2. Tampered history
    {
        let f = Fixture::new("openai-responses", "tamper-history").await;
        let prepared = run_prepare(&f, &base_input).await;
        let expected_sha = prepared["bodySha256"].as_str().unwrap().to_owned();
        let mut p = Peer::spawn(&f).await;
        p.ok(json!({
            "type": "seed_history",
            "messages": [{"role": "user", "text": "tampered history"}]
        }))
        .await;
        p.ok(json!({"type": "configure_external_tools", "tools": sample_tools()}))
            .await;
        p.ok(json!({
            "type": "prompt",
            "message": "check digest",
            "expectedRequestBodySha256": expected_sha
        }))
        .await;
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "failed", "{settled}");
        assert_eq!(settled["failure"]["kind"], "request_digest_mismatch");
        assert_eq!(settled["failure"]["retryable"], false);
        f.assert_no_request().await;
        p.stop().await;
    }

    // 3. Tampered config
    {
        let mut f = Fixture::new("anthropic-messages", "tamper-config").await;
        let prepared = run_prepare(&f, &base_input).await;
        let expected_sha = prepared["bodySha256"].as_str().unwrap().to_owned();
        f.config["systemPrompt"] = json!("tampered-system-prompt");
        let mut p = Peer::spawn(&f).await;
        p.ok(json!({"type": "seed_history", "messages": sample_history()}))
            .await;
        p.ok(json!({"type": "configure_external_tools", "tools": sample_tools()}))
            .await;
        p.ok(json!({
            "type": "prompt",
            "message": "check digest",
            "expectedRequestBodySha256": expected_sha
        }))
        .await;
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "failed", "{settled}");
        assert_eq!(settled["failure"]["kind"], "request_digest_mismatch");
        assert_eq!(settled["failure"]["retryable"], false);
        f.assert_no_request().await;
        p.stop().await;
    }
}

#[tokio::test]
async fn seed_history_rejects_non_empty_sessions_and_invalid_inputs() {
    let f = Fixture::new("openai-completions", "seed-guard").await;
    let mut p = Peer::spawn(&f).await;

    let err = p
        .err(json!({
            "type": "seed_history",
            "messages": [{"role": "system", "text": "nope"}]
        }))
        .await;
    assert!(!err.is_empty());

    let err = p
        .err(json!({
            "type": "seed_history",
            "messages": [{"role": "user", "text": "   "}]
        }))
        .await;
    assert!(!err.is_empty());

    let err = p
        .err(json!({
            "type": "seed_history",
            "messages": [{"role": "user", "text": "ok", "extra": true}]
        }))
        .await;
    assert!(!err.is_empty());

    let err = p
        .err(json!({
            "type": "prompt",
            "message": "bad digest",
            "expectedRequestBodySha256": "ABCD"
        }))
        .await;
    assert!(err.contains("expectedRequestBodySha256"), "{err}");

    let seeded = p
        .ok(json!({"type": "seed_history", "messages": sample_history()}))
        .await;
    assert_eq!(seeded["seeded"], 2);

    let err = p
        .err(json!({"type": "seed_history", "messages": sample_history()}))
        .await;
    assert!(err.contains("not empty"), "{err}");

    let messages = p.ok(json!({"type": "get_messages"})).await;
    assert_eq!(messages["messages"].as_array().unwrap().len(), 2);

    p.stop().await;
}

#[tokio::test]
async fn prepare_and_rpc_bind_the_same_constraint_snapshot() {
    let fixture = Fixture::new("openai-completions", "prepared-constraints").await;
    let snapshot = json!({"revision":1,"entries":[
        {"key":"layout","value":"cobalt"}, {"key":"currency","value":"HKD"}
    ]});
    let prepared = run_prepare(
        &fixture,
        &json!({
            "message":"live prompt", "constraintSnapshot":snapshot,
        }),
    )
    .await;
    let without = run_prepare(&fixture, &json!({"message":"live prompt"})).await;
    assert_ne!(without["bodySha256"], prepared["bodySha256"]);
    let p = &mut Peer::spawn(&fixture).await;
    let mut reordered = snapshot;
    reordered["entries"].as_array_mut().unwrap().reverse();
    p.ok(json!({
        "type":"prompt", "message":"live prompt", "constraintSnapshot":reordered,
        "expectedRequestBodySha256":prepared["bodySha256"]
    }))
    .await;
    let (socket, raw) = fixture.accept_raw().await;
    assert_eq!(sha256_hex(&raw), prepared["bodySha256"].as_str().unwrap());
    assert_eq!(raw.len() as u64, prepared["bodyBytes"].as_u64().unwrap());
    let wire = String::from_utf8(raw).unwrap();
    assert!(wire.contains("cobalt") && wire.contains("HKD"));
    reply_sse(socket, &chat_sse()).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
}

fn gemini_sse() -> String {
    let c = json!({"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],
        "usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":2,"totalTokenCount":12}});
    format!("data: {c}\n\n")
}

fn host_tool(name: &str, varies: Option<bool>) -> Value {
    let mut tool = json!({"name":name,"description":"host tool","inputSchema":{"type":"object"}});
    if let Some(varies) = varies {
        tool["variesBySession"] = json!(varies);
    }
    tool
}

/// The tool names of an encoded request, in the order the provider reads them.
fn sent_tools(api: &str, body: &Value) -> Vec<String> {
    let tools = match api {
        "google-generative-ai" => &body["tools"][0]["functionDeclarations"],
        _ => &body["tools"],
    };
    let name = |tool: &Value| match api {
        "openai-completions" => tool["function"]["name"].as_str().unwrap().to_owned(),
        _ => tool["name"].as_str().unwrap().to_owned(),
    };
    tools.as_array().unwrap().iter().map(name).collect()
}

#[tokio::test]
async fn tools_that_vary_by_session_follow_the_shared_ones_on_every_protocol() {
    // Messages requests have always had the search tool among the host's tools.
    for (api, sse) in [
        ("openai-completions", chat_sse()),
        ("openai-responses", responses_sse()),
        ("anthropic-messages", anthropic_sse()),
        ("google-generative-ai", gemini_sse()),
    ] {
        let (declared_order, undeclared_order) = if api == "anthropic-messages" {
            (
                ["apply", "web_search", "zoom", "mcp__a", "mcp__b"],
                ["apply", "mcp__a", "mcp__b", "web_search", "zoom"],
            )
        } else {
            (
                ["web_search", "apply", "zoom", "mcp__a", "mcp__b"],
                ["web_search", "apply", "mcp__a", "mcp__b", "zoom"],
            )
        };
        let mut f = Fixture::new(api, "tool-order").await;
        f.config["search"] = json!({"mode":"auto","independentReason":"notSupported",
            "fallback":{"type":"host"},"maxSearches":3});
        if api == "google-generative-ai" {
            f.config["baseUrl"] = json!(format!(
                "http://{}/v1beta",
                f.listener.local_addr().unwrap()
            ));
        }
        let mut tools = vec![
            host_tool("mcp__b", Some(true)),
            host_tool("zoom", None),
            host_tool("mcp__a", Some(true)),
            host_tool("apply", Some(false)),
        ];
        let prepared = run_prepare(&f, &json!({"message":"live prompt","tools":tools})).await;
        tools.reverse();

        // Registered in the opposite order, the request is still the prepared one.
        let mut p = Peer::spawn(&f).await;
        p.ok(json!({"type":"configure_external_tools","tools":tools}))
            .await;
        p.ok(json!({"type":"prompt","message":"live prompt",
            "expectedRequestBodySha256":prepared["bodySha256"]}))
            .await;
        let (socket, raw) = f.accept_raw().await;
        assert_eq!(sha256_hex(&raw), prepared["bodySha256"].as_str().unwrap());
        let body: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(sent_tools(api, &body), declared_order, "{api}");
        assert!(!body.to_string().contains("variesBySession"), "{api}");
        reply_sse(socket, &sse).await;
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "completed", "{api}: {settled}");

        let undeclared = ["zoom", "mcp__b", "apply", "mcp__a"].map(|name| host_tool(name, None));
        p.ok(json!({"type":"configure_external_tools","tools":undeclared}))
            .await;
        p.ok(json!({"type":"prompt","message":"again"})).await;
        let (socket, raw) = f.accept_raw().await;
        let body: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(sent_tools(api, &body), undeclared_order, "{api}");
        reply_sse(socket, &sse).await;
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
        p.stop().await;
    }
}

#[tokio::test]
async fn a_temperature_is_in_the_prepared_and_the_sent_request_on_every_protocol() {
    for (api, field, sse) in [
        ("openai-completions", "/temperature", chat_sse()),
        ("openai-responses", "/temperature", responses_sse()),
        ("anthropic-messages", "/temperature", anthropic_sse()),
        (
            "google-generative-ai",
            "/generationConfig/temperature",
            gemini_sse(),
        ),
    ] {
        let mut f = Fixture::new(api, "temperature").await;
        let input = json!({"message": "live prompt"});
        let mut digests = Vec::new();
        for temperature in [None, Some(0.0)] {
            f.config["temperature"] = json!(temperature);
            f.config["sessionId"] = json!(format!("temperature-{}", temperature.is_some()));
            let prepared = run_prepare(&f, &input).await;
            let mut p = Peer::spawn(&f).await;
            p.ok(json!({"type":"prompt","message":"live prompt",
                "expectedRequestBodySha256":prepared["bodySha256"]}))
                .await;
            let (socket, raw) = f.accept_raw().await;
            let digest = sha256_hex(&raw);
            assert_eq!(digest, prepared["bodySha256"].as_str().unwrap(), "{api}");
            let body: Value = serde_json::from_slice(&raw).unwrap();
            let sent = body.pointer(field);
            assert_eq!(sent.is_some(), temperature.is_some(), "{api}: {body}");
            assert_eq!(sent.and_then(Value::as_f64), temperature, "{api}: {body}");
            digests.push(digest);
            reply_sse(socket, &sse).await;
            assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
            p.stop().await;
        }
        assert_ne!(digests[0], digests[1], "{api}");
    }
}
