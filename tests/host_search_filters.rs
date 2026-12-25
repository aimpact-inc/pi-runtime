// SPDX-License-Identifier: Apache-2.0
//! Loopback RPC tests verifying host search exposes, validates, and forwards filter parameters.
use serde_json::{json, Value};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(10);
const START: Duration = Duration::from_secs(60);

struct Peer {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    seen: Vec<Value>,
}

impl Peer {
    async fn spawn(fixture: &Fixture) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-runtime"));
        cmd.current_dir(fixture.root.path().join("cwd"))
            .env("HOME", fixture.root.path().join("user"))
            .args(["--mode", "rpc", "--host-config"])
            .arg(fixture.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd.spawn().unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut peer = Self {
            child,
            lines,
            seen: Vec::new(),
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

    async fn prompt(&mut self, text: &str) {
        self.ok(json!({"type":"prompt","message":text})).await;
    }

    async fn stop(&mut self) {
        self.ok(json!({"type":"stop"})).await;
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
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("cwd")).unwrap();
        std::fs::create_dir(root.path().join("user")).unwrap();
        let config = json!({
            "api": "openai-completions",
            "provider": "ollama",
            "local": true,
            "baseUrl": format!("http://{}/v1", listener.local_addr().unwrap()),
            "model": "fixture",
            "sessionDir": root.path().join("state"),
            "sessionId": "host-search-filters",
            "contextWindow": 32000,
            "maxTokens": 2048,
            "search": {
                "mode": "auto",
                "fallback": {"type": "host"},
                "maxSearches": 1
            }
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

    async fn request(&self) -> (TcpStream, Value) {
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
        (reader.into_inner(), serde_json::from_slice(&body).unwrap())
    }
}

fn chunk(delta: Value, reason: Value) -> Value {
    json!({"choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
}

async fn chat(mut socket: TcpStream, frames: Vec<Value>) {
    let mut body = frames
        .iter()
        .map(|v| format!("data: {v}\n\n"))
        .collect::<String>();
    body += "data: [DONE]\n\n";
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

async fn finish(socket: TcpStream, answer: &str) {
    chat(
        socket,
        vec![chunk(json!({"content":answer}), json!("stop"))],
    )
    .await;
}

#[tokio::test]
async fn host_search_forwards_filter_parameters_and_preserves_attribution() {
    let fixture = Fixture::new().await;
    let mut peer = Peer::spawn(&fixture).await;
    let ready = peer.seen.iter().find(|e| e["type"] == "ready").unwrap();
    assert_eq!(ready["searchRoute"]["route"], "host");

    peer.prompt("lookup rust").await;
    let (socket, body) = fixture.request().await;
    let tool = &body["tools"][0]["function"];
    assert_eq!(tool["name"], "web_search");
    assert_eq!(
        tool["parameters"],
        json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "minLength": 1, "maxLength": 10000},
                "count": {"type": "integer", "minimum": 1, "maximum": 20},
                "allowedDomains": {"type": "array", "items": {"type": "string"}, "maxItems": 20},
                "blockedDomains": {"type": "array", "items": {"type": "string"}, "maxItems": 20},
                "recencyDays": {"type": "integer", "minimum": 1, "maximum": 3650}
            },
            "required": ["query"],
            "additionalProperties": false
        })
    );

    let args = json!({
        "query": "rust 1.85 release",
        "count": 5,
        "allowedDomains": ["https://Rust-Lang.org/", "docs.rs"],
        "blockedDomains": ["spam.invalid"],
        "recencyDays": 30
    });
    chat(
        socket,
        vec![chunk(
            json!({"tool_calls":[{
                "index": 0,
                "id": "call-filter-1",
                "type": "function",
                "function": {"name": "web_search", "arguments": args.to_string()}
            }]}),
            json!("tool_calls"),
        )],
    )
    .await;

    let req = peer.wait("external_tool_request").await;
    assert_eq!(req["toolName"], "web_search");
    assert_eq!(req["search"], json!({"route": "host", "maxSearches": 1}));
    assert_eq!(req["arguments"], args);
    let started = peer
        .seen
        .iter()
        .find(|e| e["type"] == "search_started")
        .unwrap();
    assert_eq!(started["input"], args);

    peer.ok(json!({
        "type": "external_tool_response",
        "requestId": req["requestId"],
        "result": {
            "content": [],
            "structuredContent": {
                "provider": "Exa",
                "searches": 1,
                "sources": [{
                    "url": "https://blog.rust-lang.org/releases/1.85.0/",
                    "title": "Rust 1.85.0",
                    "snippet": "Release notes excerpt",
                    "publishedAt": "2025-02-20"
                }]
            }
        }
    }))
    .await;

    let (socket, followup) = fixture.request().await;
    let followup_text = followup.to_string();
    assert!(followup_text.contains("https://blog.rust-lang.org/releases/1.85.0/"));
    assert!(followup_text.contains("Release notes excerpt"));
    finish(socket, "done").await;

    let settled = peer.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    assert_eq!(settled["search"]["sourceCount"], 1);

    let sources_event = peer
        .seen
        .iter()
        .find(|e| e["type"] == "search_sources")
        .unwrap();
    let source = &sources_event["data"]["sources"][0];
    assert_eq!(source["attemptId"], req["operationId"]);
    assert_eq!(source["callId"], "call-filter-1");
    assert_eq!(source["route"], "host");
    assert_eq!(source["provenance"], "hostReceipt");
    assert_eq!(source["provider"], "Exa");
    assert_eq!(source["query"], "rust 1.85 release");
    assert_eq!(source["url"], "https://blog.rust-lang.org/releases/1.85.0/");
    assert_eq!(source["title"], "Rust 1.85.0");
    assert_eq!(source["snippet"], "Release notes excerpt");
    assert_eq!(source["publishedAt"], "2025-02-20");

    let usage = peer
        .ok(json!({"type": "get_usage", "turnId": settled["turnId"]}))
        .await;
    let activity = &usage["usage"]["searchActivity"][0];
    assert_eq!(activity["attemptId"], req["operationId"]);
    assert_eq!(activity["search"]["route"], "host");
    assert_eq!(activity["search"]["executor"], "Exa");
    assert_eq!(
        usage["usage"]["searches"],
        json!({"known": 1, "unknownRequests": 0})
    );
    peer.stop().await;
}

#[tokio::test]
async fn host_search_rejects_invalid_filter_arguments_before_dispatch() {
    let fixture = Fixture::new().await;
    let mut peer = Peer::spawn(&fixture).await;

    let too_many_domains: Vec<String> = (0..21).map(|i| format!("d{i}.example.org")).collect();
    let invalid_cases = vec![
        json!({"query": "ok", "count": 0}),
        json!({"query": "ok", "count": 21}),
        json!({"query": "ok", "count": "5"}),
        json!({"query": "ok", "recencyDays": 0}),
        json!({"query": "ok", "recencyDays": 3651}),
        json!({"query": "ok", "allowedDomains": too_many_domains}),
        json!({"query": "ok", "blockedDomains": [123]}),
        json!({"query": "ok", "unknownFilter": true}),
        json!({"count": 3}),
    ];

    peer.prompt("try invalid filters").await;
    let (socket, _) = fixture.request().await;
    let calls: Vec<Value> = invalid_cases
        .iter()
        .enumerate()
        .map(|(i, args)| {
            json!({
                "index": i,
                "id": format!("bad-{i}"),
                "type": "function",
                "function": {"name": "web_search", "arguments": args.to_string()}
            })
        })
        .collect();
    chat(
        socket,
        vec![chunk(json!({"tool_calls": calls}), json!("tool_calls"))],
    )
    .await;

    let (socket, followup) = fixture.request().await;
    let tool_messages: Vec<&Value> = followup["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "tool")
        .collect();
    assert_eq!(tool_messages.len(), invalid_cases.len(), "{followup}");
    for (i, msg) in tool_messages.iter().enumerate() {
        let content = msg["content"].as_str().unwrap_or_default();
        assert!(!content.is_empty(), "case {i} missing error text: {msg}");
    }
    finish(socket, "stopped after validation errors").await;

    let settled = peer.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    assert!(
        !peer
            .seen
            .iter()
            .any(|e| e["type"] == "external_tool_request"),
        "invalid args must never dispatch to host: {:?}",
        peer.seen
    );
    let tool_results: Vec<&Value> = peer
        .seen
        .iter()
        .filter(|e| e["type"] == "tool_execution_end")
        .collect();
    assert_eq!(tool_results.len(), invalid_cases.len());
    for ev in tool_results {
        assert_eq!(ev["isError"], true, "{ev}");
    }
    let usage = peer
        .ok(json!({"type": "get_usage", "turnId": settled["turnId"]}))
        .await;
    assert_eq!(usage["usage"]["searchDispatches"], 0);
    peer.stop().await;
}
