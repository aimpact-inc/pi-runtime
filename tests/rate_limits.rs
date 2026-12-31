// SPDX-License-Identifier: Apache-2.0
//! Loopback RPC tests verifying normalized, non-secret `rateLimits` snapshots on `request_usage`.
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

    async fn ok(&mut self, mut msg: Value) -> Value {
        msg["id"] = json!(self.seen.len() + 1);
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
        let reply = self.wait("response").await;
        assert_eq!(reply["id"], msg["id"]);
        assert_eq!(reply["success"], true, "{reply}");
        reply["data"].clone()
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
    async fn new(api: &str, provider: &str, session_id: &str) -> Self {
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
            "provider": provider,
            "local": true,
            "baseUrl": base_url,
            "model": "fixture",
            "sessionDir": root.path().join("state"),
            "sessionId": session_id,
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

    async fn accept(&self) -> TcpStream {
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
        reader.into_inner()
    }
}

async fn respond(
    mut socket: TcpStream,
    status: u16,
    content_type: &str,
    headers: &[(&str, &str)],
    body: &str,
) {
    let mut head = format!(
        "HTTP/1.1 {status} response\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

fn chat_sse() -> String {
    let c1 = json!({"choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]});
    let c2 =
        json!({"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":3,"total_tokens":14}});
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
            "usage": {"input_tokens": 9, "output_tokens": 4, "total_tokens": 13}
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
                    "usage": {"input_tokens": 12, "output_tokens": 0}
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
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 4}}),
        ),
        ("message_stop", json!({"type": "message_stop"})),
    ];
    frames
        .iter()
        .map(|(ev, data)| format!("event: {ev}\ndata: {data}\n\n"))
        .collect()
}

#[tokio::test]
async fn openai_chat_emits_normalized_rate_limits_without_secrets_and_omits_when_absent() {
    let f = Fixture::new("openai-completions", "local", "rl-chat").await;
    let mut p = Peer::spawn(&f).await;

    let first_turn = p.ok(json!({"type": "prompt", "message": "first"})).await["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let sock = f.accept().await;
    respond(
        sock,
        200,
        "text/event-stream",
        &[
            ("x-ratelimit-limit-requests", "100"),
            ("x-ratelimit-remaining-requests", "99"),
            ("x-ratelimit-reset-requests", "1m30s"),
            ("x-ratelimit-limit-tokens", "50000"),
            ("x-ratelimit-remaining-tokens", "49986"),
            ("x-ratelimit-reset-tokens", "7.5s"),
            ("x-ratelimit-limit", "100"),
            ("x-ratelimit-remaining", "0"),
            ("x-ratelimit-reset", "1700000000"),
            ("set-cookie", "session=secret-cookie-val"),
            ("authorization", "Bearer sk-secret-leak"),
            ("x-api-key", "key-secret-leak"),
            ("x-ratelimit-token", "secret-token-leak"),
            ("x-ratelimit-limit-input-tokens", "Bearer sk-malformed-leak"),
            ("x-ratelimit-reset-input-tokens", "not-a-reset-secret"),
        ],
        &chat_sse(),
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let usage_ev = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert_eq!(usage_ev["usage"]["totalTokens"], 14);
    assert_eq!(
        usage_ev["rateLimits"],
        json!({
            "requests": {"limit": 100, "remaining": 99, "resetAfterSeconds": 90.0},
            "tokens": {"limit": 50000, "remaining": 49986, "resetAfterSeconds": 7.5},
            "general": {"limit": 100, "remaining": 0, "resetAt": "2023-11-14T22:13:20Z"}
        })
    );
    let dumped = serde_json::to_string(&p.seen).unwrap();
    for secret in [
        "secret-cookie-val",
        "sk-secret-leak",
        "key-secret-leak",
        "secret-token-leak",
        "sk-malformed-leak",
        "not-a-reset-secret",
    ] {
        assert!(!dumped.contains(secret), "leaked {secret}");
    }

    p.seen.clear();
    let second_turn = p.ok(json!({"type": "prompt", "message": "second"})).await["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let sock2 = f.accept().await;
    respond(sock2, 200, "text/event-stream", &[], &chat_sse()).await;
    let settled2 = p.wait("agent_settled").await;
    assert_eq!(settled2["outcome"], "completed", "{settled2}");
    let usage_ev2 = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert!(usage_ev2.get("rateLimits").is_none(), "{usage_ev2}");
    assert_eq!(usage_ev2["usage"]["totalTokens"], 14);
    for turn in [&first_turn, &second_turn] {
        let ledger = p.ok(json!({"type": "get_usage", "turnId": turn})).await;
        assert_eq!(ledger["usage"]["requests"], 1);
        assert_eq!(ledger["usage"]["totalTokens"]["known"], 14);
        assert_eq!(ledger["usage"]["totalTokens"]["unknownRequests"], 0);
    }
    p.stop().await;
}

#[tokio::test]
async fn openai_responses_emits_rate_limits_on_stream_and_429_and_omits_when_absent() {
    let f = Fixture::new("openai-responses", "local", "rl-responses").await;
    let mut p = Peer::spawn(&f).await;

    p.ok(json!({"type": "prompt", "message": "ok"})).await;
    let sock = f.accept().await;
    respond(
        sock,
        200,
        "text/event-stream",
        &[
            ("x-ratelimit-limit-requests", "60"),
            ("x-ratelimit-remaining-requests", "58"),
            ("x-ratelimit-reset-requests", "250ms"),
        ],
        &responses_sse(),
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let usage_ev = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert_eq!(usage_ev["usage"]["totalTokens"], 13);
    assert_eq!(
        usage_ev["rateLimits"],
        json!({"requests": {"limit": 60, "remaining": 58, "resetAfterSeconds": 0.25}})
    );

    p.seen.clear();
    p.ok(json!({"type": "prompt", "message": "limited"})).await;
    let sock2 = f.accept().await;
    respond(
        sock2,
        429,
        "application/json",
        &[
            ("x-ratelimit-limit-requests", "60"),
            ("x-ratelimit-remaining-requests", "0"),
            ("x-ratelimit-reset-requests", "2s"),
            ("retry-after-ms", "50"),
        ],
        r#"{"error":{"code":"rate_limit_exceeded"}}"#,
    )
    .await;
    let sock2_retry = f.accept().await;
    respond(sock2_retry, 200, "text/event-stream", &[], &responses_sse()).await;
    let settled2 = p.wait("agent_settled").await;
    assert_eq!(settled2["outcome"], "completed", "{settled2}");
    let usage_events: Vec<&Value> = p
        .seen
        .iter()
        .filter(|e| e["type"] == "request_usage")
        .collect();
    assert_eq!(usage_events.len(), 2, "{usage_events:?}");
    assert_eq!(
        usage_events[0]["rateLimits"],
        json!({
            "requests": {"limit": 60, "remaining": 0, "resetAfterSeconds": 2.0},
            "retryAfterSeconds": 0.05
        })
    );
    assert!(
        usage_events[1].get("rateLimits").is_none(),
        "{}",
        usage_events[1]
    );
    assert_eq!(usage_events[1]["usage"]["totalTokens"], 13);

    p.seen.clear();
    p.ok(json!({"type": "prompt", "message": "plain"})).await;
    let sock3 = f.accept().await;
    respond(sock3, 200, "text/event-stream", &[], &responses_sse()).await;
    let settled3 = p.wait("agent_settled").await;
    assert_eq!(settled3["outcome"], "completed", "{settled3}");
    let usage_ev3 = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert!(usage_ev3.get("rateLimits").is_none(), "{usage_ev3}");
    assert_eq!(usage_ev3["usage"]["totalTokens"], 13);
    p.stop().await;
}

#[tokio::test]
async fn anthropic_messages_emits_normalized_rate_limits_and_omits_when_absent() {
    let f = Fixture::new("anthropic-messages", "local", "rl-anthropic").await;
    let mut p = Peer::spawn(&f).await;

    let first_turn = p.ok(json!({"type": "prompt", "message": "first"})).await["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let sock = f.accept().await;
    respond(
        sock,
        200,
        "text/event-stream",
        &[
            ("anthropic-ratelimit-requests-limit", "50"),
            ("anthropic-ratelimit-requests-remaining", "49"),
            ("anthropic-ratelimit-requests-reset", "2026-12-25T10:00:00Z"),
            ("anthropic-ratelimit-tokens-limit", "40000"),
            ("anthropic-ratelimit-tokens-remaining", "39984"),
            ("anthropic-ratelimit-tokens-reset", "2026-12-25T10:01:00Z"),
            ("anthropic-ratelimit-input-tokens-limit", "30000"),
            ("anthropic-ratelimit-input-tokens-remaining", "29988"),
            (
                "anthropic-ratelimit-input-tokens-reset",
                "2026-12-25T10:01:00.500Z",
            ),
            ("anthropic-ratelimit-output-tokens-limit", "10000"),
            ("anthropic-ratelimit-output-tokens-remaining", "9996"),
            (
                "anthropic-ratelimit-output-tokens-reset",
                "2026-12-25T10:01:00+00:00",
            ),
        ],
        &anthropic_sse(),
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let usage_ev = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert_eq!(usage_ev["usage"]["totalTokens"], 16);
    assert_eq!(
        usage_ev["rateLimits"],
        json!({
            "requests": {"limit": 50, "remaining": 49, "resetAt": "2026-12-25T10:00:00Z"},
            "tokens": {"limit": 40000, "remaining": 39984, "resetAt": "2026-12-25T10:01:00Z"},
            "inputTokens": {"limit": 30000, "remaining": 29988, "resetAt": "2026-12-25T10:01:00.500Z"},
            "outputTokens": {"limit": 10000, "remaining": 9996, "resetAt": "2026-12-25T10:01:00+00:00"}
        })
    );

    p.seen.clear();
    let second_turn = p.ok(json!({"type": "prompt", "message": "second"})).await["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let sock2 = f.accept().await;
    respond(sock2, 200, "text/event-stream", &[], &anthropic_sse()).await;
    let settled2 = p.wait("agent_settled").await;
    assert_eq!(settled2["outcome"], "completed", "{settled2}");
    let usage_ev2 = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert!(usage_ev2.get("rateLimits").is_none(), "{usage_ev2}");
    assert_eq!(usage_ev2["usage"]["totalTokens"], 16);
    for turn in [&first_turn, &second_turn] {
        let ledger = p.ok(json!({"type": "get_usage", "turnId": turn})).await;
        assert_eq!(ledger["usage"]["requests"], 1);
        assert_eq!(ledger["usage"]["totalTokens"]["known"], 16);
        assert_eq!(ledger["usage"]["totalTokens"]["unknownRequests"], 0);
    }
    p.stop().await;
}

/// OpenCode Go names the used-up limit in `metadata` and its reset in `Retry-After`.
#[tokio::test]
async fn a_used_up_go_limit_reports_its_window_and_reset() {
    let go = |name: &str| {
        json!({"type":"error","error":{"type":"GoUsageLimitError","message":"weekly limit"},
            "metadata":{"workspace":"wrk_private","limitName":name}})
    };
    let account = |window: &str| json!({"scope":"account","window":window});
    for (i, (api, provider, body, retry_after, limit)) in [
        (
            "openai-completions",
            "opencode-go",
            go("5 hour"),
            Some("9000"),
            account("five_hour"),
        ),
        (
            "openai-responses",
            "opencode-go",
            go("weekly"),
            Some("5400"),
            account("weekly"),
        ),
        (
            "anthropic-messages",
            "opencode-go",
            go("monthly"),
            None,
            account("monthly"),
        ),
        // A name that nobody has defined, and an account that nobody knows.
        (
            "openai-completions",
            "opencode-go",
            go("daily"),
            Some("9000"),
            Value::Null,
        ),
        (
            "openai-completions",
            "magpie",
            go("5 hour"),
            Some("9000"),
            Value::Null,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let f = Fixture::new(api, provider, &format!("go-{i}")).await;
        let mut p = Peer::spawn(&f).await;
        p.ok(json!({"type": "prompt", "message": "hi"})).await;
        let sock = f.accept().await;
        let headers: Vec<_> = retry_after
            .map(|s| ("retry-after", s))
            .into_iter()
            .collect();
        respond(sock, 429, "application/json", &headers, &body.to_string()).await;
        let mut settled = p.wait("agent_settled").await;

        let reset = settled["failure"]["limit"]
            .as_object_mut()
            .and_then(|limit| limit.remove("resetAt"));
        assert_eq!(
            reset.is_some(),
            !limit.is_null() && retry_after.is_some(),
            "{settled}"
        );
        if let Some(reset) = reset {
            let delay: u64 = retry_after.unwrap().parse().unwrap();
            let reset = reset.as_str().unwrap();
            assert_eq!((reset.len(), &reset[10..11]), (20, "T"), "{reset}");
            let part = |at: usize| reset[at..at + 2].parse::<u64>().unwrap();
            let of_day = part(11) * 3600 + part(14) * 60 + part(17);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let late = (now + delay + 86_400 - of_day) % 86_400;
            assert!(late <= WAIT.as_secs(), "{reset} is {late}s off");
        }
        let failure = &settled["failure"];
        assert_eq!(failure["kind"], "quota", "{settled}");
        assert_eq!(failure["providerCode"], "GoUsageLimitError", "{settled}");
        assert_eq!(failure["retryable"], false, "{settled}");
        assert_eq!(failure["limit"], limit, "{settled}");
        assert!(!settled.to_string().contains("wrk_private"), "{settled}");
        p.stop().await;
    }
}
