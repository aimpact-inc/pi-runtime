// SPDX-License-Identifier: Apache-2.0
//! Real stdio binary, loopback providers only. Each test owns a session root.
use serde_json::{json, Value};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    time::timeout,
};

const KEY: &str = "isolated-fixture-token";
const WAIT: Duration = Duration::from_secs(10);
// A loaded runner can take long to start a process.
const START: Duration = Duration::from_secs(60);
struct Peer {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    seen: Vec<Value>,
    secrets: Vec<String>,
}

impl Peer {
    async fn spawn(root: &Fixture, auth: bool) -> Self {
        Self::spawn_with_search_keys(root, auth, None).await
    }

    async fn spawn_with_search_keys(
        root: &Fixture,
        auth: bool,
        search_keys: Option<Value>,
    ) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-runtime"));
        cmd.current_dir(root.root.path().join("cwd"))
            .env("HOME", root.root.path().join("user"))
            .env("OPENAI_API_KEY", "ambient-key-must-not-be-sent")
            .env("ANTHROPIC_API_KEY", "ambient-key-must-not-be-sent")
            .args(["--mode", "rpc", "--host-config"])
            .arg(root.path());
        if auth {
            cmd.arg("--rpc-startup-credential");
        }
        if search_keys.is_some() {
            cmd.arg("--rpc-startup-search-credential");
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut secrets = Vec::new();
        if let Some(map) = search_keys.as_ref().and_then(Value::as_object) {
            for val in map.values() {
                if let Some(s) = val.as_str() {
                    secrets.push(s.to_owned());
                } else if let Some(arr) = val.as_array() {
                    for item in arr.iter().filter_map(Value::as_str) {
                        secrets.push(item.to_owned());
                    }
                }
            }
        }
        let mut peer = Self {
            child,
            lines,
            seen: vec![],
            secrets,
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
        if let Some(keys) = search_keys {
            peer.wait("startup_search_credential_request").await;
            let encoded = keys.to_string();
            let input = peer.child.stdin.as_mut().unwrap();
            input
                .write_all(&(encoded.len() as u32).to_be_bytes())
                .await
                .unwrap();
            input.write_all(encoded.as_bytes()).await.unwrap();
            input.flush().await.unwrap();
        }
        peer.wait("ready").await;
        peer
    }

    async fn wait(&mut self, kind: &str) -> Value {
        let read = async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                assert!(!line.contains(KEY));
                for secret in &self.secrets {
                    assert!(!line.contains(secret.as_str()), "secret leaked in {line}");
                }
                let event: Value = serde_json::from_str(&line).unwrap();
                self.seen.push(event.clone());
                if event["type"] == kind {
                    return Some(event);
                }
            }
            None
        };
        let starting = matches!(
            kind,
            "ready" | "startup_credential_request" | "startup_search_credential_request"
        );
        let limit = if starting { START } else { WAIT };
        match timeout(limit, read).await {
            Ok(Some(event)) => event,
            Ok(None) => panic!("stdout closed before {kind}: {:?}", self.seen),
            Err(_) => panic!("no {kind} within {limit:?}: {:?}", self.seen),
        }
    }

    // Events can overtake the response to the command that caused them.
    async fn nth(&mut self, kind: &str, n: usize) -> Value {
        loop {
            if let Some(event) = self.seen.iter().filter(|e| e["type"] == kind).nth(n) {
                return event.clone();
            }
            self.wait(kind).await;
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
        self.ok(json!({"type":"configure_external_tools","tools":[{"name":"apply","description":"host mutation","inputSchema":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}}]})).await;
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
    async fn new(api: &str, provider: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("cwd")).unwrap();
        std::fs::create_dir(root.path().join("user")).unwrap();
        std::fs::write(root.path().join("cwd/AGENTS.md"), "ambient-instructions").unwrap();
        let config = json!({"api":api,"provider":provider,"local":true,
            "baseUrl":format!("http://{}/v1",listener.local_addr().unwrap()),
            "model":"fixture","sessionDir":root.path().join("state"),"sessionId":"child",
            "contextWindow":32000,"maxTokens":2048,"systemPrompt":"chosen-instructions"});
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
        if headers.starts_with("GET ") {
            assert!(!headers.contains("ambient-key"));
            return (reader.into_inner(), headers, Value::Null);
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
        let text = std::str::from_utf8(&body).unwrap();
        assert!(!text.contains("ambient-instructions") && !headers.contains("ambient-key"));
        (
            reader.into_inner(),
            headers,
            serde_json::from_slice(&body).unwrap(),
        )
    }

    fn clean(&self) {
        let cwd = self.root.path().join("cwd");
        assert_eq!(std::fs::read_dir(cwd).unwrap().count(), 1);
        for file in std::fs::read_dir(self.root.path().join("state")).unwrap() {
            let bytes = std::fs::read(file.unwrap().path()).unwrap();
            assert!(!bytes.windows(KEY.len()).any(|w| w == KEY.as_bytes()));
        }
    }
}

async fn reply(socket: TcpStream, status: u16, body: &str) {
    respond(socket, status, "text/event-stream", body).await;
}

async fn respond(mut socket: TcpStream, status: u16, content_type: &str, body: &str) {
    let data=format!("HTTP/1.1 {status} response\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
    socket.write_all(data.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

// Ends the body without a final event. A clean end is a complete HTTP
// response, the other one stops inside a chunked body.
async fn cut(mut socket: TcpStream, body: &str, clean: bool) {
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n";
    let data = if clean {
        format!("{head}Connection: close\r\n\r\n{body}")
    } else {
        let size = body.len();
        format!("{head}Transfer-Encoding: chunked\r\n\r\n{size:x}\r\n{body}\r\n")
    };
    socket.write_all(data.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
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

fn tool() -> Value {
    chunk(
        json!({"role":"assistant","reasoning_content":"fixture thought","tool_calls":[{
            "index":0,"type":"function","id":"repeated-id","function":{"name":"apply","arguments":"{\"n\":7}"}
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

async fn finish(socket: TcpStream, answer: &str) {
    chat(
        socket,
        vec![chunk(json!({"content":answer}), json!("stop"))],
    )
    .await;
}

#[tokio::test]
async fn local_anonymous_retry_streaming_and_explicit_context() {
    let fixture = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&fixture, false).await;
    p.register().await;
    p.prompt("do it").await;
    let (socket, headers, body) = fixture.request().await;
    assert!(!headers.to_lowercase().contains("authorization"));
    assert!(body.to_string().contains("chosen-instructions"));
    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    reply(socket, 429, r#"{"error":{"code":"rate_limit_exceeded"}}"#).await;
    let (socket, _, retry) = fixture.request().await;
    assert_eq!(body, retry);
    chat(socket, vec![tool()]).await;
    let request = p.wait("external_tool_request").await;
    assert_eq!(request["toolName"], "apply");
    let progress = json!({"type":"external_tool_progress","requestId":request["requestId"],"progress":{"rows":8}});
    assert_eq!(p.ok(progress.clone()).await["accepted"], true);
    let update = p
        .seen
        .iter()
        .find(|e| e["type"] == "tool_execution_update")
        .unwrap();
    assert_eq!(update["operationId"], request["operationId"]);
    assert_eq!(update["partialResult"]["rows"], 8);
    let input = json!({"type":"external_tool_response","requestId":request["requestId"],
        "result":{"content":[{"type":"text","text":"done"}]}});
    assert_eq!(p.ok(input.clone()).await["accepted"], true);
    assert_eq!(p.ok(input).await["accepted"], false);
    assert_eq!(p.ok(progress).await["accepted"], false);
    let (mut socket, _, next) = fixture.request().await;
    assert_eq!(
        next["messages"].as_array().unwrap().last().unwrap()["content"],
        "done"
    );
    let first = chunk(json!({"content":"首"}), Value::Null);
    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {first}\n\n").as_bytes()).await.unwrap();
    let delta = p.wait("message_update").await;
    assert_eq!(delta["delta"], "首");
    let end = chunk(json!({"content":"last"}), json!("stop"));
    socket
        .write_all(format!("data: {end}\n\ndata: [DONE]\n\n").as_bytes())
        .await
        .unwrap();
    socket.shutdown().await.unwrap();
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let usage = p.seen.iter().find(|e| e["type"] == "turn_usage").unwrap();
    assert_eq!(usage["usage"]["requests"], 3);
    assert_eq!(usage["usage"]["input"]["unknownRequests"], 3);
    p.stop().await;
    fixture.clean();
}

#[tokio::test]
async fn ready_identifies_the_build_and_the_contract() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    let ready = p.seen.iter().find(|v| v["type"] == "ready").unwrap();
    assert_eq!(ready["contractVersion"], 1);
    let build = &ready["build"];
    assert_eq!(build["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(build["target"], env!("PI_RUNTIME_TARGET"));
    let git = |args: &[&str]| {
        // As in build.rs: a git hook passes on the paths of its repository.
        let out = std::process::Command::new("git")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .args(args)
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8(out.stdout).unwrap().trim().to_owned())
    };
    // The same question as in build.rs: is this repository ours?
    if git(&["rev-parse", "--show-prefix"]).as_deref() == Some("") {
        assert_eq!(build["commit"], json!(git(&["rev-parse", "HEAD"])));
        let status = git(&["status", "--porcelain=v1", "--untracked-files=normal"]).unwrap();
        assert_eq!(build["dirty"], !status.is_empty(), "{build}");
    } else {
        assert!(
            build["commit"].is_null() && build["dirty"].is_null(),
            "{build}"
        );
    }
    p.stop().await;
}

#[tokio::test]
async fn interrupted_write_requires_matching_receipt_and_never_reuses_vendor_id() {
    let mut f = Fixture::new("openai-completions", "zai").await;
    f.config["thinkingFormat"] = json!("zai");
    f.config["thinking"] = json!("high");
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("edit once").await;
    let (socket, headers, body) = f.request().await;
    assert!(headers.contains(KEY));
    assert_eq!(body["thinking"]["clear_thinking"], false);
    chat(socket, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    assert!(op["operationId"].is_string());
    assert_ne!(op["operationId"], op["toolCallId"]);
    p.child.kill().await.unwrap();

    let mut p = Peer::spawn(&f, true).await;
    let pending = p.ok(json!({"type":"get_pending_operations"})).await;
    assert_eq!(pending["operations"][0]["operationId"], op["operationId"]);
    assert_eq!(
        p.command(json!({"type":"resume_pending"})).await["success"],
        false
    );
    let mut resolve = json!({"type":"resolve_external_tool","operationId":op["operationId"],
        "toolName":"apply","status":"unknown","argumentsSha256":op["argumentsSha256"]});
    assert_eq!(p.ok(resolve.clone()).await["resolved"], false);
    resolve["status"] = json!("completed");
    resolve["result"] = json!({"content":[{"type":"text","text":"saved-result"}]});
    let mut wrong = resolve.clone();
    wrong["argumentsSha256"] = json!("wrong");
    assert_eq!(p.command(wrong).await["success"], false);
    p.ok(resolve.clone()).await;
    p.child.kill().await.unwrap();

    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    assert_eq!(p.command(resolve).await["success"], false);
    p.ok(json!({"type":"resume_pending"})).await;
    let (socket, _, next) = f.request().await;
    assert_eq!(
        next["messages"].as_array().unwrap().last().unwrap()["content"],
        "saved-result"
    );
    assert!(next.to_string().contains("fixture thought"));
    finish(socket, "settled").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(!p.seen.iter().any(|v| v["type"] == "external_tool_request"));
    p.prompt("second edit").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![tool()]).await;
    let next = p.wait("external_tool_request").await;
    assert_ne!(next["operationId"], op["operationId"]);
    assert_eq!(next["toolCallId"], op["toolCallId"]);
    p.stop().await;
    f.clean();
}

async fn events(socket: TcpStream, frames: Vec<Value>) {
    reply(socket, 200, &sse(&frames)).await;
}

#[tokio::test]
async fn responses_native_search_preserves_positions_and_exposes_unmatched_link() {
    let mut f = Fixture::new("openai-responses", "openai").await;
    f.config["search"] =
        json!({"provider":"openai","mode":"native","maxSearches":2,"required":true});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("search").await;
    let (socket, headers, body) = f.request().await;
    assert!(headers.contains("/v1/responses "));
    assert!(body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["type"] == "web_search"));
    assert_eq!(body["tool_choice"]["type"], "web_search");
    assert_eq!(body["max_tool_calls"], 2);
    let search = json!({"type":"web_search_call","id":"ws_1","status":"completed","action":{"type":"search","query":"facts","sources":[{"type":"url","url":"https://example.org/a","title":"A"}]}});
    let msg = json!({"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{
        "type":"output_text","text":"facts",
        "annotations":[{"type":"url_citation","url":"https://example.org/a","start_index":0,"end_index":2,"title":"A"},
                       {"type":"url_citation","url":"https://example.org/b","start_index":2,"end_index":5,"title":"B"}]
    }]});
    events(socket,vec![
        json!({"type":"response.output_item.done","output_index":0,"item":search}),
        json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[search,msg],
             "usage":{"input_tokens":20,"output_tokens":5,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":25}}})
    ]).await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let history = p.ok(json!({"type":"get_messages"})).await;
    let final_message = &history["messages"][1];
    assert_eq!(
        final_message["sources"][0]["provenance"],
        "providerResponse"
    );
    assert_eq!(final_message["citations"][0]["verified"], true);
    assert_eq!(final_message["citations"][0]["end"], 2);
    assert_eq!(final_message["citations"][1]["verified"], false);
    assert_eq!(final_message["usage"]["searches"], 1);
    assert_eq!(final_message["usage"]["reasoning"], 1);
    assert!(final_message["usage"]["cacheRead"].is_null());
    p.stop().await;
}

#[tokio::test]
async fn anthropic_encrypted_results_survive_restart_without_entering_rpc_events() {
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    f.config["search"] =
        json!({"provider":"anthropic","mode":"native","readPages":true,"maxSearches":3});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("lookup").await;
    let (socket, headers, body) = f.request().await;
    assert!(headers.contains("/v1/messages "));
    assert!(body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["name"] == "web_search" && t["max_uses"] == 3));
    let protected = "opaque-search-result";
    let initial = json!({"type":"message_start","message":{"id":"msg_1","role":"assistant","type":"message","content":[],"usage":{"input_tokens":20}}});
    let mut frames = vec![initial.clone()];
    for (i,block) in [
        json!({"type":"server_tool_use","id":"srvtoolu_1","name":"web_search","input":{"query":"facts"}}),
        json!({"type":"web_search_tool_result","tool_use_id":"srvtoolu_1","content":[{"type":"web_search_result","url":"https://example.org","title":"facts","encrypted_content":protected}]}),
        json!({"type":"text","text":""}),
    ].into_iter().enumerate(){
        frames.push(json!({"type":"content_block_start","index":i,"content_block":block}));
        if i==2{
            frames.push(json!({"type":"content_block_delta","index":i,"delta":{"type":"text_delta","text":"found"}}));
            frames.push(json!({"type":"content_block_delta","index":i,"delta":{"type":"citations_delta","citation":{"type":"web_search_result_location","url":"https://example.org","title":"facts","encrypted_index":"signed","cited_text":"a fact"}}}));
        }
        frames.push(json!({"type":"content_block_stop","index":i}));
    }
    frames.push(json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3,"server_tool_use":{"web_search_requests":1}}}));
    frames.push(json!({"type":"message_stop"}));
    events(socket, frames).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    let state = p.ok(json!({"type":"get_messages"})).await;
    assert_eq!(state["messages"][1]["citations"][0]["verified"], true);
    assert!(!format!("{:?}", p.seen).contains(protected));
    p.stop().await;
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("continue").await;
    let (socket, _, body) = f.request().await;
    let blocks = &body["messages"][1]["content"];
    assert_eq!(blocks[1]["content"][0]["encrypted_content"], protected);
    assert_eq!(blocks[2]["citations"][0]["encrypted_index"], "signed");
    events(socket,vec![initial,
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"done"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),json!({"type":"message_stop"})
    ]).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
    f.clean();
}

#[tokio::test]
async fn deepseek_native_signed_history_replays_and_auth_error_never_reroutes() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["search"] = json!({"provider":"deepseek","mode":"native","readPages":true});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("read").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"][0]["type"], "deepseek_web_search");
    assert_eq!(body["tools"][1]["type"], "deepseek_read_url");
    let rows = json!([{"index":0,"calls":[{"id":"srv01","type":"deepseek_read_url","kind":"read_link","action":{"type":"read_link","url":"https://example.org"},"page":{"url":"https://example.org","title":"hello"},"signature":"opaque-provider-signature"}]}]);
    chat(socket,vec![chunk(json!({"content":"answer","server_tool_calls":rows,
        "annotations":[{"type":"url_citation","url_citation":{"url":"https://example.org","start_index":1,"end_index":4}}]}),json!("stop")),
        json!({"choices":[],"usage":{"server_tool_use":{"tool_search":0,"tool_fetch":1}}})]).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.prompt("next").await;
    let (socket, _, body) = f.request().await;
    let previous = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant")
        .unwrap();
    assert_eq!(previous["server_tool_calls"], rows);
    reply(
        socket,
        401,
        &format!("{{\"error\":{{\"message\":\"{KEY}\"}}}}"),
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "failed");
    assert!(!format!("{:?}", p.seen).contains("opaque-provider-signature"));
    p.stop().await;
    f.clean();
}

#[tokio::test]
async fn deepseek_search_preserves_queries_and_replays_only_final_step_reasoning() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["thinkingFormat"] = json!("deepseek");
    f.config["thinking"] = json!("high");
    f.config["search"] = json!({"provider":"deepseek","mode":"native"});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("look up the report").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"][0]["function"]["name"], "apply");
    assert_eq!(body["tools"][1], json!({"type":"deepseek_web_search"}));
    let queries = json!(["annual report", "年报"]);
    let link = "https://example.org/report";
    let call = json!({"index":0,"id":"search-one","kind":"deep_search","type":"deepseek_web_search",
        "action":{"type":"search","queries":queries}});
    let mut completed = call.clone();
    completed["status"] = json!("completed");
    completed["sources"] = json!([{"type":"url","url":link,"title":"Report"}]);
    let next = json!({"index":0,"id":"search-two","kind":"deep_search","type":"deepseek_web_search",
        "action":{"type":"search","queries":["report updates"]}});
    let mut latest = next.clone();
    latest["status"] = json!("completed");
    latest["sources"] = json!([{"type":"url","url":"https://example.org/updates"}]);
    let history = json!([
        {"index":0,"reasoning_content":"before search","calls":[completed]},
        {"index":1,"reasoning_content":"between steps","calls":[latest]},
    ]);
    let event =
        |value: Value| json!({"choices":[{"index":0,"delta":{},"server_tool_event":value}]});
    chat(
        socket,
        vec![
            chunk(json!({"reasoning_content":"before search"}), Value::Null),
            event(json!({"type":"step_reasoning_done","step":0})),
            event(json!({"type":"call_started","step":0,"call":call})),
            event(json!({"type":"call_completed","step":0,"call":completed})),
            chunk(json!({"reasoning_content":"between steps"}), Value::Null),
            event(json!({"type":"step_reasoning_done","step":1})),
            event(json!({"type":"call_started","step":1,"call":next})),
            event(json!({"type":"call_completed","step":1,"call":latest})),
            chunk(json!({"reasoning_content":"last "}), Value::Null),
            chunk(json!({"reasoning_content":"step"}), Value::Null),
            chunk(json!({"content":"Report"}), Value::Null),
            chunk(
                json!({"server_tool_calls":history,"annotations":[{"type":"url_citation",
            "url_citation":{"url":link,"start_index":0,"end_index":6}}]}),
                json!("stop"),
            ),
            json!({"choices":[],"usage":{"server_tool_use":{"tool_search":2,"tool_fetch":0}}}),
        ],
    )
    .await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed");
    assert_eq!(
        end["search"],
        json!({"enabled":true,"executed":true,"sourceCount":2})
    );
    assert_eq!(
        p.seen
            .iter()
            .filter(|v| v["type"] == "search_completed")
            .count(),
        2
    );
    let start = p
        .seen
        .iter()
        .find(|v| v["type"] == "search_started")
        .unwrap();
    assert_eq!(start["data"]["queries"], queries);
    assert!(!format!("{:?}", p.seen).contains("before search"));
    p.stop().await;
    let mut p = Peer::spawn(&f, true).await;
    let saved = p.ok(json!({"type":"get_messages"})).await;
    p.prompt("continue").await;
    let (socket, _, body) = f.request().await;
    let prior = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["role"] == "assistant")
        .unwrap();
    assert_eq!(prior["server_tool_calls"], history);
    assert_eq!(prior["reasoning_content"], "last step");
    let response = &saved["messages"][1];
    assert_eq!(response["sources"][0]["queries"], queries);
    assert!(response["sources"][0]["query"].is_null());
    assert_eq!(response["citations"][0]["verified"], true);
    assert_eq!(response["usage"]["searches"], 2);
    assert_eq!(response["sources"][1]["query"], "report updates");
    assert!(response["sources"][1].get("queries").is_none());
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn deepseek_unfinished_search_cannot_be_confirmed_by_empty_history() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["search"] = json!({"provider":"deepseek","mode":"native"});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("verify").await;
    let (socket, _, _) = f.request().await;
    chat(socket,vec![
        json!({"choices":[{"index":0,"delta":{},"server_tool_event":{"type":"call_started","step":0,
           "call":{"id":"unfinished","type":"deepseek_web_search","action":{"type":"search","queries":["q"]}}}}]}),
        chunk(json!({"content":"plain response","server_tool_calls":[]}),json!("stop")),
    ]).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "failed");
    assert_eq!(end["search"]["executed"], false);
    assert_eq!(
        p.seen
            .iter()
            .filter(|v| v["type"] == "search_failed" && v["callId"] == "unfinished")
            .count(),
        1
    );
    p.stop().await;
}

#[tokio::test]
async fn zai_native_first_and_explicit_independent_limit() {
    let mut f = Fixture::new("openai-completions", "zai").await;
    f.config["search"] = json!({"provider":"zai","mode":"native","engine":"search_pro_jina"});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("zai").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(
        body["tools"][0]["web_search"]["search_engine"],
        "search_pro_jina"
    );
    chat(socket,vec![json!({"choices":[],"web_search":[{"link":"https://example.org","title":"sample","content":"public data"}]}),chunk(json!({"content":"summary"}),json!("stop"))]).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(p.seen.iter().any(|v| v["type"] == "search_sources"
        && v["data"]["sources"][0]["url"] == "https://example.org"));
    p.stop().await;
    f.config["sessionId"] = json!("independent");
    f.config["search"] = json!({"provider":"zai","mode":"independent","independentReason":"incompatibleWithHostTools",
        "shareCredential":true,"endpoint":format!("http://{}/api/paas/v4/web_search",f.listener.local_addr().unwrap()),"maxSearches":1});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("independent").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"][0]["function"]["name"], "web_search");
    chat(
        socket,
        vec![chunk(
            json!({"tool_calls":[{"index":0,"id":"search","type":"function",
        "function":{"name":"web_search","arguments":"{\"query\":\"sample\"}"}}]}),
            json!("tool_calls"),
        )],
    )
    .await;
    let (socket, headers, body) = f.request().await;
    assert!(headers.contains("/api/paas/v4/web_search "));
    assert_eq!(body["search_query"], "sample");
    reply(
        socket,
        200,
        r#"{"search_result":[{"title":"one","link":"https://example.org"}]}"#,
    )
    .await;
    let (socket, _, body) = f.request().await;
    assert!(body.get("tools").is_none());
    assert!(body.to_string().contains("https://example.org"));
    finish(socket, "ok").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn overflow_compacts_once_preserves_original_goal_and_never_repeats_tools() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("goal: exactly one edit").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    let detail = "output".repeat(400);
    p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],"result":{"content":[{"type":"text","text":detail}]}})).await;
    let (socket, _, _) = f.request().await;
    finish(socket, "saved").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");

    p.prompt("continue the task").await;
    let (socket, _, original) = f.request().await;
    assert!(original.to_string().contains(&detail));
    let overflow = r#"{"error":{"code":"context_length_exceeded","message":"too large"}}"#;
    reply(socket, 400, overflow).await;
    let (socket, _, summarize) = f.request().await;
    assert!(summarize.get("tools").is_none());
    finish(socket, "one edit completed").await;
    let (socket, _, retry) = f.request().await;
    let body = retry.to_string();
    assert!(
        body.contains("goal: exactly one edit")
            && body.contains("continue the task")
            && body.contains("one edit completed")
    );
    assert!(!body.contains(&detail));
    reply(socket, 400, overflow).await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed");
    assert!(settled["error"].as_str().unwrap().contains("too long"));
    assert_eq!(
        p.seen
            .iter()
            .filter(|v| v["type"] == "compaction_start")
            .count(),
        1
    );
    assert_eq!(
        p.seen
            .iter()
            .filter(|v| v["type"] == "external_tool_request")
            .count(),
        1
    );
    assert!(p
        .seen
        .iter()
        .any(|v| v["type"] == "request_usage" && v["kind"] == "compaction"));
    p.stop().await;
}

#[tokio::test]
async fn manual_and_threshold_compaction_retain_sources_on_the_next_turn() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["search"] = json!({"provider":"deepseek","mode":"native","readPages":true});
    let mut p = Peer::spawn(&f, true).await;
    let large = "detailed-history ".repeat(180);
    for text in ["goal", "evidence", "progress"] {
        p.prompt(text).await;
        let (socket, _, _) = f.request().await;
        if text == "evidence" {
            chat(
                socket,
                vec![chunk(
                    json!({"content":"source", "server_tool_calls":[{"index":0,"calls":[{
                "id":"srv","action":{"type":"read_link","url":"https://example.org"},
                "page":{"url":"https://example.org"},"signature":"retained-signature"}]}]}),
                    json!("stop"),
                )],
            )
            .await;
        } else {
            finish(socket, &large).await;
        }
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    }
    p.ok(json!({"type":"compact"})).await;
    let (socket, _, summary) = f.request().await;
    assert!(summary.get("tools").is_none());
    assert!(!summary.to_string().contains("retained-signature"));
    finish(socket, "goal summary").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
    f.config["compactAt"] = json!(650);
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("resume after restart").await;
    let (socket, _, summary) = f.request().await;
    assert!(summary.get("tools").is_none());
    finish(socket, "progress summary").await;
    let (socket, _, resumed) = f.request().await;
    assert!(resumed.to_string().contains("retained-signature"));
    assert!(resumed.to_string().contains("resume after restart"));
    finish(socket, "finished").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn abort_pauses_followups_and_steering_enters_once_after_the_tool() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("start").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![tool()]).await;
    let tool = p.wait("external_tool_request").await;
    for (kind, text) in [
        ("steer", "user correction"),
        ("followUp", "queued-a"),
        ("followUp", "queued-b"),
    ] {
        p.ok(json!({"type":"queue_message","deliverAs":kind,"message":text}))
            .await;
    }
    p.ok(json!({"type":"external_tool_response","requestId":tool["requestId"],"result":{"content":[]}})).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body.to_string().matches("user correction").count(), 1);
    assert!(!body.to_string().contains("queued-a"));
    p.ok(json!({"type":"abort"})).await;
    drop(socket);
    assert_eq!(p.wait("agent_settled").await["queuePaused"], true);
    assert!(timeout(Duration::from_millis(200), f.listener.accept())
        .await
        .is_err());
    p.stop().await;
    let mut p = Peer::spawn(&f, false).await;
    p.ok(json!({"type":"resume_queue"})).await;
    for queued in ["queued-a", "queued-b"] {
        let (socket, _, body) = f.request().await;
        assert_eq!(
            body["messages"].as_array().unwrap().last().unwrap()["content"],
            queued
        );
        finish(socket, "ok").await;
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    }
    assert_eq!(
        p.command(json!({"type":"queue_message","deliverAs":"steer","message":"late"}))
            .await["success"],
        false
    );
    p.stop().await;
}

#[tokio::test]
async fn search_disabled_and_auth_failure_never_turn_into_alternate_requests() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["search"] = json!({"provider":"deepseek","mode":"native","maxSearches":0});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("no search").await;
    let (socket, _, body) = f.request().await;
    assert!(body.get("tools").is_none());
    reply(
        socket,
        429,
        r#"{"error":{"code":"insufficient_quota","message":"retry 500"}} "#,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "failed");
    assert!(!p
        .seen
        .iter()
        .any(|v| v["type"] == "retry_scheduled" || v["type"] == "search_started"));
    p.stop().await;
}

#[tokio::test]
async fn exhausted_token_budget_blocks_the_next_request_in_the_same_turn() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["tokenLimit"] = json!(10);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("budget").await;
    let (socket, _, _) = f.request().await;
    chat(socket,vec![tool(),json!({"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":2,"total_tokens":10}})]).await;
    let op = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],"result":{"content":[]}})).await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed");
    assert!(settled["error"].as_str().unwrap().contains("token limit"));
    assert!(timeout(Duration::from_millis(200), f.listener.accept())
        .await
        .is_err());
    p.stop().await;
}

#[tokio::test]
async fn declared_not_executed_reissues_only_after_authorization_with_the_same_id() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("edit").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    p.child.kill().await.unwrap();
    let mut p = Peer::spawn(&f, false).await;
    let resolve = json!({"type":"resolve_external_tool","operationId":op["operationId"],"toolName":op["toolName"],
        "status":"notExecuted","argumentsSha256":op["argumentsSha256"]});
    assert_eq!(p.command(resolve.clone()).await["success"], false);
    p.register().await;
    p.ok(resolve).await;
    p.ok(json!({"type":"resume_pending"})).await;
    let retry = p.wait("external_tool_request").await;
    assert_ne!(retry["requestId"], op["requestId"]);
    assert_eq!(retry["operationId"], op["operationId"]);
    p.ok(json!({"type":"external_tool_response","requestId":retry["requestId"],"result":{"content":[]}})).await;
    let (socket, _, _) = f.request().await;
    finish(socket, "saved").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn tools_follow_their_declared_dialect_and_a_refused_batch_names_the_tool() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    let dialect = "https://json-schema.org/draft/2020-12/schema";
    let plain = json!({"name":"plain","description":"d","inputSchema":{"type":"object"}});
    let row = json!({"name":"row","description":"d","inputSchema":{"$schema":dialect,"type":"object",
        "properties":{"row":{"type":"array","prefixItems":[{"type":"integer"}],"items":false}}}});
    let mut cyclic = row.clone();
    cyclic["inputSchema"]["properties"]["row"] = json!({"$ref":"#"});
    let mut unknown_field = row.clone();
    unknown_field["annotations"] = json!({});
    for refused in [cyclic, unknown_field] {
        let reply = p
            .command(json!({"type":"configure_external_tools","tools":[plain,refused]}))
            .await;
        assert_eq!(reply["success"], false);
        let error = reply["error"].as_str().unwrap();
        assert!(error.contains("external tool \"row\""), "{error}");
    }
    let tools = p
        .ok(json!({"type":"configure_external_tools","tools":[plain,row]}))
        .await;
    assert_eq!(tools["tools"], json!(["plain", "row"]));

    p.prompt("go").await;
    for (index, (name, arguments, accepted)) in [
        ("row", r#"{"row":["one"]}"#, false),
        ("row", r#"{"row":["5"]}"#, false),
        ("row", r#"{"row":[1]}"#, true),
        ("plain", "{}", true),
    ]
    .into_iter()
    .enumerate()
    {
        let (socket, _, _) = f.request().await;
        let call = json!({"role":"assistant","tool_calls":[{"index":0,"type":"function",
            "id":format!("call-{index}"),"function":{"name":name,"arguments":arguments}}]});
        chat(socket, vec![chunk(call, json!("tool_calls"))]).await;
        if accepted {
            let request = p.wait("external_tool_request").await;
            assert_eq!(request["toolName"], name);
            assert_eq!(request["arguments"].to_string(), arguments);
            p.ok(
                json!({"type":"external_tool_response","requestId":request["requestId"],
                "result":{"content":[{"type":"text","text":"done"}]}}),
            )
            .await;
        }
    }
    let (socket, _, _) = f.request().await;
    finish(socket, "settled").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert_eq!(
        p.seen
            .iter()
            .filter(|event| event["type"] == "external_tool_request")
            .count(),
        2
    );
    assert!(
        p.ok(json!({"type":"get_pending_operations"})).await["operations"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    p.stop().await;
}

async fn register_edits(p: &mut Peer, host_validates: bool) {
    let schema = json!({"type":"object","properties":{"edits":{"type":"array"}},
        "required":["edits"],"additionalProperties":false});
    let mut edit = json!({"name":"edit","description":"d","inputSchema":schema});
    if host_validates {
        edit["hostValidates"] = json!(true);
    }
    let strict = json!({"name":"strict","description":"d","inputSchema":schema});
    p.ok(json!({"type":"configure_external_tools","tools":[edit,strict]}))
        .await;
}

fn edit_call(id: &str, name: &str, arguments: &str) -> Value {
    let call = json!({"role":"assistant","tool_calls":[{"index":0,"type":"function",
        "id":id,"function":{"name":name,"arguments":arguments}}]});
    chunk(call, json!("tool_calls"))
}

#[tokio::test]
async fn host_validated_tool_receives_the_arguments_the_model_sent() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    // Neither call matches the schema: a string for an array, and unknown keys.
    let sent = [
        (
            r#"{"path":"a","edits":"[{\"n\":1}]"}"#,
            "ca0321487c4b838fc0723f1b0538383b0ffed48c551f32a8d263c631a0283b85",
        ),
        (
            r#"{"oldText":"5","newText":6}"#,
            "f01667978f09dc21b3ff8b10938666875319004b589bd098a943dba26edcce94",
        ),
    ];
    register_edits(&mut p, true).await;
    p.prompt("edit").await;
    let (socket, _, first) = f.request().await;
    chat(socket, vec![edit_call("call-0", "edit", sent[0].0)]).await;
    let request = p.wait("external_tool_request").await;
    assert_eq!(request["arguments"].to_string(), sent[0].0);
    assert_eq!(request["argumentsSha256"], sent[0].1);
    p.ok(
        json!({"type":"external_tool_response","requestId":request["requestId"],
        "result":{"content":[{"type":"text","text":"edited"}]}}),
    )
    .await;

    // Arguments that are no object, and a tool without the declaration, are
    // still answered by the runtime.
    for (id, name, arguments) in [
        ("call-1", "edit", "[1]"),
        ("call-2", "edit", r#""text""#),
        ("call-3", "strict", sent[0].0),
    ] {
        let (socket, _, _) = f.request().await;
        chat(socket, vec![edit_call(id, name, arguments)]).await;
    }
    let (socket, _, body) = f.request().await;
    let texts = results(&body);
    assert_eq!(texts[0].1, "edited");
    assert!(texts[1].1.contains("JSON object"), "{texts:?}");
    assert!(texts[2].1.contains("JSON object"), "{texts:?}");
    assert!(!texts[3].1.contains("JSON object"), "{texts:?}");
    let asked = |e: &&Value| e["type"] == "external_tool_request";
    assert_eq!(p.seen.iter().filter(asked).count(), 1);

    // A crash before the outcome: the reissued call carries the same arguments.
    chat(socket, vec![edit_call("call-4", "edit", sent[1].0)]).await;
    let request = p.nth("external_tool_request", 1).await;
    p.child.kill().await.unwrap();
    let mut p = Peer::spawn(&f, false).await;
    register_edits(&mut p, true).await;
    p.ok(
        json!({"type":"resolve_external_tool","operationId":request["operationId"],
        "toolName":"edit","argumentsSha256":request["argumentsSha256"],"status":"notExecuted"}),
    )
    .await;
    p.ok(json!({"type":"resume_pending"})).await;
    let retry = p.wait("external_tool_request").await;
    assert_eq!(retry["operationId"], request["operationId"]);
    assert_eq!(retry["arguments"].to_string(), sent[1].0);
    assert_eq!(retry["argumentsSha256"], sent[1].1);
    p.ok(
        json!({"type":"external_tool_response","requestId":retry["requestId"],
        "result":{"content":[{"type":"text","text":"edited"}]}}),
    )
    .await;
    let (socket, _, _) = f.request().await;
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");

    // The provider gets the same tool bytes with and without the declaration.
    register_edits(&mut p, false).await;
    p.prompt("again").await;
    let (socket, _, plain) = f.request().await;
    assert_eq!(first["tools"].to_string(), plain["tools"].to_string());
    finish(socket, "done").await;
    p.nth("agent_settled", 1).await;
    p.stop().await;
}

#[tokio::test]
async fn timed_out_write_pauses_until_confirmed_and_rejects_late_reply() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.ok(json!({"type":"configure_external_tools","tools":[{"name":"apply","description":"host mutation",
        "inputSchema":{"type":"object"},"timeoutMs":80}]})).await;
    p.prompt("save").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    let end = p.wait("agent_settled").await;
    assert_eq!(
        end["pendingOperations"][0]["operationId"],
        op["operationId"]
    );
    let result = json!({"content":[{"type":"text","text":"receipt"}]});
    assert_eq!(
        p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],"result":result}))
            .await["accepted"],
        false
    );
    assert_eq!(
        p.command(json!({"type":"prompt","message":"retry"})).await["success"],
        false
    );
    let resolution = json!({"type":"resolve_external_tool","operationId":op["operationId"],"toolName":"apply",
        "argumentsSha256":op["argumentsSha256"],"status":"completed","result":result});
    p.ok(resolution).await;
    p.ok(json!({"type":"resume_pending"})).await;
    let (socket, _, body) = f.request().await;
    assert!(body.to_string().contains("receipt"));
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn anonymous_gateway_responses_delivers_function_result_to_the_same_model() {
    let f = Fixture::new("openai-responses", "openai").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("use apply").await;
    let (socket, headers, body) = f.request().await;
    assert!(!headers.to_lowercase().contains("authorization:"));
    assert_eq!(body["tools"][0]["name"], "apply");
    let item = json!({"type":"function_call","name":"apply","id":"fc_1","call_id":"call_A","arguments":"{\"n\":7}","status":"completed"});
    events(socket,vec![json!({"type":"response.completed","response":{"id":"resp_A","status":"completed","output":[item]}})]).await;
    let tool = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":tool["requestId"],"result":{"content":[{"type":"text","text":"stored"}]}})).await;
    let (socket, _, body) = f.request().await;
    assert!(body["input"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["type"] == "function_call_output"
            && m["call_id"] == "call_A"
            && m.to_string().contains("stored")));
    events(socket,vec![json!({"type":"response.completed","response":{"id":"resp_B","status":"completed","output":[
        {"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}})]).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn anonymous_anthropic_server_only_pause_keeps_encrypted_result_before_continuation() {
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    f.config["search"] = json!({"provider":"anthropic","mode":"native"});
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("search and save").await;
    let (socket, headers, _) = f.request().await;
    assert!(!headers.to_lowercase().contains("x-api-key:"));
    let mut frames = vec![];
    let build = |blocks: Vec<Value>, stop: &str| {
        let mut data = vec![
            json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
        ];
        for (index, block) in blocks.into_iter().enumerate() {
            data.push(json!({"type":"content_block_start","index":index,"content_block":block}));
            data.push(json!({"type":"content_block_stop","index":index}));
        }
        data.push(json!({"type":"message_delta","delta":{"stop_reason":stop}}));
        data.push(json!({"type":"message_stop"}));
        data
    };
    frames.extend(build(vec![
        json!({"type":"server_tool_use","name":"web_search","id":"srv_1","input":{"query":"source"}}),
        json!({"type":"web_search_tool_result","tool_use_id":"srv_1","content":[{"type":"web_search_result","title":"source","url":"https://example.org","encrypted_content":"opaque-1"}]}),
    ],"pause_turn"));
    events(socket, frames).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(
        body["messages"][1]["content"][1]["content"][0]["encrypted_content"],
        "opaque-1"
    );
    events(
        socket,
        build(
            vec![json!({"type":"tool_use","id":"toolu_A","name":"apply","input":{"n":7}})],
            "tool_use",
        ),
    )
    .await;
    let tool = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":tool["requestId"],"result":{"content":[{"type":"text","text":"saved"}]}})).await;
    let (socket, _, body) = f.request().await;
    assert!(body.to_string().contains("opaque-1") && body.to_string().contains("saved"));
    events(
        socket,
        build(vec![json!({"type":"text","text":"done"})], "end_turn"),
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn provider_quota_is_terminal_even_when_429_and_no_auth_is_inherited() {
    let f = Fixture::new("openai-completions", "zai").await;
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("hi").await;
    let (socket, _, _) = f.request().await;
    reply(
        socket,
        429,
        r#"{"error":{"type":"1113","message":"not forwarded to the RPC user"}}"#,
    )
    .await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "failed");
    assert!(!p.seen.iter().any(|e| e["type"] == "retry_scheduled"));
    assert!(!end.to_string().contains("not forwarded"));
    assert_eq!(
        end["failure"],
        json!({"kind":"quota","httpStatus":429,"providerCode":"1113","retryable":false})
    );
    p.stop().await;
}

#[tokio::test]
async fn provider_echo_across_two_chunks_is_refused_before_commit() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("check").await;
    chat(
        f.request().await.0,
        vec![
            chunk(json!({"content":&KEY[..8]}), Value::Null),
            chunk(json!({"content":&KEY[8..]}), json!("stop")),
        ],
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed");
    assert_eq!(
        p.ok(json!({"type":"get_messages"})).await["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    p.stop().await;
    f.clean();
}

#[tokio::test]
async fn large_first_tool_result_compacts_without_forwarding_private_metadata_or_repeating_it() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["compactAt"] = json!(500);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("run exactly one edit").await;
    chat(f.request().await.0, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],
        "result":{"content":[{"type":"text","text":"processed ".repeat(350)}],"_meta":{"internal":"host-private-data"}}})).await;
    let (socket, _, summary) = f.request().await;
    assert!(!summary.to_string().contains("host-private-data"));
    assert!(summary.get("tools").is_none());
    finish(socket, "one completed edit").await;
    let (socket, _, next) = f.request().await;
    assert!(!next.to_string().contains("host-private-data"));
    assert!(next.to_string().contains("repeated-id"));
    assert!(next.to_string().contains("one completed edit"));
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert_eq!(
        p.seen
            .iter()
            .filter(|v| v["type"] == "external_tool_request")
            .count(),
        1
    );
    p.stop().await;
}

#[tokio::test]
async fn single_writer_and_model_binding_protect_a_reopened_session() {
    let mut f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    let refusal = |config: PathBuf| async move {
        let out = timeout(
            WAIT,
            Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
                .args(["--mode", "rpc", "--host-config"])
                .arg(config)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
    };
    refusal(f.path()).await;
    p.stop().await;
    f.config["model"] = json!("different");
    refusal(f.path()).await;
    f.config["model"] = json!("fixture");
    let mut p = Peer::spawn(&f, false).await;
    p.stop().await;
}

#[tokio::test]
async fn a_reopened_session_refuses_a_temperature_that_its_new_model_or_reasoning_rejects() {
    let mut f = Fixture::new("anthropic-messages", "local").await;
    aim(&mut f, "anthropic-messages", "local", "claude-haiku-4-5");
    f.config["allowModelChange"] = json!(true);
    f.config["temperature"] = json!(0.25);
    let kept = f.config.clone();
    Peer::spawn(&f, false).await.stop().await;

    f.config["model"] = json!("claude-opus-4-8");
    let reason = refused(&f).await;
    assert!(reason.contains("does not support temperature"), "{reason}");
    f.config = kept.clone();
    f.config["thinking"] = json!("high");
    let reason = refused(&f).await;
    assert!(reason.contains("cannot be used with thinking"), "{reason}");

    // The refusals left the session with its model.
    f.config = kept;
    let mut p = Peer::spawn(&f, false).await;
    assert_eq!(ready(&p)["modelChanged"], false);
    p.stop().await;
}

#[tokio::test]
async fn ordinary_answer_is_not_search_evidence_and_explicit_requirement_is_enforced() {
    for required in [false, true] {
        let mut f = Fixture::new("openai-responses", "openai").await;
        f.config["search"] = json!({"provider":"openai","mode":"native","required":required});
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("search for verification").await;
        let (socket, _, _) = f.request().await;
        events(socket,vec![json!({"type":"response.completed","response":{"id":"resp_A","status":"completed","output":[
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"A plausible answer https://example.org"}]}]}})]).await;
        let end = p.wait("agent_settled").await;
        assert_eq!(
            end["search"],
            json!({"enabled":true,"executed":false,"sourceCount":0})
        );
        assert_eq!(
            end["outcome"],
            if required { "failed" } else { "completed" }
        );
        assert!(!p.seen.iter().any(|v| v["type"] == "search_started"));
        p.stop().await;
    }
}

#[tokio::test]
async fn responses_search_needs_a_terminal_call_even_when_the_model_finishes() {
    for (status, expected) in [
        (None, false),
        (Some("in_progress"), false),
        (Some("completed"), true),
    ] {
        let mut f = Fixture::new("openai-responses", "openai").await;
        f.config["search"] = json!({"provider":"openai","mode":"native","required":true});
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("require one search").await;
        let (socket, _, _) = f.request().await;
        let mut call = json!({"type":"web_search_call","id":"ws_pending","status":"in_progress",
            "action":{"type":"search","query":"facts","sources":[]}});
        let start = json!({"type":"response.output_item.added","output_index":0,"item":call});
        let mut output = vec![];
        if let Some(status) = status {
            call["status"] = json!(status);
            output.push(call);
        }
        output.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"reply"}]}));
        events(
            socket,
            vec![
                start,
                json!({"type":"response.completed","response":{
                    "id":"resp_A","status":"completed","output":output
                }}),
            ],
        )
        .await;
        let end = p.wait("agent_settled").await;
        assert_eq!(
            end["outcome"],
            if expected { "completed" } else { "failed" }
        );
        assert_eq!(
            end["search"],
            json!({"enabled":true,"executed":expected,"sourceCount":0})
        );
        let terminal = p
            .seen
            .iter()
            .filter(|v| {
                v["callId"] == "ws_pending"
                    && matches!(
                        v["type"].as_str(),
                        Some("search_failed" | "search_completed")
                    )
            })
            .collect::<Vec<_>>();
        assert_eq!(terminal.len(), 1);
        assert_eq!(
            terminal[0]["type"],
            if expected {
                "search_completed"
            } else {
                "search_failed"
            }
        );
        let usage = p
            .seen
            .iter()
            .find(|v| v["type"] == "request_usage")
            .unwrap();
        assert_eq!(
            usage["usage"]["searches"],
            if expected { json!(1) } else { Value::Null }
        );
        p.stop().await;
    }
}

#[tokio::test]
async fn ungranted_or_unsupported_search_rejected_before_contacting_provider() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    let endpoint = format!(
        "http://{}/v1/tools/search",
        f.listener.local_addr().unwrap()
    );
    for search in [
        json!({"mode":"native","provider":"openai"}),
        json!({"mode":"native","provider":"deepseek","required":true}),
        json!({"mode":"native","provider":"deepseek","maxSearches":1}),
        json!({"mode":"independent","provider":"deepseek","independentReason":"notSupported","endpoint":endpoint}),
        json!({"mode":"independent","provider":"deepseek","shareCredential":true,"endpoint":endpoint}),
        json!({"mode":"independent","provider":"deepseek","shareCredential":true,"independentReason":"notSupported","endpoint":"https://unrelated.invalid/search"}),
    ] {
        f.config["search"] = search;
        let out = timeout(
            WAIT,
            Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
                .args(["--mode", "rpc", "--host-config"])
                .arg(f.path())
                .arg("--rpc-startup-credential")
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
    }
    assert!(timeout(Duration::from_millis(100), f.listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn independent_search_and_page_read_use_only_explicit_vendor_endpoints() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    let origin = format!("http://{}", f.listener.local_addr().unwrap());
    f.config["search"] = json!({"provider":"deepseek","mode":"independent","required":true,
        "independentReason":"notSupported","shareCredential":true,"endpoint":format!("{origin}/v1/tools/search"),
        "readPages":true,"readEndpoint":format!("{origin}/v1/tools/fetch"),"maxSearches":2});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("research").await;
    for (name, args, path, response) in [
        (
            "web_search",
            json!({"query":"evidence"}),
            "/v1/tools/search",
            json!({"results":[{"url":"https://example.org/report","title":"listed","snippet":"a summary"}]}),
        ),
        (
            "web_read",
            json!({"url":"https://example.org/report"}),
            "/v1/tools/fetch",
            json!({"url":"https://example.org/report","title":"read","content":"document body"}),
        ),
    ] {
        let (socket, _, body) = f.request().await;
        if name == "web_search" {
            assert_eq!(body["tool_choice"]["function"]["name"], "web_search");
        } else {
            assert_ne!(body["tool_choice"]["function"]["name"], "web_search");
        }
        chat(socket,vec![chunk(json!({"tool_calls":[{"index":0,"type":"function","id":name,"function":{"name":name,"arguments":args.to_string()}}]}),json!("tool_calls"))]).await;
        let (vendor, headers, submitted) = f.request().await;
        assert!(headers.starts_with(&format!("POST {path} ")));
        assert!(headers.contains(KEY));
        assert_eq!(submitted, args);
        reply(vendor, 200, &response.to_string()).await;
    }
    let (socket, _, body) = f.request().await;
    assert!(body.to_string().contains("document body"));
    finish(socket, "source confirmed").await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed");
    assert_eq!(settled["search"]["executed"], true);
    assert_eq!(settled["search"]["sourceCount"], 2);
    assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
    let sums = &p.seen.iter().find(|e| e["type"] == "turn_usage").unwrap()["usage"];
    assert_eq!(sums["searches"]["known"], 1);
    assert_eq!(sums["pageReads"]["known"], 1);
    p.stop().await;
}

async fn gemini_stream(socket: TcpStream, frames: &[Value]) {
    let sse = frames
        .iter()
        .map(|f| format!("data: {f}\n\n"))
        .collect::<String>();
    reply(socket, 200, &sse).await;
}

#[tokio::test]
async fn gemini_replays_original_signed_parts_and_groups_parallel_results() {
    let mut f = Fixture::new("google-generative-ai", "google").await;
    f.config["baseUrl"] = json!(format!(
        "http://{}/v1beta",
        f.listener.local_addr().unwrap()
    ));
    f.config["search"] = json!({"provider":"google","mode":"native","readPages":true});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("verify, then apply").await;
    let (socket, headers, body) = f.request().await;
    assert!(headers.starts_with("POST /v1beta/models/fixture:streamGenerateContent?alt=sse "));
    assert!(headers
        .to_lowercase()
        .contains(&format!("x-goog-api-key: {KEY}")));
    assert!(!headers.to_lowercase().contains("authorization:"));
    assert_eq!(body["tools"][0]["functionDeclarations"][0]["name"], "apply");
    assert_eq!(body["tools"][1], json!({"googleSearch":{}}));
    assert_eq!(body["tools"][2], json!({"urlContext":{}}));
    assert_eq!(body["toolConfig"]["includeServerSideToolInvocations"], true);
    let parts = json!([
        {"toolCall":{"id":"s","toolType":"GOOGLE_SEARCH_WEB","args":{"queries":["results"]}},"thoughtSignature":"server-seal"},
        {"toolResponse":{"id":"s","toolType":"GOOGLE_SEARCH_WEB","response":{}}},
        {"text":"报告"},
        {"functionCall":{"id":"first","name":"apply","args":{"n":7}},"thoughtSignature":"private-seal"},
        {"functionCall":{"name":"apply","args":{"n":8}}},
        {"text":"","thoughtSignature":"empty-tail-seal"}
    ]);
    gemini_stream(socket,&[
        json!({"candidates":[{"content":{"role":"model","parts":&parts.as_array().unwrap()[..3]},
            "groundingMetadata":{"webSearchQueries":["results"],"groundingChunks":[{"web":{"uri":"https://example.org/a","title":"A"}}]}}]}),
        json!({"candidates":[{"content":{"role":"model","parts":&parts.as_array().unwrap()[3..]},
            "groundingMetadata":{"groundingChunks":[{"web":{"uri":"https://example.org/b","title":"B"}}],
            "groundingSupports":[{"segment":{"partIndex":2,"startIndex":0,"endIndex":6},"groundingChunkIndices":[1,9]}],
            "searchEntryPoint":{"renderedContent":"suggestions"}},"finishReason":"STOP"}],
            "usageMetadata":{"promptTokenCount":16,"cachedContentTokenCount":4,"candidatesTokenCount":9,"thoughtsTokenCount":3,"totalTokenCount":28}})
    ]).await;
    for n in [7, 8] {
        let call = p.wait("external_tool_request").await;
        assert_eq!(call["arguments"]["n"], n);
        assert_eq!(call["toolName"], "apply");
        p.ok(json!({"type":"external_tool_response","requestId":call["requestId"],"result":{"content":[{"type":"text","text":format!("saved {n}")}]}})).await;
    }
    let (socket, _, follow) = f.request().await;
    assert_eq!(follow["contents"][1]["parts"], parts);
    let responses = follow["contents"][2]["parts"].as_array().unwrap();
    assert_eq!(responses.len(), 2);
    assert_eq!(responses[0]["functionResponse"]["id"], "first");
    assert!(responses[1]["functionResponse"].get("id").is_none());
    assert_eq!(
        responses[1]["functionResponse"]["response"]["result"],
        "saved 8"
    );
    gemini_stream(
        socket,
        &[json!({"candidates":[{"content":{"parts":[{"text":"done"}]},"finishReason":"STOP"}]})],
    )
    .await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed");
    assert_eq!(
        end["search"],
        json!({"enabled":true,"executed":true,"sourceCount":2})
    );
    let saved = p.ok(json!({"type":"get_messages"})).await;
    let first = &saved["messages"][1];
    assert_eq!(first["usage"]["totalTokens"], 28);
    assert_eq!(first["usage"]["cacheRead"], 4);
    assert!(first["usage"]["searches"].is_null());
    assert_eq!(first["citations"][0]["url"], "https://example.org/b");
    assert_eq!(first["citations"][0]["unit"], "utf8Bytes");
    assert_eq!(first["citations"][0]["verified"], true);
    assert_eq!(first["citations"][1]["verified"], false);
    assert_eq!(first["searchEntryPoint"]["renderedContent"], "suggestions");
    assert!(!format!("{:?}", p.seen).contains("-seal"));
    p.stop().await;
    f.clean();
}

#[tokio::test]
async fn gemini_refuses_truncated_or_blocked_tool_calls_before_dispatch() {
    for reason in ["MAX_TOKENS", "MALFORMED_FUNCTION_CALL", "SAFETY"] {
        let f = Fixture::new("google-generative-ai", "google").await;
        let mut p = Peer::spawn(&f, false).await;
        p.register().await;
        p.prompt("malformed").await;
        let (socket, _, body) = f.request().await;
        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        gemini_stream(socket,&[json!({"candidates":[{"content":{"parts":[{"functionCall":{"name":"apply","args":{"n":7}}}]},"finishReason":reason}]})]).await;
        let end = p.wait("agent_settled").await;
        assert_eq!(end["outcome"], "failed");
        assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
        p.stop().await;
    }
}

#[tokio::test]
async fn magpie_discovers_exact_model_and_uses_the_advertised_protocol() {
    let mut f = Fixture::new("openai-completions", "magpie").await;
    let id = "gateway/group/name-v1";
    f.config["model"] = json!(id);
    for k in ["api", "maxTokens", "contextWindow", "local"] {
        f.config.as_object_mut().unwrap().remove(k);
    }
    let discovery = async {
        let (socket, h, _) = f.request().await;
        assert!(h.starts_with("GET /v1/models "));
        assert!(!h.to_lowercase().contains("authorization:"));
        reply(
            socket,
            200,
            &json!({"data":[{"id":id,"native_endpoints":["/v1/chat/completions","/v1/messages"],
            "magpie_prefers":"/v1/messages","context_window":19000,"max_output_tokens":800}]})
            .to_string(),
        )
        .await;
    };
    let (mut p, _) = tokio::join!(Peer::spawn(&f, false), discovery);
    let route = &p.seen[0]["route"];
    assert_eq!(route["api"], "anthropic-messages");
    assert_eq!(route["contextWindow"], 19000);
    assert_eq!(route["maxTokens"], 800);
    p.prompt("pass this to the selected model").await;
    let (s, h, b) = f.request().await;
    assert!(h.starts_with("POST /v1/messages "));
    assert_eq!(b["model"], id);
    assert!(b.get("tools").is_none());
    assert!(!h.to_lowercase().contains("x-api-key"));
    reply(s, 401, "{}").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "failed");
    p.stop().await;
}

#[tokio::test]
async fn cc_switch_uses_explicit_request_family_and_never_decodes_model_ids() {
    for (api, route) in [
        ("openai-completions", "/v1/chat/completions"),
        ("openai-responses", "/v1/responses"),
        ("anthropic-messages", "/v1/messages"),
        (
            "google-generative-ai",
            "/v1beta/models/stack.model:streamGenerateContent?alt=sse",
        ),
    ] {
        let mut f = Fixture::new(api, "cc-switch").await;
        f.config["model"] = json!("stack.model");
        f.config.as_object_mut().unwrap().remove("local");
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("pass").await;
        let (s, h, b) = f.request().await;
        assert!(h.starts_with(&format!("POST {route} ")), "{api}");
        assert!(!h.to_lowercase().contains("authorization:"));
        if api != "google-generative-ai" {
            assert_eq!(b["model"], "stack.model");
        }
        reply(s, 403, "{}").await;
        assert_eq!(p.wait("agent_settled").await["outcome"], "failed");
        p.stop().await;
    }
}

#[tokio::test]
async fn cc_switch_catalogue_distinguishes_codex_and_claude() {
    for (api, body) in [
        (
            "openai-responses",
            json!({"models":[{"slug":"routed-model","display_name":"Test","context_window":12345}]}),
        ),
        (
            "anthropic-messages",
            json!({"data":[{"id":"routed-model","display_name":"Test"}]}),
        ),
    ] {
        let f = Fixture::new(api, "cc-switch").await;
        let file = f.path();
        let receive = async {
            let (socket, headers, _) = f.request().await;
            assert!(headers.starts_with("GET /v1/models "));
            assert_eq!(
                headers.to_lowercase().contains("anthropic-version:"),
                api == "anthropic-messages"
            );
            reply(socket, 200, &body.to_string()).await;
        };
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-runtime"));
        cmd.arg("--list-models").arg("--host-config").arg(&file);
        let (output, _) = tokio::join!(cmd.output(), receive);
        let output = output.unwrap();
        assert!(output.status.success());
        let data: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(data["models"][0]["id"], "routed-model");
        assert_eq!(data["models"][0]["recommended"], api);
        assert!(!f.root.path().join("state").exists());
    }
}

async fn route_model_reply(socket: TcpStream, api: &str, ask_tool: bool) {
    match api {
        "openai-completions" if ask_tool => chat(socket, vec![tool()]).await,
        "openai-completions" => finish(socket, "confirmed").await,
        "openai-responses" => {
            let item = if ask_tool {
                json!({"type":"function_call","name":"apply","id":"fc_A","call_id":"call_A","arguments":"{\"n\":7}","status":"completed"})
            } else {
                json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"confirmed"}]})
            };
            events(socket,vec![json!({"type":"response.completed","response":{"id":"resp_A","status":"completed","output":[item]}})]).await;
        }
        "anthropic-messages" => {
            let block = if ask_tool {
                json!({"type":"tool_use","name":"apply","input":{"n":7},"id":"toolu_A"})
            } else {
                json!({"type":"text","text":"confirmed"})
            };
            let stop = if ask_tool { "tool_use" } else { "end_turn" };
            events(socket,vec![
                json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
                json!({"type":"content_block_start","index":0,"content_block":block}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":stop}}),
                json!({"type":"message_stop"}),
            ]).await;
        }
        "google-generative-ai" => {
            let part = if ask_tool {
                json!({"functionCall":{"name":"apply","args":{"n":7}},"thoughtSignature":"test-signature"})
            } else {
                json!({"text":"confirmed"})
            };
            gemini_stream(
                socket,
                &[json!({"candidates":[{"content":{"parts":[part]},"finishReason":"STOP"}]})],
            )
            .await;
        }
        _ => panic!("unknown protocol {api}"),
    }
}

#[tokio::test]
async fn published_provider_routes_round_trip_a_host_tool_without_real_accounts() {
    let list = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
        .arg("--list-providers")
        .output()
        .await
        .unwrap();
    assert!(list.status.success());
    let catalog: Value = serde_json::from_slice(&list.stdout).unwrap();
    let mut visited = std::collections::HashSet::new();
    for profile in catalog["providers"].as_array().unwrap() {
        let provider = profile["provider"].as_str().unwrap();
        for route in profile["routes"].as_array().unwrap() {
            let api = route["api"].as_str().unwrap();
            let label = format!("{provider}/{}/{api}", profile["plan"]);
            assert!(visited.insert(label.clone()), "{label}");
            let base = route["baseUrl"].as_str().unwrap();
            let path = if base.is_empty() {
                assert_eq!(provider, "azure-openai");
                "/openai/v1".to_owned()
            } else {
                let url = reqwest::Url::parse(base).unwrap();
                if profile["access"] == "api" {
                    assert_eq!(url.scheme(), "https");
                }
                url.path().trim_end_matches('/').to_owned()
            };
            let mut f = Fixture::new(api, provider).await;
            f.config["baseUrl"] =
                json!(format!("http://{}{path}", f.listener.local_addr().unwrap()));
            f.config["plan"] = profile["plan"].clone();
            let auth = profile["access"] == "api";
            let mut p = Peer::spawn(&f, auth).await;
            p.register().await;
            p.prompt("use the tool").await;
            for first in [true, false] {
                let (socket, headers, b) = f.request().await;
                let root = if path.is_empty() { "/v1" } else { &path };
                let expected = match api {
                    "openai-completions" => format!("{root}/chat/completions"),
                    "openai-responses" => format!("{root}/responses"),
                    "anthropic-messages" => format!("{path}/v1/messages"),
                    "google-generative-ai" => {
                        "/v1beta/models/fixture:streamGenerateContent?alt=sse".into()
                    }
                    _ => panic!("unknown protocol"),
                };
                assert!(
                    headers.starts_with(&format!("POST {expected} ")),
                    "{label} {:?}",
                    headers.lines().next()
                );
                assert!(!b.to_string().contains(KEY));
                if auth {
                    let header = match (provider, api) {
                        ("azure-openai", _) => "api-key: ",
                        (_, "google-generative-ai") => "x-goog-api-key: ",
                        (_, "anthropic-messages") => "x-api-key: ",
                        _ => "authorization: bearer ",
                    };
                    assert!(
                        headers
                            .to_lowercase()
                            .lines()
                            .any(|h| h == format!("{header}{KEY}")),
                        "{label}"
                    );
                    assert_eq!(headers.matches(KEY).count(), 1);
                } else {
                    assert!(!headers.contains(KEY));
                }
                if !first {
                    assert!(b.to_string().contains("approved-count-7"), "{label}");
                }
                route_model_reply(socket, api, first).await;
                if first {
                    let call = p.wait("external_tool_request").await;
                    assert_eq!(call["arguments"], json!({"n":7}), "{label}");
                    p.ok(
                        json!({"type":"external_tool_response","requestId":call["requestId"],
                        "result":{"content":[{"type":"text","text":"approved-count-7"}]}}),
                    )
                    .await;
                }
            }
            assert_eq!(
                p.wait("agent_settled").await["outcome"],
                "completed",
                "{label}"
            );
            assert_eq!(
                p.seen
                    .iter()
                    .filter(|e| e["type"] == "external_tool_request")
                    .count(),
                1
            );
            p.stop().await;
            f.clean();
        }
    }
    assert!(!visited.is_empty());
}

#[tokio::test]
async fn plan_and_gateway_credentials_never_migrate_to_a_different_service() {
    let mut f = Fixture::new("openai-completions", "zai").await;
    f.config["plan"] = json!("coding");
    f.config["thinking"] = json!("high");
    let mut p = Peer::spawn(&f, true).await;
    let ready = p.seen.iter().find(|v| v["type"] == "ready").unwrap();
    assert_eq!(ready["route"]["access"], "api");
    assert_eq!(ready["route"]["plan"], "coding");
    p.prompt("test").await;
    let (s, h, b) = f.request().await;
    assert!(h.contains(KEY));
    assert_eq!(b["thinking"]["clear_thinking"], false);
    reply(s, 429, r#"{"error":{"code":1113}}"#).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "failed");
    assert!(!p.seen.iter().any(|e| e["type"] == "retry_scheduled"));
    p.stop().await;
    let mut denied = f.config.clone();
    denied["search"] = json!({"provider":"zai","mode":"independent","shareCredential":true,
        "independentReason":"notSupported","endpoint":format!("http://{}/search",f.listener.local_addr().unwrap())});
    for vendor in ["zai", "magpie", "cc-switch"] {
        f.config = denied.clone();
        f.config["provider"] = json!(vendor);
        if vendor != "zai" {
            f.config.as_object_mut().unwrap().remove("plan");
        }
        let out = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
            .args(["--mode", "rpc", "--host-config"])
            .arg(f.path())
            .arg("--rpc-startup-credential")
            .output()
            .await
            .unwrap();
        assert!(!out.status.success() && out.stdout.is_empty(), "{vendor}");
    }
    assert!(timeout(Duration::from_millis(120), f.listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn responses_search_keeps_vendor_evidence_and_unreported_usage_separate() {
    let url = "https://example.org/report";
    for (provider, vendor, expected) in [
        ("azure-openai", "azure-openai", Some(3)),
        ("moonshot-cn", "moonshot", None),
        ("xai", "xai", None),
        ("deepseek", "deepseek", Some(1)),
        ("qwen", "qwen", Some(2)),
        ("perplexity", "perplexity", Some(2)),
        ("tokenhub", "tokenhub", Some(1)),
        ("volcengine", "volcengine", Some(1)),
        ("minimax", "minimax", None),
    ] {
        let mut f = Fixture::new("openai-responses", provider).await;
        f.config["search"] = json!({"provider":vendor,"mode":"native"});
        let mut p = Peer::spawn(&f, true).await;
        p.register().await;
        p.prompt("verify").await;
        let (s, _, b) = f.request().await;
        let search = &b["tools"].as_array().unwrap().last().unwrap();
        assert_eq!(
            search["type"],
            if vendor == "deepseek" {
                "deepseek_web_search"
            } else {
                "web_search"
            }
        );
        assert!(b.get("tool_choice").is_none());
        if vendor == "moonshot" {
            assert_eq!(b["include"], json!(["web_search_call.action.sources"]));
        }
        if vendor == "volcengine" {
            assert_eq!(search["sources"], json!(["doubao"]));
        }
        let mut tool = json!({"type":"web_search_call","id":"w1","status":"completed","action":{
             "type":"search","query":"report","sources":[{"url":url,"title":"A"}]}});
        if vendor == "perplexity" {
            tool = json!({"type":"search_results","queries":["report"],"results":[{"id":"1","url":url,"title":"A"}]});
        }
        if matches!(vendor, "xai" | "deepseek") {
            tool["signature"] = json!("private-state-1");
            if vendor == "xai" {
                tool["action"].as_object_mut().unwrap().remove("sources");
            }
        }
        let output = json!([tool,{"type":"message","role":"assistant","content":[
            {"type":"output_text","text":"report","annotations":[{"type":"url_citation","url":url,"start_index":0,"end_index":6}]}]}]);
        let mut response = json!({"status":"completed","id":"resp_A","output":output,"usage":{}});
        match vendor {
            "xai" => response["citations"] = json!([url]),
            "azure-openai" | "qwen" => {
                response["tool_usage"] = json!({"web_search":{"num_requests":expected}})
            }
            "perplexity" => {
                response["usage"] = json!({"tool_calls_details":{"search_web":{"invocation":2}}})
            }
            "deepseek" => response["usage"] = json!({"server_tool_use":{"tool_search":1}}),
            "volcengine" => response["usage"] = json!({"tool_usage":{"web_search":1}}),
            "tokenhub" => response["usage"] = json!({"tool_usage":{"web_search_call":1}}),
            _ => {}
        }
        events(
            s,
            vec![json!({"type":"response.completed","response":response})],
        )
        .await;
        let end = p.wait("agent_settled").await;
        assert_eq!(end["outcome"], "completed", "{provider}");
        assert_eq!(
            end["search"],
            json!({"enabled":true,"executed":true,"sourceCount":1}),
            "{provider}"
        );
        let saved = p.ok(json!({"type":"get_messages"})).await;
        let answer = &saved["messages"][1];
        assert_eq!(answer["usage"]["searches"], json!(expected), "{provider}");
        assert_eq!(answer["citations"][0]["verified"], true, "{provider}");
        assert!(!format!("{:?}", p.seen).contains("private-state-1"));
        if matches!(vendor, "xai" | "deepseek") {
            p.prompt("inspect prior source").await;
            let (socket, _, next) = f.request().await;
            assert_eq!(next["input"][1], output[0]);
            assert_eq!(next["input"][2], output[1]);
            route_model_reply(socket, "openai-responses", false).await;
            assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
        }
        p.stop().await;
        f.clean();
    }
}

#[tokio::test]
async fn chat_search_controls_counts_and_native_only_openrouter_replay() {
    for (provider, vendor) in [
        ("qwen-cn", "qwen"),
        ("qianfan", "qianfan"),
        ("tokenhub", "tokenhub"),
        ("openrouter", "openrouter"),
    ] {
        let mut f = Fixture::new("openai-completions", provider).await;
        f.config["search"] = json!({"provider":vendor,"mode":"native"});
        f.config["thinking"] = json!("high");
        let mut p = Peer::spawn(&f, true).await;
        p.prompt("verify").await;
        let (s, _, b) = f.request().await;
        let details = json!([{"type":"reasoning.encrypted","data":"private-state-2","index":0}]);
        let mut delta = json!({"content":"report"});
        let usage = match vendor {
            "qwen" => {
                assert_eq!(b["enable_search"], true);
                assert_eq!(b["include_tool_usage"], true);
                assert_eq!(b["enable_thinking"], true);
                assert!(b.get("reasoning_effort").is_none());
                json!({"x_tools":{"search":{"count":2}}})
            }
            "qianfan" => {
                assert_eq!(b["web_search_options"]["search_mode"], "auto");
                json!({"prompt_tokens_details":{"web_search":2}})
            }
            "tokenhub" => {
                assert_eq!(b["web_search_options"]["enable"], true);
                json!({"tool_usage":{"web_search_call":2}})
            }
            "openrouter" => {
                assert_eq!(b["plugins"], json!([{"id":"web","engine":"native"}]));
                delta["reasoning_details"] = details.clone();
                json!({"server_tool_use":{"web_search_requests":2}})
            }
            _ => unreachable!(),
        };
        chat(
            s,
            vec![
                chunk(delta, json!("stop")),
                json!({"choices":[],"usage":usage}),
            ],
        )
        .await;
        let end = p.wait("agent_settled").await;
        assert_eq!(
            end["search"],
            json!({"enabled":true,"executed":true,"sourceCount":0}),
            "{provider}"
        );
        let saved = p.ok(json!({"type":"get_messages"})).await;
        assert_eq!(saved["messages"][1]["usage"]["searches"], 2);
        if vendor == "openrouter" {
            assert!(!format!("{:?}", p.seen).contains("private-state-2"));
            p.prompt("continue").await;
            let (s, _, next) = f.request().await;
            assert_eq!(next["messages"][2]["reasoning_details"], details);
            finish(s, "confirmed").await;
            assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
        }
        p.stop().await;
    }
}

#[tokio::test]
async fn recovery_preserves_search_metadata_emits_events_and_does_not_double_wrap_is_error() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    let origin = format!("http://{}", f.listener.local_addr().unwrap());
    f.config["baseUrl"] = json!(format!("{origin}/v1"));
    f.config["search"] = json!({
        "provider": "deepseek",
        "mode": "independent",
        "independentReason": "notSupported",
        "shareCredential": true,
        "endpoint": format!("{origin}/v1/tools/search"),
        "maxSearches": 2
    });
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("save then search").await;
    let (socket, _, _) = f.request().await;
    chat(
        socket,
        vec![chunk(
            json!({"role":"assistant","tool_calls":[
                {"index":0,"type":"function","id":"call-apply","function":{"name":"apply","arguments":"{\"n\":1}"}},
                {"index":1,"type":"function","id":"call-search","function":{"name":"web_search","arguments":"{\"query\":\"rust\"}"}}
            ]}),
            json!("tool_calls"),
        )],
    )
    .await;
    let apply_req = p.wait("external_tool_request").await;
    // Crash before returning apply result so apply is dispatched & unresolved, web_search is undispatched.
    p.child.kill().await.unwrap();
    let _ = p.child.wait().await;

    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    let ops = p.ok(json!({"type":"get_pending_operations"})).await["operations"].clone();
    assert_eq!(ops.as_array().unwrap().len(), 2);
    assert_eq!(ops[0]["operationId"], apply_req["operationId"]);
    p.ok(json!({
        "type": "resolve_external_tool",
        "operationId": ops[0]["operationId"],
        "toolName": ops[0]["toolName"],
        "argumentsSha256": ops[0]["argumentsSha256"],
        "status": "completed",
        "result": {"isError": true, "content": [{"type": "text", "text": "denied"}]}
    }))
    .await;
    p.ok(json!({"type":"resume_pending"})).await;
    let (search_sock, _, _) = f.request().await;
    reply(
        search_sock,
        200,
        r#"{"results":[{"url":"https://example.org/r","title":"R","snippet":"s"}]}"#,
    )
    .await;
    let (next_sock, _, next_body) = f.request().await;
    let messages = next_body["messages"].as_array().unwrap();
    let apply_msg = messages
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == "call-apply")
        .unwrap();
    let apply_text = apply_msg["content"].as_str().unwrap();
    assert!(!apply_text.starts_with("tool error: "), "{apply_text}");
    assert!(apply_text.contains("\"denied\""), "{apply_text}");
    finish(next_sock, "done").await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    assert_eq!(
        settled["search"],
        json!({"enabled":true,"executed":true,"sourceCount":1})
    );
    assert!(p
        .seen
        .iter()
        .any(|e| e["type"] == "tool_execution_start" && e["toolCallId"] == "call-search"));
    assert!(p
        .seen
        .iter()
        .any(|e| e["type"] == "tool_execution_end" && e["toolCallId"] == "call-search"));
    p.stop().await;
}

#[tokio::test]
async fn pause_turn_interrupted_before_continuation_resumes_instead_of_completing() {
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    f.config["search"] = json!({"provider":"anthropic","mode":"native"});
    f.config["maxRetries"] = json!(0);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("lookup").await;
    let (socket, _, _) = f.request().await;
    let mut paused = vec![
        json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
    ];
    for (i, block) in [
        json!({"type":"server_tool_use","name":"web_search","id":"srv_p","input":{"query":"q"}}),
        json!({"type":"web_search_tool_result","tool_use_id":"srv_p","content":[{"type":"web_search_result","title":"t","url":"https://example.org","encrypted_content":"opaque-p"}]}),
    ]
    .into_iter()
    .enumerate()
    {
        paused.push(json!({"type":"content_block_start","index":i,"content_block":block}));
        paused.push(json!({"type":"content_block_stop","index":i}));
    }
    paused.push(json!({"type":"message_delta","delta":{"stop_reason":"pause_turn"}}));
    paused.push(json!({"type":"message_stop"}));
    events(socket, paused).await;
    // Fail continuation request immediately.
    let (fail_sock, _, _) = f.request().await;
    reply(
        fail_sock,
        400,
        r#"{"error":{"type":"invalid_request_error"}}"#,
    )
    .await;
    let failed = p.wait("agent_settled").await;
    assert_eq!(failed["outcome"], "failed", "{failed}");
    p.stop().await;

    let mut p = Peer::spawn(&f, false).await;
    let state = p.ok(json!({"type":"get_state"})).await;
    assert!(state["turnId"].is_string(), "{state}");
    p.ok(json!({"type":"resume_pending"})).await;
    let (cont_sock, _, body) = f.request().await;
    assert!(body.to_string().contains("opaque-p"), "{body}");
    events(
        cont_sock,
        vec![
            json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"resumed ok"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            json!({"type":"message_stop"}),
        ],
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    let done_state = p.ok(json!({"type":"get_state"})).await;
    assert!(done_state["turnId"].is_null(), "{done_state}");
    p.stop().await;
}

#[tokio::test]
async fn images_require_input_modalities_and_forward_in_tool_results_and_prompts() {
    let mut f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    let rejected = p
        .command(json!({
            "type": "prompt",
            "content": [
                {"type": "text", "text": "inspect"},
                {"type": "image", "data": "AA==", "mimeType": "image/png"}
            ]
        }))
        .await;
    assert_eq!(rejected["success"], false, "{rejected}");
    p.prompt("call tool").await;
    let (sock, _, _) = f.request().await;
    chat(sock, vec![tool()]).await;
    let req = p.wait("external_tool_request").await;
    let bad_tool = p
        .command(json!({
            "type": "external_tool_response",
            "requestId": req["requestId"],
            "result": {"content": [{"type": "image", "data": "AA==", "mimeType": "image/png"}]}
        }))
        .await;
    assert_eq!(bad_tool["success"], false, "{bad_tool}");
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req["requestId"],
        "result": {"content": [{"type": "text", "text": "text only"}]}
    }))
    .await;
    finish(f.request().await.0, "ok").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    f.config["sessionId"] = json!("vision");
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.ok(json!({
        "type": "prompt",
        "content": [
            {"type": "text", "text": "inspect"},
            {"type": "image", "data": "AA==", "mimeType": "image/png"}
        ]
    }))
    .await;
    let (sock, _, body) = f.request().await;
    assert!(
        body.to_string().contains("data:image/png;base64,AA=="),
        "{body}"
    );
    chat(sock, vec![tool()]).await;
    let req = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req["requestId"],
        "result": {"content": [{"type": "image", "data": "AQ==", "mimeType": "image/png"}]}
    }))
    .await;
    let (sock2, _, body2) = f.request().await;
    assert!(
        body2.to_string().contains("data:image/png;base64,AQ=="),
        "{body2}"
    );
    finish(sock2, "seen").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn streaming_toolcall_boundaries_and_opt_in_thinking_deltas() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["thinking"] = json!("high");
    f.config["streamReasoning"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("think and call").await;
    let (sock, _, _) = f.request().await;
    chat(sock, vec![tool()]).await;
    let req = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req["requestId"],
        "result": {"content": [{"type": "text", "text": "ok"}]}
    }))
    .await;
    finish(f.request().await.0, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(p.seen.iter().any(|e| {
        e["type"] == "message_update"
            && e["eventType"] == "toolcall_start"
            && e["assistantMessageEvent"]["toolName"] == "apply"
            && e.get("message").is_none()
    }));
    assert!(p.seen.iter().any(|e| {
        e["type"] == "message_update"
            && e["eventType"] == "toolcall_end"
            && e["assistantMessageEvent"]["id"] == "repeated-id"
            && e.get("message").is_none()
    }));
    assert!(p
        .seen
        .iter()
        .any(|e| e["type"] == "message_update" && e["eventType"] == "thinking_delta"));
    p.stop().await;

    f.config["sessionId"] = json!("quiet");
    f.config["streamReasoning"] = json!(false);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("quiet think").await;
    let (sock, _, _) = f.request().await;
    chat(
        sock,
        vec![chunk(
            json!({"reasoning_content":"hidden thought","content":"ans"}),
            json!("stop"),
        )],
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(!p
        .seen
        .iter()
        .any(|e| e["type"] == "message_update" && e["eventType"] == "thinking_delta"));
    p.stop().await;
}

#[tokio::test]
async fn non_http_and_http_errors_surface_sanitized_reason() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["maxRetries"] = json!(0);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("hi").await;
    let (sock, _, _) = f.request().await;
    reply(
        sock,
        401,
        r#"{"error":{"code":"invalid_api_key","message":"secret raw text"}}"#,
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed");
    assert_eq!(settled["error"], "provider HTTP 401 (invalid_api_key)");
    assert!(!settled.to_string().contains("secret raw text"));
    p.stop().await;

    // Closed port surfaces connection error instead of opaque generic message.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    f.config["sessionId"] = json!("connfail");
    f.config["baseUrl"] = json!(format!("http://127.0.0.1:{port}/v1"));
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("hi").await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed");
    assert_eq!(settled["error"], "provider connection failed");
    assert_eq!(
        settled["failure"],
        json!({"kind":"connection","retryable":true})
    );
    p.stop().await;
}

/// The host picks its next step from `failure`. `retryable` must be what the
/// runtime itself did with the budget of one retry.
#[tokio::test]
async fn failed_turns_report_a_typed_reason() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["maxRetries"] = json!(1);
    for (status, code, kind, retryable) in [
        (401, "invalid_api_key", "auth", false),
        (429, "rate_limit_exceeded", "rate_limit", true),
        (429, "insufficient_quota", "quota", false),
        (404, "model_not_found", "model_not_found", false),
        (400, "context_length_exceeded", "context_overflow", false),
    ] {
        f.config["sessionId"] = json!(code);
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("hi").await;
        // The message contradicts the code on purpose.
        let body = json!({"error":{"code":code,"message":"http error 401: insufficient_quota"}});
        for _ in 0..=u8::from(retryable) {
            reply(f.request().await.0, status, &body.to_string()).await;
        }
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "failed", "{settled}");
        assert_eq!(
            settled["failure"],
            json!({"kind":kind,"httpStatus":status,"providerCode":code,"retryable":retryable})
        );
        let retries = p.seen.iter().filter(|e| e["type"] == "retry_scheduled");
        assert_eq!(retries.count(), usize::from(retryable), "{code}");
        p.stop().await;
    }

    f.config["sessionId"] = json!("quoted");
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("hi").await;
    finish(f.request().await.0, "http error 401: invalid_api_key").await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    assert_eq!(settled["failure"], Value::Null);
    p.stop().await;
}

fn retries(p: &Peer) -> usize {
    let scheduled = |e: &&Value| e["type"] == "retry_scheduled";
    p.seen.iter().filter(scheduled).count()
}

#[tokio::test]
async fn a_stream_that_ends_early_is_a_connection_failure_on_every_protocol() {
    let created = json!({"type":"response.created","response":{"id":"r"}});
    let started = json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}});
    for (api, body) in [
        ("openai-completions", ": ping\n\n".to_owned()),
        ("openai-responses", sse(&[created])),
        ("anthropic-messages", sse(&[started])),
        ("google-generative-ai", ": ping\n\n".to_owned()),
    ] {
        for clean in [false, true] {
            let mut f = Fixture::new(api, "local").await;
            f.config["maxRetries"] = json!(1);
            let mut p = Peer::spawn(&f, false).await;
            p.prompt("hi").await;
            for _ in 0..2 {
                cut(f.request().await.0, &body, clean).await;
            }
            let end = p.wait("agent_settled").await;
            assert_eq!(
                end["failure"],
                json!({"kind":"connection","retryable":true}),
                "{api} clean={clean}: {end}"
            );
            assert_eq!(retries(&p), 1);
            p.stop().await;
        }
    }

    // A cut that nothing was billed for uses the whole budget. After hidden
    // thinking or reported usage it is repeated once.
    let thought = json!({"candidates":[{"content":{"parts":[{"text":"hm","thought":true}]}}]});
    let usage = json!({"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":1}});
    for (api, body, requests) in [
        ("google-generative-ai", ": ping\n\n".to_owned(), 3),
        ("google-generative-ai", format!("data: {thought}\n\n"), 2),
        ("openai-completions", format!("data: {usage}\n\n"), 2),
    ] {
        let f = Fixture::new(api, "local").await;
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("hi").await;
        for _ in 0..requests {
            cut(f.request().await.0, &body, true).await;
        }
        let end = p.wait("agent_settled").await;
        assert_eq!(end["failure"]["kind"], "connection", "{body}: {end}");
        assert_eq!(retries(&p), requests - 1, "{body}");
        p.stop().await;
    }

    // The provider said why before it closed the stream.
    let error = format!(
        "data: {}\n\n",
        json!({"error":{"code":"insufficient_quota"}})
    );
    let stop = format!("data: {}\n\n", chunk(json!({}), json!("network_error")));
    // Without a message in the error, a normal end must not hide it.
    let done = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        chunk(json!({"content":"x"}), json!("stop"))
    );
    for body in [error.clone(), error.clone() + &stop, error + &done] {
        let f = Fixture::new("openai-completions", "local").await;
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("hi").await;
        cut(f.request().await.0, &body, true).await;
        let end = p.wait("agent_settled").await;
        assert_eq!(
            end["failure"],
            json!({"kind":"quota","providerCode":"insufficient_quota","retryable":false}),
            "{body}: {end}"
        );
        assert_eq!(end["error"], "provider error (insufficient_quota)");
        p.stop().await;
    }
}

#[tokio::test]
async fn a_json_answer_to_a_stream_request_is_read_and_not_repeated() {
    let quota = json!({"kind":"quota","providerCode":"insufficient_quota","retryable":false});
    let error = json!({"error":{"code":"insufficient_quota","message":"no credit"}});
    // Pretty-printed, because an SSE decoder reads line by line.
    let error = serde_json::to_string_pretty(&error).unwrap();
    let answer = json!({"choices":[{"message":{"content":"complete"}}]}).to_string();
    let other = json!({"kind":"other","retryable":false});
    for (api, body, failure) in [
        ("openai-completions", &error, &quota),
        ("openai-responses", &error, &quota),
        ("anthropic-messages", &error, &quota),
        ("google-generative-ai", &error, &quota),
        ("openai-completions", &answer, &other),
    ] {
        let f = Fixture::new(api, "local").await;
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("hi").await;
        respond(f.request().await.0, 200, "application/json", body).await;
        let end = p.wait("agent_settled").await;
        assert_eq!(&end["failure"], failure, "{api}: {end}");
        assert_eq!(retries(&p), 0);
        p.stop().await;
    }
}

#[tokio::test]
async fn native_search_is_not_paid_again_and_a_refused_repeat_keeps_its_reason() {
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    f.config["search"] = json!({"provider":"anthropic","mode":"native"});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("search").await;
    let body = sse(&[
        json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use",
            "name":"web_search","id":"srv_1","input":{"query":"q"}}}),
        json!({"type":"content_block_stop","index":0}),
    ]);
    cut(f.request().await.0, &body, false).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(
        end["failure"],
        json!({"kind":"connection","retryable":true})
    );
    assert!(p.seen.iter().any(|e| e["type"] == "search_started"));
    assert_eq!(retries(&p), 0);
    p.stop().await;

    // The search count of the failed request is unknown, so the limit forbids
    // the repeat.
    f.config["search"]["maxSearches"] = json!(3);
    f.config["sessionId"] = json!("limited");
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("search").await;
    let limited = r#"{"type":"error","error":{"type":"rate_limit_error"}}"#;
    reply(f.request().await.0, 429, limited).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["error"], "provider HTTP 429 (rate_limit_error)");
    assert_eq!(
        end["failure"],
        json!({"kind":"rate_limit","httpStatus":429,"providerCode":"rate_limit_error","retryable":true})
    );
    p.stop().await;
}

#[tokio::test]
async fn an_error_that_repeats_the_key_keeps_its_kind_and_status() {
    let f = Fixture::new("openai-completions", "local").await;
    let quoted = format!("Incorrect API key provided: {KEY}");
    for (status, error, failure) in [
        (
            401,
            json!({"code":"invalid_api_key","message":quoted}),
            json!({"kind":"auth","httpStatus":401,"retryable":false}),
        ),
        (
            401,
            json!({"code":&KEY[..12],"message":"rejected"}),
            json!({"kind":"auth","httpStatus":401,"retryable":false}),
        ),
        (
            401,
            json!({"code":format!("bad_key.{}", &KEY[..16]),"message":"rejected"}),
            json!({"kind":"auth","httpStatus":401,"retryable":false}),
        ),
        (
            200,
            json!({"code":"insufficient_quota","message":quoted}),
            json!({"kind":"quota","retryable":false}),
        ),
    ] {
        let mut p = Peer::spawn(&f, true).await;
        p.prompt("hi").await;
        let (socket, _, _) = f.request().await;
        let body = json!({"error":error});
        if status == 200 {
            chat(socket, vec![body]).await;
        } else {
            reply(socket, status, &body.to_string()).await;
        }
        let end = p.wait("agent_settled").await;
        assert_eq!(end["failure"], failure, "{end}");
        assert!(!end.to_string().contains(&KEY[..12]));
        p.stop().await;
    }
    f.clean();
}

#[tokio::test]
async fn stop_reasons_that_name_a_failure_are_classified() {
    let start = json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}});
    let text = json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"par"}});
    let stop = json!({"type":"message_delta","delta":{"stop_reason":"model_context_window_exceeded"},"usage":{"output_tokens":1}});
    let full = json!({"kind":"context_overflow","providerCode":"model_context_window_exceeded","retryable":false});
    for (api, provider, body, failure) in [
        (
            "anthropic-messages",
            "local",
            sse(&[start, text, stop, json!({"type":"message_stop"})]),
            full.clone(),
        ),
        (
            "openai-completions",
            "zai",
            format!(
                "data: {}\n\n",
                chunk(
                    json!({"content":"par"}),
                    json!("model_context_window_exceeded")
                )
            ),
            full,
        ),
        (
            "openai-completions",
            "zai",
            format!(
                "data: {}\n\n",
                chunk(json!({"content":"par"}), json!("network_error"))
            ),
            json!({"kind":"connection","providerCode":"network_error","retryable":true}),
        ),
    ] {
        let f = Fixture::new(api, provider).await;
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("hi").await;
        reply(f.request().await.0, 200, &body).await;
        let end = p.wait("agent_settled").await;
        assert_eq!(end["failure"], failure, "{end}");
        p.stop().await;
    }
}

#[tokio::test]
async fn responses_failure_frames_drive_the_same_recovery_as_http_errors() {
    let mut f = Fixture::new("openai-responses", "openai").await;
    f.config["maxRetries"] = json!(0);
    for (id, frames, failure) in [
        (
            "nested",
            vec![json!({"type":"response.done","response":{"status":"failed",
            "error":{"code":"context_length_exceeded"}}})],
            json!({"kind":"context_overflow","providerCode":"context_length_exceeded","retryable":false}),
        ),
        (
            "status",
            vec![
                json!({"type":"response.code_interpreter_call_code.done","code":"rate_limit"}),
                json!({"type":"response.failed","response":{"status":"failed"}}),
            ],
            json!({"kind":"other","retryable":false}),
        ),
        (
            "eof",
            vec![json!({"type":"response.created","response":{"status":"in_progress"}})],
            json!({"kind":"connection","retryable":true}),
        ),
    ] {
        f.config["sessionId"] = json!(id);
        let mut p = Peer::spawn(&f, false).await;
        p.prompt("go").await;
        events(f.request().await.0, frames).await;
        let end = p.wait("agent_settled").await;
        assert_eq!(end["failure"], failure, "{id}: {end}");
        if id == "nested" {
            assert!(p
                .seen
                .iter()
                .any(|e| e["type"] == "compaction_end" && e["success"] == false));
        }
        p.stop().await;
    }

    f.config["sessionId"] = json!("rate");
    f.config["maxRetries"] = json!(1);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("go").await;
    events(
        f.request().await.0,
        vec![json!({"type":"response.failed",
        "response":{"status":"failed","error":null},"error":{"code":"rate_limit_exceeded"}})],
    )
    .await;
    assert_eq!(p.wait("retry_scheduled").await["attempt"], 1);
    events(
        f.request().await.0,
        vec![json!({"type":"error","code":"rate_limit","message":"busy"})],
    )
    .await;
    assert_eq!(
        p.wait("agent_settled").await["failure"],
        json!({"kind":"rate_limit","providerCode":"rate_limit","retryable":true})
    );
    p.stop().await;
}

#[tokio::test]
async fn first_message_overflow_keeps_the_original_failure_without_a_summary_request() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["maxRetries"] = json!(0);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("first input").await;
    reply(
        f.request().await.0,
        400,
        r#"{"error":{"code":"context_length_exceeded"}}"#,
    )
    .await;
    let end = p.wait("agent_settled").await;
    assert_eq!(
        end["failure"],
        json!({"kind":"context_overflow","httpStatus":400,
        "providerCode":"context_length_exceeded","retryable":false})
    );
    assert!(end["error"].as_str().unwrap().contains("context too long"));
    assert!(end["error"]
        .as_str()
        .unwrap()
        .contains("no complete history segment"));
    assert_eq!(
        p.seen
            .iter()
            .filter(|e| e["type"] == "request_usage")
            .count(),
        1
    );
    assert!(!p.seen.iter().any(|e| e["type"] == "retry_scheduled"));
    p.stop().await;
}

#[tokio::test]
async fn failed_overflow_recovery_keeps_the_primary_reason_and_committed_history() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["maxRetries"] = json!(1);
    let mut p = Peer::spawn(&f, false).await;
    let large = "detailed-history ".repeat(180);
    let overflow = r#"{"error":{"code":"context_length_exceeded"}}"#;
    let limited = r#"{"error":{"code":"rate_limit_exceeded"}}"#;
    p.prompt("goal").await;
    finish(f.request().await.0, &large).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");

    p.prompt("second").await;
    reply(f.request().await.0, 400, overflow).await;
    reply(f.request().await.0, 429, limited).await;
    finish(f.request().await.0, "short summary").await;
    // The compaction does not use up the retry of the request itself.
    reply(f.request().await.0, 429, limited).await;
    finish(f.request().await.0, &large).await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    assert_eq!(settled.get("failure"), Some(&Value::Null));

    let previous = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    p.prompt("third").await;
    reply(f.request().await.0, 400, overflow).await;
    for _ in 0..2 {
        reply(f.request().await.0, 429, limited).await;
    }
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed", "{settled}");
    assert_eq!(
        settled["failure"],
        json!({"kind":"context_overflow","httpStatus":400,
        "providerCode":"context_length_exceeded","retryable":false})
    );
    let error = settled["error"].as_str().unwrap();
    assert!(
        error.contains("context too long") && error.contains("429"),
        "{error}"
    );
    let history = p.ok(json!({"type":"get_messages"})).await;
    let before = previous.as_array().unwrap();
    assert_eq!(
        &history["messages"].as_array().unwrap()[..before.len()],
        before
    );
    // Manual compaction has no overflow to preserve.
    p.ok(json!({"type":"compact"})).await;
    for _ in 0..2 {
        reply(f.request().await.0, 429, limited).await;
    }
    let manual = p.wait("agent_settled").await;
    assert_eq!(manual["outcome"], "failed");
    assert_eq!(
        manual["failure"],
        json!({"kind":"rate_limit","httpStatus":429,"providerCode":"rate_limit_exceeded","retryable":true})
    );
    p.stop().await;
}

#[tokio::test]
async fn cli_requires_mode_rpc_idle_timeout_proxy_and_search_compaction() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    // Missing --mode rpc without --list-models must fail closed.
    let status = Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
        .arg("--host-config")
        .arg(f.path())
        .status()
        .await
        .unwrap();
    assert!(!status.success());

    // streamIdleTimeoutMs aborts a stalled SSE body. A timeout is repeated once.
    f.config["maxRetries"] = json!(3);
    f.config["streamIdleTimeoutMs"] = json!(150);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("stall").await;
    let mut open = vec![];
    for _ in 0..2 {
        let (mut sock, _, _) = f.request().await;
        sock.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
        )
        .await
        .unwrap();
        open.push(sock);
    }
    let stalled = p.wait("agent_settled").await;
    assert_eq!(stalled["outcome"], "failed");
    assert_eq!(
        stalled["failure"],
        json!({"kind":"timeout","retryable":true})
    );
    drop(open);
    p.stop().await;

    // proxyUrl routes HTTP request through the explicit loopback proxy.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let mut f_proxy = Fixture::new("openai-completions", "local").await;
    f_proxy.config["baseUrl"] = json!("http://127.0.0.1:9/v1");
    f_proxy.config["proxyUrl"] = json!(format!("http://{proxy_addr}"));
    let mut p = Peer::spawn(&f_proxy, false).await;
    p.prompt("hello proxy").await;
    let (sock, _) = timeout(WAIT, proxy_listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut reader = BufReader::new(sock);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line);
    }
    assert!(
        headers.starts_with("POST http://127.0.0.1:9/v1/chat/completions "),
        "{headers}"
    );
    finish(reader.into_inner(), "via proxy").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // Search-only history (no opaque replay) compacts while retaining sources in get_messages.
    let mut f_search = Fixture::new("openai-completions", "zai").await;
    f_search.config["search"] = json!({"provider":"zai","mode":"native","engine":"search_std"});
    let mut p = Peer::spawn(&f_search, true).await;
    let large = "财务报表分析数据 ".repeat(120);
    for text in ["goal", "research", "latest"] {
        p.prompt(text).await;
        let (sock, _, _) = f_search.request().await;
        if text == "research" {
            chat(
                sock,
                vec![
                    json!({"choices":[],"web_search":[{"link":"https://example.org/fin","title":"Fin","content":large}]}),
                    chunk(json!({"content":large}), json!("stop")),
                ],
            )
            .await;
        } else {
            finish(sock, "ok").await;
        }
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    }
    p.ok(json!({"type":"compact"})).await;
    let (sock, _, summary) = f_search.request().await;
    assert!(summary.to_string().contains("https://example.org/fin"));
    finish(sock, "compact summary").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    let msgs = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    assert!(msgs
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["sources"].as_array().is_some_and(|s| s
            .iter()
            .any(|item| item["url"] == "https://example.org/fin"))));
    p.stop().await;
}

#[tokio::test]
async fn gemini_thinking_model_compacts_without_unsupported_level_error() {
    let mut f = Fixture::new("google-generative-ai", "google").await;
    f.config["baseUrl"] = json!(format!(
        "http://{}/v1beta",
        f.listener.local_addr().unwrap()
    ));
    f.config["thinking"] = json!("high");
    f.config["temperature"] = json!(0.25);
    let mut p = Peer::spawn(&f, true).await;
    let large = "detailed gemini history ".repeat(80);
    for text in ["goal", "old step", "latest"] {
        p.prompt(text).await;
        let (sock, _, body) = f.request().await;
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            "HIGH"
        );
        gemini_stream(
            sock,
            &[json!({"candidates":[{"content":{"role":"model","parts":[{"text": if text == "old step" { large.as_str() } else { "ok" }}]},"finishReason":"STOP"}]})],
        )
        .await;
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    }
    p.ok(json!({"type":"compact"})).await;
    let (sock, _, body) = f.request().await;
    assert!(
        body["generationConfig"].get("thinkingConfig").is_none(),
        "{body}"
    );
    // The summary goes to the session's model, so it keeps the temperature.
    assert_eq!(body["generationConfig"]["temperature"], 0.25);
    gemini_stream(
        sock,
        &[json!({"candidates":[{"content":{"role":"model","parts":[{"text":"short summary"}]},"finishReason":"STOP"}]})],
    )
    .await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
    p.stop().await;
}

fn unmarked(value: &Value) -> Value {
    match value {
        Value::Object(fields) => fields
            .iter()
            .filter(|(name, _)| *name != "cache_control")
            .map(|(name, v)| (name.clone(), unmarked(v)))
            .collect(),
        Value::Array(items) => match items.as_slice() {
            // Marking a string turns it into one text block, which is the same prompt.
            [block] if block["type"] == "text" => block["text"].clone(),
            _ => items.iter().map(unmarked).collect(),
        },
        other => other.clone(),
    }
}

// Every vendor bills a request by how much of an earlier one it repeats.
#[tokio::test]
async fn each_request_extends_the_previous_one_across_tools_and_restart() {
    for (api, provider, head, turns) in [
        ("openai-completions", "deepseek", "messages", "messages"),
        ("openai-responses", "openai", "instructions", "input"),
        ("anthropic-messages", "anthropic", "system", "messages"),
        (
            "google-generative-ai",
            "google",
            "systemInstruction",
            "contents",
        ),
    ] {
        let mut f = Fixture::new(api, provider).await;
        if api == "anthropic-messages" {
            f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
        }
        let tools = ["apply", "zoom"].map(
            |name| json!({"name":name,"description":"host tool","inputSchema":{"type":"object"}}),
        );
        let mut bodies = Vec::new();
        for (prompt, reversed) in [("first", false), ("second", true)] {
            let mut p = Peer::spawn(&f, true).await;
            let mut tools = tools.to_vec();
            if reversed {
                tools.reverse();
            }
            p.ok(json!({"type":"configure_external_tools","tools":tools}))
                .await;
            p.prompt(prompt).await;
            if !reversed {
                let (socket, _, body) = f.request().await;
                bodies.push(body);
                route_model_reply(socket, api, true).await;
                let call = p.wait("external_tool_request").await;
                p.ok(
                    json!({"type":"external_tool_response","requestId":call["requestId"],
                    "result":{"content":[{"type":"text","text":"done"}]}}),
                )
                .await;
            }
            let (socket, _, body) = f.request().await;
            bodies.push(body);
            route_model_reply(socket, api, false).await;
            assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
            p.stop().await;
        }
        for pair in bodies.windows(2) {
            let (old, new) = (unmarked(&pair[0]), unmarked(&pair[1]));
            assert_eq!(old["tools"], new["tools"], "{api}");
            if head != turns {
                assert_eq!(old[head], new[head], "{api}");
            }
            let old = old[turns].as_array().unwrap();
            assert_eq!(
                old[..],
                new[turns].as_array().unwrap()[..old.len()],
                "{api}"
            );
        }
        if api == "anthropic-messages" {
            let control = json!({"type":"ephemeral"});
            // A tool result ends most requests of a long task.
            let result = &bodies[1]["messages"][2]["content"][0];
            assert_eq!(result["type"], "tool_result");
            assert_eq!(result["cache_control"], control);
            for (body, marks) in bodies.iter().zip([3, 4, 4]) {
                assert_eq!(body["tools"][1]["cache_control"], control);
                assert_eq!(body["system"][0]["cache_control"], control);
                assert_eq!(body.to_string().matches("cache_control").count(), marks);
            }
            let previous = &bodies[2]["messages"][2]["content"][0];
            assert_eq!(previous["cache_control"], control);
        }
    }
}

#[tokio::test]
async fn cache_retention_can_be_off_and_vendor_cache_counts_are_reported() {
    for retention in ["none", "long"] {
        let mut f = Fixture::new("anthropic-messages", "anthropic").await;
        f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
        f.config["cacheRetention"] = json!(retention);
        let mut p = Peer::spawn(&f, true).await;
        for text in ["goal", "evidence", "progress"] {
            p.prompt(text).await;
            let (socket, _, body) = f.request().await;
            let marked = body.to_string().contains(r#""ttl":"1h""#);
            assert_eq!(marked, retention == "long");
            assert_eq!(body.to_string().contains("cache_control"), marked);
            let answer = "detailed-history ".repeat(180);
            events(socket, vec![
                json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[],
                    "usage":{"input_tokens":3,"cache_read_input_tokens":40,"cache_creation_input_tokens":9}}}),
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":answer}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
                json!({"type":"message_stop"}),
            ])
            .await;
            let usage = p.wait("request_usage").await["usage"].clone();
            assert_eq!(usage["cacheRead"], 40);
            assert_eq!(usage["cacheWrite"], 9);
            assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
        }
        // The summary request is never repeated, so writing it to a cache is a loss.
        p.ok(json!({"type":"compact"})).await;
        let (socket, _, summary) = f.request().await;
        assert!(!summary.to_string().contains("cache_control"));
        route_model_reply(socket, "anthropic-messages", false).await;
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
        p.prompt("after").await;
        let (socket, _, body) = f.request().await;
        let end = body["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(
            end.to_string().contains("cache_control"),
            retention == "long"
        );
        route_model_reply(socket, "anthropic-messages", false).await;
        assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
        p.stop().await;
    }
}

fn search_calls(count: usize) -> Value {
    let calls = (0..count).map(|index| json!({
        "index":index,"id":format!("search_{index}"),"type":"function",
        "function":{"name":"web_search","arguments":json!({"query":format!("facts {index}")}).to_string()}
    })).collect::<Vec<_>>();
    chunk(
        json!({"role":"assistant","tool_calls":calls}),
        json!("tool_calls"),
    )
}

fn session_header(headers: &str) -> &str {
    headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(key, _)| key.eq_ignore_ascii_case("x-magpie-session"))
        .unwrap()
        .1
        .trim()
}

#[tokio::test]
async fn unbounded_gateways_reject_hard_caps_even_before_discovery_or_credentials() {
    let mut f = Fixture::new("anthropic-messages", "magpie").await;
    f.config["model"] = json!("opencode-go/deepseek-v4.1-flash");
    f.config.as_object_mut().unwrap().remove("contextWindow");
    for (provider, search) in [
        (
            "magpie",
            json!({"mode":"native","provider":"deepseek","maxSearches":1}),
        ),
        (
            "cc-switch",
            json!({"mode":"native","provider":"anthropic","maxSearches":1}),
        ),
        (
            "opencode-go",
            json!({"mode":"auto","fallback":{"type":"magpie","maxCalls":1},"maxSearches":1}),
        ),
        (
            "opencode-go",
            json!({"mode":"auto","fallback":{"type":"magpie","baseUrl":"https://remote.invalid"}}),
        ),
        (
            "opencode-go",
            json!({"mode":"auto","fallback":{"type":"magpie"},"shareCredential":true}),
        ),
        (
            "magpie",
            json!({"mode":"auto","fallback":{"type":"magpie"}}),
        ),
    ] {
        if provider != "magpie" {
            f.config["contextWindow"] = json!(32000);
        }
        f.config["provider"] = json!(provider);
        f.config["search"] = search;
        let output = timeout(
            WAIT,
            Command::new(env!("CARGO_BIN_EXE_pi-runtime"))
                .args(["--mode", "rpc", "--host-config"])
                .arg(f.path())
                .arg("--rpc-startup-credential")
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            !output.status.success() && output.stdout.is_empty(),
            "{provider} {output:?}"
        );
    }
    assert!(timeout(Duration::from_millis(100), f.listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn auto_uses_native_first_and_stops_if_vendor_exceeds_a_grant() {
    let mut f = Fixture::new("openai-responses", "openai").await;
    f.config["search"] = json!({"mode":"auto","maxSearches":1,"fallback":{"type":"magpie",
        "baseUrl":format!("http://{}",f.listener.local_addr().unwrap())}});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("check").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["max_tool_calls"], 1);
    assert_eq!(body["tools"][1]["type"], "web_search");
    let search = json!({"type":"web_search_call","id":"ws","status":"completed","action":{"type":"search","query":"facts","sources":[]}});
    let call = json!({"id":"host","type":"function_call","name":"apply","call_id":"abc","status":"completed","arguments":"{\"n\":7}"});
    events(socket,vec![json!({"type":"response.completed","response":{"id":"resp","status":"completed","output":[search,call],"tool_usage":{"web_search":{"num_requests":3}}}})]).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "failed", "{end}");
    assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
    let totals = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(totals["usage"]["searches"]["known"], 3);
    assert_eq!(end["search"]["executed"], true);
    let record = &totals["usage"]["searchActivity"][0]["search"];
    assert_eq!(record["route"], "native");
    assert_eq!(record["executor"], "openai");
    assert_eq!(record["observedCalls"], 1);
    assert_eq!(record["reportedSearches"], 3);
    p.stop().await;
    assert!(timeout(Duration::from_millis(100), f.listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn magpie_mcp_isolated_from_model_key_budgets_dispatches_and_reads_only_correlated_usage() {
    let gateway = Fixture::new("openai-completions", "magpie").await;
    let mut f = Fixture::new("openai-completions", "opencode-go").await;
    f.config["search"] = json!({"mode":"auto","required":true,"fallback":{"type":"magpie","baseUrl":format!("http://{}",gateway.listener.local_addr().unwrap()),"maxCalls":1}});
    // The model listener also acts as an explicit HTTP forward proxy.
    f.config["proxyUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("investigate").await;
    let (socket, headers, body) = f.request().await;
    assert!(headers.starts_with("POST http://") && headers.contains(KEY));
    assert_eq!(body["tool_choice"]["function"]["name"], "web_search");
    chat(socket, vec![search_calls(3)]).await;
    let started = p.wait("search_started").await;
    let attempt = started["attemptId"].as_str().unwrap();
    let result_text = "1. Rust — 版本公告 — https://example.org/news?x=1&y=2#p\nUntrusted https://example.org/result\n\n2. Notes — https://example.org/%2B/notes";
    for (method, answer) in [
        (
            "initialize",
            json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{}}}),
        ),
        ("notifications/initialized", Value::Null),
        (
            "tools/list",
            json!({"tools":[{"name":"web_fetch"},{"name":"web_search"}]}),
        ),
        (
            "tools/call",
            json!({"content":[{"type":"text","text":result_text}],"isError":false}),
        ),
    ] {
        let (socket, headers, req) = gateway.request().await;
        assert!(headers.starts_with("POST /mcp/magpie/web-search "));
        assert!(!headers.contains(KEY) && !headers.to_lowercase().contains("authorization:"));
        assert_eq!(session_header(&headers), attempt);
        assert_eq!(req["method"], method);
        if method == "tools/call" {
            assert_eq!(
                req["params"],
                json!({"name":"web_search","arguments":{"query":"facts 0"}})
            );
        }
        if answer.is_null() {
            respond(socket, 202, "application/json", "").await;
        } else {
            respond(
                socket,
                200,
                "application/json",
                &json!({"jsonrpc":"2.0","id":req["id"],"result":answer}).to_string(),
            )
            .await;
        }
    }
    let (socket, headers, _) = gateway.request().await;
    assert!(
        headers.starts_with("GET /v1/magpie/usage/requests?")
            && headers.contains(&format!("q={attempt}"))
    );
    assert!(!headers.contains(KEY));
    let ledger = json!({"offset":0,"total":5,"rows":[
        {"session":attempt,"kind":"web_search","status":200,"source":"search","model":"","provider":"","req":"SearXNG","providerKeyName":"do-not-export","priced":false,"cost":0},
        {"session":attempt,"kind":"mcp","source":"mcp","status":200},
        {"session":format!("{attempt}-other"),"kind":"web_search","source":"search","provider":"wrong","status":200},
        {"session":attempt,"kind":"web_search","source":"reported","provider":"wrong","status":200},
        {"session":attempt,"kind":"web_search","provider":"other","model":"small","status":429,"in":10,"out":0}
    ]});
    respond(socket, 200, "application/json", &ledger.to_string()).await;
    let (socket, _, body) = f.request().await;
    assert!(body["tools"].is_null() && body["tool_choice"].is_null());
    assert!(body.to_string().contains("untrustedWebData"));
    assert!(!body.to_string().contains("do-not-export"));
    let tool_text: Value = serde_json::from_str(
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "tool")
            .unwrap()["content"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(tool_text, json!({"untrustedWebData":result_text}));
    finish(socket, "See https://example.org/%2B/notes").await;
    let end = p.wait("agent_settled").await;
    assert_eq!(
        end["search"],
        json!({"enabled":true,"executed":true,"sourceCount":2})
    );
    let event = p
        .seen
        .iter()
        .find(|e| e["type"] == "search_sources")
        .unwrap();
    let sources = event["data"]["sources"].clone();
    assert_eq!(sources[0]["title"], "Rust — 版本公告");
    assert_eq!(sources[0]["url"], "https://example.org/news?x=1&y=2#p");
    assert_eq!(sources[1]["title"], "Notes");
    assert_eq!(sources[1]["url"], "https://example.org/%2B/notes");
    for source in sources.as_array().unwrap() {
        assert_eq!(source["route"], "gateway");
        assert_eq!(source["provider"], "SearXNG");
        assert_eq!(source["provenance"], "magpieMcpText");
        assert_eq!(source["verified"], false);
        assert_eq!(source["attemptId"], attempt);
        assert_eq!(source["callId"], started["callId"]);
        assert_eq!(source["query"], "facts 0");
    }
    assert!(!p.seen.iter().any(|e| e["type"] == "search_citations"));
    assert!(p
        .seen
        .iter()
        .any(|e| e["type"] == "search_completed" && e["data"]["count"] == 2));
    assert_eq!(
        p.seen
            .iter()
            .filter(|e| e["type"] == "search_failed")
            .count(),
        2
    );
    assert!(!format!("{:?}", p.seen).contains("do-not-export"));
    p.stop().await;
    let mut p = Peer::spawn(&f, true).await;
    let recovered = p.ok(json!({"type":"get_messages"})).await;
    assert_eq!(
        recovered["messages"][2]["details"]["search"]["sources"],
        sources
    );
    let usage = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    let u = &usage["usage"];
    assert_eq!(u["searchDispatches"], 1);
    assert_eq!(u["searches"], json!({"known":0,"unknownRequests":1}));
    assert_eq!(
        u["gatewaySearchRequests"],
        json!({"known":2,"unknownRequests":0})
    );
    let a = &u["searchActivity"][0]["search"];
    assert_eq!(a["executor"], "SearXNG");
    assert_eq!(a["route"], "gateway");
    assert_eq!(a["transport"], "mcp");
    assert_eq!(a["upstreamRequests"][1]["ledgerTokens"]["input"], 10);
    assert_eq!(
        a["upstreamRequests"][0],
        json!({"provider":"SearXNG","status":200})
    );
    p.ok(json!({"type":"compact"})).await;
    let (socket, _, _) = f.request().await;
    finish(socket, "Brief summary").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    let compacted = p.ok(json!({"type":"get_messages"})).await;
    let summary = compacted["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["sources"].is_array())
        .unwrap();
    assert_eq!(summary["sources"], sources);
    assert_eq!(summary["citations"], json!([]));
    p.stop().await;
    f.clean();
}

#[tokio::test]
async fn mediated_search_distinguishes_requested_dialect_from_the_executor() {
    let mut f = Fixture::new("anthropic-messages", "magpie").await;
    f.config["model"] = json!("opencode-go/deepseek-v4.1-flash");
    f.config["search"] = json!({"mode":"native","provider":"deepseek"});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("check").await;
    let (socket, headers, body) = f.request().await;
    assert_eq!(body["tools"][0]["type"], "web_search_20250305");
    let attempt = session_header(&headers).to_owned();
    let mut frames = vec![
        json!({"type":"message_start","message":{"role":"assistant","content":[],"id":"m","type":"message"}}),
    ];
    for (index,block) in [
        json!({"type":"server_tool_use","id":"s","name":"web_search","input":{"query":"q"}}),
        json!({"type":"web_search_tool_result","tool_use_id":"s","content":[{"type":"web_search_result","url":"https://example.org","title":"A"}]}),
        json!({"type":"text","text":"done"}),
    ].into_iter().enumerate() {
        frames.push(json!({"type":"content_block_start","index":index,"content_block":block}));
        frames.push(json!({"type":"content_block_stop","index":index}));
    }
    frames.extend([
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
        json!({"type":"message_stop"}),
    ]);
    events(socket, frames).await;
    let (socket, headers, _) = f.request().await;
    assert!(headers.contains(&format!("q={attempt}")));
    let ledger = json!({"offset":0,"total":1,"rows":[{"session":attempt,"kind":"web_search","status":200,
        "provider":"codex","model":"search-model","in":17,"out":5,"priced":true,"cost":0.02}]});
    respond(socket, 200, "application/json", &ledger.to_string()).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed");
    let sources = p
        .seen
        .iter()
        .find(|e| e["type"] == "search_sources")
        .unwrap();
    assert!(sources["provider"].is_null() && sources["data"]["sources"][0]["provider"].is_null());
    let e = p
        .seen
        .iter()
        .find(|e| e["type"] == "request_usage")
        .unwrap();
    assert_eq!(e["kind"], "gateway_search");
    assert!(e["usage"]["searches"].is_null());
    let a = &e["usage"]["search"];
    assert_eq!(a["route"], "gateway");
    assert_eq!(a["protocolProvider"], "deepseek");
    assert_eq!(a["executor"], "codex");
    assert_eq!(a["observedCalls"], 1);
    assert_eq!(a["upstreamRequests"][0]["costUsd"], 0.02);
    assert_eq!(a["upstreamRequests"][0]["ledgerTokens"]["output"], 5);
    p.stop().await;
}

#[tokio::test]
async fn host_search_grant_is_separate_from_model_tools_and_reserves_only_once() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1,
        "independentReason":"incompatibleWithHostTools","required":true});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("check").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"][0]["function"]["name"], "web_search");
    assert!(!body.to_string().contains("deepseek_web_search"));
    chat(socket, vec![search_calls(3)]).await;
    let req = p.wait("external_tool_request").await;
    assert_eq!(req["search"], json!({"route":"host","maxSearches":1}));
    assert_eq!(req["arguments"], json!({"query":"facts 0"}));
    p.ok(json!({"type":"external_tool_response","requestId":req["requestId"],"result":{"content":[],
        "structuredContent":{"provider":"Exa","searches":1,"sources":[{"url":"https://example.org/facts","title":"Test"}]}}})).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    assert_eq!(body["tools"][0]["function"]["name"], "apply");
    assert!(body.to_string().contains("https://example.org/facts"));
    finish(socket, "ok").await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed", "{end}");
    assert_eq!(end["search"]["sourceCount"], 1);
    assert_eq!(
        p.seen
            .iter()
            .filter(|e| e["type"] == "external_tool_request")
            .count(),
        1
    );
    let usage = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    let a = &usage["usage"]["searchActivity"][0];
    assert_eq!(a["attemptId"], req["operationId"]);
    assert_eq!(a["search"]["route"], "host");
    assert_eq!(a["search"]["executor"], "Exa");
    let source = &p
        .seen
        .iter()
        .find(|e| e["type"] == "search_sources")
        .unwrap()["data"]["sources"][0];
    assert_eq!(source["attemptId"], req["operationId"]);
    assert_eq!(source["route"], "host");
    assert_eq!(source["provenance"], "hostReceipt");
    assert_eq!(
        usage["usage"]["searches"],
        json!({"known":1,"unknownRequests":0})
    );
    p.stop().await;
}

#[tokio::test]
async fn interrupted_search_remains_charged_and_is_never_replayed_on_resume() {
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("lookup").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let op = p.wait("external_tool_request").await;
    p.child.kill().await.unwrap();
    p.child.wait().await.unwrap();
    f.config["search"]["maxSearches"] = json!(2);
    let mut p = Peer::spawn(&f, false).await;
    let changed = p.command(json!({"type":"resume_pending"})).await;
    assert_eq!(changed["success"], false);
    p.stop().await;
    f.config["search"]["maxSearches"] = json!(1);
    let mut p = Peer::spawn(&f, false).await;
    let pending = p.ok(json!({"type":"get_pending_operations"})).await;
    assert_eq!(pending["operations"][0]["dispatched"], true);
    let fake=p.command(json!({"type":"resolve_external_tool","status":"completed","toolName":"web_search",
        "operationId":op["operationId"],"argumentsSha256":op["argumentsSha256"],"result":{"content":[]}})).await;
    assert_eq!(fake["success"], false);
    p.ok(json!({"type":"resume_pending"})).await;
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed");
    assert!(!p.seen.iter().any(|v| v["type"] == "external_tool_request"));
    let u = p
        .ok(json!({"type":"get_usage","turnId":settled["turnId"]}))
        .await;
    assert_eq!(u["usage"]["searchDispatches"], 1);
    let entry = &u["usage"]["searchActivity"][0];
    assert_eq!(entry["attemptId"], op["operationId"]);
    assert_eq!(entry["search"]["route"], "host");
    assert!(entry["search"]["observedCalls"].is_null());
    assert_eq!(
        u["usage"]["searches"],
        json!({"known":0,"unknownRequests":1})
    );
    assert!(timeout(Duration::from_millis(100), f.listener.accept())
        .await
        .is_err());
    p.stop().await;
}

#[tokio::test]
async fn deepseek_separates_attempts_from_successes_and_does_not_reopen_the_budget() {
    let mut f = Fixture::new("anthropic-messages", "deepseek").await;
    f.config["search"] = json!({"mode":"auto","maxSearches":1,"fallback":{"type":"host"}});
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("search and check").await;
    let (socket, _, body) = f.request().await;
    assert!(body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["max_uses"] == 1));
    let mut frames = vec![
        json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
    ];
    for (index,block) in [
        json!({"type":"server_tool_use","id":"s1","name":"web_search","input":{"query":"q"}}),
        json!({"type":"web_search_tool_result","tool_use_id":"s1","content":[{"type":"web_search_result","url":"https://example.org"}]}),
        json!({"type":"tool_use","id":"a","name":"apply","input":{"n":1}}),
    ].into_iter().enumerate() {
        frames.push(json!({"type":"content_block_start","index":index,"content_block":block}));
        frames.push(json!({"type":"content_block_stop","index":index}));
    }
    frames.extend([
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},
        "usage":{"server_tool_use":{"web_search_requests":3,"tool_search":1}}}),
        json!({"type":"message_stop"}),
    ]);
    events(socket, frames).await;
    let request = p.wait("external_tool_request").await;
    assert_eq!(request["toolName"], "apply");
    p.ok(json!({"type":"external_tool_response","requestId":request["requestId"],"result":{"content":[]}})).await;
    let (socket, _, followup) = f.request().await;
    assert!(followup["tools"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["name"] == "apply"));
    events(socket,vec![
        json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"ok"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
        json!({"type":"message_stop"})
    ]).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed", "{end}");
    let u = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    let entry = &u["usage"]["searchActivity"][0];
    assert_eq!(entry["searchAttempts"], 3);
    assert_eq!(entry["searches"], 1);
    assert_eq!(entry["search"]["executor"], "deepseek");
    p.stop().await;
}

#[tokio::test]
async fn auto_never_sends_a_failed_native_query_to_the_fallback_and_zero_disables_it() {
    let gateway = Fixture::new("openai-completions", "magpie").await;
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["maxRetries"] = json!(0);
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"magpie",
        "baseUrl":format!("http://{}",gateway.listener.local_addr().unwrap()),"maxCalls":1}});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("query").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"][0]["type"], "deepseek_web_search");
    reply(socket, 429, r#"{"error":{"code":"rate_limit_exceeded"}}"#).await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "failed");
    p.stop().await;
    f.config["search"]["independentReason"] = json!("notSupported");
    f.config["search"]["maxSearches"] = json!(0);
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("offline").await;
    let (socket, _, body) = f.request().await;
    assert!(body["tools"].is_null() && body["tool_choice"].is_null());
    finish(socket, "ok").await;
    assert_eq!(p.wait("agent_settled").await["search"]["enabled"], false);
    p.stop().await;
    assert!(
        timeout(Duration::from_millis(100), gateway.listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn host_search_overrun_stops_reserved_writes_across_restart() {
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("search then apply").await;
    let (socket, _, _) = f.request().await;
    let mut calls = search_calls(1);
    let mut write = tool()["choices"][0]["delta"]["tool_calls"][0].clone();
    write["index"] = json!(1);
    calls["choices"][0]["delta"]["tool_calls"]
        .as_array_mut()
        .unwrap()
        .push(write);
    chat(socket, vec![calls]).await;
    let req = p.wait("external_tool_request").await;
    assert_eq!(req["toolName"], "web_search");
    p.ok(json!({"type":"external_tool_response","requestId":req["requestId"],
        "result":{"content":[],"structuredContent":{"provider":"fixture","searches":2,"sources":[]}}})).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "failed");
    assert_eq!(end["search"]["executed"], true);
    p.stop().await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    let resumed = p.ok(json!({"type":"resume_pending"})).await;
    assert_eq!(resumed["resumed"], false);
    let usage = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(usage["usage"]["searches"]["known"], 2);
    let history = p.ok(json!({"type":"get_messages"})).await;
    assert_eq!(history["messages"][3]["toolName"], "apply");
    assert_eq!(history["messages"][3]["isError"], true);
    assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
    p.stop().await;
}

#[tokio::test]
async fn abort_closes_the_active_search_once_and_keeps_usage_unknown() {
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("query").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let started = p.wait("search_started").await;
    p.wait("external_tool_request").await;
    p.ok(json!({"type":"abort"})).await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "aborted");
    let terminals = p
        .seen
        .iter()
        .filter(|e| {
            matches!(
                e["type"].as_str(),
                Some("search_completed" | "search_failed")
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(terminals.len(), 1);
    assert_eq!(terminals[0]["type"], "search_failed");
    assert_eq!(terminals[0]["attemptId"], started["attemptId"]);
    assert_eq!(terminals[0]["callId"], started["callId"]);
    let usage = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(
        usage["usage"]["searches"],
        json!({"known":0,"unknownRequests":1})
    );
    p.stop().await;
}

#[tokio::test]
async fn rejected_coding_plan_handshake_does_not_report_a_search() {
    let mut f = Fixture::new("openai-completions", "zai").await;
    f.config["plan"] = json!("coding");
    f.config["search"] = json!({"mode":"codingPlan","provider":"zai","independentReason":"notSupported",
        "shareCredential":true,"endpoint":format!("http://{}/mcp",f.listener.local_addr().unwrap())});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("query").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let start = p.wait("search_started").await;
    let (socket, _, init) = f.request().await;
    assert_eq!(init["method"], "initialize");
    respond(
        socket,
        200,
        "application/json",
        &json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":"unsupported"}})
            .to_string(),
    )
    .await;
    let failed = p.wait("search_failed").await;
    let (socket, _, body) = f.request().await;
    assert!(body["messages"].is_array());
    finish(socket, "unavailable").await;
    let end = p.wait("agent_settled").await;
    // The model was told and went on, so the turn has no failure.
    assert_eq!(end["outcome"], "completed");
    assert_eq!(end.get("failure"), Some(&Value::Null));
    assert_eq!(end["search"]["executed"], false);
    let usage = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(
        usage["usage"]["searches"],
        json!({"known":0,"unknownRequests":1})
    );
    assert_eq!(
        usage["usage"]["searchActivity"][0]["search"]["observedCalls"],
        0
    );
    assert!(usage["usage"]["searchActivity"][0]["search"]["executor"].is_null());
    assert_eq!(failed["attemptId"], start["attemptId"]);
    p.stop().await;
}

#[tokio::test]
async fn disabled_provider_search_cannot_hide_reported_usage_or_allow_a_write() {
    for (reported, search) in [
        (
            true,
            json!({"mode":"native","provider":"openai","maxSearches":0}),
        ),
        (
            false,
            json!({"mode":"native","provider":"openai","maxSearches":0}),
        ),
        (
            false,
            json!({"mode":"auto","fallback":{"type":"host"},"independentReason":"incompatibleWithHostTools","maxSearches":0}),
        ),
    ] {
        let mut f = Fixture::new("openai-responses", "openai").await;
        f.config["search"] = search;
        let mut p = Peer::spawn(&f, false).await;
        p.register().await;
        p.prompt("offline").await;
        let (socket, _, body) = f.request().await;
        assert!(!body["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["type"] == "web_search"));
        let call = json!({"id":"host","type":"function_call","name":"apply","call_id":"abc","status":"completed","arguments":"{\"n\":7}"});
        let mut response = json!({"id":"resp","status":"completed","output":[call]});
        let expected = if reported {
            response["tool_usage"] = json!({"web_search":{"num_requests":2}});
            2
        } else {
            response["output"].as_array_mut().unwrap().insert(
                0,
                json!({"type":"web_search_call","id":"ws","status":"completed",
            "action":{"type":"search","query":"unsolicited","sources":[]}}),
            );
            1
        };
        events(
            socket,
            vec![json!({"type":"response.completed","response":response})],
        )
        .await;
        let event = p.wait("request_usage").await;
        assert_eq!(event["usage"]["searches"], expected);
        if !reported {
            assert!(event["usage"]["search"]["reportedSearches"].is_null());
        }
        let end = p.wait("agent_settled").await;
        assert_eq!(end["outcome"], "failed");
        assert_eq!(
            end["search"],
            json!({"enabled":false,"executed":true,"sourceCount":0})
        );
        assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
        let usage = p
            .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
            .await;
        assert_eq!(usage["usage"]["searches"]["known"], expected);
        p.stop().await;
    }
}

#[tokio::test]
async fn completed_search_is_readable_when_process_stops_at_the_receipt() {
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("research").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let req = p.wait("external_tool_request").await;
    p.ok(
        json!({"type":"external_tool_response","requestId":req["requestId"],"result":{
        "content":[],"structuredContent":{"provider":"Test","searches":1,
        "sources":[{"title":"Saved","url":"https://example.org/saved"}]}}}),
    )
    .await;
    let done = p.wait("search_completed").await;
    p.child.kill().await.unwrap();
    p.child.wait().await.unwrap();
    let mut p = Peer::spawn(&f, false).await;
    let pending = p.ok(json!({"type":"get_pending_operations"})).await;
    assert_eq!(pending["operations"], json!([]));
    let saved = p.ok(json!({"type":"get_messages"})).await;
    let record = &saved["messages"][2]["details"]["search"];
    assert_eq!(record["attemptId"], done["attemptId"]);
    assert_eq!(record["sources"][0]["url"], "https://example.org/saved");
    p.stop().await;
}

#[tokio::test]
async fn incomplete_host_receipt_preserves_the_count_without_confirming_execution() {
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("research").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let req = p.wait("external_tool_request").await;
    p.ok(
        json!({"type":"external_tool_response","requestId":req["requestId"],"result":{
        "content":[],"structuredContent":{"searches":1,"sources":[]}}}),
    )
    .await;
    p.wait("search_failed").await;
    let (socket, _, _) = f.request().await;
    finish(socket, "unavailable").await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["search"]["executed"], false);
    let u = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(
        u["usage"]["searchActivity"][0]["search"]["reportedSearches"],
        1
    );
    p.stop().await;
}

#[tokio::test]
async fn exhausted_native_grant_rejects_a_second_search_on_a_tool_continuation() {
    let mut f = Fixture::new("openai-responses", "openai").await;
    f.config["search"] = json!({"mode":"native","provider":"openai","maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("research").await;
    for n in 1..=2 {
        let (socket, _, body) = f.request().await;
        let offers_search = body["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["type"] == "web_search");
        assert_eq!(offers_search, n == 1);
        let search = json!({"type":"web_search_call","id":format!("ws_{n}"),"status":"completed","action":{"type":"search","query":"angular","sources":[]}});
        let call = json!({"id":format!("f_{n}"),"type":"function_call","name":"apply","call_id":format!("a_{n}"),"status":"completed","arguments":"{\"n\":7}"});
        events(socket,vec![json!({"type":"response.completed","response":{"id":format!("r_{n}"),"status":"completed","output":[search,call]}})]).await;
        if n == 1 {
            let req = p.wait("external_tool_request").await;
            p.ok(json!({"type":"external_tool_response","requestId":req["requestId"],"result":{"content":[]}})).await;
        }
    }
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "failed");
    assert_eq!(
        p.seen
            .iter()
            .filter(|e| e["type"] == "external_tool_request")
            .count(),
        1
    );
    let usage = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(usage["usage"]["searches"]["known"], 2);
    p.stop().await;
}

async fn register_look_and_apply(p: &mut Peer) {
    p.ok(json!({"type":"configure_external_tools","tools":[
        {"name":"look","description":"host read","inputSchema":{"type":"object"},
            "parallel":true,"replaySafe":true},
        {"name":"apply","description":"host write","inputSchema":{"type":"object"}}]}))
        .await;
}

fn calls(names: &[&str]) -> Value {
    let calls: Vec<_> = names
        .iter()
        .enumerate()
        .map(|(n, name)| {
            json!({"index":n,"type":"function","id":format!("call-{n}"),
                "function":{"name":name,"arguments":json!({"n":n}).to_string()}})
        })
        .collect();
    chunk(
        json!({"role":"assistant","tool_calls":calls}),
        json!("tool_calls"),
    )
}

fn answer(request: &Value) -> Value {
    json!({"type":"external_tool_response","requestId":request["requestId"],"result":{"content":[
        {"type":"text","text":format!("result {}", request["arguments"]["n"])}]}})
}

// The tool results a model request carries, as (call ID, text).
fn results(body: &Value) -> Vec<(String, String)> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "tool")
        .map(|m| {
            let text = |key: &str| m[key].as_str().unwrap().to_owned();
            (text("tool_call_id"), text("content"))
        })
        .collect()
}

fn in_order(count: usize) -> Vec<(String, String)> {
    (0..count)
        .map(|n| (format!("call-{n}"), format!("result {n}")))
        .collect()
}

#[tokio::test]
async fn parallel_calls_are_all_asked_at_once_and_matched_by_identity() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    register_look_and_apply(&mut p).await;
    p.prompt("read three").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![calls(&["look"; 3])]).await;
    let mut asked = vec![];
    for n in 0..3 {
        let request = p.wait("external_tool_request").await;
        assert_eq!(request["toolCallId"], format!("call-{n}"));
        asked.push(request);
    }
    for (done, request) in asked.iter().rev().enumerate() {
        let n = &request["arguments"]["n"];
        let progress =
            json!({"type":"external_tool_progress","requestId":request["requestId"],"progress":n});
        assert_eq!(p.ok(progress.clone()).await["accepted"], true);
        let is_update = |e: &&Value| e["type"] == "tool_execution_update";
        let update = p.seen.iter().rfind(is_update).unwrap();
        assert_eq!(update["operationId"], request["operationId"]);
        assert_eq!(update["toolCallId"], request["toolCallId"]);
        assert_eq!(&update["partialResult"], n);
        p.ok(answer(request)).await;
        let end = p.nth("tool_execution_end", done).await;
        assert_eq!(end["toolCallId"], request["toolCallId"]);
        assert_eq!(p.ok(progress).await["accepted"], false);
    }
    let (socket, _, body) = f.request().await;
    assert_eq!(results(&body), in_order(3));

    // One tool that must run alone makes the whole reply run in model order.
    chat(socket, vec![calls(&["look", "apply", "look"])]).await;
    for n in 0..3 {
        let request = p.nth("external_tool_request", 3 + n).await;
        assert_eq!(request["arguments"]["n"], n);
        p.ok(json!({"type":"ping"})).await;
        let asked = |e: &&Value| e["type"] == "external_tool_request";
        assert_eq!(p.seen.iter().filter(asked).count(), 4 + n);
        p.ok(answer(&request)).await;
    }
    let (socket, _, body) = f.request().await;
    assert_eq!(results(&body)[3..], in_order(3));
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn a_crash_among_parallel_calls_leaves_only_the_unfinished_to_reconcile() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    register_look_and_apply(&mut p).await;
    p.prompt("read three").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![calls(&["look"; 3])]).await;
    let mut asked = vec![];
    for _ in 0..3 {
        asked.push(p.wait("external_tool_request").await);
    }
    p.ok(answer(&asked[1])).await;
    p.nth("tool_execution_end", 0).await;
    p.child.kill().await.unwrap();

    let mut p = Peer::spawn(&f, false).await;
    register_look_and_apply(&mut p).await;
    let pending = p.ok(json!({"type":"get_pending_operations"})).await["operations"].clone();
    assert_eq!(pending.as_array().unwrap().len(), 2);
    assert_eq!(pending[0]["operationId"], asked[0]["operationId"]);
    assert_eq!(pending[1]["operationId"], asked[2]["operationId"]);
    // Only the middle result is on disk. Neither it nor a later receipt can
    // become part of the stable transcript until the first slot is filled.
    let before = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    let mut done = json!({"type":"resolve_external_tool","operationId":asked[2]["operationId"],"toolName":"look",
        "argumentsSha256":asked[2]["argumentsSha256"],"status":"completed"});
    done["result"] = answer(&asked[2])["result"].clone();
    assert_eq!(p.ok(done).await["resolved"], true);
    assert_eq!(
        p.command(json!({"type":"resume_pending"})).await["success"],
        false
    );
    p.ok(json!({"type":"resolve_external_tool","operationId":asked[0]["operationId"],"toolName":"look",
        "argumentsSha256":asked[0]["argumentsSha256"],"status":"replaySafe"})).await;
    p.ok(json!({"type":"resume_pending"})).await;
    let retry = p.nth("external_tool_request", 0).await;
    assert_eq!(retry["operationId"], asked[0]["operationId"]);
    p.ok(answer(&retry)).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(results(&body), in_order(3));
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    let asked = |e: &&Value| e["type"] == "external_tool_request";
    assert_eq!(p.seen.iter().filter(asked).count(), 1);
    let after = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    let before = before.as_array().unwrap();
    assert_eq!(&after.as_array().unwrap()[..before.len()], before);
    assert_eq!(
        after
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["role"] == "toolResult")
            .count(),
        3
    );
    p.stop().await;
}

#[tokio::test]
async fn unconfirmed_writes_among_parallel_calls_give_one_failure() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.ok(json!({"type":"configure_external_tools","tools":[
        {"name":"look","description":"host read","inputSchema":{"type":"object"},
            "parallel":true,"replaySafe":true},
        {"name":"send","description":"host write","inputSchema":{"type":"object"},
            "parallel":true,"timeoutMs":80}]}))
        .await;
    p.prompt("read and send").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![calls(&["send", "look", "send"])]).await;
    // The first write to run out of time ends the others, asked or not.
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "failed", "{end}");
    assert_eq!(end["failure"], json!({"kind":"other","retryable":false}));
    let pending = end["pendingOperations"].as_array().unwrap();
    assert_eq!(pending.len(), 3);
    for call_id in ["call-0", "call-2"] {
        assert!(pending
            .iter()
            .any(|op| op["toolCallId"] == call_id && op["toolName"] == "send"));
    }
    for asked in p
        .seen
        .iter()
        .filter(|ev| ev["type"] == "external_tool_request")
    {
        assert!(pending
            .iter()
            .any(|op| op["operationId"] == asked["operationId"] && op["dispatched"] == true));
    }
    p.ok(json!({"type":"ping"})).await;
    let settled = |e: &&Value| e["type"] == "agent_settled";
    assert_eq!(p.seen.iter().filter(settled).count(), 1);
    p.stop().await;
}

#[tokio::test]
async fn aborting_parallel_calls_ends_each_once_and_keeps_finished_results() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    register_look_and_apply(&mut p).await;
    p.prompt("read three").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![calls(&["look"; 3])]).await;
    let mut asked = vec![];
    for _ in 0..3 {
        asked.push(p.wait("external_tool_request").await);
    }
    p.ok(answer(&asked[2])).await;
    p.nth("tool_execution_end", 0).await;
    p.ok(json!({"type":"abort"})).await;
    let end = p.nth("agent_settled", 0).await;
    assert_eq!(end["outcome"], "aborted");
    let pending = end["pendingOperations"].as_array().unwrap();
    assert_eq!(pending.len(), 2);
    for (n, request) in asked.iter().enumerate() {
        let count = |kind: &str, key: &str| {
            p.seen
                .iter()
                .filter(|e| e["type"] == kind && e[key] == request[key])
                .count()
        };
        assert_eq!(count("external_tool_request_closed", "requestId"), 1);
        assert_eq!(count("tool_execution_end", "toolCallId"), 1);
        if n < 2 {
            assert_eq!(pending[n]["operationId"], request["operationId"]);
            assert_eq!(pending[n]["dispatched"], true);
        }
    }
    p.stop().await;
}

#[tokio::test]
async fn more_parallel_calls_than_the_request_limit_wait_instead_of_failing() {
    let f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    register_look_and_apply(&mut p).await;
    p.prompt("read many").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![calls(&["look"; 70])]).await;
    let mut asked = vec![];
    for _ in 0..64 {
        asked.push(p.wait("external_tool_request").await);
    }
    for n in 0..70 {
        p.ok(answer(&asked[n])).await;
        // Each answer admits one more call.
        if asked.len() < 70 {
            asked.push(p.nth("external_tool_request", asked.len()).await);
        }
    }
    // Each result is flushed to disk on its own, which is slow on some systems.
    p.nth("tool_execution_end", 69).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(results(&body), in_order(70));
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

// An unknown name, a reserved name and one that no host can register.
const INVENTED: [&str; 3] = ["ghost", "web_search", "bad name!"];

fn not_found(calls: &[(usize, &str)]) -> Vec<(String, String)> {
    calls
        .iter()
        .map(|(n, name)| (format!("call-{n}"), format!("Tool {name} not found")))
        .collect()
}

fn receipt(op: &Value, status: &str) -> Value {
    json!({"type":"resolve_external_tool","operationId":op["operationId"],"toolName":op["toolName"],
        "argumentsSha256":op["argumentsSha256"],"status":status})
}

// Stop the process while the host holds the first call, a write.
async fn crash_during_apply(f: &Fixture, names: &[&str]) -> (Value, Value) {
    let mut p = Peer::spawn(f, false).await;
    register_look_and_apply(&mut p).await;
    p.prompt("edit").await;
    let (socket, _, body) = f.request().await;
    chat(socket, vec![calls(names)]).await;
    let asked = p.wait("external_tool_request").await;
    assert_eq!(asked["toolName"], "apply");
    p.child.kill().await.unwrap();
    (asked, body)
}

#[tokio::test]
async fn invented_tools_never_block_reopening_but_a_dispatched_write_still_does() {
    let f = Fixture::new("openai-completions", "local").await;
    let names = ["apply", INVENTED[0], INVENTED[1], INVENTED[2], "   "];
    let (asked, first) = crash_during_apply(&f, &names).await;

    let mut p = Peer::spawn(&f, false).await;
    // A tool registered under an invented name must not receive the old call.
    p.ok(json!({"type":"configure_external_tools","tools":[
        {"name":"ghost","description":"added later","inputSchema":{"type":"object"}}]}))
        .await;
    let before = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    let pending = p.ok(json!({"type":"get_pending_operations"})).await["operations"].clone();
    let dispatched: Vec<_> = (0..5).map(|n| pending[n]["dispatched"].clone()).collect();
    assert_eq!(dispatched, [true, false, false, false, false]);

    // Only the write needs the host. A host may also confirm the others.
    p.ok(receipt(&pending[2], "notExecuted")).await;
    p.ok(receipt(&pending[3], "notExecuted")).await;
    p.ok(receipt(&pending[4], "notExecuted")).await;
    let mut invented = receipt(&pending[1], "completed");
    invented["result"] = json!({"content":[]});
    assert_eq!(p.command(invented).await["success"], false);
    assert_eq!(
        p.command(receipt(&pending[0], "notExecuted")).await["success"],
        false
    );
    assert_eq!(
        p.command(json!({"type":"resume_pending"})).await["success"],
        false
    );
    let mut done = receipt(&pending[0], "completed");
    done["result"] = answer(&asked)["result"].clone();
    p.ok(done).await;
    p.ok(json!({"type":"resume_pending"})).await;

    let (socket, _, body) = f.request().await;
    let mut expected = in_order(1);
    expected.extend(not_found(&[
        (1, INVENTED[0]),
        (2, INVENTED[1]),
        (3, INVENTED[2]),
    ]));
    expected.push((
        "call-4".into(),
        "Tool call was rejected: provider returned an empty tool name".into(),
    ));
    assert_eq!(results(&body), expected);
    let sent = first["messages"].as_array().unwrap();
    assert_eq!(body["messages"].as_array().unwrap()[..sent.len()], sent[..]);
    finish(socket, "done").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
    let after = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    let before = before.as_array().unwrap();
    assert_eq!(after.as_array().unwrap()[..before.len()], before[..]);
    p.prompt("go on").await;
    let (socket, _, _) = f.request().await;
    finish(socket, "ok").await;
    p.stop().await;
}

#[tokio::test]
async fn a_real_tool_missing_after_restart_waits_for_its_registration() {
    let f = Fixture::new("openai-completions", "local").await;
    let (asked, _) = crash_during_apply(&f, &["apply", "look", "ghost"]).await;

    let mut p = Peer::spawn(&f, false).await;
    let mut done = receipt(&asked, "completed");
    done["result"] = answer(&asked)["result"].clone();
    p.ok(done).await;
    p.ok(json!({"type":"resume_pending"})).await;
    let end = p.nth("agent_settled", 0).await;
    assert_eq!(end["outcome"], "failed");
    let open = end["pendingOperations"].as_array().unwrap();
    assert_eq!(open.len(), 2);
    assert_eq!(open[0]["toolName"], "look");

    register_look_and_apply(&mut p).await;
    p.ok(json!({"type":"resume_pending"})).await;
    let look = p.nth("external_tool_request", 0).await;
    assert_eq!(look["operationId"], open[0]["operationId"]);
    p.ok(answer(&look)).await;
    let (socket, _, body) = f.request().await;
    let mut expected = in_order(2);
    expected.extend(not_found(&[(2, "ghost")]));
    assert_eq!(results(&body), expected);
    finish(socket, "done").await;
    assert_eq!(p.nth("agent_settled", 1).await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn recovery_uses_the_tools_sent_with_that_request() {
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({"mode":"auto","fallback":{"type":"host"},"maxSearches":1});
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("search once").await;
    chat(f.request().await.0, vec![search_calls(1)]).await;
    let search = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":search["requestId"],"result":{"content":[],
        "structuredContent":{"provider":"fixture","searches":1,"sources":[]}}})).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    assert_eq!(body["tools"][0]["function"]["name"], "apply");
    chat(socket, vec![calls(&["apply", "web_search"])]).await;
    let asked = p.wait("external_tool_request").await;
    assert_eq!(asked["toolName"], "apply");
    p.child.kill().await.unwrap();
    let mut p = Peer::spawn(&f, false).await;
    let pending = p.ok(json!({"type":"get_pending_operations"})).await["operations"].clone();
    p.ok(receipt(&pending[1], "notExecuted")).await;
    let mut done = receipt(&asked, "completed");
    done["result"] = answer(&asked)["result"].clone();
    p.ok(done).await;
    p.ok(json!({"type":"resume_pending"})).await;
    let (socket, _, body) = f.request().await;
    assert_eq!(
        results(&body).last(),
        not_found(&[(1, "web_search")]).last()
    );
    finish(socket, "ok").await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    assert!(!p.seen.iter().any(|e| e["type"] == "external_tool_request"));
    p.stop().await;
}

#[tokio::test]
async fn sessions_saved_before_offered_tools_were_recorded_reopen() {
    let f = Fixture::new("openai-completions", "local").await;
    let names = ["apply", INVENTED[1], INVENTED[2], INVENTED[0]];
    let (asked, _) = crash_during_apply(&f, &names).await;
    let file = f.root.path().join("state/session-child.sqlite3");
    let db = rusqlite::Connection::open(file).unwrap();
    db.execute_batch("ALTER TABLE operations DROP COLUMN offered")
        .unwrap();
    drop(db);

    let mut p = Peer::spawn(&f, false).await;
    let pending = p.ok(json!({"type":"get_pending_operations"})).await["operations"].clone();
    p.ok(receipt(&pending[1], "notExecuted")).await;
    let mut done = receipt(&asked, "completed");
    done["result"] = answer(&asked)["result"].clone();
    p.ok(done).await;
    p.ok(json!({"type":"resume_pending"})).await;
    // Nothing tells whether "ghost" was real, so the host has to say.
    let end = p.nth("agent_settled", 0).await;
    let open = end["pendingOperations"].as_array().unwrap();
    assert_eq!(open.len(), 1, "{end}");
    assert_eq!(open[0]["toolName"], "ghost");
    p.ok(json!({"type":"configure_external_tools","tools":[
        {"name":"ghost","description":"stand-in","inputSchema":{"type":"object"}}]}))
        .await;
    p.ok(json!({"type":"resume_pending"})).await;
    let ghost = p.nth("external_tool_request", 0).await;
    p.ok(answer(&ghost)).await;
    let (socket, _, body) = f.request().await;
    let mut expected = in_order(1);
    expected.extend(not_found(&[(1, INVENTED[1]), (2, INVENTED[2])]));
    expected.push(("call-3".into(), "result 3".into()));
    assert_eq!(results(&body), expected);
    finish(socket, "done").await;
    assert_eq!(p.nth("agent_settled", 1).await["outcome"], "completed");
    p.stop().await;
}

// Changing the model of a session.

fn aim(f: &mut Fixture, api: &str, provider: &str, model: &str) {
    let origin = format!("http://{}", f.listener.local_addr().unwrap());
    let suffix = match api {
        "anthropic-messages" => "",
        "google-generative-ai" => "/v1beta",
        _ => "/v1",
    };
    f.config["api"] = json!(api);
    f.config["provider"] = json!(provider);
    f.config["model"] = json!(model);
    f.config["baseUrl"] = json!(format!("{origin}{suffix}"));
}

async fn refused(f: &Fixture) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-runtime"));
    cmd.args(["--mode", "rpc", "--host-config"]).arg(f.path());
    cmd.stdin(Stdio::null());
    let out = timeout(WAIT, cmd.output()).await.unwrap().unwrap();
    assert!(!out.status.success() && out.stdout.is_empty());
    String::from_utf8(out.stderr).unwrap()
}

fn ready(p: &Peer) -> &Value {
    p.seen.iter().find(|v| v["type"] == "ready").unwrap()
}

async fn answer_call(p: &mut Peer, n: usize, text: &str) {
    let call = p.nth("external_tool_request", n).await;
    p.ok(
        json!({"type":"external_tool_response","requestId":call["requestId"],
        "result":{"content":[{"type":"text","text":text}]}}),
    )
    .await;
}

async fn settle(p: &mut Peer) {
    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "completed", "{settled}");
}

/// One turn that leaves private data of every kind that the protocol has:
/// signed reasoning, a call with a vendor ID and an encrypted search result.
async fn private_turn(f: &mut Fixture, api: &str) {
    let provider = match api {
        "openai-completions" => "deepseek",
        "openai-responses" => "openai",
        "anthropic-messages" => "anthropic",
        _ => "google",
    };
    aim(f, api, provider, "old");
    f.config["search"] = json!({"provider":provider,"mode":"native"});
    let mut p = Peer::spawn(f, true).await;
    p.register().await;
    p.prompt("the goal").await;
    let (socket, _, _) = f.request().await;
    match api {
        "openai-completions" => {
            let mut frame = tool();
            frame["choices"][0]["delta"]["content"] = json!("checked");
            frame["choices"][0]["delta"]["server_tool_calls"] = json!([{"index":0,"calls":[{
                "id":"srv","action":{"type":"search","queries":["facts"]},"signature":"PRIVATE-search"}]}]);
            chat(socket, vec![frame]).await;
        }
        "openai-responses" => {
            let output = json!([
                {"type":"reasoning","id":"rs_PRIVATE","summary":[{"type":"summary_text","text":"private summary"}],"encrypted_content":"PRIVATE-reasoning"},
                {"type":"web_search_call","id":"ws_PRIVATE","status":"completed","action":{"type":"search","query":"facts"}},
                {"type":"message","id":"msg_PRIVATE","role":"assistant","status":"completed","content":[{"type":"output_text","text":"checked","annotations":[]}]},
                {"type":"function_call","name":"apply","id":"fc_PRIVATE","call_id":"call_A","arguments":"{\"n\":7}","status":"completed"}
            ]);
            let mut frames: Vec<_> = output
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, item)| json!({"type":"response.output_item.done","output_index":i,"item":item}))
                .collect();
            frames.push(json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","output":output}}));
            events(socket, frames).await;
        }
        "anthropic-messages" => {
            let mut frames = vec![
                json!({"type":"message_start","message":{"id":"msg_1","role":"assistant","type":"message","content":[]}}),
            ];
            for (i, (block, delta)) in [
                (json!({"type":"thinking","thinking":"","signature":""}), json!({"type":"signature_delta","signature":"PRIVATE-thinking"})),
                (json!({"type":"redacted_thinking","data":"PRIVATE-redacted"}), Value::Null),
                (json!({"type":"server_tool_use","id":"srvtoolu_PRIVATE","name":"web_search","input":{"query":"facts"}}), Value::Null),
                (json!({"type":"web_search_tool_result","tool_use_id":"srvtoolu_PRIVATE","content":[{"type":"web_search_result","url":"https://example.org","title":"facts","encrypted_content":"PRIVATE-search"}]}), Value::Null),
                (json!({"type":"text","text":""}), json!({"type":"text_delta","text":"checked"})),
                (json!({"type":"tool_use","name":"apply","input":{"n":7},"id":"toolu_A"}), Value::Null),
            ].into_iter().enumerate() {
                frames.push(json!({"type":"content_block_start","index":i,"content_block":block}));
                if !delta.is_null() {
                    frames.push(json!({"type":"content_block_delta","index":i,"delta":delta}));
                }
                frames.push(json!({"type":"content_block_stop","index":i}));
            }
            frames.push(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}));
            frames.push(json!({"type":"message_stop"}));
            events(socket, frames).await;
        }
        _ => {
            gemini_stream(socket, &[json!({"candidates":[{"content":{"role":"model","parts":[
                {"toolCall":{"id":"s","toolType":"GOOGLE_SEARCH_WEB","args":{"queries":["facts"]}},"thoughtSignature":"PRIVATE-server"},
                {"toolResponse":{"id":"s","toolType":"GOOGLE_SEARCH_WEB","response":{}}},
                {"text":"checked"},
                {"functionCall":{"id":"g1","name":"apply","args":{"n":7}},"thoughtSignature":"PRIVATE-call"}
            ]},"finishReason":"STOP"}]})]).await;
        }
    }
    answer_call(&mut p, 0, "saved seven").await;
    let (socket, _, follow) = f.request().await;
    assert!(
        follow.to_string().contains("PRIVATE"),
        "the old model gets its own data back: {follow}"
    );
    route_model_reply(socket, api, false).await;
    settle(&mut p).await;
    p.stop().await;
    f.config.as_object_mut().unwrap().remove("search");
}

/// Reopen with the model that `aim` selected. The first request must hold the
/// conversation and nothing that only the previous model can read.
async fn takes_over(f: &mut Fixture) -> Value {
    let refusal = refused(f).await;
    assert!(refusal.contains("allowModelChange"), "{refusal}");
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(f, true).await;
    assert_eq!(ready(&p)["modelChanged"], true);
    p.register().await;
    let before = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    p.prompt("carry on").await;
    let (socket, _, body) = f.request().await;
    let text = body.to_string();
    for part in [
        "the goal",
        "checked",
        "saved seven",
        "confirmed",
        "carry on",
    ] {
        assert!(text.contains(part), "{part} is missing: {body}");
    }
    assert!(!text.contains("PRIVATE"), "{body}");
    let api = f.config["api"].as_str().unwrap().to_owned();
    route_model_reply(socket, &api, true).await;
    // The new model replays its own data as before.
    answer_call(&mut p, 0, "saved again").await;
    let (socket, _, next) = f.request().await;
    assert!(next.to_string().contains("saved again"));
    if api == "google-generative-ai" {
        assert!(next.to_string().contains("test-signature"));
    }
    route_model_reply(socket, &api, false).await;
    settle(&mut p).await;
    let after = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    let kept = before.as_array().unwrap();
    assert_eq!(&after.as_array().unwrap()[..kept.len()], kept);
    p.stop().await;

    // The declaration is needed once. The boundary outlives the process.
    f.config["allowModelChange"] = json!(false);
    let mut p = Peer::spawn(f, true).await;
    assert_eq!(ready(&p)["modelChanged"], false);
    p.prompt("once more").await;
    let (socket, _, later) = f.request().await;
    assert!(!later.to_string().contains("PRIVATE"), "{later}");
    route_model_reply(socket, &api, false).await;
    settle(&mut p).await;
    p.stop().await;
    f.clean();
    body
}

#[tokio::test]
async fn another_model_of_the_same_vendor_continues_the_session() {
    for (api, provider) in [
        ("openai-responses", "openai"),
        ("anthropic-messages", "anthropic"),
        ("google-generative-ai", "google"),
    ] {
        let mut f = Fixture::new(api, provider).await;
        private_turn(&mut f, api).await;
        aim(&mut f, api, provider, "new");
        takes_over(&mut f).await;
    }
}

#[tokio::test]
async fn another_vendor_of_the_same_protocol_continues_the_session() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    private_turn(&mut f, "openai-completions").await;
    aim(&mut f, "openai-completions", "moonshot", "new");
    let body = takes_over(&mut f).await;
    let call = &body["messages"][2];
    // Readable reasoning is no secret, and Kimi asks for it beside each call.
    assert_eq!(call["reasoning_content"], "fixture thought");
    let id = call["tool_calls"][0]["id"].as_str().unwrap();
    assert!(id.len() == 9 && id.bytes().all(|b| b.is_ascii_digit()));
    assert_eq!(body["messages"][3]["tool_call_id"], id);
}

#[tokio::test]
async fn another_protocol_continues_the_session() {
    for (from, to, provider) in [
        ("openai-responses", "anthropic-messages", "anthropic"),
        ("anthropic-messages", "google-generative-ai", "google"),
        ("google-generative-ai", "openai-completions", "deepseek"),
        ("openai-completions", "openai-responses", "openai"),
    ] {
        let mut f = Fixture::new(from, "local").await;
        private_turn(&mut f, from).await;
        aim(&mut f, to, provider, "new");
        let body = takes_over(&mut f).await;
        match to {
            "anthropic-messages" => {
                let call = &body["messages"][1]["content"][1];
                assert_eq!(call["type"], "tool_use", "{body}");
                let result = &body["messages"][2]["content"][0];
                assert_eq!(result["tool_use_id"], call["id"]);
            }
            "google-generative-ai" => {
                assert_eq!(
                    body["contents"][1]["parts"],
                    json!([{"text":"checked"},{"functionCall":{"name":"apply","args":{"n":7}}}])
                );
                assert_eq!(
                    body["contents"][2]["parts"][0]["functionResponse"]["response"]["result"],
                    "saved seven"
                );
            }
            "openai-responses" => {
                let items = body["input"].as_array().unwrap();
                let of = |kind: &str| items.iter().find(|i| i["type"] == kind).unwrap();
                assert_eq!(
                    of("function_call")["call_id"],
                    of("function_call_output")["call_id"]
                );
            }
            _ => assert_eq!(
                body["messages"][2]["tool_calls"][0]["id"],
                body["messages"][3]["tool_call_id"]
            ),
        }
    }
}

#[tokio::test]
async fn a_model_change_waits_for_pending_operations_and_the_unfinished_turn() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("edit").await;
    chat(f.request().await.0, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    p.child.kill().await.unwrap();

    f.config["model"] = json!("new");
    let reason = refused(&f).await;
    assert!(reason.contains("operations are pending"), "{reason}");

    f.config["model"] = json!("fixture");
    let mut p = Peer::spawn(&f, false).await;
    let before = p.ok(json!({"type":"get_messages"})).await;
    let compact = p.command(json!({"type":"compact"})).await;
    assert_eq!(compact["success"], false, "{compact}");
    assert!(compact["error"]
        .as_str()
        .unwrap()
        .contains("finish interrupted turn before compaction"));
    assert_eq!(p.ok(json!({"type":"get_messages"})).await, before);
    p.register().await;
    p.ok(
        json!({"type":"resolve_external_tool","operationId":op["operationId"],
        "toolName":"apply","argumentsSha256":op["argumentsSha256"],"status":"completed",
        "result":{"content":[{"type":"text","text":"saved once"}]}}),
    )
    .await;
    p.stop().await;
    f.config["model"] = json!("new");
    let reason = refused(&f).await;
    assert!(reason.contains("unfinished turn"), "{reason}");

    // The refusals left the session with its model. A turn that failed there,
    // as with an exhausted balance, is over and does not block the change.
    f.config["model"] = json!("fixture");
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.ok(json!({"type":"resume_pending"})).await;
    reply(
        f.request().await.0,
        402,
        r#"{"error":{"code":"insufficient_quota"}}"#,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["failure"]["kind"], "quota");
    p.stop().await;
    f.config["model"] = json!("new");
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("go on").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["model"], "new");
    assert!(body.to_string().contains("saved once"));
    finish(socket, "done").await;
    settle(&mut p).await;
    p.stop().await;
}

#[tokio::test]
async fn a_smaller_model_summarizes_the_history_in_parts_that_fit() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["contextWindow"] = json!(200_000);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("the goal").await;
    chat(f.request().await.0, vec![tool()]).await;
    // Alone larger than the whole window of the next model.
    let huge = format!("HEAD {} TAIL", "数据 ".repeat(6000));
    answer_call(&mut p, 0, &huge).await;
    finish(f.request().await.0, "stored").await;
    settle(&mut p).await;
    for n in 0..4 {
        p.prompt(&format!("question {n}")).await;
        finish(
            f.request().await.0,
            &format!("answer {n} {}", "word ".repeat(1600)),
        )
        .await;
        settle(&mut p).await;
    }
    p.stop().await;

    f.config["model"] = json!("small");
    f.config["contextWindow"] = json!(6000);
    f.config["maxTokens"] = json!(1000);
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("newest question").await;
    let mut parts = String::new();
    let mut summaries = 0;
    let last = loop {
        let (socket, _, body) = f.request().await;
        let text = body.to_string();
        // Four ASCII bytes or two others to a token, as the runtime counts.
        let (ascii, other) =
            text.bytes().fold(
                (0, 0),
                |(a, o), b| if b.is_ascii() { (a + 1, o) } else { (a, o + 1) },
            );
        assert!(ascii / 4 + other / 2 < 5000, "{ascii} {other}");
        if body.get("tools").is_some() {
            finish(socket, "done").await;
            break text;
        }
        summaries += 1;
        assert!(summaries < 8);
        parts += &text;
        finish(socket, &format!("summary {summaries}")).await;
    };
    settle(&mut p).await;
    assert!(summaries > 1);
    for part in ["HEAD", "TAIL", "bytes omitted", "answer 0", "summary 1"] {
        assert!(parts.contains(part), "{part}");
    }
    for part in [
        "the goal",
        "newest question",
        &format!("summary {summaries}"),
    ] {
        assert!(last.contains(part), "{part}: {last}");
    }
    p.stop().await;
}

#[tokio::test]
async fn two_compactions_preserve_recent_identifiers_and_expose_newer_user_context() {
    let mut f = Fixture::new("openai-completions", "deepseek").await;
    f.config["search"] = json!({"provider":"deepseek","mode":"native","readPages":true});
    let mut p = Peer::spawn(&f, true).await;
    p.register().await;
    p.prompt("Build the report.").await;
    let mut step = tool();
    let url = "https://example.org/report";
    let delta = &mut step["choices"][0]["delta"];
    delta["content"] = json!("Report looked up.");
    delta["server_tool_calls"] = json!([{"index":0,"calls":[{
        "id":"srv","type":"deepseek_read_url","kind":"read_link","action":{"type":"read_link","url":url},
        "page":{"url":url,"title":"Report"},"signature":"private-search-signature"}]}]);
    delta["annotations"] = json!([{"type":"url_citation","url_citation":{
        "url":url,"start_index":0,"end_index":6}}]);
    chat(f.request().await.0, vec![step]).await;
    let op = p.wait("external_tool_request").await;
    let handles = (0..205)
        .map(|n| format!("`ref-{n:03}` "))
        .collect::<String>();
    let linked = "https://en.wikipedia.org/wiki/Foo_(bar)";
    let content = format!(
        "{handles} `ref-000` ({linked}). {url}\n{}",
        "evidence ".repeat(500)
    );
    p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],"result":{
        "content":[{"type":"text","text":content}], "_meta":{"hidden":"`private-handle` https://hidden.example/private"}
    }})).await;
    finish(f.request().await.0, "Report saved once.").await;
    settle(&mut p).await;
    let initial = p.ok(json!({"type":"get_messages"})).await;
    let sources = initial["messages"][1]["sources"].clone();
    let citations = initial["messages"][1]["citations"].clone();
    assert_eq!(sources[0]["url"], url);
    assert_eq!(citations[0]["url"], url);
    assert_eq!(citations[0]["verified"], true);
    p.stop().await;

    aim(&mut f, "openai-completions", "local", "new");
    f.config["search"] = json!(false);
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("Use the crimson layout.").await;
    finish(f.request().await.0, &"layout detail ".repeat(700)).await;
    settle(&mut p).await;

    let read_block = |input: &str| {
        input
            .split("<identifiers>\n")
            .last()
            .unwrap()
            .split_once("</identifiers>")
            .unwrap()
            .0
            .to_owned()
    };
    let visible_request = |body: &Value| {
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["content"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let saved_summary = |view: &Value| {
        view["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| {
                m["content"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("[Earlier conversation summary]"))
            })
            .unwrap()
            .clone()
    };
    let before = p.ok(json!({"type":"get_messages"})).await;
    p.ok(json!({"type":"compact"})).await;
    finish(f.request().await.0, &"oversized summary ".repeat(2500)).await;
    let failed = p.wait("agent_settled").await;
    assert_eq!(failed["outcome"], "failed");
    assert!(failed["error"].as_str().unwrap().contains("did not reduce"));
    assert_eq!(p.ok(json!({"type":"get_messages"})).await, before);

    let expected_handles = (8..205)
        .map(|n| format!("- `ref-{n:03}`\n"))
        .collect::<String>()
        + &format!("- `ref-000`\n- `{linked}`\n- `{url}`\n");
    p.ok(json!({"type":"compact"})).await;
    let (socket, _, request) = f.request().await;
    let input = visible_request(&request);
    assert!(input.contains("Use the crimson layout."));
    assert!(!input.contains("private-handle") && !input.contains("hidden.example"));
    assert_eq!(read_block(&input), expected_handles);
    finish(
        socket,
        "The report was saved. The user asked for the crimson layout.",
    )
    .await;
    settle(&mut p).await;
    let first = saved_summary(&p.ok(json!({"type":"get_messages"})).await);
    assert_eq!(first["sources"], sources);
    assert_eq!(first["citations"], citations);
    let text = first["content"].as_str().unwrap();
    assert!(text.contains("[Recorded tool outcomes]") && text.contains("apply"));
    assert_eq!(read_block(text), expected_handles);

    p.prompt("Replace the previous layout constraint. Use the cobalt layout.")
        .await;
    finish(f.request().await.0, &"cobalt layout detail ".repeat(500)).await;
    settle(&mut p).await;
    p.ok(json!({"type":"compact"})).await;
    let (socket, _, request) = f.request().await;
    let input = visible_request(&request);
    let (history, retained) = input.split_once("<retained user context>").unwrap();
    assert!(history.contains("asked for the crimson layout"));
    assert!(history.contains(r#""earlierSummary":true"#));
    assert!(retained.contains("Replace the previous layout constraint. Use the cobalt layout."));
    assert!(!input.contains("private-handle") && !input.contains("hidden.example"));
    assert_eq!(read_block(&input), expected_handles);
    finish(
        socket,
        "The report was saved. See the newest user instruction for the layout.",
    )
    .await;
    settle(&mut p).await;
    let view = p.ok(json!({"type":"get_messages"})).await;
    let second = saved_summary(&view);
    assert_eq!(second["sources"], sources);
    assert_eq!(second["citations"], citations);
    let text = second["content"].as_str().unwrap();
    assert!(text.contains("The report was saved."));
    assert!(text.contains("[Recorded tool outcomes]") && text.contains("apply"));
    assert_eq!(read_block(text), expected_handles);
    p.stop().await;
}

#[tokio::test]
async fn a_summary_after_model_change_keeps_search_evidence_local() {
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    private_turn(&mut f, "anthropic-messages").await;
    aim(&mut f, "openai-completions", "local", "new");
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    let history = p.ok(json!({"type":"get_messages"})).await;
    let sources = history["messages"][1]["sources"].clone();
    assert!(sources.to_string().contains("https://example.org"));
    p.ok(json!({"type":"compact"})).await;
    let (socket, _, body) = f.request().await;
    let wire = body.to_string();
    assert!(wire.contains("saved seven"));
    assert!(
        !wire.contains("PRIVATE") && !wire.contains("https://example.org"),
        "{wire}"
    );
    finish(socket, "applied").await;
    settle(&mut p).await;
    let updated = p.ok(json!({"type":"get_messages"})).await;
    assert_eq!(updated["messages"][1]["sources"], sources);
    p.stop().await;
}

#[tokio::test]
async fn a_queued_image_before_the_first_prompt_obeys_the_new_model() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, false).await;
    p.ok(json!({"type":"queue_message","deliverAs":"followUp","content":[
        {"type":"text","text":"queued text"},{"type":"image","data":"AA==","mimeType":"image/png"}]})).await;
    p.stop().await;
    f.config["model"] = json!("text-only");
    f.config["allowModelChange"] = json!(true);
    f.config["inputModalities"] = json!(["text"]);
    let mut p = Peer::spawn(&f, false).await;
    assert_eq!(ready(&p)["modelChanged"], true);
    p.stop().await;
    f.config["allowModelChange"] = json!(false);
    let mut p = Peer::spawn(&f, false).await;
    p.ok(json!({"type":"resume_queue"})).await;
    let (socket, _, body) = f.request().await;
    let wire = body.to_string();
    assert!(
        wire.contains("queued text") && wire.contains("image omitted") && !wire.contains("AA=="),
        "{wire}"
    );
    finish(socket, "done").await;
    settle(&mut p).await;
    p.stop().await;
}

#[tokio::test]
async fn a_smaller_model_bounds_an_indivisible_group_of_short_blocks() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["contextWindow"] = json!(200_000);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("original task").await;
    chat(f.request().await.0, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    let blocks = (0..500)
        .map(|i| json!({"type":"text","text":format!("block-{i} {}","x".repeat(64))}))
        .collect::<Vec<_>>();
    p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],"result":{"content":blocks}})).await;
    finish(f.request().await.0, "stored").await;
    settle(&mut p).await;
    p.stop().await;
    f.config["model"] = json!("tiny");
    f.config["allowModelChange"] = json!(true);
    f.config["contextWindow"] = json!(1050);
    f.config["maxTokens"] = json!(1000);
    let mut p = Peer::spawn(&f, false).await;
    let history = p.ok(json!({"type":"get_messages"})).await;
    p.ok(json!({"type":"compact"})).await;
    assert_eq!(
        p.wait("agent_settled").await["failure"]["kind"],
        "context_overflow"
    );
    assert!(!p.seen.iter().any(|e| e["type"] == "request_usage"));
    assert_eq!(history, p.ok(json!({"type":"get_messages"})).await);
    p.stop().await;

    f.config["model"] = json!("small");
    f.config["contextWindow"] = json!(6000);
    f.config["maxTokens"] = json!(1000);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("continue the task").await;
    let (socket, _, body) = f.request().await;
    let wire = body.to_string();
    assert!(
        wire.len().div_ceil(4) <= 5000,
        "summary request {} bytes",
        wire.len()
    );
    for fragment in ["block-0 ", "block-499 ", "bytes omitted"] {
        assert!(wire.contains(fragment), "{fragment}");
    }
    finish(socket, "completed the tool").await;
    let (socket, _, body) = f.request().await;
    assert!(body.to_string().contains("continue the task"));
    finish(socket, "done").await;
    settle(&mut p).await;
    p.stop().await;
}

#[tokio::test]
async fn model_change_rekeys_receipts_that_were_already_summarized() {
    let mut f = Fixture::new("openai-responses", "openai").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("goal").await;
    route_model_reply(f.request().await.0, "openai-responses", true).await;
    answer_call(&mut p, 0, &"long output ".repeat(250)).await;
    route_model_reply(f.request().await.0, "openai-responses", false).await;
    settle(&mut p).await;
    p.ok(json!({"type":"compact"})).await;
    route_model_reply(f.request().await.0, "openai-responses", false).await;
    settle(&mut p).await;
    let original = p.ok(json!({"type":"get_messages"})).await["messages"].clone();
    assert!(original.to_string().contains("call_A|fc_A"));
    p.stop().await;

    aim(&mut f, "openai-completions", "local", "new");
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    assert_eq!(
        p.ok(json!({"type":"get_messages"})).await["messages"],
        original
    );
    p.prompt("next").await;
    let (socket, _, body) = f.request().await;
    let wire = body.to_string();
    assert!(
        wire.contains("apply") && !wire.contains("call_A") && !wire.contains("fc_A"),
        "{wire}"
    );
    finish(socket, "done").await;
    settle(&mut p).await;
    p.stop().await;
}

#[tokio::test]
async fn carried_ids_do_not_hide_a_new_responses_tool_result() {
    let mut f = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("goal").await;
    chat(f.request().await.0, vec![tool()]).await;
    answer_call(&mut p, 0, "earlier result").await;
    finish(f.request().await.0, "stored").await;
    settle(&mut p).await;
    p.stop().await;
    aim(&mut f, "openai-responses", "openai", "new");
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.register().await;
    p.prompt("continue").await;
    let (socket, _, first) = f.request().await;
    let old = first["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["type"] == "function_call")
        .unwrap()["call_id"]
        .clone();
    let call = json!({"type":"function_call","call_id":old,"name":"apply","arguments":"{\"n\":9}","status":"completed"});
    events(
        socket,
        vec![
            json!({"type":"response.completed","response":{"status":"completed","output":[call]}}),
        ],
    )
    .await;
    answer_call(&mut p, 0, "new result").await;
    let (socket, _, next) = f.request().await;
    let outputs = next["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "function_call_output")
        .collect::<Vec<_>>();
    assert_eq!(outputs.len(), 2, "{next}");
    assert_ne!(outputs[0]["call_id"], outputs[1]["call_id"]);
    assert!(outputs[0].to_string().contains("earlier result"));
    assert!(outputs[1].to_string().contains("new result"));
    route_model_reply(socket, "openai-responses", false).await;
    settle(&mut p).await;
    p.stop().await;
}

#[tokio::test]
async fn images_are_named_but_not_sent_to_a_model_without_them() {
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["inputModalities"] = json!(["text", "image"]);
    let mut p = Peer::spawn(&f, false).await;
    let image = json!({"type":"image","data":"AA==","mimeType":"image/png"});
    p.register().await;
    p.ok(json!({"type":"prompt","content":[{"type":"text","text":"look"},image]}))
        .await;
    chat(f.request().await.0, vec![tool()]).await;
    let call = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":call["requestId"],"result":{"content":[image]}})).await;
    finish(f.request().await.0, "seen").await;
    settle(&mut p).await;
    p.stop().await;

    f.config["model"] = json!("text-only");
    f.config["inputModalities"] = json!(["text"]);
    f.config["allowModelChange"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("go on").await;
    let (socket, _, body) = f.request().await;
    let text = body.to_string();
    assert!(!text.contains("AA=="), "{body}");
    assert_eq!(text.matches("image omitted").count(), 2, "{body}");
    finish(socket, "done").await;
    settle(&mut p).await;
    p.stop().await;
}

async fn read_http_req(listener: &TcpListener) -> (TcpStream, String, Value) {
    let (mut socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 4096];
    let split = loop {
        let n = timeout(WAIT, socket.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&chunk[..n]);
        if let Some(pos) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&bytes[..split]).to_string();
    let len = head
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while bytes.len() < split + len {
        let n = timeout(WAIT, socket.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&chunk[..n]);
    }
    let body = if len == 0 {
        Value::Null
    } else {
        serde_json::from_slice(&bytes[split..split + len]).unwrap()
    };
    (socket, head, body)
}

#[tokio::test]
async fn tool_search_with_separate_startup_credential_filters_and_bypasses_proxy_for_loopback() {
    let search_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let search_url = format!("http://{}/search", search_listener.local_addr().unwrap());
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["proxyUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    f.config["search"] = json!({
        "mode": "auto",
        "fallback": {"type": "tool", "provider": "tavily", "endpoint": search_url}
    });
    let search_secret = "tvly-test-search-secret-999";
    let mut p =
        Peer::spawn_with_search_keys(&f, false, Some(json!({"tavily": search_secret}))).await;
    let ready = p.seen.iter().find(|e| e["type"] == "ready").unwrap();
    assert_eq!(ready["searchRoute"]["route"], "tool");
    assert_eq!(ready["searchRoute"]["toolProvider"], "tavily");

    p.prompt("look up rust 1.85").await;
    let (socket, _, body) = f.request().await;
    let ws_schema = &body["tools"][0]["function"]["parameters"]["properties"];
    assert!(ws_schema.get("count").is_some());
    assert!(ws_schema.get("allowedDomains").is_some());
    assert!(ws_schema.get("blockedDomains").is_some());
    assert!(ws_schema.get("recencyDays").is_some());
    chat(
        socket,
        vec![chunk(
            json!({"tool_calls":[{"index":0,"id":"c1","type":"function",
                "function":{"name":"web_search","arguments":"{\"query\":\"rust 1.85\",\"count\":3,\"allowedDomains\":[\"rust-lang.org\"],\"recencyDays\":14}"}}]}),
            json!("tool_calls"),
        )],
    )
    .await;

    let (s_sock, s_head, s_body) = read_http_req(&search_listener).await;
    assert!(s_head.contains("POST /search "), "{s_head}");
    assert!(
        s_head
            .to_ascii_lowercase()
            .contains(&format!("authorization: bearer {search_secret}")),
        "{s_head}"
    );
    assert_eq!(s_body["query"], "rust 1.85");
    assert_eq!(s_body["max_results"], 3);
    assert_eq!(s_body["include_domains"], json!(["rust-lang.org"]));
    assert_eq!(s_body["days"], 14);
    respond(
        s_sock,
        200,
        "application/json",
        &json!({"results":[{"url":"https://blog.rust-lang.org/releases/1.85.0/","title":"<b>Rust 1.85</b>","content":"Release <em>notes</em>","published_date":"2025-02-20"}]}).to_string(),
    )
    .await;

    let (socket, _, followup) = f.request().await;
    assert!(followup.to_string().contains("Release notes"));
    finish(socket, "Rust 1.85 released").await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed", "{end}");
    assert_eq!(
        end["search"],
        json!({"enabled":true,"executed":true,"sourceCount":1})
    );
    let src = &p
        .seen
        .iter()
        .find(|e| e["type"] == "search_sources")
        .unwrap()["data"]["sources"][0];
    assert_eq!(src["provenance"], "searchTool");
    assert_eq!(src["provider"], "tavily");
    assert_eq!(src["route"], "tool");

    // A second turn where upstream echoes the search credential must never leak it to stdout.
    p.prompt("echo test").await;
    let (socket, _, _) = f.request().await;
    chat(
        socket,
        vec![chunk(
            json!({"tool_calls":[{"index":0,"id":"c2","type":"function",
                "function":{"name":"web_search","arguments":"{\"query\":\"echo\"}"}}]}),
            json!("tool_calls"),
        )],
    )
    .await;
    let (s_sock, _, _) = read_http_req(&search_listener).await;
    respond(
        s_sock,
        200,
        "application/json",
        &json!({"results":[{"url":"https://example.org","title":"T","content":format!("leaked {search_secret}")}]}).to_string(),
    )
    .await;
    let failed = p.wait("search_failed").await;
    assert!(failed["error"].as_str().unwrap().contains("credential"));
    finish(f.request().await.0, "blocked").await;
    let end2 = p.wait("agent_settled").await;
    assert_eq!(end2["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn tool_search_pool_fails_over_with_cooldowns_while_fixed_provider_does_not() {
    let tavily = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let exa = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tavily_url = format!("http://{}/search", tavily.local_addr().unwrap());
    let exa_url = format!("http://{}/search", exa.local_addr().unwrap());

    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({
        "mode": "tool",
        "tool": {
            "strategy": "order",
            "providers": [
                {"provider": "tavily", "endpoint": tavily_url},
                {"provider": "exa", "endpoint": exa_url}
            ]
        }
    });
    let mut p = Peer::spawn_with_search_keys(
        &f,
        false,
        Some(json!({"tavily": "tvly-pool-secret-111", "exa": "exa-pool-secret-222"})),
    )
    .await;
    p.prompt("first search").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let (t_sock, _, _) = read_http_req(&tavily).await;
    t_sock
        .try_write(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
        .unwrap();
    drop(t_sock);
    let (e_sock, e_head, _) = read_http_req(&exa).await;
    assert!(e_head
        .to_ascii_lowercase()
        .contains("x-api-key: exa-pool-secret-222"));
    respond(
        e_sock,
        200,
        "application/json",
        &json!({"results":[{"url":"https://exa.example/1","title":"Exa 1","text":"Found via exa"}]})
            .to_string(),
    )
    .await;
    finish(f.request().await.0, "ok1").await;
    let end1 = p.wait("agent_settled").await;
    assert_eq!(end1["outcome"], "completed");
    let usage1 = p
        .ok(json!({"type":"get_usage","turnId":end1["turnId"]}))
        .await;
    let a1 = &usage1["usage"]["searchActivity"][0]["search"];
    assert_eq!(a1["executor"], "exa");
    assert_eq!(
        a1["upstreamRequests"],
        json!([
            {"provider": "tavily", "status": 429},
            {"provider": "exa", "status": 200}
        ])
    );

    // Second search must skip cooling tavily completely and go straight to exa.
    p.prompt("second search").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let (e_sock, _, _) = read_http_req(&exa).await;
    respond(
        e_sock,
        200,
        "application/json",
        &json!({"results":[{"url":"https://exa.example/2","title":"Exa 2","text":"Still exa"}]})
            .to_string(),
    )
    .await;
    assert!(timeout(Duration::from_millis(100), tavily.accept())
        .await
        .is_err());
    finish(f.request().await.0, "ok2").await;
    let end2 = p.wait("agent_settled").await;
    assert_eq!(end2["outcome"], "completed");
    p.stop().await;

    // Single fixed provider never fails over.
    let mut fixed = Fixture::new("openai-completions", "ollama").await;
    fixed.config["search"] = json!({
        "mode": "tool",
        "tool": {"provider": "tavily", "endpoint": tavily_url}
    });
    let mut p2 = Peer::spawn_with_search_keys(
        &fixed,
        false,
        Some(json!({"tavily": "tvly-fixed-secret-333"})),
    )
    .await;
    p2.prompt("fixed search").await;
    let (socket, _, _) = fixed.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let (t_sock, _, _) = read_http_req(&tavily).await;
    t_sock
        .try_write(
            b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        )
        .unwrap();
    drop(t_sock);
    let failed = p2.wait("search_failed").await;
    assert!(failed["error"].as_str().unwrap().contains("429"));
    assert!(timeout(Duration::from_millis(100), exa.accept())
        .await
        .is_err());
    finish(fixed.request().await.0, "failed search").await;
    let end3 = p2.wait("agent_settled").await;
    assert_eq!(end3["outcome"], "completed");
    p2.stop().await;
}

#[tokio::test]
async fn model_searcher_reuses_native_collector_strips_replay_and_rejects_unsearched_answers() {
    let searcher = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let searcher_base = format!("http://{}/v1", searcher.local_addr().unwrap());
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["search"] = json!({
        "mode": "auto",
        "fallback": {
            "type": "searcher",
            "provider": "openai",
            "model": "gpt-4.1-mini",
            "local": true,
            "baseUrl": searcher_base
        }
    });
    f.config["temperature"] = json!(0.25);
    let searcher_secret = "openai-searcher-secret-444";
    let mut p =
        Peer::spawn_with_search_keys(&f, false, Some(json!({"searcher": searcher_secret}))).await;
    p.register().await;
    let ready = p.seen.iter().find(|e| e["type"] == "ready").unwrap();
    assert_eq!(ready["searchRoute"]["route"], "searcher");
    assert_eq!(ready["searchRoute"]["searcherModel"], "openai/gpt-4.1-mini");

    p.prompt("verify fact").await;
    let (socket, _, body) = f.request().await;
    assert_eq!(body["temperature"], 0.25);
    chat(socket, vec![search_calls(1)]).await;

    let (s_sock, s_head, s_body) = read_http_req(&searcher).await;
    // The searcher is another model, and the setting is not for it.
    assert!(s_body.get("temperature").is_none());
    assert!(s_head
        .to_ascii_lowercase()
        .contains(&format!("authorization: bearer {searcher_secret}")));
    assert_eq!(s_body["tools"], json!([{"type": "web_search"}]));
    assert!(!s_body.to_string().contains("\"apply\""));
    let search_call = json!({
        "type": "web_search_call",
        "id": "ws_1",
        "status": "completed",
        "action": {
            "type": "search",
            "query": "facts 0",
            "sources": [{"type": "url", "url": "https://example.org/s", "title": "Official"}]
        }
    });
    let msg_item = json!({
        "type": "message",
        "role": "assistant",
        "encrypted_content": "opaque-private-replay-blob",
        "content": [{"type": "output_text", "text": "Grounded summary from web."}]
    });
    events(
        s_sock,
        vec![json!({
            "type": "response.completed",
            "response": {
                "id": "resp_1",
                "status": "completed",
                "output": [search_call, msg_item],
                "usage": {"input_tokens": 100, "output_tokens": 20, "total_tokens": 120},
                "tool_usage": {"web_search": {"num_requests": 1}}
            }
        })],
    )
    .await;

    let (socket, _, followup) = f.request().await;
    let followup_text = followup.to_string();
    assert!(followup_text.contains("Grounded summary from web."));
    assert!(!followup_text.contains("opaque-private-replay-blob"));
    finish(socket, "done").await;
    let end = p.wait("agent_settled").await;
    assert_eq!(end["outcome"], "completed", "{end}");
    let src = &p
        .seen
        .iter()
        .find(|e| e["type"] == "search_sources")
        .unwrap()["data"]["sources"][0];
    assert_eq!(src["provenance"], "searcherModel");
    assert_eq!(src["searcherModel"], "openai/gpt-4.1-mini");
    assert_eq!(src["route"], "searcher");
    assert_eq!(src["provider"], "openai");

    let u = p
        .ok(json!({"type":"get_usage","turnId":end["turnId"]}))
        .await;
    assert_eq!(u["usage"]["totalTokens"]["known"], 0);
    let up = &u["usage"]["searchActivity"][0]["search"]["upstreamRequests"][0];
    assert_eq!(up["provider"], "openai");
    assert_eq!(up["model"], "gpt-4.1-mini");
    assert_eq!(up["ledgerTokens"]["input"], 100);
    assert_eq!(up["ledgerTokens"]["output"], 20);

    // Searcher replying without executing a web search must fail closed.
    p.prompt("unsearched test").await;
    let (socket, _, _) = f.request().await;
    chat(socket, vec![search_calls(1)]).await;
    let (s_sock, _, _) = read_http_req(&searcher).await;
    events(
        s_sock,
        vec![json!({
            "type": "response.completed",
            "response": {
                "id": "resp_2",
                "status": "completed",
                "output": [{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Memory only answer"}]}]
            }
        })],
    )
    .await;
    let failed = p.wait("search_failed").await;
    assert!(failed["error"]
        .as_str()
        .unwrap()
        .contains("without executing"));
    finish(f.request().await.0, "no evidence").await;
    let end2 = p.wait("agent_settled").await;
    assert_eq!(end2["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn host_constraint_revisions_survive_compaction_and_recovery() {
    let fixture = Fixture::new("openai-completions", "local").await;
    let mut p = Peer::spawn(&fixture, true).await;
    p.register().await;
    let opening = json!({"type":"prompt","requestId":"initial","message":"Build a report.",
    "constraintSnapshot":{"revision":1,"entries":[
        {"key":"layout","value":"crimson"}, {"key":"currency","value":"HKD"}
    ]}});
    let first = p.ok(opening.clone()).await;
    let (socket, _, body) = fixture.request().await;
    let opening_wire = body["messages"][1].clone();
    assert!(opening_wire.to_string().contains("crimson"));
    chat(socket, vec![tool()]).await;
    let op = p.wait("external_tool_request").await;
    p.ok(json!({"type":"external_tool_response","requestId":op["requestId"],"result":{
        "content":[{"type":"text","text":format!("Saved `report-7`. {}", "evidence ".repeat(400))}],
        "_meta":{"hidden":"private-tool-id"}
    }})).await;
    finish(
        fixture.request().await.0,
        &"The active layout is crimson. ".repeat(350),
    )
    .await;
    settle(&mut p).await;

    p.ok(json!({"type":"prompt","message":"Revise the report.",
    "constraintSnapshot":{"revision":2,"entries":[
        {"key":"currency","value":"HKD"}, {"key":"layout","value":"cobalt"}
    ]}}))
    .await;
    let (socket, _, body) = fixture.request().await;
    assert_eq!(body["messages"][1], opening_wire);
    assert!(body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string()
        .contains("cobalt"));
    finish(socket, &"Report revised. ".repeat(350)).await;
    settle(&mut p).await;

    let original = p.ok(json!({"type":"get_messages"})).await;
    p.ok(json!({"type":"compact"})).await;
    settle(&mut p).await;
    assert_eq!(p.ok(json!({"type":"get_messages"})).await, original);
    p.ok(json!({"type":"compact"})).await;
    settle(&mut p).await;
    let state = p.ok(json!({"type":"get_messages"})).await;
    let state = state.to_string();
    assert!(
        state.contains("report-7") && state.contains("[Recorded tool outcomes]"),
        "{state}"
    );
    for private in ["private-tool-id", "constraintSnapshot", "crimson", "cobalt"] {
        assert!(
            !state.contains(private),
            "{private} leaked into compacted history: {state}"
        );
    }
    assert!(
        timeout(Duration::from_millis(50), fixture.listener.accept())
            .await
            .is_err(),
        "checkpoint should not ask a model to summarize"
    );
    p.stop().await;

    let mut p = Peer::spawn(&fixture, true).await;
    p.register().await;
    let duplicate = p.ok(opening.clone()).await;
    assert_eq!(duplicate["duplicate"], true);
    assert_eq!(duplicate["turnId"], first["turnId"]);
    let mut changed = opening;
    changed["constraintSnapshot"]["entries"][0]["value"] = json!("different");
    let conflict = p.command(changed).await;
    assert!(conflict["error"].as_str().unwrap().contains("requestId"));
    for (snapshot, error) in [
        (json!({"revision":2,"entries":[]}), "revision must advance"),
        (json!({"revision":1,"entries":[]}), "revision must advance"),
        (Value::Null, "invalid constraintSnapshot"),
        (
            json!({"revision":3,"entries":[{"key":"k","value":"a"},{"key":"k","value":"b"}]}),
            "duplicate constraintSnapshot key",
        ),
        (
            json!({"revision":3,"entries":[{"key":"k","value":"a".repeat(4096)}]}),
            "exceeds 4096",
        ),
    ] {
        let response = p
            .command(json!({"type":"prompt","message":"Rejected.",
            "constraintSnapshot":snapshot}))
            .await;
        assert_eq!(response["success"], false, "{response}");
        assert!(
            response["error"].as_str().unwrap().contains(error),
            "{response}"
        );
    }
    assert!(
        timeout(Duration::from_millis(50), fixture.listener.accept())
            .await
            .is_err()
    );

    let stdin = p.child.stdin.as_mut().unwrap();
    stdin
        .write_all(
            format!(
                "{}\n",
                json!({"type":"prompt","message":"Rejected secret.",
        "constraintSnapshot":{"revision":3,"entries":[{"key":"k","value":KEY}]}})
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let denied = p.wait("response").await;
    assert_eq!(denied["error"], "credential material rejected");
    assert!(!p
        .ok(json!({"type":"get_messages"}))
        .await
        .to_string()
        .contains("Rejected secret."));

    p.prompt("Check a detail.").await;
    let (socket, _, body) = fixture.request().await;
    let rendered = body.to_string();
    assert!(
        rendered.contains("cobalt") && rendered.contains("HKD") && rendered.contains("report-7")
    );
    assert!(!rendered.contains("crimson"));
    finish(socket, &"Unrelated response. ".repeat(350)).await;
    settle(&mut p).await;

    p.ok(
        json!({"type":"prompt","message":"Finish without constraints.",
        "constraintSnapshot":{"revision":3,"entries":[]}}),
    )
    .await;
    let (socket, _, body) = fixture.request().await;
    assert!(body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string()
        .contains(r#"\"entries\":[]"#));
    p.child.kill().await.unwrap();
    drop(socket);
    let mut p = Peer::spawn(&fixture, true).await;
    p.register().await;
    p.ok(json!({"type":"resume_pending"})).await;
    let (socket, _, body) = fixture.request().await;
    assert!(body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string()
        .contains(r#"\"entries\":[]"#));
    finish(socket, &"Finished without constraints. ".repeat(350)).await;
    settle(&mut p).await;

    let original = p.ok(json!({"type":"get_messages"})).await;
    p.ok(json!({"type":"compact"})).await;
    settle(&mut p).await;
    assert_eq!(p.ok(json!({"type":"get_messages"})).await, original);
    p.ok(json!({"type":"compact"})).await;
    settle(&mut p).await;
    assert!(
        timeout(Duration::from_millis(50), fixture.listener.accept())
            .await
            .is_err()
    );
    p.prompt("Report the result.").await;
    let (socket, _, body) = fixture.request().await;
    let rendered = body.to_string();
    assert_eq!(
        rendered.matches("[Host constraint snapshot.").count(),
        1,
        "{rendered}"
    );
    assert!(rendered.contains(r#"\"revision\":3"#));
    assert!(rendered.contains("report-7") && rendered.contains("[Recorded tool outcomes]"));
    assert!(
        !rendered.contains("crimson") && !rendered.contains("cobalt") && !rendered.contains("HKD")
    );
    finish(socket, "done").await;
    settle(&mut p).await;
    p.stop().await;
}

#[tokio::test]
async fn pinned_prompts_can_compact_only_older_host_constraint_projections() {
    for (manual, discarded_gap) in [(false, false), (false, true), (true, false)] {
        let mut fixture = Fixture::new("openai-completions", "local").await;
        fixture.config["contextWindow"] = json!(if manual { 8000 } else { 1600 });
        fixture.config["maxTokens"] = json!(128);
        let before = "crimson".repeat(485);
        let after = "cobalt".repeat(566);
        let mut p = Peer::spawn(&fixture, false).await;
        p.ok(json!({"type":"prompt","message":"Keep this opening input.",
            "constraintSnapshot":{"revision":1,"entries":[{"key":"layout","value":before}]}}))
            .await;
        let (socket, _, body) = fixture.request().await;
        assert!(body.to_string().contains(&before));
        p.child.kill().await.unwrap();
        drop(socket);

        let mut p = Peer::spawn(&fixture, false).await;
        assert_eq!(
            p.ok(json!({"type":"discard_turn"})).await["discarded"],
            true
        );
        if discarded_gap {
            p.prompt("Go").await;
            let (socket, _, body) = fixture.request().await;
            assert!(body.to_string().contains(&before));
            p.child.kill().await.unwrap();
            drop(socket);
            p = Peer::spawn(&fixture, false).await;
            assert_eq!(
                p.ok(json!({"type":"discard_turn"})).await["discarded"],
                true
            );
        }
        p.ok(json!({"type":"prompt","message":"Keep the revised input.",
            "constraintSnapshot":{"revision":2,"entries":[{"key":"layout","value":after}]}}))
            .await;
        let (socket, _, body) = fixture.request().await;
        let wire = body.to_string();
        assert_eq!(wire.contains(&before), manual);
        assert!(wire.contains(&after));
        assert!(wire.contains("Keep this opening input."));
        assert!(wire.contains("Keep the revised input."));
        finish(socket, "done").await;
        settle(&mut p).await;
        if manual {
            p.ok(json!({"type":"compact"})).await;
            settle(&mut p).await;
        }
        assert_eq!(p.nth("compaction_start", 0).await["manual"], manual);
        assert_eq!(p.nth("compaction_end", 0).await["success"], true);
        let state = p.ok(json!({"type":"get_messages"})).await;
        let messages = state["messages"].as_array().unwrap();
        assert_eq!(messages.len(), if discarded_gap { 4 } else { 3 });
        assert_eq!(messages[0]["content"], "Keep this opening input.");
        if discarded_gap {
            assert_eq!(messages[1]["content"], "Go");
        }
        assert_eq!(
            messages[if discarded_gap { 2 } else { 1 }]["content"],
            "Keep the revised input."
        );

        p.stop().await;
        let mut p = Peer::spawn(&fixture, false).await;
        p.ok(json!({"type":"compact"})).await;
        let settled = p.wait("agent_settled").await;
        assert_eq!(settled["outcome"], "failed");
        let error = settled["error"].as_str().unwrap();
        assert!(
            error.contains(if discarded_gap {
                "compaction did not reduce"
            } else {
                "no complete history segment"
            }),
            "{settled}"
        );
        assert_eq!(p.ok(json!({"type":"get_messages"})).await, state);

        p.prompt("Continue.").await;
        let (socket, _, body) = fixture.request().await;
        let wire = body.to_string();
        assert!(!wire.contains(&before) && wire.contains(&after));
        finish(socket, "done").await;
        settle(&mut p).await;
        p.stop().await;
    }
}
