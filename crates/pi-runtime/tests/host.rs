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
            .env("OPENAI_API_KEY", "ambient-key-must-not-be-sent")
            .env("ANTHROPIC_API_KEY", "ambient-key-must-not-be-sent")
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

    async fn wait(&mut self, kind: &str) -> Value {
        let read = async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                assert!(!line.contains(KEY));
                let event: Value = serde_json::from_str(&line).unwrap();
                self.seen.push(event.clone());
                if event["type"] == kind {
                    return Some(event);
                }
            }
            None
        };
        timeout(WAIT, read)
            .await
            .unwrap_or(None)
            .unwrap_or_else(|| panic!("missing {kind}: {:?}", self.seen))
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

async fn reply(mut socket: TcpStream, status: u16, body: &str) {
    let data=format!("HTTP/1.1 {status} response\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
    socket.write_all(data.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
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
    let data = frames
        .iter()
        .map(|v| format!("event: {}\ndata: {v}\n\n", v["type"].as_str().unwrap()))
        .collect::<String>();
    reply(socket, 200, &data).await;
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
