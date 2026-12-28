// SPDX-License-Identifier: Apache-2.0
//! Integration tests for local-model compat, model discovery, provider thinking
//! fixes, and network/loop safety. Loopback fixtures only.
use serde_json::{json, Value};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
    time::timeout,
};

const KEY: &str = "isolated-local-provider-token";
const WAIT: Duration = Duration::from_secs(10);
const START: Duration = Duration::from_secs(60);

const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIC+jCCAeKgAwIBAgIUWg6SIV8uurlKSlIhlngGRGtsEZ0wDQYJKoZIhvcNAQEL\n\
BQAwHTEbMBkGA1UEAwwScGktcnVudGltZS10ZXN0LWNhMB4XDTI2MTIyMzEzMzg0\n\
MFoXDTM2MTIyMDEzMzg0MFowHTEbMBkGA1UEAwwScGktcnVudGltZS10ZXN0LWNh\n\
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAwyzQIFOrdqYSdVTkYNjF\n\
Kftsr6QrlZTTQ2bfv0O6xHuK04ABMOBmfxKRqaCv4q+/ZfVUFu9nnfU0CYoOIXFW\n\
WSnJraU065+uG9V9p58fpYhrI4YLdZhQHDBCFCss57TJfRPX3HC/4SHrGouKYY4K\n\
i1TGrTT8hBFbeK7OK7UyVVj6RF59yuQWS4PEs3FOTn3DgfpduS4r0SD4p3l1Qzon\n\
wI0c684ElOWATmP2+G2TawiORj9Zl7P2CSfYDnrrArcVbMDiV0QsQloAOnnwCZmI\n\
GtEhGk+N55mg4ObHN5sGKtjwiSlikEBf6ZKgl8aNJt24zGdJ2v2kTc8VdHAe1yfk\n\
owIDAQABozIwMDAdBgNVHQ4EFgQUahfvQg1aW8quSUhVj2slCMm9fcAwDwYDVR0T\n\
AQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAQEAvgLCsFOtO/id5gev/qNhUSKu\n\
4Vz1+UXnrv/+DBzcGjetqhCzva9+6o14Wns/d77eAiGHzYQjrExYOK++jst++Qg1\n\
7OxarQ584RW42Y1enM/FJf4Yo3ljFuhXBJamC8b+ma0k7kDGZWgoe3G57R+XaobM\n\
B1bZUNqKwtWmgZTD4x/UoKYN2QYfh79aBIx/RRKs4qXY9kHP6PBrEtEf79S7vuXq\n\
8IISP9AwOz0SdlE4A+1OphhWSNihM1MRJqPTsKz2sXVlaKCsadqgq4a4HEV9bykc\n\
do20bPZW/QVOWIWlDjUlkSqatY39sYzRKRca91FItWuoHvkbIvOH/Ouv8M4mjQ==\n\
-----END CERTIFICATE-----\n";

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
            .stderr(Stdio::piped())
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
                assert!(!line.contains(KEY), "credential leaked in stdout: {line}");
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

    async fn register_tool(&mut self, name: &str) {
        self.ok(json!({
            "type": "configure_external_tools",
            "tools": [{
                "name": name,
                "description": "test host tool",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "content": {"type": "string"},
                        "n": {"type": "integer"},
                        "lines": {"type": "array", "items": {"type": "integer"}},
                        "dryRun": {"type": "boolean"}
                    }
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
        let config = json!({
            "api": api,
            "provider": provider,
            "local": true,
            "baseUrl": format!("http://{}/v1", listener.local_addr().unwrap()),
            "model": "fixture",
            "sessionDir": root.path().join("state"),
            "sessionId": "session-1",
            "contextWindow": 32000,
            "maxTokens": 2048,
            "systemPrompt": "system rules"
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
        read_http(&self.listener).await
    }
}

async fn read_http(listener: &TcpListener) -> (TcpStream, String, Value) {
    let (socket, _) = timeout(WAIT, listener.accept())
        .await
        .expect("HTTP request")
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
        .and_then(|(_, v)| v.trim().parse().ok())
        .unwrap_or(0);
    if length == 0 {
        return (reader.into_inner(), headers, Value::Null);
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.unwrap();
    (
        reader.into_inner(),
        headers,
        serde_json::from_slice(&body).unwrap(),
    )
}

async fn reply_json(mut socket: TcpStream, status: u16, body: &Value) {
    let payload = body.to_string();
    let head = format!(
        "HTTP/1.1 {status} OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        payload.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(payload.as_bytes()).await.unwrap();
}

async fn reply_sse(mut socket: TcpStream, frames: &[Value], done_sentinel: bool) {
    let mut body = String::new();
    for frame in frames {
        body.push_str(&format!("data: {frame}\n\n"));
    }
    if done_sentinel {
        body.push_str("data: [DONE]\n\n");
    }
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
}

async fn reply_typed_sse(mut socket: TcpStream, frames: &[Value]) {
    let mut body = String::new();
    for frame in frames {
        let kind = frame["type"].as_str().unwrap();
        body.push_str(&format!("event: {kind}\ndata: {frame}\n\n"));
    }
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
}

fn chat_chunk(delta: Value, finish_reason: Value) -> Value {
    json!({"choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}]})
}

async fn run_cli(
    args: &[&str],
    env_extra: &[(&str, &str)],
    key: Option<&str>,
) -> std::process::Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-runtime"));
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env_extra {
        cmd.env(k, v);
    }
    if let Some(secret) = key {
        let mut child = cmd.spawn().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut first_line = String::new();
        timeout(START, stdout.read_line(&mut first_line))
            .await
            .unwrap()
            .unwrap();
        assert!(first_line.contains("startup_credential_request"));
        let stdin = child.stdin.as_mut().unwrap();
        stdin
            .write_all(&(secret.len() as u32).to_be_bytes())
            .await
            .unwrap();
        stdin.write_all(secret.as_bytes()).await.unwrap();
        stdin.flush().await.unwrap();
        let mut rest = Vec::new();
        stdout.read_to_end(&mut rest).await.unwrap();
        let mut stderr = Vec::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_end(&mut stderr)
            .await
            .unwrap();
        let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
        return std::process::Output {
            status,
            stdout: rest,
            stderr,
        };
    }
    timeout(START, cmd.output()).await.unwrap().unwrap()
}

async fn list_models_cli(
    path: &std::path::Path,
    env_extra: Vec<(&str, String)>,
    key: Option<&str>,
) -> std::process::Output {
    let p = path.to_str().unwrap();
    let mut args = vec!["--list-models", "--host-config", p];
    if key.is_some() {
        args.push("--rpc-startup-credential");
    }
    let env_refs: Vec<(&str, &str)> = env_extra.iter().map(|(k, v)| (*k, v.as_str())).collect();
    run_cli(&args, &env_refs, key).await
}

#[tokio::test]
async fn local_chat_compat_defaults_overrides_and_inline_think_extraction() {
    // 1. Local endpoint defaults to max_tokens even with thinking enabled, and
    //    extracts chunk-split inline <think>...</think> blocks cleanly.
    let mut f = Fixture::new("openai-completions", "ollama").await;
    f.config["thinking"] = json!("high");
    f.config["streamReasoning"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("solve").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["max_tokens"], 2048);
    assert!(body.get("max_completion_tokens").is_none());
    assert_eq!(body["messages"][0]["role"], "system");
    reply_sse(
        sock,
        &[
            chat_chunk(json!({"content": "<thi"}), Value::Null),
            chat_chunk(json!({"content": "nk>chain of "}), Value::Null),
            chat_chunk(json!({"content": "thought</thi"}), Value::Null),
            chat_chunk(json!({"content": "nk>clean answer"}), json!("stop")),
        ],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    let thinking_text: String = p
        .seen
        .iter()
        .filter(|e| e["type"] == "message_update" && e["eventType"] == "thinking_delta")
        .filter_map(|e| e["delta"].as_str())
        .collect();
    let answer_text: String = p
        .seen
        .iter()
        .filter(|e| e["type"] == "message_update" && e["eventType"] == "text_delta")
        .filter_map(|e| e["delta"].as_str())
        .collect();
    assert_eq!(thinking_text, "chain of thought");
    assert_eq!(answer_text, "clean answer");
    let msgs = p.ok(json!({"type": "get_messages"})).await;
    assert!(!msgs["messages"][1].to_string().contains("<think>"));
    p.stop().await;

    // 2. Explicit Chat Completions compat overrides all take effect.
    let mut f = Fixture::new("openai-completions", "custom-local").await;
    f.config["thinking"] = json!("low");
    f.config["maxTokensField"] = json!("max_completion_tokens");
    f.config["supportsUsageInStreaming"] = json!(false);
    f.config["supportsFinishReason"] = json!(false);
    f.config["requiresReasoningContent"] = json!(true);
    f.config["reasoningCountsTowardMaxTokens"] = json!(true);
    f.config["supportsDeveloperRole"] = json!(true);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("first").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["max_completion_tokens"], 2048 + 2048);
    assert!(body.get("max_tokens").is_none());
    assert!(body.get("stream_options").is_none());
    assert_eq!(body["messages"][0]["role"], "developer");
    // Stream ends at EOF without finish_reason; allowed by supportsFinishReason: false.
    reply_sse(
        sock,
        &[chat_chunk(
            json!({"content": "<think>remembered</think>ok"}),
            Value::Null,
        )],
        false,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.prompt("second").await;
    let (sock, _, body2) = f.request().await;
    assert_eq!(body2["messages"][2]["reasoning_content"], "remembered");
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "done"}), Value::Null)],
        false,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn local_presets_and_ollama_anthropic_route() {
    let out = run_cli(&["--list-providers"], &[], None).await;
    assert!(out.status.success());
    let data: Value = serde_json::from_slice(&out.stdout).unwrap();
    let providers = data["providers"].as_array().unwrap();
    let find = |id: &str| {
        providers
            .iter()
            .find(|p| p["provider"] == id && p["plan"].is_null())
            .unwrap_or_else(|| panic!("missing preset {id}"))
    };
    let ollama = find("ollama");
    assert_eq!(ollama["access"], "local");
    let ollama_routes = ollama["routes"].as_array().unwrap();
    assert!(ollama_routes.iter().any(|r| {
        r["api"] == "openai-completions" && r["baseUrl"] == "http://127.0.0.1:11434/v1"
    }));
    assert!(ollama_routes
        .iter()
        .any(|r| { r["api"] == "anthropic-messages" && r["baseUrl"] == "http://127.0.0.1:11434" }));
    assert_eq!(
        find("vllm")["routes"][0]["baseUrl"],
        "http://127.0.0.1:8000/v1"
    );
    assert_eq!(
        find("llama-cpp")["routes"][0]["baseUrl"],
        "http://127.0.0.1:8080/v1"
    );
    assert_eq!(
        find("mlx")["routes"][0]["baseUrl"],
        "http://127.0.0.1:8080/v1"
    );

    // Anonymous Ollama Anthropic route sends /v1/messages and omits eager_input_streaming.
    let mut f = Fixture::new("anthropic-messages", "ollama").await;
    f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    let mut p = Peer::spawn(&f, false).await;
    p.register_tool("ping_tool").await;
    p.prompt("hello").await;
    let (sock, headers, body) = f.request().await;
    assert!(headers.starts_with("POST /v1/messages "), "{headers}");
    assert!(!headers.to_lowercase().contains("x-api-key:"));
    assert!(body["tools"][0].get("eager_input_streaming").is_none());
    reply_typed_sse(
        sock,
        &[
            json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"hi"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            json!({"type":"message_stop"}),
        ],
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn discovery_honors_proxy_and_enriches_local_and_openrouter_metadata() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Proxy support for --list-models (explicit proxyUrl and useSystemProxy).
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let cfg_path = dir.path().join("proxy_models.json");
    std::fs::write(
        &cfg_path,
        json!({
            "provider": "vllm",
            "baseUrl": "http://127.0.0.1:1/v1",
            "local": true,
            "proxyUrl": format!("http://{proxy_addr}")
        })
        .to_string(),
    )
    .unwrap();
    let serve_proxy = async {
        let (sock, headers, _) = read_http(&proxy_listener).await;
        assert!(
            headers.starts_with("GET http://127.0.0.1:1/v1/models "),
            "{headers}"
        );
        reply_json(
            sock,
            200,
            &json!({"data": [{"id": "qwen3-32b", "max_model_len": 131072}]}),
        )
        .await;
    };
    let (out, _) = tokio::join!(list_models_cli(&cfg_path, vec![], None), serve_proxy);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let vllm_models: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(vllm_models["models"][0]["id"], "qwen3-32b");
    assert_eq!(vllm_models["models"][0]["contextWindow"], 131072);

    // useSystemProxy via HTTP_PROXY.
    let sys_cfg_path = dir.path().join("sys_proxy_models.json");
    std::fs::write(
        &sys_cfg_path,
        json!({
            "provider": "llama-cpp",
            "baseUrl": "http://127.0.0.1:1/v1",
            "local": true,
            "useSystemProxy": true
        })
        .to_string(),
    )
    .unwrap();
    let serve_sys_proxy = async {
        let (sock, headers, _) = read_http(&proxy_listener).await;
        assert!(
            headers.starts_with("GET http://127.0.0.1:1/v1/models "),
            "{headers}"
        );
        reply_json(
            sock,
            200,
            &json!({"data": [{"id": "local.gguf", "meta": {"n_ctx_train": 65536}}]}),
        )
        .await;
    };
    let proxy_env = format!("http://{proxy_addr}");
    let (out, _) = tokio::join!(
        list_models_cli(
            &sys_cfg_path,
            vec![("HTTP_PROXY", proxy_env), ("NO_PROXY", String::new())],
            None,
        ),
        serve_sys_proxy
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let llama_models: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(llama_models["models"][0]["contextWindow"], 65536);

    // 2. Ollama (/api/tags + /api/show).
    let ollama_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ollama_cfg = dir.path().join("ollama_models.json");
    std::fs::write(
        &ollama_cfg,
        json!({
            "provider": "ollama",
            "baseUrl": format!("http://{}/v1", ollama_listener.local_addr().unwrap()),
            "local": true
        })
        .to_string(),
    )
    .unwrap();
    let serve_ollama = async {
        let (sock, headers, _) = read_http(&ollama_listener).await;
        assert!(headers.starts_with("GET /api/tags "), "{headers}");
        reply_json(
            sock,
            200,
            &json!({"models": [{"name": "qwen3-vl:8b", "model": "qwen3-vl:8b"}]}),
        )
        .await;
        let (sock, headers, body) = read_http(&ollama_listener).await;
        assert!(headers.starts_with("POST /api/show "), "{headers}");
        assert_eq!(body["model"], "qwen3-vl:8b");
        reply_json(
            sock,
            200,
            &json!({
                "capabilities": ["completion", "vision", "tools", "thinking"],
                "model_info": {
                    "general.architecture": "qwen3vl",
                    "qwen3vl.context_length": 40960
                }
            }),
        )
        .await;
    };
    let (out, _) = tokio::join!(list_models_cli(&ollama_cfg, vec![], None), serve_ollama);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ollama_models: Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = &ollama_models["models"][0];
    assert_eq!(row["id"], "qwen3-vl:8b");
    assert_eq!(row["contextWindow"], 40960);
    assert_eq!(row["supportsTools"], true);
    assert_eq!(row["inputModalities"], json!(["text", "image"]));
    assert_eq!(row["supportsReasoning"], true);

    // 3. LM Studio (/api/v0/models).
    let lms_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lms_cfg = dir.path().join("lms_models.json");
    std::fs::write(
        &lms_cfg,
        json!({
            "provider": "lm-studio",
            "baseUrl": format!("http://{}/v1", lms_listener.local_addr().unwrap()),
            "local": true
        })
        .to_string(),
    )
    .unwrap();
    let serve_lms = async {
        let (sock, headers, _) = read_http(&lms_listener).await;
        assert!(headers.starts_with("GET /api/v0/models "), "{headers}");
        reply_json(
            sock,
            200,
            &json!({"data": [
                {"id": "embed-model", "type": "embeddings", "max_context_length": 512},
                {"id": "qwen2.5-vl", "type": "vlm", "max_context_length": 32768, "loaded_context_length": 16384, "capabilities": ["tool_use"]}
            ]}),
        )
        .await;
    };
    let (out, _) = tokio::join!(list_models_cli(&lms_cfg, vec![], None), serve_lms);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lms_models: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(lms_models["models"].as_array().unwrap().len(), 1);
    assert_eq!(lms_models["models"][0]["id"], "qwen2.5-vl");
    assert_eq!(lms_models["models"][0]["contextWindow"], 16384);
    assert_eq!(lms_models["models"][0]["supportsTools"], true);
    assert_eq!(
        lms_models["models"][0]["inputModalities"],
        json!(["text", "image"])
    );

    // 4. OpenRouter metadata + custom headers.
    let or_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let or_cfg = dir.path().join("or_models.json");
    std::fs::write(
        &or_cfg,
        json!({
            "provider": "openrouter",
            "baseUrl": format!("http://{}/api/v1", or_listener.local_addr().unwrap()),
            "local": true,
            "headers": {"HTTP-Referer": "https://aiphabee.example", "X-Title": "AiphaBee"}
        })
        .to_string(),
    )
    .unwrap();
    let serve_or = async {
        let (sock, headers, _) = read_http(&or_listener).await;
        assert!(headers.starts_with("GET /api/v1/models "), "{headers}");
        assert!(headers
            .to_lowercase()
            .contains("http-referer: https://aiphabee.example"));
        assert!(headers.to_lowercase().contains("x-title: aiphabee"));
        reply_json(
            sock,
            200,
            &json!({"data": [{
                "id": "anthropic/claude-sonnet-4",
                "name": "Claude Sonnet 4",
                "context_length": 200000,
                "top_provider": {"max_completion_tokens": 64000},
                "architecture": {"input_modalities": ["text", "image"]},
                "supported_parameters": ["tools", "reasoning"]
            }]}),
        )
        .await;
    };
    let (out, _) = tokio::join!(list_models_cli(&or_cfg, vec![], Some(KEY)), serve_or);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let or_models: Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = &or_models["models"][0];
    assert_eq!(row["id"], "anthropic/claude-sonnet-4");
    assert_eq!(row["name"], "Claude Sonnet 4");
    assert_eq!(row["contextWindow"], 200000);
    assert_eq!(row["maxTokens"], 64000);
    assert_eq!(row["supportsTools"], true);
    assert_eq!(row["inputModalities"], json!(["text", "image"]));
    assert_eq!(row["supportsReasoning"], true);
}

#[tokio::test]
async fn thinking_strictness_qwen_coding_anthropic_and_openai_responses() {
    // 1. Fail-closed when supportsReasoningEffort == false and no vendor thinking syntax applies.
    let mut bad = Fixture::new("openai-completions", "custom").await;
    bad.config["thinking"] = json!("high");
    bad.config["supportsReasoningEffort"] = json!(false);
    let bad_path = bad.path();
    let out = run_cli(
        &["--mode", "rpc", "--host-config", bad_path.to_str().unwrap()],
        &[],
        None,
    )
    .await;
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("supportsReasoningEffort"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 2. qwen-cn Coding Plan sends enable_thinking!
    let mut f = Fixture::new("openai-completions", "qwen-cn").await;
    f.config["plan"] = json!("coding");
    f.config["thinking"] = json!("high");
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("think").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["enable_thinking"], true);
    assert!(body.get("reasoning_effort").is_none());
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 3. thinkingLevelMap remaps effort on Chat Completions.
    let mut f = Fixture::new("openai-completions", "openai").await;
    f.config["thinking"] = json!("high");
    f.config["thinkingLevelMap"] = json!({"high": "xhigh"});
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("think").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["reasoning_effort"], "xhigh");
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 4. Anthropic Messages: forceAdaptiveThinking + explicit thinking: "off" + eager_input_streaming.
    let mut f = Fixture::new("anthropic-messages", "anthropic").await;
    f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    f.config["thinking"] = json!("high");
    f.config["forceAdaptiveThinking"] = json!(true);
    let mut p = Peer::spawn(&f, true).await;
    p.register_tool("apply").await;
    p.prompt("adaptive").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["output_config"]["effort"], "high");
    assert_eq!(body["tools"][0]["eager_input_streaming"], true);
    reply_typed_sse(
        sock,
        &[
            json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"ok"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            json!({"type":"message_stop"}),
        ],
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    let mut f = Fixture::new("anthropic-messages", "deepseek").await;
    f.config["baseUrl"] = json!(format!("http://{}", f.listener.local_addr().unwrap()));
    f.config["thinking"] = json!("off");
    let mut p = Peer::spawn(&f, true).await;
    p.register_tool("apply").await;
    p.prompt("disable thinking").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["thinking"], json!({"type": "disabled"}));
    assert!(body["tools"][0].get("eager_input_streaming").is_none());
    reply_typed_sse(
        sock,
        &[
            json!({"type":"message_start","message":{"role":"assistant","type":"message","content":[]}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"ok"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            json!({"type":"message_stop"}),
        ],
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 5. OpenAI Responses requests reasoning.summary = "auto" when reasoning is enabled.
    let mut f = Fixture::new("openai-responses", "openai").await;
    f.config["thinking"] = json!("high");
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("summarize thoughts").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(
        body["reasoning"],
        json!({"effort": "high", "summary": "auto"})
    );
    assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
    reply_sse(
        sock,
        &[json!({
            "type": "response.completed",
            "response": {
                "id": "resp_1",
                "status": "completed",
                "output": [{
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "ok"}]
                }]
            }
        })],
        false,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn gemini_budget_thoughts_headers_and_streamed_partial_args() {
    let mut f = Fixture::new("google-generative-ai", "google").await;
    f.config["baseUrl"] = json!(format!(
        "http://{}/v1beta",
        f.listener.local_addr().unwrap()
    ));
    f.config["model"] = json!("gemini-2.5-pro");
    f.config["thinking"] = json!("medium");
    f.config["streamReasoning"] = json!(true);
    f.config["headers"] = json!({"X-Title": "GeminiTest"});
    let mut p = Peer::spawn(&f, true).await;
    p.register_tool("edit").await;
    p.prompt("edit file").await;

    let (sock, headers, body) = f.request().await;
    assert!(headers.to_lowercase().contains("x-title: geminitest"));
    assert!(headers
        .to_lowercase()
        .contains(&format!("x-goog-api-key: {KEY}")));
    assert_eq!(
        body["generationConfig"]["thinkingConfig"],
        json!({"thinkingBudget": 8192, "includeThoughts": true})
    );

    // Emit thought part + streamed functionCall split across 3 SSE chunks.
    reply_sse(
        sock,
        &[
            json!({"candidates": [{"content": {"role": "model", "parts": [
                {"text": "planning edit", "thought": true, "thoughtSignature": "sig-thought"}
            ]}}]}),
            json!({"candidates": [{"content": {"role": "model", "parts": [{
                "thoughtSignature": "sig-call",
                "functionCall": {
                    "id": "gcall-1",
                    "name": "edit",
                    "willContinue": true,
                    "partialArgs": [
                        {"jsonPath": "$.path", "stringValue": "a.rs"},
                        {"jsonPath": "$.content", "stringValue": "fn ", "willContinue": true}
                    ]
                }
            }]}}]}),
            json!({"candidates": [{"content": {"role": "model", "parts": [{
                "functionCall": {
                    "willContinue": true,
                    "partialArgs": [
                        {"jsonPath": "$.content", "stringValue": "f() {}", "willContinue": false},
                        {"jsonPath": "$.lines[0]", "numberValue": 10},
                        {"jsonPath": "$.dryRun", "boolValue": true}
                    ]
                }
            }]}}]}),
            json!({"candidates": [{"content": {"role": "model", "parts": [{
                "functionCall": {"willContinue": false}
            }]}, "finishReason": "STOP"}]}),
        ],
        false,
    )
    .await;

    let call = p.wait("external_tool_request").await;
    assert_eq!(call["toolName"], "edit");
    assert_eq!(
        call["arguments"],
        json!({"path": "a.rs", "content": "fn f() {}", "lines": [10], "dryRun": true})
    );
    let thinking_deltas: String = p
        .seen
        .iter()
        .filter(|e| e["type"] == "message_update" && e["eventType"] == "thinking_delta")
        .filter_map(|e| e["delta"].as_str())
        .collect();
    assert_eq!(thinking_deltas, "planning edit");

    p.ok(json!({
        "type": "external_tool_response",
        "requestId": call["requestId"],
        "result": {"content": [{"type": "text", "text": "applied"}]}
    }))
    .await;

    // Turn 2 must replay the coalesced functionCall (single part, preserving thoughtSignature).
    let (sock2, _, body2) = f.request().await;
    let model_parts = body2["contents"][1]["parts"].as_array().unwrap();
    let fc_parts: Vec<&Value> = model_parts
        .iter()
        .filter(|part| part.get("functionCall").is_some())
        .collect();
    assert_eq!(fc_parts.len(), 1, "{model_parts:?}");
    assert_eq!(fc_parts[0]["thoughtSignature"], "sig-call");
    assert_eq!(
        fc_parts[0]["functionCall"]["args"],
        json!({"path": "a.rs", "content": "fn f() {}", "lines": [10], "dryRun": true})
    );
    reply_sse(
        sock2,
        &[json!({"candidates": [{"content": {"role": "model", "parts": [{"text": "all set"}]}, "finishReason": "STOP"}]})],
        false,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

#[tokio::test]
async fn network_headers_ca_cert_lan_http_and_max_turns() {
    // 1. Reject auth override header and credential echoed inside custom headers.
    let mut bad_hdr = Fixture::new("openai-completions", "openrouter").await;
    bad_hdr.config["headers"] = json!({"X-Title": format!("leak-{KEY}")});
    let bad_path = bad_hdr.path();
    let out = run_cli(
        &[
            "--mode",
            "rpc",
            "--host-config",
            bad_path.to_str().unwrap(),
            "--rpc-startup-credential",
        ],
        &[],
        Some(KEY),
    )
    .await;
    assert!(!out.status.success());

    // 2. caCertPath loads a valid PEM cert and rejects invalid PEM.
    let mut f = Fixture::new("openai-completions", "openrouter").await;
    let pem_path = f.root.path().join("ca.pem");
    std::fs::write(&pem_path, TEST_CA_PEM).unwrap();
    f.config["caCertPath"] = json!(pem_path);
    f.config["headers"] = json!({"HTTP-Referer": "https://aiphabee.example", "X-Title": "App"});
    f.config["maxTurns"] = json!(2);
    let mut p = Peer::spawn(&f, true).await;
    p.register_tool("step").await;
    p.prompt("loop until capped").await;

    // Turn 1: tool call -> allowed.
    let (sock1, headers1, _) = f.request().await;
    assert!(headers1
        .to_lowercase()
        .contains("http-referer: https://aiphabee.example"));
    assert!(headers1.to_lowercase().contains("x-title: app"));
    reply_sse(
        sock1,
        &[chat_chunk(
            json!({"tool_calls": [{"index": 0, "id": "call-1", "function": {"name": "step", "arguments": "{\"n\":1}"}}]}),
            json!("tool_calls"),
        )],
        true,
    )
    .await;
    let req1 = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req1["requestId"],
        "result": {"content": [{"type": "text", "text": "step 1 ok"}]}
    }))
    .await;

    // Turn 2: another tool call -> tool runs, then maxTurns(2) stops before Turn 3!
    let (sock2, _, _) = f.request().await;
    reply_sse(
        sock2,
        &[chat_chunk(
            json!({"tool_calls": [{"index": 0, "id": "call-2", "function": {"name": "step", "arguments": "{\"n\":2}"}}]}),
            json!("tool_calls"),
        )],
        true,
    )
    .await;
    let req2 = p.wait("external_tool_request").await;
    p.ok(json!({
        "type": "external_tool_response",
        "requestId": req2["requestId"],
        "result": {"content": [{"type": "text", "text": "step 2 ok"}]}
    }))
    .await;

    let settled = p.wait("agent_settled").await;
    assert_eq!(settled["outcome"], "failed", "{settled}");
    assert_eq!(settled["error"], "turn limit reached (2)");
    assert_eq!(settled["pendingOperations"], json!([]));
    // Session remains clean for a follow-up prompt.
    let state = p.ok(json!({"type": "get_state"})).await;
    assert!(state["turnId"].is_null());
    p.stop().await;

    // 3. Invalid PEM fails closed at startup.
    let mut bad_ca = Fixture::new("openai-completions", "ollama").await;
    let bad_pem = bad_ca.root.path().join("bad.pem");
    std::fs::write(&bad_pem, "not a pem certificate").unwrap();
    bad_ca.config["caCertPath"] = json!(bad_pem);
    let bad_ca_path = bad_ca.path();
    let out = run_cli(
        &[
            "--mode",
            "rpc",
            "--host-config",
            bad_ca_path.to_str().unwrap(),
        ],
        &[],
        None,
    )
    .await;
    assert!(!out.status.success());

    // 4. allowLanHttp: rejected when omitted for RFC1918, rejected without local:true.
    let mut lan_off = Fixture::new("openai-completions", "ollama").await;
    lan_off.config["baseUrl"] = json!("http://192.168.1.42:11434/v1");
    let lan_off_path = lan_off.path();
    let out = run_cli(
        &[
            "--mode",
            "rpc",
            "--host-config",
            lan_off_path.to_str().unwrap(),
        ],
        &[],
        None,
    )
    .await;
    assert!(!out.status.success());

    // 5. --list-models validates proxyUrl/useSystemProxy before credential handoff.
    let bad_proxy_cfg = lan_off.root.path().join("bad_proxy_models.json");
    std::fs::write(
        &bad_proxy_cfg,
        json!({
            "provider": "openai",
            "proxyUrl": "socks5://127.0.0.1:1080"
        })
        .to_string(),
    )
    .unwrap();
    let out = run_cli(
        &[
            "--list-models",
            "--host-config",
            bad_proxy_cfg.to_str().unwrap(),
            "--rpc-startup-credential",
        ],
        &[],
        None,
    )
    .await;
    assert!(!out.status.success());
    assert!(out.stdout.is_empty(), "must fail before credential handoff");
}

#[tokio::test]
async fn qwen_and_llama_cpp_thinking_formats_and_thinking_budget() {
    // 1. qwen-cn with thinking: "medium" + thinkingBudget sends enable_thinking + thinking_budget.
    let mut f = Fixture::new("openai-completions", "qwen-cn").await;
    f.config["thinking"] = json!("medium");
    f.config["thinkingBudget"] = json!(2048);
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("think with cap").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["enable_thinking"], true);
    assert_eq!(body["thinking_budget"], 2048);
    assert!(body.get("reasoning_effort").is_none());
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 2. qwen-cn with thinking: "off" explicitly sends enable_thinking: false without thinking_budget.
    let mut f = Fixture::new("openai-completions", "qwen-cn").await;
    f.config["thinking"] = json!("off");
    let mut p = Peer::spawn(&f, true).await;
    p.prompt("no thinking").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["enable_thinking"], false);
    assert!(body.get("thinking_budget").is_none());
    assert!(body.get("reasoning_effort").is_none());
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 3. llama-cpp qwen-chat-template sends chat_template_kwargs + optional thinking_budget.
    let mut f = Fixture::new("openai-completions", "llama-cpp").await;
    f.config["local"] = json!(true);
    f.config["thinkingFormat"] = json!("qwen-chat-template");
    f.config["thinking"] = json!("high");
    f.config["thinkingBudget"] = json!(1024);
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("template on").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(
        body["chat_template_kwargs"],
        json!({"enable_thinking": true, "preserve_thinking": true})
    );
    assert_eq!(body["thinking_budget"], 1024);
    assert!(body.get("reasoning_effort").is_none());
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 4. llama-cpp qwen-chat-template with thinking: "off" sends enable_thinking: false.
    let mut f = Fixture::new("openai-completions", "llama-cpp").await;
    f.config["local"] = json!(true);
    f.config["thinkingFormat"] = json!("qwen-chat-template");
    f.config["thinking"] = json!("off");
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("template off").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(
        body["chat_template_kwargs"],
        json!({"enable_thinking": false, "preserve_thinking": true})
    );
    assert!(body.get("thinking_budget").is_none());
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    // 5. llama-cpp qwen-chat-template with explicit supportsReasoningEffort sends both,
    //    and thinking: "off" with thinkingLevelMap {"off": "none"} sends reasoning_effort: "none".
    let mut f = Fixture::new("openai-completions", "llama-cpp").await;
    f.config["local"] = json!(true);
    f.config["thinkingFormat"] = json!("qwen-chat-template");
    f.config["supportsReasoningEffort"] = json!(true);
    f.config["thinking"] = json!("high");
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("effort + template").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(
        body["chat_template_kwargs"],
        json!({"enable_thinking": true, "preserve_thinking": true})
    );
    assert_eq!(body["reasoning_effort"], "high");
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;

    let mut f = Fixture::new("openai-completions", "llama-cpp").await;
    f.config["local"] = json!(true);
    f.config["supportsReasoningEffort"] = json!(true);
    f.config["thinking"] = json!("off");
    f.config["thinkingLevelMap"] = json!({"off": "none", "low": "low"});
    let mut p = Peer::spawn(&f, false).await;
    p.prompt("effort none").await;
    let (sock, _, body) = f.request().await;
    assert_eq!(body["reasoning_effort"], "none");
    reply_sse(
        sock,
        &[chat_chunk(json!({"content": "ok"}), json!("stop"))],
        true,
    )
    .await;
    assert_eq!(p.wait("agent_settled").await["outcome"], "completed");
    p.stop().await;
}

async fn startup_error(f: &Fixture) -> String {
    let path = f.path();
    let args = ["--mode", "rpc", "--host-config", path.to_str().unwrap()];
    let out = run_cli(&args, &[], None).await;
    let error = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.success(), error.is_empty(), "{error}");
    assert_eq!(out.stdout.is_empty(), !error.is_empty(), "{error}");
    error
}

#[tokio::test]
async fn a_temperature_that_would_not_take_effect_fails_startup_with_the_reason() {
    for (api, provider, maximum, with_thinking) in [
        ("openai-completions", "ollama", 2.0, true),
        ("google-generative-ai", "local", 2.0, true),
        ("openai-responses", "local", 2.0, false),
        ("anthropic-messages", "local", 1.0, false),
    ] {
        let mut f = Fixture::new(api, provider).await;
        for (temperature, accepted) in [
            (-0.1, false),
            (0.0, true),
            (maximum, true),
            (maximum + 0.1, false),
        ] {
            f.config["temperature"] = json!(temperature);
            let error = startup_error(&f).await;
            let range = format!("temperature must be between 0 and {maximum} for {api}");
            assert_eq!(error.is_empty(), accepted, "{api} {temperature}: {error}");
            assert_eq!(error.contains(&range), !accepted, "{error}");
        }
        f.config["temperature"] = json!(1);
        f.config["thinking"] = json!("off");
        assert_eq!(startup_error(&f).await, "", "{api}");
        f.config["thinking"] = json!("low");
        let error = startup_error(&f).await;
        let refused = error.contains("temperature cannot be used with thinking on");
        assert_eq!(error.is_empty(), with_thinking, "{api}: {error}");
        assert_eq!(refused, !with_thinking, "{api}: {error}");
    }

    // DeepSeek thinks and ignores the value unless the request turns that off.
    const CHAT: &str = "openai-completions";
    const MESSAGES: &str = "anthropic-messages";
    let field = json!({"thinking": "off", "thinkingFormat": "deepseek"});
    let effort = json!({"thinking": "off", "supportsReasoningEffort": true,
        "thinkingLevelMap": {"off": "none"}});
    let off = json!({"thinking": "off"});
    let null = json!({"thinking": "off", "thinkingLevelMap": {"off": null}});
    let low = json!({"thinking": "low"});
    let omitted = json!({});
    let flash = "deepseek/deepseek-flash";
    let set_off = "set thinking \"off\"";
    let other_protocol = "this protocol cannot send that";
    for (provider, api, model, extra, remedy) in [
        ("deepseek", CHAT, "deepseek-flash", &omitted, set_off),
        ("deepseek", CHAT, "deepseek-flash", &low, set_off),
        ("deepseek", CHAT, "deepseek-flash", &off, ""),
        ("deepseek", CHAT, "deepseek-flash", &null, "cannot be null"),
        ("deepseek", "openai-responses", flash, &off, other_protocol),
        ("magpie", CHAT, flash, &omitted, set_off),
        ("magpie", CHAT, flash, &off, "set thinkingFormat"),
        ("magpie", CHAT, flash, &field, ""),
        ("magpie", CHAT, flash, &effort, ""),
        ("magpie", MESSAGES, flash, &omitted, set_off),
        ("magpie", MESSAGES, flash, &off, ""),
        (
            "magpie",
            "google-generative-ai",
            flash,
            &off,
            other_protocol,
        ),
        (
            "openrouter",
            CHAT,
            flash,
            &field,
            "thinkingLevelMap.off \"none\"",
        ),
        ("openrouter", CHAT, flash, &effort, ""),
        (
            "custom",
            CHAT,
            "deepseek-v4-pro",
            &off,
            "set thinkingFormat",
        ),
        // Weights that the endpoint runs itself are not the DeepSeek API.
        (
            "custom",
            CHAT,
            "deepseek-ai/DeepSeek-V4-Flash",
            &omitted,
            "",
        ),
        ("custom", CHAT, "deepseek-r1:8b", &omitted, ""),
        ("ollama", CHAT, "deepseek-v4-flash", &omitted, ""),
    ] {
        let mut f = Fixture::new(api, provider).await;
        f.config["temperature"] = json!(0);
        f.config["model"] = json!(model);
        for (key, value) in extra.as_object().unwrap() {
            f.config[key] = value.clone();
        }
        let error = startup_error(&f).await;
        assert_eq!(error.is_empty(), remedy.is_empty(), "{}: {error}", f.config);
        assert!(error.contains(remedy), "{}: {error}", f.config);
        assert_eq!(
            error.contains("DeepSeek ignores temperature"),
            !remedy.is_empty()
        );
    }

    // The protocol does not matter: a gateway can serve these over any of them.
    let mut f = Fixture::new("openai-completions", "local").await;
    f.config["temperature"] = json!(1);
    f.config["allowModelChange"] = json!(true);
    for (model, accepted) in [
        ("claude-opus-4-20250514", true),
        ("claude-haiku-4-5-20251001", true),
        ("claude-opus-4-7", false),
        ("claude-sonnet-5-20260630", false),
        ("claude-mythos-preview", false),
        ("anthropic/claude-opus-4.8", false),
        ("claude-opus-latest", false),
        ("qwen3.5-27b-claude-4.7-opus-distilled", true),
        ("gemini-2.5-flash-lite", true),
        ("gemini-3.1-pro-preview", true),
        ("gemini-2.5-pro", false),
        ("gemini-3.5-flash-lite", false),
        ("gemini-4-neon", false),
        ("gemini-flash-latest", false),
    ] {
        f.config["model"] = json!(model);
        let error = startup_error(&f).await;
        let refused = error.contains(&format!("model '{model}' does not support temperature"));
        assert_eq!(error.is_empty(), accepted, "{model}: {error}");
        assert_eq!(refused, !accepted, "{model}: {error}");
    }
}
