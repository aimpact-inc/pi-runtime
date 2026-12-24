// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
struct Blocked {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}
impl Write for Blocked {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let _ = self.entered.send(());
        let _ = self.release.recv();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn stalled_writer() -> (
    RpcWriter,
    tokio::task::JoinHandle<std::io::Result<()>>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered, received) = std::sync::mpsc::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let (writer, task, _) = start_rpc_writer(
        Blocked {
            entered,
            release: gate,
        },
        Default::default(),
    );
    write_line(&writer, &serde_json::json!(0)).await;
    tokio::task::spawn_blocking(move || received.recv().unwrap())
        .await
        .unwrap();
    for n in 0..64 {
        write_line(&writer, &serde_json::json!(n)).await;
    }
    (writer, task, release)
}

#[tokio::test]
async fn external_deadline_wakes_ordinary_queued_producer() {
    let (writer, task, release) = stalled_writer().await;
    let producer = {
        let writer = writer.clone();
        tokio::spawn(async move { write_line(&writer, &serde_json::json!("ordinary")).await })
    };
    let result = writer.write_bounded(&serde_json::json!("external")).await;
    // Release before assertions: a test failure must not strand OS IO.
    release.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), producer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    assert!(writer.failure().is_cancelled());
    drop(writer);
    assert!(task.await.unwrap().is_err());
}

#[tokio::test]
async fn full_closure_queue_is_authoritative_failure() {
    let (writer, task, release) = stalled_writer().await;
    writer.try_write_line(&serde_json::json!({"type":"external_tool_request_closed"}));
    release.send(()).unwrap();
    assert!(writer.failure().is_cancelled());
    drop(writer);
    assert!(task.await.unwrap().is_err());
}

#[tokio::test]
async fn best_effort_drops_on_full_queue_without_failing_transport() {
    let (writer, task, release) = stalled_writer().await;
    writer.try_write_best_effort(&serde_json::json!({"type":"message_update","delta":"x"}));
    assert!(!writer.failure().is_cancelled());
    release.send(()).unwrap();
    drop(release);
    drop(writer);
    assert!(task.await.unwrap().is_ok());
}

#[tokio::test]
async fn writer_redacts_escaped_secret_at_output_boundary() {
    let secret = std::sync::Arc::new(zeroize::Zeroizing::new("sk-\"a\\b".to_owned()));
    struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (writer, task, _) =
        start_rpc_writer_with_secret(Capture(buf.clone()), Default::default(), Some(secret));
    write_line(
        &writer,
        &serde_json::json!({"type":"agent_settled","outcome":"failed","error":"echo sk-\"a\\b",
            "failure":{"kind":"auth","httpStatus":401,"providerCode":"sk-\"a\\b","retryable":false}}),
    )
    .await;
    write_line(
        &writer,
        &serde_json::json!({"type":"tool_execution_update","partialResult":{"k":"sk-\"a\\b"}}),
    )
    .await;
    write_line(
        &writer,
        &serde_json::json!({"type":"response","success":false,"error":"bad sk-\"a\\b"}),
    )
    .await;
    drop(writer);
    task.await.unwrap().unwrap();
    let out = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
    assert!(!out.contains(r#"sk-\"a\\b"#));
    let lines: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines[0]["type"], "agent_settled");
    assert_eq!(lines[0]["error"], "credential material rejected");
    assert_eq!(
        lines[0]["failure"],
        serde_json::json!({"kind":"auth","httpStatus":401,"retryable":false})
    );
    assert_eq!(lines[1]["type"], "error");
    assert_eq!(lines[2]["type"], "response");
    assert_eq!(lines[2]["error"], "credential material rejected");
}
