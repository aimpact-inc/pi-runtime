// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
#[tokio::test]
async fn malformed_outcomes_do_not_retire_waiter_and_duplicates_are_false() {
    let (writer, task, _) =
        super::super::writer::start_rpc_writer(std::io::sink(), Default::default());
    let backend = ExternalTools::new(writer);
    let request = backend.broker.register(None).unwrap();
    let id = request.id.clone();
    for mut malformed in [
        json!({}),
        json!({"cancelled":false}),
        json!({"cancelled":null}),
        json!({"result":null}),
        json!({"error":null}),
        json!({"error":{}}),
        json!({"result":{"content":[]},"error":"bad"}),
        json!({"result":{"content":[]},"cancelled":true}),
        json!({"error":"bad","cancelled":true}),
        json!({"result":{"content":[],"isError":"true"}}),
        json!({"result":{"content":[{"type":"image","data":"!","mimeType":"image/png"}]}}),
        json!({"result":{"content":[{"type":"text","text":42}]}}),
    ] {
        malformed["requestId"] = json!(id);
        assert!(backend.respond(&malformed).is_err(), "{malformed}");
    }
    assert!(backend
        .respond(&json!({"requestId":id,"result":{"content":[]}}))
        .unwrap());
    assert!(!backend
        .respond(&json!({"requestId":id,"cancelled":true}))
        .unwrap());
    assert_eq!(
        request
            .wait(Duration::from_secs(1), &CancellationToken::new())
            .await
            .unwrap(),
        json!({"content":[]})
    );
    assert!(!backend
        .respond(&json!({"requestId":id,"error":"late"}))
        .unwrap());
    backend.shutdown();
    task.await.unwrap().unwrap();
}

#[test]
fn text_signatures_and_annotations_are_metadata_only() {
    let raw = json!({"content":[{"type":"text","text":"answer","textSignature":"untrusted","annotations":{"secret":true}}]});
    let result = decode_result(raw.clone()).unwrap();
    assert_eq!(result.content, vec![TextContentOrImage::text("answer")]);
    assert_eq!(result.details["externalToolResult"], raw);
}

#[tokio::test]
async fn definition_timeout_replaces_the_default() {
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    let (writer, task, _) = start_rpc_writer(ExternalEventCapture(tx), Default::default());
    let backend = ExternalTools::new(writer);
    let call = |name: &str, timeout_ms: Option<u64>| {
        let mut definition =
            json!({"name":name,"description":"Wait for review","inputSchema":{"type":"object"}});
        if let Some(ms) = timeout_ms {
            definition["timeoutMs"] = json!(ms);
        }
        let tool = crate::external::create_external_tool(
            serde_json::from_value(definition).unwrap(),
            backend.clone(),
        );
        async move {
            tool.execute(
                "call",
                json!({}),
                CancellationToken::new(),
                Arc::new(|_| {}),
            )
            .await
        }
    };
    let short = tokio::time::timeout(Duration::from_secs(5), call("short", Some(20)))
        .await
        .expect("the definition's timeout ends the call");
    assert!(matches!(short, Err(AgentError::Tool(ref message)) if message.contains("timed out")));
    let default = call("default_wait", None);
    let review = call("review", Some(120_000));
    tokio::pin!(default, review);
    assert!(futures::poll!(&mut default).is_pending());
    assert!(futures::poll!(&mut review).is_pending());
    let (default_id, review_id) = tokio::time::timeout(Duration::from_secs(5), async {
        let mut default_id = None;
        while let Some(event) = events.recv().await {
            match event["toolName"].as_str() {
                Some("default_wait") => default_id = Some(event["requestId"].clone()),
                Some("review") => return (default_id.unwrap(), event["requestId"].clone()),
                _ => {}
            }
        }
        panic!("writer stopped before review");
    })
    .await
    .unwrap();

    // Pause only after the blocking stdout writer has delivered both requests.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(futures::poll!(&mut default).is_pending());
    tokio::time::advance(Duration::from_secs(11)).await;
    assert!(matches!(
        futures::poll!(&mut default),
        std::task::Poll::Ready(Err(AgentError::Tool(_)))
    ));
    assert!(futures::poll!(&mut review).is_pending());
    let reply =
        |id| json!({"requestId":id,"result":{"content":[{"type":"text","text":"approved"}]}});
    assert!(!backend.respond(&reply(default_id)).unwrap());
    assert!(backend.respond(&reply(review_id)).unwrap());
    assert_eq!(
        review.await.unwrap().content,
        vec![TextContentOrImage::text("approved")]
    );
    backend.shutdown();
    task.await.unwrap().unwrap();
}
