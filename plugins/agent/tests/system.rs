mod support;
use forest_agent_module::{content::*, memory, provider, types::Status};
use forest_onebot::{
    cq,
    message::{Message, Segment},
};
use forest_runtime::StopMode;
use serde_json::{Value, json};
use support::*;
use tokio::sync::oneshot;

const TEST_IMAGE: &str = "base64://iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_wasm_agent_memory_context_provider_and_tools() {
    let mut h = Harness::new().await;
    deepseek_web_tools(&h).await;
    wolfram_tool(&h).await;
    let login: Result<String, forest_agent_tools::contract::Error> = h
        .call(
            "/module/agent-tools",
            "/invoke",
            &forest_agent_tools::contract::Invocation {
                group_id: 10,
                bot_id: 42,
                name: "onebot_get_login_info".into(),
                arguments_json: "{}".into(),
            },
        )
        .await;
    assert_eq!(
        serde_json::from_str::<Value>(&login.unwrap()).unwrap()["user_id"],
        42
    );
    // A cross-group archived source exists; storing and recalling it never loses origin.
    let seed: Result<memory::Accepted, memory::Error> = h
        .call(
            memory::OBJECT,
            "/accept",
            &memory::Incoming::Group(Box::new(message(20, 1, 9, "ARCHIVED_SOURCE", false))),
        )
        .await;
    let seed = seed.unwrap().unit;
    let archive: Result<(), memory::Error> = h
        .call(memory::OBJECT, "/archive", &vec![seed.id.clone()])
        .await;
    archive.unwrap();
    let indexed: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    indexed.unwrap();
    let raw: Result<Vec<MemoryUnit>, memory::Error> = h
        .call(memory::OBJECT, "/read", &vec![seed.id.clone()])
        .await;
    let MemoryContent::GroupMessage(raw) = &raw.unwrap()[0].content else {
        panic!()
    };
    assert_eq!(raw.raw_message, "untrusted raw body");

    let (started, waiting) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    h.remote.lock().unwrap().slow = Some((started, blocked));
    let mut first = Reply::text("我查一下[face](forest:face/1)");
    first.body["choices"][0]["finish_reason"] = json!("tool_calls");
    first.body["choices"][0]["message"]["tool_calls"] = json!([{"id":"fetch-1","type":"function","function":{"name":"http_request","arguments":json!({"url":format!("{}/slow",h.endpoint)}).to_string()}}]);
    h.reply(10, first);
    h.reply(10, Reply::text("查完了"));
    h.reply(20, Reply::text("另一个群正常工作"));
    let scheduler = h.scheduler.clone();
    let first = message(10, 10, 1, "A_START", true);
    let run = tokio::spawn(async move {
        scheduler
            .call::<_, Result<(), forest_agent_module::types::Error>>(
                "/module/onebot".parse().unwrap(),
                "/module/agent".parse().unwrap(),
                "/group_message".parse().unwrap(),
                &first,
            )
            .await
            .unwrap()
            .unwrap()
    });
    bounded(waiting).await.unwrap();
    let announced = bounded(h.sent.recv()).await.unwrap();
    assert_eq!(
        cq::encode(&announced.message).unwrap(),
        "我查一下[CQ:face,id=1]"
    );
    bounded(h.input(&message(10, 11, 2, "B_ORDINARY", false)))
        .await
        .unwrap();
    bounded(h.input(&message(10, 12, 3, "C_ORDINARY", false)))
        .await
        .unwrap();
    bounded(h.input(&message(10, 13, 2, "B_TRIGGER", true)))
        .await
        .unwrap();
    bounded(h.input(&message(10, 14, 3, "C_TRIGGER", true)))
        .await
        .unwrap();
    bounded(h.input(&message(10, 15, 2, "TAIL_NOT_YET", false)))
        .await
        .unwrap();
    bounded(h.input(&message(20, 2, 9, "OTHER_GROUP", true)))
        .await
        .unwrap();
    let other = bounded(h.sent.recv()).await.unwrap();
    assert_eq!(other.group_id, 20);
    let statuses: Result<Vec<Status>, _> = h
        .call::<_, Result<Vec<Status>, forest_agent_module::types::Error>>(
            "/module/agent",
            "/status",
            &(),
        )
        .await;
    let statuses = statuses.unwrap();
    let busy = statuses.iter().find(|s| s.group == 10).unwrap();
    assert!(busy.working);
    assert_eq!(busy.queued, 5);
    release.send(()).unwrap();
    bounded(run).await.unwrap();
    let final_message = bounded(h.sent.recv()).await.unwrap();
    assert_eq!(cq::encode(&final_message.message).unwrap(), "查完了");
    {
        let remote = h.remote.lock().unwrap();
        let requests = remote
            .requests
            .iter()
            .filter(|(g, _)| *g == 10)
            .map(|(_, v)| v)
            .collect::<Vec<_>>();
        assert_eq!(requests.len(), 2);
        let before = requests[0]["messages"].as_array().unwrap();
        let after = requests[1]["messages"].as_array().unwrap();
        assert_eq!(before[0]["role"], "system");
        assert_eq!(before[1]["role"], "user");
        assert!(
            before[0]["content"]
                .as_str()
                .unwrap()
                .contains("\n\n---\n\n# Persona\n")
        );
        assert!(before[0].get("reasoning_content").is_none());
        assert_eq!(&after[..before.len()], before.as_slice());
        assert_eq!(after[before.len()]["role"], "assistant");
        assert_eq!(after[before.len()]["reasoning_content"], "PRIVATE_THOUGHT");
        assert_eq!(after[before.len() + 1]["role"], "tool");
        assert_eq!(after[before.len() + 1]["tool_call_id"], "fetch-1");
        let text = requests[1].to_string();
        assert!(!text.contains("TAIL_NOT_YET"));
        let bodies = after
            .iter()
            .filter_map(|m| m["content"].as_str())
            .collect::<Vec<_>>();
        let b = bodies.iter().position(|s| s.contains("B_TRIGGER")).unwrap();
        let c = bodies.iter().position(|s| s.contains("C_TRIGGER")).unwrap();
        for position in [b, c] {
            let retrieval = bodies[position - 1];
            assert!(
                retrieval.starts_with("<memory_retrieval source=\"archive\" for_group_id=\"10\"")
            );
            assert!(retrieval.contains("<memory_record group_id=\"20\""));
            assert!(retrieval.contains("<retrieval_graph encoding=\"json\">"));
            assert!(bodies[position].contains("trigger=\"true\""));
            let sequence = bodies[position]
                .split("sequence=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap();
            assert!(retrieval.contains(&format!("for_sequence=\"{sequence}\"")));
        }
        assert!(bodies.iter().any(|s| s.contains("B_ORDINARY")
            && s.contains("user_id=\"2\"")
            && s.contains("trigger=\"false\"")));
        assert!(
            bodies
                .iter()
                .any(|s| s.contains("C_ORDINARY") && s.contains("user_id=\"3\""))
        );
        assert_eq!(requests[0]["max_tokens"], 16384);
    }
    // A later trigger sees the drained ordinary tail. Silent trimming keeps the window bounded.
    h.reply(10, Reply::text("下一次"));
    h.input(&message(10, 16, 1, "NEXT_WORK", true))
        .await
        .unwrap();
    bounded(h.sent.recv()).await.unwrap();
    assert!(
        h.remote
            .lock()
            .unwrap()
            .requests
            .last()
            .unwrap()
            .1
            .to_string()
            .contains("TAIL_NOT_YET")
    );
    h.configure(
        "/module/agent",
        "/settings",
        &forest_agent_module::types::Settings {
            allowed_groups: vec![10, 20],
            bot_name: None,
            high_water: 8,
            low_water: 4,
        },
    )
    .await;
    h.scheduler
        .reload(h.packages["/module/agent"].clone(), StopMode::Drain)
        .await
        .unwrap();
    for id in 17..30 {
        h.input(&message(10, id, 2, "SILENT", false)).await.unwrap();
    }
    let states: Result<Vec<Status>, forest_agent_module::types::Error> =
        h.call("/module/agent", "/status", &()).await;
    let states = states.unwrap();
    let s = states.iter().find(|s| s.group == 10).unwrap();
    assert!(!s.working);
    assert!(s.window_units <= 8);
    let indexed: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    indexed.unwrap();
    assert!(
        !h.remote
            .lock()
            .unwrap()
            .embeddings
            .iter()
            .any(|v| v.to_string().contains("PRIVATE_THOUGHT"))
    );

    // No automatic Provider retries. A queued @ clears the previous pending error.
    let (started, waiting) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    let mut failure = Reply::text("");
    failure.status = axum::http::StatusCode::BAD_GATEWAY;
    failure.started = Some(started);
    failure.release = Some(blocked);
    h.reply(10, failure);
    h.reply(10, Reply::text("后续触发正常"));
    let scheduler = h.scheduler.clone();
    let input = message(10, 30, 1, "FAIL_FIRST", true);
    let run = tokio::spawn(async move {
        scheduler
            .call::<_, Result<(), forest_agent_module::types::Error>>(
                "/module/onebot".parse().unwrap(),
                "/module/agent".parse().unwrap(),
                "/group_message".parse().unwrap(),
                &input,
            )
            .await
            .unwrap()
            .unwrap()
    });
    bounded(waiting).await.unwrap();
    h.input(&message(10, 31, 2, "CONTINUE_AFTER_ERROR", true))
        .await
        .unwrap();
    release.send(()).unwrap();
    bounded(run).await.unwrap();
    assert_eq!(
        cq::encode(&bounded(h.sent.recv()).await.unwrap().message).unwrap(),
        "后续触发正常"
    );
    assert!(h.sent.try_recv().is_err());
    let mut failure = Reply::text("");
    failure.status = axum::http::StatusCode::BAD_GATEWAY;
    h.reply(10, failure);
    h.input(&message(10, 32, 1, "FINAL_ERROR", true))
        .await
        .unwrap();
    assert!(
        cq::encode(&bounded(h.sent.recv()).await.unwrap().message)
            .unwrap()
            .contains("Agent 调用失败")
    );

    // AtYield reload saves queued data without replaying an interrupted tool action.
    let (started, waiting) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    h.remote.lock().unwrap().slow = Some((started, blocked));
    let mut waiting_reply = Reply::text("RELOAD_TOOL_STARTED");
    waiting_reply.body["choices"][0]["finish_reason"] = json!("tool_calls");
    waiting_reply.body["choices"][0]["message"]["tool_calls"] = json!([{"id":"interrupted-tool","type":"function","function":{"name":"http_request","arguments":json!({"url":format!("{}/slow",h.endpoint)}).to_string()}}]);
    h.reply(10, waiting_reply);
    let scheduler = h.scheduler.clone();
    let input = message(10, 33, 1, "RELOAD_WORK", true);
    let run = tokio::spawn(async move {
        scheduler
            .call::<_, Result<(), forest_agent_module::types::Error>>(
                "/module/onebot".parse().unwrap(),
                "/module/agent".parse().unwrap(),
                "/group_message".parse().unwrap(),
                &input,
            )
            .await
    });
    bounded(waiting).await.unwrap();
    assert_eq!(
        cq::encode(&bounded(h.sent.recv()).await.unwrap().message).unwrap(),
        "RELOAD_TOOL_STARTED"
    );
    h.input(&message(10, 34, 2, "OLD_PENDING_TRIGGER", true))
        .await
        .unwrap();
    bounded(
        h.scheduler
            .reload(h.packages["/module/agent"].clone(), StopMode::AtYield),
    )
    .await
    .unwrap();
    assert!(bounded(run).await.unwrap().is_err());
    let _ = release.send(());
    let states: Result<Vec<Status>, forest_agent_module::types::Error> =
        h.call("/module/agent", "/status", &()).await;
    assert!(states.unwrap().iter().all(|s| !s.working));
    h.reply(10, Reply::text("重载后新的触发"));
    h.input(&message(10, 35, 1, "NEW_AFTER_RELOAD", true))
        .await
        .unwrap();
    let response = bounded(h.sent.recv()).await.unwrap();
    assert_eq!(cq::encode(&response.message).unwrap(), "重载后新的触发");
    let request = h.remote.lock().unwrap().requests.last().unwrap().1.clone();
    assert!(request.to_string().contains("OLD_PENDING_TRIGGER"));
    assert!(
        !request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["role"] == "assistant"
                    && message["tool_calls"]
                        .to_string()
                        .contains("interrupted-tool")
            })
    );
    assert!(h.sent.try_recv().is_err());

    memory_index_and_media(&mut h).await;
    bounded_graph(&h).await;
    typst_render_and_delivery(&mut h).await;
    markdown_rich_delivery(&mut h).await;
    reranked_memory(&h).await;
    h.finish().await;
}

async fn markdown_rich_delivery(h: &mut Harness) {
    let source = "[reply](forest:reply/10/-33)[name](forest:at/7)\n\n$$\\frac{a}{b}+\\sqrt{x}$$\n\n|column|value|\n|:-|--:|\n|**row**|$x^2$|\n\n```rust\nlet message = \"#panic(1)\";\n```\n\n---\n\n$$\\definitelyNotACommand{x}$$";
    let delivered: Result<
        forest_message_output::contract::DeliveryReport,
        forest_message_output::contract::Error,
    > = h
        .call(
            "/module/message-output",
            "/send_markdown",
            &forest_message_output::contract::MarkdownOutput {
                group_id: 10,
                bot_id: 42,
                bot_name: None,
                source: source.into(),
            },
        )
        .await;
    let report = delivered.unwrap();
    assert_eq!(report.sent.len(), 2);
    report.outcome.unwrap();
    let first = bounded(h.sent.recv()).await.unwrap();
    let parts = cq::segments(&first.message).unwrap();
    assert!(matches!(&parts[0],Segment::Reply {id} if id=="-33"));
    assert_eq!(
        parts
            .iter()
            .filter(|p| matches!(p, Segment::Image(_)))
            .count(),
        3,
        "all three supported blocks must actually typeset"
    );
    assert!(
        parts
            .iter()
            .any(|p| matches!(p,Segment::At {qq} if qq=="7"))
    );
    let second = bounded(h.sent.recv()).await.unwrap();
    assert!(cq::segments(&second.message).unwrap().iter().any(
        |p| matches!(p,Segment::Text {text} if text.contains("$$\\definitelyNotACommand{x}$$"))
    ));
}

async fn typst_render_and_delivery(h: &mut Harness) {
    use forest_agent_module::tools;
    use forest_media::contract as managed;
    let source = "= Forest 排版测试\n\n中文、数学与表格。\n$ integral_0^pi x^2 sin(x) dif x = pi^2 - 4 $\n#table(columns: 2, [项目], [数值], [结果], [$pi^2 - 4$])\n#pagebreak()\n= 第二页\n媒体引用在渲染模块重载后仍然有效。";
    let invocation = tools::Invocation {
        group_id: 20,
        bot_id: 42,
        name: "typst_render".into(),
        arguments_json: json!({"source":source}).to_string(),
    };
    let started = std::time::Instant::now();
    let answer: Result<String, tools::Error> =
        h.call("/module/agent-tools", "/invoke", &invocation).await;
    let answer = answer.unwrap();
    assert!(!answer.contains("base64"));
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["pages"].as_array().unwrap().len(), 2);
    assert_eq!(answer["warnings"], json!([]));
    let reference = answer["pages"][0]["reference"].as_str().unwrap().to_owned();
    let blob: Result<managed::Blob, managed::Error> =
        h.call(managed::OBJECT, "/get", &reference).await;
    let blob = blob.unwrap();
    assert_eq!(blob.mime, "image/png");
    assert!(blob.bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
    assert_eq!(
        u32::from_be_bytes(blob.bytes[16..20].try_into().unwrap()),
        answer["pages"][0]["width"].as_u64().unwrap() as u32
    );
    println!(
        "Typst Wasm: 2 pages in {:?}, first PNG {} bytes",
        started.elapsed(),
        blob.bytes.len()
    );
    if let Ok(path) = std::env::var("FOREST_TYPST_PREVIEW") {
        std::fs::write(path, &blob.bytes).unwrap();
    }

    let bad = tools::Invocation {
        arguments_json: json!({"source":"#let x ="}).to_string(),
        ..invocation.clone()
    };
    let error: Result<String, tools::Error> = h.call("/module/agent-tools", "/invoke", &bad).await;
    let tools::Error::Execution(diagnostics) = error.unwrap_err() else {
        panic!("expected compile diagnostics")
    };
    assert!(diagnostics.contains("diagnostics"));
    assert!(diagnostics.contains("\"line\":1"));
    let oversized = tools::Invocation {
        arguments_json: json!({"source":"#set page(width: 100000pt, height: 100000pt)\nX"})
            .to_string(),
        ..invocation.clone()
    };
    let error: Result<String, tools::Error> =
        h.call("/module/agent-tools", "/invoke", &oversized).await;
    assert!(matches!(error, Err(tools::Error::Execution(message)) if message.contains("pixels")));

    for object in ["/module/typst", managed::OBJECT] {
        h.scheduler
            .reload(h.packages[object].clone(), StopMode::Drain)
            .await
            .unwrap();
    }
    let reread: Result<managed::Blob, managed::Error> =
        h.call(managed::OBJECT, "/get", &reference).await;
    assert_eq!(reread.unwrap(), blob);
    // Explicit managed input images are loaded before compiling in the virtual World.
    let embedded = tools::Invocation {
        arguments_json:
            json!({"source":"#image(\"plot.png\", width: 100pt)", "images":{"plot.png":reference}})
                .to_string(),
        ..invocation.clone()
    };
    let output: Result<String, tools::Error> =
        h.call("/module/agent-tools", "/invoke", &embedded).await;
    assert_eq!(
        serde_json::from_str::<Value>(&output.unwrap()).unwrap()["pages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let mut tool_reply = Reply::text("我把结果排版成图片。");
    tool_reply.body["choices"][0]["finish_reason"] = json!("tool_calls");
    tool_reply.body["choices"][0]["message"]["tool_calls"] = json!([{"id":"render-1","type":"function","function":{"name":"typst_render","arguments":invocation.arguments_json}}]);
    h.reply(20, tool_reply);
    h.reply(
        20,
        Reply::text(answer["pages"][0]["markdown"].as_str().unwrap()),
    );
    h.input(&message(20, 9000, 9, "请排版积分结果", true))
        .await
        .unwrap();
    let announcement = bounded(h.sent.recv()).await.unwrap();
    assert_eq!(
        cq::encode(&announcement.message).unwrap(),
        "我把结果排版成图片。"
    );
    let delivery = bounded(h.sent.recv()).await.unwrap();
    let segments = cq::segments(&delivery.message).unwrap();
    let Segment::Image(image) = &segments[0] else {
        panic!("expected rendered image")
    };
    use base64::{Engine, engine::general_purpose::STANDARD};
    assert_eq!(
        STANDARD
            .decode(image.file.strip_prefix("base64://").unwrap())
            .unwrap(),
        blob.bytes
    );
    let request = h.remote.lock().unwrap().requests.last().unwrap().1.clone();
    let tool = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == "render-1")
        .unwrap();
    let parts = tool["content"].as_array().unwrap();
    let texts = parts
        .iter()
        .filter_map(|part| part["text"].as_str())
        .collect::<String>();
    assert!(texts.contains(&reference));
    assert!(!texts.contains("base64"));
    assert!(parts.iter().any(|part| {
        part["image_url"]["url"]
            .as_str()
            .is_some_and(|url| url.starts_with("data:image/png;base64,"))
    }));
    assert!(h.sent.try_recv().is_err());
}

async fn deepseek_web_tools(h: &Harness) {
    use forest_agent_tools::contract::{Catalog, Error, Invocation};
    async fn invoke(h: &Harness, name: &str, args: Value) -> Result<String, Error> {
        h.call(
            "/module/agent-tools",
            "/invoke",
            &Invocation {
                group_id: 10,
                bot_id: 42,
                name: name.into(),
                arguments_json: args.to_string(),
            },
        )
        .await
    }
    let catalog: Result<Catalog, Error> = h.call("/module/agent-tools", "/describe", &()).await;
    let catalog = catalog.unwrap();
    for name in ["web_search", "web_fetch", "http_request", "memory_read"] {
        assert!(catalog.iter().any(|tool| tool.name == name));
    }
    let query = "文".repeat(128); // Unicode characters, not UTF-8 byte length.
    let result = invoke(
        h,
        "web_search",
        json!({"query":query,"count":3,"ori_question":null}),
    )
    .await
    .unwrap();
    let result: Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["results"][0]["summary"], "relevant summary");
    assert_eq!(result["results"][0]["rerank_score"], 2.4);
    assert_eq!(result["results"][0]["content"], "");
    {
        let remote = h.remote.lock().unwrap();
        let (method, body) = remote.web_requests.last().unwrap();
        assert_eq!(method, "search");
        assert_eq!(body["query"], query);
        assert_eq!(body["count"], 3);
        assert_eq!(body["need_content"], false);
        assert!(body.get("ori_question").is_none());
        assert!(body.get("api_key").is_none());
    }
    let result = invoke(
        h,
        "web_search",
        json!({"query":"content","need_content":true}),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap()["results"][0]["content"],
        "full content"
    );
    let result = invoke(h, "web_fetch", json!({"url":"https://example.com/article"}))
        .await
        .unwrap();
    let result: Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["url"], "https://example.com/article");
    assert_eq!(result["content"], "# Article\nExtracted Markdown");
    let count = h.remote.lock().unwrap().web_requests.len();
    for (name, args) in [
        ("web_search", json!({"query":" "})),
        ("web_search", json!({"query":"文".repeat(129)})),
        ("web_search", json!({"query":"valid","count":51})),
        (
            "web_fetch",
            json!({"url":"https://user:password@example.com"}),
        ),
        ("web_fetch", json!({"url":"file:///tmp/secret"})),
    ] {
        assert!(matches!(
            invoke(h, name, args).await,
            Err(Error::Arguments(_))
        ));
    }
    assert_eq!(h.remote.lock().unwrap().web_requests.len(), count);
    assert!(
        matches!(invoke(h,"web_search",json!({"query":"FAIL"})).await,Err(Error::Execution(e)) if e.contains("429"))
    );
    assert_eq!(h.remote.lock().unwrap().web_requests.len(), count + 1); // No retry or raw HTTP fallback.
    assert!(matches!(
        invoke(h, "web_search", json!({"query":"MALFORMED"})).await,
        Err(Error::Execution(_))
    ));
    let result = invoke(h, "web_search", json!({"query":"EMPTY"}))
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap()["results"],
        json!([])
    );
}

async fn wolfram_tool(h: &Harness) {
    use forest_agent_tools::contract::{Catalog, Error, Invocation};
    async fn invoke(h: &Harness, args: Value) -> Result<String, Error> {
        h.call(
            "/module/agent-tools",
            "/invoke",
            &Invocation {
                group_id: 10,
                bot_id: 42,
                name: "wolfram_alpha".into(),
                arguments_json: args.to_string(),
            },
        )
        .await
    }
    let catalog: Result<Catalog, Error> = h.call("/module/agent-tools", "/describe", &()).await;
    assert!(
        catalog
            .unwrap()
            .iter()
            .any(|tool| tool.name == "wolfram_alpha")
    );
    let query = "integrate x^2 + sin(x) from 0 to pi";
    let result = invoke(h, json!({"query": query, "max_chars": 500}))
        .await
        .unwrap();
    let result: Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["status"], "complete");
    assert_eq!(result["result"], "Result:\npi^3/3 + 2");
    {
        let remote = h.remote.lock().unwrap();
        assert_eq!(remote.wolfram_requests[0]["input"], query);
        assert_eq!(remote.wolfram_requests[0]["maxchars"], "500");
    }
    let result = invoke(h, json!({"query": "UNKNOWN"})).await.unwrap();
    let result: Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["status"], "not_interpreted");
    assert!(
        result["suggestion"]
            .as_str()
            .unwrap()
            .contains("interpretation")
    );
    assert!(matches!(
        invoke(h, json!({"query": "DENIED"})).await,
        Err(Error::Execution(message)) if message.contains("403") && !message.contains("wolfram-test")
    ));
    assert!(matches!(
        invoke(h, json!({"query": "EMPTY"})).await,
        Err(Error::Execution(_))
    ));
    let count = h.remote.lock().unwrap().wolfram_requests.len();
    assert_eq!(count, 4); // A failed provider call is not retried.
    for args in [
        json!({"query": " "}),
        json!({"query": "a\nb"}),
        json!({"query": query, "max_chars": 0}),
    ] {
        assert!(matches!(invoke(h, args).await, Err(Error::Arguments(_))));
    }
    // Reload replaces module-owned connection state without changing the tool route.
    for app_id in ["", "wolfram-test"] {
        h.configure(
            "/module/wolfram-alpha",
            "/connection",
            &forest_wolfram_alpha::Connection {
                endpoint: format!("{}/wolfram", h.endpoint),
                app_id: app_id.into(),
            },
        )
        .await;
        h.scheduler
            .reload(h.packages["/module/wolfram-alpha"].clone(), StopMode::Drain)
            .await
            .unwrap();
        let result = invoke(h, json!({"query": query})).await;
        if app_id.is_empty() {
            assert!(
                matches!(result, Err(Error::Execution(message)) if message.contains("not configured"))
            );
            assert_eq!(h.remote.lock().unwrap().wolfram_requests.len(), count);
        } else {
            result.unwrap();
        }
    }
    assert_eq!(h.remote.lock().unwrap().wolfram_requests.len(), count + 1);
}

async fn memory_index_and_media(h: &mut Harness) {
    let mut picture = message(20, 50, 9, "", false);
    picture.message = Message::Segments(vec![Segment::at("42"), Segment::image(TEST_IMAGE)]);
    let accepted: Result<memory::Accepted, memory::Error> = h
        .call(
            memory::OBJECT,
            "/accept",
            &memory::Incoming::Group(Box::new(picture.clone())),
        )
        .await;
    let image = accepted.unwrap().unit;
    let repeated: Result<memory::Accepted, memory::Error> = h
        .call(
            memory::OBJECT,
            "/accept",
            &memory::Incoming::Group(Box::new(picture)),
        )
        .await;
    let repeated = repeated.unwrap();
    assert!(!repeated.fresh);
    assert_eq!(repeated.unit.id, image.id);
    let mut ids = vec![image.id.clone()];
    for (key, assistant) in [
        (
            "reasoning-only",
            provider::Assistant {
                reasoning_content: Some("EXCLUDE_REASONING".into()),
                ..Default::default()
            },
        ),
        (
            "call-only",
            provider::Assistant {
                tool_calls: Some(vec![provider::ToolCall::Function {
                    id: "c".into(),
                    function: provider::FunctionCall {
                        name: "CUSTOM_TOOL".into(),
                        arguments: "{}".into(),
                    },
                }]),
                ..Default::default()
            },
        ),
        (
            "failed-embedding",
            provider::Assistant {
                content: Some("EMBED_FAIL".into()),
                ..Default::default()
            },
        ),
    ] {
        let a: Result<memory::Accepted, memory::Error> = h
            .call(
                memory::OBJECT,
                "/accept",
                &memory::Incoming::Generated {
                    group: 20,
                    key: key.into(),
                    content: MemoryContent::ModelTurn(ModelTurn {
                        time: 1700000010,
                        assistant,
                    }),
                },
            )
            .await;
        ids.push(a.unwrap().unit.id);
    }
    let before = h.remote.lock().unwrap().embeddings.len();
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/archive", &ids).await;
    result.unwrap();
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    result.unwrap();
    let projected: Result<memory::Projection, memory::Error> = h
        .call(
            memory::OBJECT,
            "/project",
            &memory::Project {
                ids: vec![image.id.clone()],
                images: true,
            },
        )
        .await;
    let projected = projected.unwrap();
    assert_eq!(projected.images.len(), 1);
    assert!(
        projected.images[0]
            .image
            .url
            .starts_with("data:image/png;base64,")
    );
    let MemoryContent::GroupMessage(projected_message) = &projected.units[0].content else {
        panic!()
    };
    let cq = cq::encode(&projected_message.message).unwrap();
    assert!(cq.contains("[CQ:at,qq=42]"));
    assert!(cq.contains("[CQ:image,file=media:"));
    assert!(!cq.contains("base64"));
    let embeddings = h.remote.lock().unwrap().embeddings[before..].to_vec();
    assert!(
        embeddings
            .iter()
            .any(|v| v["input"][0]["image"].is_string())
    );
    assert!(
        embeddings
            .iter()
            .any(|v| v.to_string().contains("CUSTOM_TOOL"))
    );
    assert!(
        !embeddings
            .iter()
            .any(|v| v.to_string().contains("EXCLUDE_REASONING"))
    );
    let result: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &image.id).await;
    let result = result.unwrap();
    assert!(!result.seeds.is_empty());
    assert!(h.remote.lock().unwrap().reranks.iter().any(|request| {
        request["query"]["image"].is_string()
            && request["documents"]
                .as_array()
                .unwrap()
                .iter()
                .any(|document| document["image"].is_string())
    }));
    let graph: Value = serde_json::from_str(&result.graph_json).unwrap();
    assert!(graph["nodes"].as_array().unwrap().len() <= 64);
    let count = h.remote.lock().unwrap().embeddings.len();
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    result.unwrap();
    assert_eq!(h.remote.lock().unwrap().embeddings.len(), count);
    let status: Result<String, memory::Error> = h.call(memory::OBJECT, "/status", &()).await;
    let status: Value = serde_json::from_str(&status.unwrap()).unwrap();
    assert!(status["index"]["failed"].as_i64().unwrap() > 0);
    // Reopening the module-owned DB keeps immutable IDs and data.
    h.scheduler
        .reload(h.packages[memory::OBJECT].clone(), StopMode::Drain)
        .await
        .unwrap();
    let raw: Result<Vec<MemoryUnit>, memory::Error> = h
        .call(memory::OBJECT, "/read", &vec![image.id.clone()])
        .await;
    assert_eq!(raw.unwrap()[0].id, image.id);
    // Chat vision changes only the API projection, not the raw message or image index.
    let mut incoming = message(20, 51, 9, "LOOK_AT_IMAGE", true);
    let Message::Segments(parts) = &mut incoming.message else {
        unreachable!()
    };
    parts.push(Segment::image(TEST_IMAGE));
    h.reply(20, Reply::text("text model"));
    h.input(&incoming).await.unwrap();
    bounded(h.sent.recv()).await.unwrap();
    let request = h.remote.lock().unwrap().requests.last().unwrap().1.clone();
    assert!(image_urls(&request).next().is_none());
    assert!(request["messages"].to_string().contains("![image](media:"));
    use forest_openai_provider::types::{GROUP_OVERRIDES, GroupOverride, ReasoningEffortOverride};
    h.configure(
        provider::OBJECT,
        GROUP_OVERRIDES,
        &std::collections::BTreeMap::from([(
            20i64,
            GroupOverride {
                model: Some("test-vision".into()),
                multimodal: Some(true),
                reasoning_effort: Some(ReasoningEffortOverride::Disabled),
                ..Default::default()
            },
        )]),
    )
    .await;
    h.scheduler
        .reload(h.packages[provider::OBJECT].clone(), StopMode::Drain)
        .await
        .unwrap();
    h.reply(
        20,
        Reply::text(&format!("![image]({})", projected.images[0].reference)),
    );
    incoming.message_id = 52;
    h.input(&incoming).await.unwrap();
    let sent = bounded(h.sent.recv()).await.unwrap();
    let Message::Segments(segments) = sent.message else {
        panic!()
    };
    assert!(matches!(&segments[0],Segment::Image(image) if image.file.starts_with("base64://")));
    let request = h.remote.lock().unwrap().requests.last().unwrap().1.clone();
    assert_eq!(request["model"], "test-vision");
    assert_eq!(request["max_tokens"], 16384);
    assert!(request.get("reasoning_effort").is_none());
    assert!(image_urls(&request).any(|url| url.starts_with("data:image/png;base64,")));
    let mut other = incoming;
    other.group_id = 10;
    other.message_id = 9052;
    h.reply(10, Reply::text("default text model"));
    h.input(&other).await.unwrap();
    bounded(h.sent.recv()).await.unwrap();
    let request = h.remote.lock().unwrap().requests.last().unwrap().1.clone();
    assert_eq!(request["model"], "test");
    assert_eq!(request["reasoning_effort"], "high");
    assert!(image_urls(&request).next().is_none());
}

fn image_urls(request: &Value) -> impl Iterator<Item = &str> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == "image_url")
        .map(|part| part["image_url"]["url"].as_str().unwrap())
}

async fn reranked_memory(h: &Harness) {
    h.remote.lock().unwrap().points.clear();
    h.remote.lock().unwrap().seed_filter = None;
    let mut ids = Vec::new();
    let mut examples = vec![
        (300, "BAD_CANDIDATE"),
        (301, "GOOD_CANDIDATE"),
        (302, " "),
        (303, "LOW_CANDIDATE"),
    ];
    examples.extend((305..318).map(|group| (group, "BAD_CANDIDATE")));
    for (group, body) in examples {
        let unit: Result<memory::Accepted, memory::Error> = h
            .call(
                memory::OBJECT,
                "/accept",
                &memory::Incoming::Group(Box::new(message(group, 1, 9, body, true))),
            )
            .await;
        ids.push(unit.unwrap().unit.id);
    }
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/archive", &ids).await;
    result.unwrap();
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    result.unwrap();
    let query: Result<memory::Accepted, memory::Error> = h
        .call(
            memory::OBJECT,
            "/accept",
            &memory::Incoming::Group(Box::new(message(304, 1, 9, "semantic query", true))),
        )
        .await;
    let query = query.unwrap().unit.id;
    {
        let mut remote = h.remote.lock().unwrap();
        remote.rerank_scores = [
            ("BAD_CANDIDATE".into(), 0.02),
            ("GOOD_CANDIDATE".into(), 0.92),
            ("LOW_CANDIDATE".into(), 0.05),
        ]
        .into();
        remote.reranks.clear();
    }
    let region: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &query).await;
    let region = region.unwrap();
    assert_eq!(region.seeds, vec![ids[1].clone()]);
    let graph: Value = serde_json::from_str(&region.graph_json).unwrap();
    assert_eq!(graph["seed_score_kind"], "rerank");
    assert_eq!(graph["nodes"][0]["seed_score"], 0.92);
    {
        let remote = h.remote.lock().unwrap();
        assert_eq!(remote.reranks.len(), 2);
        assert_eq!(remote.reranks[0]["documents"].as_array().unwrap().len(), 8);
    }
    h.remote.lock().unwrap().rerank_failure = true;
    let failed: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &query).await;
    assert!(matches!(failed, Err(memory::Error::Index(reason)) if reason.contains("402")));
    assert_eq!(h.remote.lock().unwrap().reranks.len(), 3);
    // A pure mention has no semantic query and cannot recall other pure mentions.
    let empty: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &ids[2]).await;
    assert!(empty.unwrap().seeds.is_empty());
    assert_eq!(h.remote.lock().unwrap().reranks.len(), 3);
    h.remote.lock().unwrap().rerank_failure = false;
}

async fn bounded_graph(h: &Harness) {
    let settings=memory::Settings {endpoint:h.endpoint.clone(),retrieval_json:r#"{"seed_threshold":0.55,"candidate_limit":64,"rerank_threshold":0.1,"rerank_batch_size":8,"rerank_image_max_side":1024,"seed_limit":1,"sequence_weight":0.55,"association_weight":0.9,"activation_min":0.1,"association_limit":2,"node_limit":8,"edge_limit":12,"result_limit":8}"#.into(),..Default::default()};
    h.configure(memory::OBJECT, "/settings", &settings).await;
    h.scheduler
        .reload(h.packages[memory::OBJECT].clone(), StopMode::Drain)
        .await
        .unwrap();
    let mut ids = vec![];
    for group in 100..121 {
        let result: Result<memory::Accepted, memory::Error> = h
            .call(
                memory::OBJECT,
                "/accept",
                &memory::Incoming::Group(Box::new(message(group, 1, 9, "graph", false))),
            )
            .await;
        ids.push(result.unwrap().unit.id);
    }
    let archived: Result<(), memory::Error> = h.call(memory::OBJECT, "/archive", &ids).await;
    archived.unwrap();
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    result.unwrap();
    let hub = ids[0].clone();
    let mut links = vec![];
    for neighbor in &ids[1..] {
        links.push(memory::RecallLink {
            trigger: hub.clone(),
            recalled: neighbor.clone(),
        });
        links.push(memory::RecallLink {
            trigger: neighbor.clone(),
            recalled: hub.clone(),
        });
        links.push(memory::RecallLink {
            trigger: hub.clone(),
            recalled: neighbor.clone(),
        });
    }
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/link", &links).await;
    result.unwrap();
    h.remote.lock().unwrap().seed_filter = Some((hub.group, hub.sequence));
    let result: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &hub).await;
    let result = result.unwrap();
    assert_eq!(result.units.len(), 3); // One seed and two sampled links, despite 20 neighbors.
    let graph: Value = serde_json::from_str(&result.graph_json).unwrap();
    assert!(graph["edges"].as_array().unwrap().len() <= 12);
    assert!(
        graph["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["id"]["group"] != hub.group)
            .all(|v| v["activation"] == 0.9)
    );
    h.remote.lock().unwrap().score = Some(0.03);
    let result: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &hub).await;
    assert!(result.unwrap().units.is_empty());
    h.remote.lock().unwrap().score = None;
    // A missing archived position remains two chronological steps, not one.
    let mut gap = vec![];
    for id in 1..=3 {
        let result: Result<memory::Accepted, memory::Error> = h
            .call(
                memory::OBJECT,
                "/accept",
                &memory::Incoming::Group(Box::new(message(200, id, 9, "sequence gap", false))),
            )
            .await;
        gap.push(result.unwrap().unit.id);
    }
    let result: Result<(), memory::Error> = h
        .call(
            memory::OBJECT,
            "/archive",
            &vec![gap[0].clone(), gap[2].clone()],
        )
        .await;
    result.unwrap();
    let result: Result<(), memory::Error> = h.call(memory::OBJECT, "/index/advance", &()).await;
    result.unwrap();
    h.remote.lock().unwrap().seed_filter = Some((200, gap[0].sequence));
    let result: Result<memory::Region, memory::Error> =
        h.call(memory::OBJECT, "/recall", &gap[0]).await;
    let result = result.unwrap();
    assert_eq!(result.units.len(), 2);
    let graph: Value = serde_json::from_str(&result.graph_json).unwrap();
    let value = graph["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"]["sequence"] == gap[2].sequence)
        .unwrap()["activation"]
        .as_f64()
        .unwrap();
    assert!((value - 0.55f64.powi(2)).abs() < 1e-10);
}
