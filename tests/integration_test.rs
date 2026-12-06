use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use reqwest::StatusCode;
use serde_json::Value;
use tempfile::NamedTempFile;

use hookway::config::Config;
use hookway::state::AppState;
use hookway::storage::now_ms;
use hookway::{build_router, build_storage};

fn test_config(storage: &str, token: Option<&str>) -> Config {
    Config {
        bind: "127.0.0.1:0".to_string(),
        base_url: None,
        storage: storage.to_string(),
        token: token.map(str::to_string),
        request_ttl: "24h".to_string(),
        channel_ttl: "none".to_string(),
        cleanup_interval: "60s".to_string(),
        max_queue_per_channel: 100,
        max_body_bytes: 1_048_576,
        max_poll_timeout_secs: 55,
        heartbeat_secs: 25,
        sync_reply_timeout_secs: 5,
        rate_limit_per_minute: 0,
    }
}

async fn spawn_server_with_token(storage: &str, token: Option<&str>) -> (String, Arc<AppState>) {
    let config = test_config(storage, token);
    let store = build_storage(&config).expect("storage");
    let state = Arc::new(AppState::new(config, store));
    let app = build_router(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });

    (format!("http://{}", addr), state)
}

async fn spawn_server(storage: &str) -> (String, Arc<AppState>) {
    spawn_server_with_token(storage, None).await
}

#[tokio::test]
async fn long_poll_and_reconnect_memory() {
    let (base, _) = spawn_server_with_token("memory", Some("secret123")).await;
    let client = reqwest::Client::new();

    // Create channel via immediate poll (timeout=0 -> 204)
    let res = client
        .get(format!("{}/myhook1?timeout=0", base))
        .header("X-Token", "secret123")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Wrong token rejected
    let res = client
        .get(format!("{}/myhook1?timeout=0", base))
        .header("X-Token", "wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Send webhook while client is disconnected (queued!)
    let res = client
        .post(format!("{}/myhook1/stripe", base))
        .header("Content-Type", "application/json")
        .body(r#"{"event":"paid"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::ACCEPTED);

    // Client reconnects and receives queued webhook
    let res = client
        .get(format!("{}/myhook1?timeout=1", base))
        .header("Authorization", "Bearer secret123")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await.unwrap();
    let reqs = body["requests"].as_array().unwrap();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0]["method"], "POST");
    assert_eq!(reqs[0]["path"], "/stripe");
    assert_eq!(reqs[0]["body"], r#"{"event":"paid"}"#);

    // Auto-acked, so next poll is empty
    let res = client
        .get(format!("{}/myhook1?timeout=0", base))
        .header("X-Token", "secret123")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn sqlite_manual_ack_and_get_webhook() {
    let tmp = NamedTempFile::new().unwrap();
    let storage_url = format!("sqlite://{}", tmp.path().display());
    let (base, _) = spawn_server(&storage_url).await;
    let client = reqwest::Client::new();

    // Create channel
    let res = client
        .get(format!("{}/oauth1?timeout=0", base))
        .header("X-Token", "tok_oauth")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Public GET without token acts as incoming webhook (e.g. OAuth callback)
    let res = client
        .get(format!("{}/oauth1?code=abc&state=xyz", base))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::ACCEPTED);

    // Poll with manual ack
    let res = client
        .get(format!("{}/oauth1?timeout=0&ack=manual", base))
        .header("X-Token", "tok_oauth")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["requests"][0]["method"], "GET");
    assert_eq!(body["requests"][0]["query"], "code=abc&state=xyz");
    let seq = body["requests"][0]["seq"].as_u64().unwrap();

    // Still pending before ack
    let res = client
        .get(format!("{}/oauth1?timeout=0&ack=manual", base))
        .header("X-Token", "tok_oauth")
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.json::<Value>().await.unwrap()["requests"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Ack it
    let res = client
        .post(format!("{}/oauth1/ack", base))
        .header("X-Token", "tok_oauth")
        .json(&serde_json::json!({ "up_to_seq": seq }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.json::<Value>().await.unwrap()["acked"], 1);

    // Now empty
    let res = client
        .get(format!("{}/oauth1?timeout=0", base))
        .header("X-Token", "tok_oauth")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn root_sse_auto_creates_and_allows_reconnect() {
    let (base, _) = spawn_server("memory").await;
    let client = reqwest::Client::new();

    // Open SSE on GET / without token (server has no token configured)
    let resp = client
        .get(format!("{}/?stream=sse", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let mut stream = resp.bytes_stream();

    // Read ready event
    let first_chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&first_chunk);
    assert!(text.contains("event: ready"), "got: {}", text);

    let data_line = text
        .lines()
        .find(|l| l.starts_with("data:"))
        .unwrap()
        .trim_start_matches("data:")
        .trim();
    let ready: Value = serde_json::from_str(data_line).unwrap();
    let id = ready["id"].as_str().unwrap().to_string();
    assert!(ready.get("token").is_none());
    assert!(
        ready["url"]
            .as_str()
            .unwrap()
            .ends_with(&format!("/{}", id))
    );

    // Send webhook to /{id}
    let post_res = client
        .post(format!("{}/{}", base, id))
        .body("hello-sse")
        .send()
        .await
        .unwrap();
    assert_eq!(post_res.status(), StatusCode::ACCEPTED);

    // Receive webhook event on SSE stream
    let second_chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text2 = String::from_utf8_lossy(&second_chunk);
    assert!(text2.contains("event: webhook"), "got: {}", text2);
    assert!(text2.contains("hello-sse"), "got: {}", text2);

    // Drop stream, send another webhook, and reconnect via GET /{id}
    drop(stream);
    let post_res2 = client
        .post(format!("{}/{}", base, id))
        .body("after-drop")
        .send()
        .await
        .unwrap();
    assert_eq!(post_res2.status(), StatusCode::ACCEPTED);

    let poll_res = client
        .get(format!("{}/{}?timeout=0&listen=true", base, id))
        .send()
        .await
        .unwrap();
    assert_eq!(poll_res.status(), StatusCode::OK);
    let body: Value = poll_res.json().await.unwrap();
    assert_eq!(body["requests"][0]["body"], "after-drop");
}

#[tokio::test]
async fn sync_reply_roundtrip() {
    let (base, _) = spawn_server("memory").await;
    let client = reqwest::Client::new();

    // Create channel
    client
        .get(format!("{}/sync1?timeout=0", base))
        .header("X-Token", "sync_tok")
        .send()
        .await
        .unwrap();

    // Spawn webhook caller with ?sync=true
    let caller_client = client.clone();
    let caller_base = base.clone();
    let caller_handle = tokio::spawn(async move {
        caller_client
            .post(format!("{}/sync1?sync=true", caller_base))
            .body("ping")
            .send()
            .await
            .unwrap()
    });

    // Script polls and gets the request
    let poll_res = client
        .get(format!("{}/sync1?timeout=3", base))
        .header("X-Token", "sync_tok")
        .send()
        .await
        .unwrap();
    assert_eq!(poll_res.status(), StatusCode::OK);
    let poll_json: Value = poll_res.json().await.unwrap();
    let req_id = poll_json["requests"][0]["request_id"].as_str().unwrap();

    // Script replies
    let reply_res = client
        .post(format!("{}/sync1/reply", base))
        .header("X-Token", "sync_tok")
        .json(&serde_json::json!({
            "request_id": req_id,
            "status": 201,
            "headers": { "X-Custom": "from-script" },
            "body": "pong"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reply_res.status(), StatusCode::OK);

    // Caller receives script's exact response
    let caller_resp = caller_handle.await.unwrap();
    assert_eq!(caller_resp.status(), StatusCode::CREATED);
    assert_eq!(
        caller_resp
            .headers()
            .get("x-custom")
            .unwrap()
            .to_str()
            .unwrap(),
        "from-script"
    );
    assert_eq!(caller_resp.text().await.unwrap(), "pong");
}

#[tokio::test]
async fn cleanup_removes_expired_requests() {
    let tmp = NamedTempFile::new().unwrap();
    let storage_url = format!("sqlite://{}", tmp.path().display());
    let (base, state) = spawn_server(&storage_url).await;
    let client = reqwest::Client::new();

    client
        .get(format!("{}/clean1?timeout=0", base))
        .header("X-Token", "tok")
        .send()
        .await
        .unwrap();

    client
        .post(format!("{}/clean1", base))
        .body("old-data")
        .send()
        .await
        .unwrap();

    // Run cleanup with 0ms request TTL in the future
    let stats = state
        .relay
        .cleanup_expired(now_ms() + 10_000, Some(1_000), None)
        .await
        .unwrap();
    assert_eq!(stats.removed_requests, 1);

    let res = client
        .get(format!("{}/clean1?timeout=0", base))
        .header("X-Token", "tok")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn server_token_gating_and_tokenless_mode() {
    let client = reqwest::Client::new();

    // 1. Server configured with --token
    let (base, _) = spawn_server_with_token("memory", Some("topsecret")).await;

    // Creating/listening without token is rejected
    assert_eq!(
        client
            .get(format!("{}/?stream=sse", base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(format!("{}/chan1?timeout=0&listen=true", base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(format!("{}/chan1?timeout=0", base))
            .header("X-Token", "wrong")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // Valid token creates/listens on channel
    assert_eq!(
        client
            .get(format!("{}/chan1?timeout=0", base))
            .header("X-Token", "topsecret")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );

    // Plain GET without token/SSE/WS/listen=true is still treated as a public incoming webhook
    assert_eq!(
        client
            .get(format!("{}/chan1?code=oauth123", base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // Ack without token is rejected, with token succeeds
    assert_eq!(
        client
            .post(format!("{}/chan1/ack", base))
            .json(&serde_json::json!({ "up_to_seq": 1 }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!("{}/chan1/ack", base))
            .header("X-Token", "topsecret")
            .json(&serde_json::json!({ "up_to_seq": 1 }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 2. Server configured without --token: no token needed for anything
    let (open_base, _) = spawn_server("memory").await;
    assert_eq!(
        client
            .get(format!("{}/open1?timeout=0&listen=true", open_base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        client
            .get(format!("{}/open1?code=oauth456", open_base))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    let poll = client
        .get(format!("{}/open1?timeout=0&listen=true", open_base))
        .send()
        .await
        .unwrap();
    assert_eq!(poll.status(), StatusCode::OK);
    let body: Value = poll.json().await.unwrap();
    let items = body["requests"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["query"], "code=oauth456");

    assert_eq!(
        client
            .post(format!("{}/open1/ack", open_base))
            .json(&serde_json::json!({ "up_to_seq": 1 }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn sse_limit_ends_stream_after_n_webhooks() {
    let (base, _) = spawn_server("memory").await;
    let client = reqwest::Client::new();

    // Ephemeral SSE channel with limit=1
    let resp = client
        .get(format!("{}/?stream=sse&limit=1", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let mut stream = resp.bytes_stream();

    let first_chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&first_chunk);
    assert!(text.contains("event: ready"), "got: {}", text);

    let data_line = text
        .lines()
        .find(|l| l.starts_with("data:"))
        .unwrap()
        .trim_start_matches("data:")
        .trim();
    let ready: Value = serde_json::from_str(data_line).unwrap();
    let id = ready["id"].as_str().unwrap().to_string();

    // Post first webhook -> delivered and stream should close
    let post_res = client
        .post(format!("{}/{}", base, id))
        .body("only-one")
        .send()
        .await
        .unwrap();
    assert_eq!(post_res.status(), StatusCode::ACCEPTED);

    let second_chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text2 = String::from_utf8_lossy(&second_chunk);
    assert!(text2.contains("event: webhook"), "got: {}", text2);
    assert!(text2.contains("only-one"), "got: {}", text2);

    // Stream must terminate cleanly (None) without waiting for another webhook
    let end = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap();
    assert!(end.is_none(), "expected SSE stream to end, got: {:?}", end);

    // Channel itself remains alive for subsequent webhooks
    let post_res2 = client
        .post(format!("{}/{}", base, id))
        .body("second-hook")
        .send()
        .await
        .unwrap();
    assert_eq!(post_res2.status(), StatusCode::ACCEPTED);

    let poll_res = client
        .get(format!("{}/{}?timeout=0&listen=true", base, id))
        .send()
        .await
        .unwrap();
    assert_eq!(poll_res.status(), StatusCode::OK);
    let body: Value = poll_res.json().await.unwrap();
    assert_eq!(body["requests"].as_array().unwrap().len(), 1);
    assert_eq!(body["requests"][0]["body"], "second-hook");
}

#[tokio::test]
async fn websocket_limit_closes_socket_after_n_webhooks() {
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let (base, _) = spawn_server("memory").await;
    let ws_url = format!("{}/ws_once?limit=1", base.replacen("http://", "ws://", 1));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

    // 1. Expect ready message
    let ready_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ready_val: Value = serde_json::from_str(ready_msg.to_text().unwrap()).unwrap();
    assert_eq!(ready_val["type"], "ready");
    assert_eq!(ready_val["id"], "ws_once");

    // 2. Post first webhook
    let client = reqwest::Client::new();
    let post_res = client
        .post(format!("{}/ws_once", base))
        .body("ws-only-one")
        .send()
        .await
        .unwrap();
    assert_eq!(post_res.status(), StatusCode::ACCEPTED);

    // 3. Expect webhook message
    let wh_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let wh_val: Value = serde_json::from_str(wh_msg.to_text().unwrap()).unwrap();
    assert_eq!(wh_val["type"], "webhook");
    assert_eq!(wh_val["data"]["body"], "ws-only-one");

    // 4. Expect normal Close frame immediately after
    let close_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match close_msg {
        WsMessage::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::Normal);
        }
        other => panic!("expected Close(Normal), got: {:?}", other),
    }

    // 5. Channel remains alive for subsequent webhooks
    let post_res2 = client
        .post(format!("{}/ws_once", base))
        .body("ws-second")
        .send()
        .await
        .unwrap();
    assert_eq!(post_res2.status(), StatusCode::ACCEPTED);

    let poll_res = client
        .get(format!("{}/ws_once?timeout=0&listen=true", base))
        .send()
        .await
        .unwrap();
    assert_eq!(poll_res.status(), StatusCode::OK);
    let body: Value = poll_res.json().await.unwrap();
    assert_eq!(body["requests"][0]["body"], "ws-second");
}
