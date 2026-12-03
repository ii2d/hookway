use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Extension, FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use futures::stream::Stream;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::models::{
    BodyEncoding, ChannelOptions, NewWebhookRequest, WebhookReply,
};
use crate::relay::{ChannelSubscription, IngestError, IngestOutcome};
use crate::state::{AppState, random_id};
use crate::storage::{StorageError, now_ms};

#[derive(Debug, Deserialize, Default)]
pub struct PollQuery {
    pub timeout: Option<u64>,
    pub after: Option<u64>,
    pub limit: Option<usize>,
    pub ack: Option<String>,
    pub stream: Option<String>,
    pub listen: Option<bool>,
    pub max_requests: Option<u64>,
    pub ttl: Option<u64>,
    pub token: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct AckBody {
    pub seqs: Option<Vec<u64>>,
    pub up_to_seq: Option<u64>,
}

#[derive(Debug, Deserialize, Default)]
pub struct WebhookQuery {
    pub sync: Option<bool>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

fn json_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(ErrorBody { error: msg.into() })).into_response()
}

fn map_storage_error(err: StorageError) -> Response {
    match err {
        StorageError::NotFound => json_error(StatusCode::NOT_FOUND, "channel not found"),
        StorageError::ChannelExpired => json_error(StatusCode::GONE, "channel has expired"),
        StorageError::MaxRequestsReached => {
            json_error(StatusCode::GONE, "channel max_requests limit reached")
        }
        StorageError::QueueFull => {
            json_error(StatusCode::TOO_MANY_REQUESTS, "channel queue is full")
        }
        StorageError::Backend(msg) => {
            tracing::error!("storage error: {}", msg);
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal storage error")
        }
    }
}

fn client_ip(
    headers: &HeaderMap,
    connect_info: Option<&Extension<ConnectInfo<SocketAddr>>>,
) -> IpAddr {
    if let Some(cf) = headers
        .get("cf-connecting-ip")
        .and_then(|v| v.to_str().ok())
        && let Ok(ip) = cf.trim().parse::<IpAddr>()
    {
        return ip;
    }
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(first) = xff.split(',').next()
        && let Ok(ip) = first.trim().parse::<IpAddr>()
    {
        return ip;
    }
    connect_info
        .map(|ci| ci.0.0.ip())
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST))
}

fn extract_token(headers: &HeaderMap, query_token: Option<&str>) -> Option<String> {
    if let Some(val) = headers.get("x-token").and_then(|v| v.to_str().ok()) {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        let trimmed = auth.trim();
        if let Some(rest) = trimmed
            .strip_prefix("Bearer ")
            .or_else(|| trimmed.strip_prefix("bearer "))
        {
            let token = rest.trim();
            if !token.is_empty() {
                return Some(token.to_string());
            }
        }
    }
    if let Some(qt) = query_token {
        let trimmed = qt.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    None
}

fn check_server_token(state: &AppState, headers: &HeaderMap, query_token: Option<&str>) -> bool {
    let Some(expected) = &state.config.token else {
        return true;
    };
    extract_token(headers, query_token).as_deref() == Some(expected.as_str())
}

fn is_valid_channel_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id != "health"
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn wants_sse(headers: &HeaderMap, query: &PollQuery) -> bool {
    if query
        .stream
        .as_deref()
        .map(|s| s.eq_ignore_ascii_case("sse"))
        .unwrap_or(false)
    {
        return true;
    }
    headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .map(|a| a.contains("text/event-stream"))
        .unwrap_or(false)
}

fn base_url(state: &AppState, headers: &HeaderMap) -> String {
    if let Some(ref cfg_url) = state.config.base_url {
        return cfg_url.trim_end_matches('/').to_string();
    }
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or("http");
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or(&state.config.bind);
    format!("{}://{}", proto, host)
}

fn build_channel_options(state: &AppState, query: &PollQuery) -> ChannelOptions {
    let server_ttl_ms = state
        .config
        .channel_ttl_duration()
        .ok()
        .flatten()
        .map(|d| d.as_millis() as u64);

    let req_ttl_ms = query.ttl.filter(|&t| t > 0).map(|t| t.saturating_mul(1000));

    let ttl_ms = match (req_ttl_ms, server_ttl_ms) {
        (Some(r), Some(s)) => Some(r.min(s)),
        (Some(r), None) => Some(r),
        (None, Some(s)) => Some(s),
        (None, None) => None,
    };

    ChannelOptions {
        max_requests: query.max_requests.filter(|&m| m > 0),
        ttl_ms,
    }
}

pub async fn health() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

pub async fn root_handler(
    State(state): State<Arc<AppState>>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Query(query): Query<PollQuery>,
) -> Response {
    if !wants_sse(&headers, &query) {
        return Json(json!({
            "service": "hookway",
            "status": "ok"
        }))
        .into_response();
    }

    let ip = client_ip(&headers, connect_info.as_ref());
    if !state.rate_limiter.check(ip).await {
        return json_error(StatusCode::TOO_MANY_REQUESTS, "rate limit exceeded");
    }

    if !check_server_token(&state, &headers, query.token.as_deref()) {
        return json_error(StatusCode::UNAUTHORIZED, "invalid token");
    }

    let id = random_id(12);
    let opts = build_channel_options(&state, &query);

    if let Err(err) = state.relay.ensure_channel(&id, opts).await {
        return map_storage_error(err);
    }

    let url = format!("{}/{}", base_url(&state, &headers), id);
    let ready_payload = json!({
        "id": id,
        "url": url,
    });
    let auto_ack = !matches!(query.ack.as_deref(), Some("manual"));

    build_sse_response(state, id, ready_payload, query.after, auto_ack).await
}

pub struct MaybeWs(pub Option<WebSocketUpgrade>);

impl<S: Send + Sync> FromRequestParts<S> for MaybeWs {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let is_ws = parts
            .headers
            .get("upgrade")
            .and_then(|v| v.to_str().ok())
            .map(|v| v.eq_ignore_ascii_case("websocket"))
            .unwrap_or(false);
        if !is_ws {
            return Ok(MaybeWs(None));
        }
        Ok(MaybeWs(
            WebSocketUpgrade::from_request_parts(parts, state)
                .await
                .ok(),
        ))
    }
}

pub async fn channel_get_or_webhook(
    State(state): State<Arc<AppState>>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    Query(query): Query<PollQuery>,
    MaybeWs(ws): MaybeWs,
) -> Response {
    if !is_valid_channel_id(&id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid channel id");
    }

    let has_token = extract_token(&headers, query.token.as_deref()).is_some();
    let is_listener =
        has_token || ws.is_some() || wants_sse(&headers, &query) || query.listen == Some(true);

    if !is_listener {
        // Plain GET without token, SSE, WS, or ?listen=true -> treat as incoming public webhook (e.g. OAuth callback)
        let wh_query = WebhookQuery {
            sync: uri
                .query()
                .map(|q| q.split('&').any(|kv| kv == "sync=true" || kv == "sync=1")),
        };
        return handle_incoming_webhook(
            state,
            connect_info,
            id,
            Method::GET,
            "/".to_string(),
            uri.query().map(|s| s.to_string()),
            headers,
            wh_query,
            Bytes::new(),
        )
        .await;
    }

    if !check_server_token(&state, &headers, query.token.as_deref()) {
        return json_error(StatusCode::UNAUTHORIZED, "invalid token");
    }

    let ip = client_ip(&headers, connect_info.as_ref());
    if !state.rate_limiter.check(ip).await {
        return json_error(StatusCode::TOO_MANY_REQUESTS, "rate limit exceeded");
    }

    let opts = build_channel_options(&state, &query);

    if let Err(err) = state.relay.ensure_channel(&id, opts).await {
        return map_storage_error(err);
    }

    let auto_ack = !matches!(query.ack.as_deref(), Some("manual"));

    if let Some(ws_upgrade) = ws {
        let state_clone = state.clone();
        let id_clone = id.clone();
        let after = query.after;
        return ws_upgrade
            .on_upgrade(move |socket| handle_ws(socket, state_clone, id_clone, after, auto_ack));
    }

    if wants_sse(&headers, &query) {
        let url = format!("{}/{}", base_url(&state, &headers), id);
        let ready_payload = json!({
            "id": id,
            "url": url,
        });
        return build_sse_response(state, id, ready_payload, query.after, auto_ack).await;
    }

    // HTTP Long-Polling
    let limit = query.limit.unwrap_or(10).clamp(1, 100);
    let max_timeout = state.config.max_poll_timeout_secs.min(55);
    let timeout_secs = query.timeout.unwrap_or(30).min(max_timeout);

    match state
        .storage
        .fetch_pending(&id, query.after, limit, auto_ack)
        .await
    {
        Ok(reqs) if !reqs.is_empty() => {
            return Json(json!({ "requests": reqs })).into_response();
        }
        Ok(_) => {}
        Err(err) => return map_storage_error(err),
    }

    if timeout_secs == 0 {
        return StatusCode::NO_CONTENT.into_response();
    }

    let hub = state.hub(&id).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);

    loop {
        let notified = hub.notify.notified();
        tokio::select! {
            _ = notified => {
                match state.storage.fetch_pending(&id, query.after, limit, auto_ack).await {
                    Ok(reqs) if !reqs.is_empty() => {
                        return Json(json!({ "requests": reqs })).into_response();
                    }
                    Ok(_) => continue,
                    Err(err) => return map_storage_error(err),
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                return StatusCode::NO_CONTENT.into_response();
            }
        }
    }
}

async fn build_sse_response(
    state: Arc<AppState>,
    channel_id: String,
    ready_payload: serde_json::Value,
    after_seq: Option<u64>,
    auto_ack: bool,
) -> Response {
    let hub = state.hub(&channel_id).await;
    let rx = hub.tx.subscribe();
    let pending = state
        .storage
        .fetch_pending(&channel_id, after_seq, 100, auto_ack)
        .await
        .unwrap_or_default();

    let heartbeat = Duration::from_secs(state.config.heartbeat_secs.max(5));

    let stream = async_stream_sse(
        state,
        channel_id,
        ready_payload,
        pending,
        rx,
        after_seq.unwrap_or(0),
        auto_ack,
    );

    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(heartbeat).text("keepalive"))
        .into_response()
}

fn async_stream_sse(
    state: Arc<AppState>,
    channel_id: String,
    ready_payload: serde_json::Value,
    pending: Vec<WebhookRequest>,
    rx: broadcast::Receiver<WebhookRequest>,
    initial_after: u64,
    auto_ack: bool,
) -> impl Stream<Item = Result<Event, Infallible>> {
    futures::stream::unfold(
        SseState {
            state,
            channel_id,
            ready_payload: Some(ready_payload),
            pending: pending.into_iter().collect(),
            rx,
            last_seq: initial_after,
            auto_ack,
        },
        |mut st| async move {
            if let Some(ready) = st.ready_payload.take() {
                let ev = Event::default().event("ready").data(ready.to_string());
                return Some((Ok(ev), st));
            }

            if let Some(req) = st.pending.pop_front() {
                st.last_seq = st.last_seq.max(req.seq);
                let data = serde_json::to_string(&req).unwrap_or_default();
                let ev = Event::default()
                    .id(req.seq.to_string())
                    .event("webhook")
                    .data(data);
                return Some((Ok(ev), st));
            }

            loop {
                match st.rx.recv().await {
                    Ok(req) => {
                        if req.seq <= st.last_seq {
                            continue;
                        }
                        st.last_seq = req.seq;
                        if st.auto_ack {
                            let _ = st
                                .state
                                .storage
                                .ack(&st.channel_id, Some(vec![req.seq]), None)
                                .await;
                        }
                        let data = serde_json::to_string(&req).unwrap_or_default();
                        let ev = Event::default()
                            .id(req.seq.to_string())
                            .event("webhook")
                            .data(data);
                        return Some((Ok(ev), st));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let missed = st
                            .state
                            .storage
                            .fetch_pending(&st.channel_id, Some(st.last_seq), 100, st.auto_ack)
                            .await
                            .unwrap_or_default();
                        st.pending.extend(missed);
                        if let Some(req) = st.pending.pop_front() {
                            st.last_seq = st.last_seq.max(req.seq);
                            let data = serde_json::to_string(&req).unwrap_or_default();
                            let ev = Event::default()
                                .id(req.seq.to_string())
                                .event("webhook")
                                .data(data);
                            return Some((Ok(ev), st));
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        },
    )
}

struct SseState {
    state: Arc<AppState>,
    channel_id: String,
    ready_payload: Option<serde_json::Value>,
    pending: std::collections::VecDeque<WebhookRequest>,
    rx: broadcast::Receiver<WebhookRequest>,
    last_seq: u64,
    auto_ack: bool,
}

async fn handle_ws(
    mut socket: WebSocket,
    state: Arc<AppState>,
    channel_id: String,
    after_seq: Option<u64>,
    auto_ack: bool,
) {
    let hub = state.hub(&channel_id).await;
    let mut rx = hub.tx.subscribe();
    let mut last_seq = after_seq.unwrap_or(0);

    let ready_msg = json!({ "type": "ready", "id": channel_id }).to_string();
    if socket.send(Message::Text(ready_msg.into())).await.is_err() {
        return;
    }

    let pending = state
        .storage
        .fetch_pending(&channel_id, after_seq, 100, auto_ack)
        .await
        .unwrap_or_default();

    for req in pending {
        last_seq = last_seq.max(req.seq);
        let msg = json!({ "type": "webhook", "data": req }).to_string();
        if socket.send(Message::Text(msg.into())).await.is_err() {
            return;
        }
    }

    let mut ping_interval =
        tokio::time::interval(Duration::from_secs(state.config.heartbeat_secs.max(5)));
    ping_interval.tick().await;

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                if socket.send(Message::Ping(Bytes::new())).await.is_err() {
                    break;
                }
            }
            res = rx.recv() => {
                match res {
                    Ok(req) => {
                        if req.seq <= last_seq {
                            continue;
                        }
                        last_seq = req.seq;
                        if auto_ack {
                            let _ = state.storage.ack(&channel_id, Some(vec![req.seq]), None).await;
                        }
                        let msg = json!({ "type": "webhook", "data": req }).to_string();
                        if socket.send(Message::Text(msg.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let missed = state
                            .storage
                            .fetch_pending(&channel_id, Some(last_seq), 100, auto_ack)
                            .await
                            .unwrap_or_default();
                        for req in missed {
                            last_seq = last_seq.max(req.seq);
                            let msg = json!({ "type": "webhook", "data": req }).to_string();
                            if socket.send(Message::Text(msg.into())).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(txt))) => {
                        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                            match val.get("type").and_then(|t| t.as_str()) {
                                Some("ack") => {
                                    let seqs = val.get("seqs").and_then(|v| serde_json::from_value::<Vec<u64>>(v.clone()).ok());
                                    let up_to = val.get("up_to_seq").and_then(|v| v.as_u64());
                                    let _ = state.storage.ack(&channel_id, seqs, up_to).await;
                                }
                                Some("reply") => {
                                    if let Ok(reply) = serde_json::from_value::<WebhookReply>(val) {
                                        let rid = reply.request_id.clone();
                                        let _ = state.resolve_reply(&channel_id, rid.as_deref(), reply).await;
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }
}

pub async fn channel_delete_or_webhook(
    State(state): State<Arc<AppState>>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    Query(wh_query): Query<WebhookQuery>,
    body: Bytes,
) -> Response {
    if !is_valid_channel_id(&id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid channel id");
    }

    let has_token = extract_token(&headers, None).is_some();
    let has_listen_flag = uri
        .query()
        .map(|q| {
            q.split('&')
                .any(|kv| kv == "listen=true" || kv == "listen=1")
        })
        .unwrap_or(false);
    if has_token || has_listen_flag {
        if !check_server_token(&state, &headers, None) {
            return json_error(StatusCode::UNAUTHORIZED, "invalid token");
        }
        return match state.storage.delete_channel(&id).await {
            Ok(()) => {
                state.remove_hub(&id).await;
                StatusCode::NO_CONTENT.into_response()
            }
            Err(err) => map_storage_error(err),
        };
    }

    handle_incoming_webhook(
        state,
        connect_info,
        id,
        Method::DELETE,
        "/".to_string(),
        uri.query().map(|s| s.to_string()),
        headers,
        wh_query,
        body,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn webhook_root(
    State(state): State<Arc<AppState>>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(id): Path<String>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(wh_query): Query<WebhookQuery>,
    body: Bytes,
) -> Response {
    if !is_valid_channel_id(&id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid channel id");
    }
    handle_incoming_webhook(
        state,
        connect_info,
        id,
        method,
        "/".to_string(),
        uri.query().map(|s| s.to_string()),
        headers,
        wh_query,
        body,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn webhook_subpath(
    State(state): State<Arc<AppState>>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path((id, subpath)): Path<(String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(wh_query): Query<WebhookQuery>,
    body: Bytes,
) -> Response {
    if !is_valid_channel_id(&id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid channel id");
    }
    let path = format!("/{}", subpath);
    handle_incoming_webhook(
        state,
        connect_info,
        id,
        method,
        path,
        uri.query().map(|s| s.to_string()),
        headers,
        wh_query,
        body,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn handle_incoming_webhook(
    state: Arc<AppState>,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    id: String,
    method: Method,
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    wh_query: WebhookQuery,
    body: Bytes,
) -> Response {
    let ip = client_ip(&headers, connect_info.as_ref());
    if !state.rate_limiter.check(ip).await {
        return json_error(StatusCode::TOO_MANY_REQUESTS, "rate limit exceeded");
    }

    if body.len() > state.config.max_body_bytes {
        return json_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("body exceeds {} bytes", state.config.max_body_bytes),
        );
    }

    let mut header_map = BTreeMap::new();
    for (name, value) in headers.iter() {
        let key = name.as_str().to_string();
        if let Ok(val_str) = value.to_str() {
            header_map
                .entry(key)
                .and_modify(|existing: &mut String| {
                    existing.push_str(", ");
                    existing.push_str(val_str);
                })
                .or_insert_with(|| val_str.to_string());
        }
    }

    let (body_str, body_encoding) = match std::str::from_utf8(&body) {
        Ok(s) => (s.to_string(), BodyEncoding::Utf8),
        Err(_) => (
            base64::engine::general_purpose::STANDARD.encode(&body),
            BodyEncoding::Base64,
        ),
    };

    let sync_header = headers
        .get("x-hookway-sync")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(false);
    let sync_reply = wh_query.sync.unwrap_or(false) || sync_header;

    let request_id = random_id(16);
    let new_req = NewWebhookRequest {
        request_id: request_id.clone(),
        method: method.to_string(),
        path,
        query,
        headers: header_map,
        body: body_str,
        body_encoding,
        received_at: now_ms(),
        sync_reply,
    };

    let rx_reply = if sync_reply {
        Some(state.register_reply(&id, &request_id).await)
    } else {
        None
    };

    let pushed = match state
        .storage
        .push_request(&id, new_req, state.config.max_queue_per_channel)
        .await
    {
        Ok(item) => item,
        Err(err) => {
            if sync_reply {
                state.clear_reply(&request_id).await;
            }
            return map_storage_error(err);
        }
    };

    state.publish(&id, &pushed).await;

    if let Some(rx) = rx_reply {
        let timeout = Duration::from_secs(state.config.sync_reply_timeout_secs.max(1));
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(reply)) => return build_sync_reply_response(reply),
            Ok(Err(_)) => {
                return json_error(StatusCode::BAD_GATEWAY, "reply channel closed");
            }
            Err(_) => {
                state.clear_reply(&request_id).await;
                return json_error(
                    StatusCode::GATEWAY_TIMEOUT,
                    "timed out waiting for script reply",
                );
            }
        }
    }

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "request_id": pushed.request_id,
            "seq": pushed.seq,
        })),
    )
        .into_response()
}

fn build_sync_reply_response(reply: WebhookReply) -> Response {
    let status = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::OK);
    let mut resp_headers = HeaderMap::new();
    for (k, v) in reply.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            resp_headers.insert(name, val);
        }
    }

    let body_bytes = match (reply.body, reply.body_encoding) {
        (Some(b), BodyEncoding::Base64) => base64::engine::general_purpose::STANDARD
            .decode(b)
            .unwrap_or_default(),
        (Some(b), BodyEncoding::Utf8) => b.into_bytes(),
        (None, _) => Vec::new(),
    };

    (status, resp_headers, body_bytes).into_response()
}

pub async fn ack_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !check_server_token(&state, &headers, None) {
        return json_error(StatusCode::UNAUTHORIZED, "invalid token");
    }
    if let Err(err) = state.storage.verify_channel(&id).await {
        return map_storage_error(err);
    }

    let parsed: AckBody = if body.is_empty() {
        AckBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(_) => return json_error(StatusCode::BAD_REQUEST, "invalid json body"),
        }
    };

    match state.storage.ack(&id, parsed.seqs, parsed.up_to_seq).await {
        Ok(acked) => Json(json!({ "acked": acked })).into_response(),
        Err(err) => map_storage_error(err),
    }
}

pub async fn reply_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(reply): Json<WebhookReply>,
) -> Response {
    if !check_server_token(&state, &headers, None) {
        return json_error(StatusCode::UNAUTHORIZED, "invalid token");
    }
    if let Err(err) = state.storage.verify_channel(&id).await {
        return map_storage_error(err);
    }

    let rid = reply.request_id.clone();
    match state.resolve_reply(&id, rid.as_deref(), reply).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(msg) => json_error(StatusCode::NOT_FOUND, msg),
    }
}
