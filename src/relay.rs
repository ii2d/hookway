use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, Notify, broadcast, oneshot};

use crate::models::{
    ChannelInfo, ChannelOptions, CleanupStats, NewWebhookRequest, WebhookReply, WebhookRequest,
};
use crate::storage::{Storage, StorageError};

struct ChannelHub {
    notify: Arc<Notify>,
    tx: broadcast::Sender<WebhookRequest>,
}

impl ChannelHub {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(128);
        Self {
            notify: Arc::new(Notify::new()),
            tx,
        }
    }
}

struct PendingReply {
    channel_id: String,
    sender: oneshot::Sender<WebhookReply>,
}

#[derive(Debug)]
pub enum IngestOutcome {
    Accepted(WebhookRequest),
    Reply(WebhookReply),
}

#[derive(Debug)]
pub enum IngestError {
    Storage(StorageError),
    ReplyTimeout,
    ReplyChannelClosed,
}

/// Deep module owning channel lifecycle, pub/sub delivery, and sync-reply coordination.
pub struct Relay {
    storage: Arc<dyn Storage>,
    max_queue_per_channel: usize,
    sync_reply_timeout: Duration,
    hubs: Mutex<HashMap<String, Arc<ChannelHub>>>,
    pending_replies: Mutex<HashMap<String, PendingReply>>,
}

impl Relay {
    pub fn new(
        storage: Arc<dyn Storage>,
        max_queue_per_channel: usize,
        sync_reply_timeout: Duration,
    ) -> Self {
        Self {
            storage,
            max_queue_per_channel,
            sync_reply_timeout: sync_reply_timeout.max(Duration::from_secs(1)),
            hubs: Mutex::new(HashMap::new()),
            pending_replies: Mutex::new(HashMap::new()),
        }
    }

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    pub async fn ensure_channel(
        &self,
        channel_id: &str,
        opts: ChannelOptions,
    ) -> Result<ChannelInfo, StorageError> {
        self.storage.ensure_channel(channel_id, opts).await
    }

    pub async fn verify_channel(&self, channel_id: &str) -> Result<ChannelInfo, StorageError> {
        self.storage.verify_channel(channel_id).await
    }

    pub async fn delete_channel(&self, channel_id: &str) -> Result<(), StorageError> {
        self.storage.delete_channel(channel_id).await?;
        self.evict_channel_state(channel_id).await;
        Ok(())
    }

    pub async fn ingest_webhook(
        &self,
        channel_id: &str,
        req: NewWebhookRequest,
    ) -> Result<IngestOutcome, IngestError> {
        let sync_reply = req.sync_reply;
        let request_id = req.request_id.clone();

        let rx_reply = if sync_reply {
            Some(self.register_reply(channel_id, &request_id).await)
        } else {
            None
        };

        let pushed = match self
            .storage
            .push_request(channel_id, req, self.max_queue_per_channel)
            .await
        {
            Ok(item) => item,
            Err(err) => {
                if sync_reply {
                    self.clear_reply(&request_id).await;
                }
                return Err(IngestError::Storage(err));
            }
        };

        self.publish(channel_id, &pushed).await;

        let Some(rx) = rx_reply else {
            return Ok(IngestOutcome::Accepted(pushed));
        };

        match tokio::time::timeout(self.sync_reply_timeout, rx).await {
            Ok(Ok(reply)) => Ok(IngestOutcome::Reply(reply)),
            Ok(Err(_)) => Err(IngestError::ReplyChannelClosed),
            Err(_) => {
                self.clear_reply(&request_id).await;
                Err(IngestError::ReplyTimeout)
            }
        }
    }

    pub async fn poll_pending(
        &self,
        channel_id: &str,
        after_seq: Option<u64>,
        limit: usize,
        auto_ack: bool,
        timeout: Duration,
    ) -> Result<Vec<WebhookRequest>, StorageError> {
        let initial = self
            .storage
            .fetch_pending(channel_id, after_seq, limit, auto_ack)
            .await?;
        if !initial.is_empty() || timeout.is_zero() {
            return Ok(initial);
        }

        let hub = self.hub(channel_id).await;
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            // Register the waiter before checking storage so a publish in between cannot be missed.
            let notified = hub.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let pending = self
                .storage
                .fetch_pending(channel_id, after_seq, limit, auto_ack)
                .await?;
            if !pending.is_empty() {
                return Ok(pending);
            }

            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return Ok(Vec::new());
                }
            }
        }
    }

    pub async fn subscribe(
        &self,
        channel_id: &str,
        after_seq: Option<u64>,
        auto_ack: bool,
    ) -> ChannelSubscription {
        let hub = self.hub(channel_id).await;
        let rx = hub.tx.subscribe();
        let pending = self
            .storage
            .fetch_pending(channel_id, after_seq, 100, auto_ack)
            .await
            .unwrap_or_default();

        ChannelSubscription {
            storage: Arc::clone(&self.storage),
            channel_id: channel_id.to_string(),
            pending: pending.into_iter().collect(),
            rx,
            last_seq: after_seq.unwrap_or(0),
            auto_ack,
        }
    }

    pub async fn ack(
        &self,
        channel_id: &str,
        seqs: Option<Vec<u64>>,
        up_to_seq: Option<u64>,
    ) -> Result<u64, StorageError> {
        self.storage.ack(channel_id, seqs, up_to_seq).await
    }

    pub async fn resolve_reply(
        &self,
        channel_id: &str,
        request_id: Option<&str>,
        reply: WebhookReply,
    ) -> Result<(), &'static str> {
        let mut guard = self.pending_replies.lock().await;
        let target_key = if let Some(rid) = request_id {
            if let Some(entry) = guard.get(rid) {
                if entry.channel_id != channel_id {
                    return Err("request_id does not belong to this channel");
                }
                Some(rid.to_string())
            } else {
                None
            }
        } else {
            guard
                .iter()
                .find(|(_, v)| v.channel_id == channel_id)
                .map(|(k, _)| k.clone())
        };

        let Some(key) = target_key else {
            return Err("no pending sync request found");
        };

        if let Some(entry) = guard.remove(&key) {
            let _ = entry.sender.send(reply);
            Ok(())
        } else {
            Err("no pending sync request found")
        }
    }

    pub async fn cleanup_expired(
        &self,
        now: u64,
        request_ttl_ms: Option<u64>,
        channel_ttl_ms: Option<u64>,
    ) -> Result<CleanupStats, StorageError> {
        let stats = self
            .storage
            .cleanup_expired(now, request_ttl_ms, channel_ttl_ms)
            .await?;

        if stats.removed_channels > 0 {
            let hub_ids: Vec<String> = {
                let guard = self.hubs.lock().await;
                guard.keys().cloned().collect()
            };
            for id in hub_ids {
                if matches!(
                    self.storage.verify_channel(&id).await,
                    Err(StorageError::NotFound | StorageError::ChannelExpired)
                ) {
                    self.evict_channel_state(&id).await;
                }
            }
        }

        Ok(stats)
    }

    async fn hub(&self, channel_id: &str) -> Arc<ChannelHub> {
        let mut guard = self.hubs.lock().await;
        guard
            .entry(channel_id.to_string())
            .or_insert_with(|| Arc::new(ChannelHub::new()))
            .clone()
    }

    async fn publish(&self, channel_id: &str, req: &WebhookRequest) {
        let hub = self.hub(channel_id).await;
        let _ = hub.tx.send(req.clone());
        hub.notify.notify_waiters();
    }

    async fn evict_channel_state(&self, channel_id: &str) {
        {
            let mut guard = self.hubs.lock().await;
            guard.remove(channel_id);
        }
        {
            let mut guard = self.pending_replies.lock().await;
            guard.retain(|_, entry| entry.channel_id != channel_id);
        }
    }

    async fn register_reply(
        &self,
        channel_id: &str,
        request_id: &str,
    ) -> oneshot::Receiver<WebhookReply> {
        let (tx, rx) = oneshot::channel();
        let mut guard = self.pending_replies.lock().await;
        guard.insert(
            request_id.to_string(),
            PendingReply {
                channel_id: channel_id.to_string(),
                sender: tx,
            },
        );
        rx
    }

    async fn clear_reply(&self, request_id: &str) {
        let mut guard = self.pending_replies.lock().await;
        guard.remove(request_id);
    }
}

/// Unified catchup, deduplication, auto-ack, and lag-recovery stream for SSE and WebSocket.
pub struct ChannelSubscription {
    storage: Arc<dyn Storage>,
    channel_id: String,
    pending: VecDeque<WebhookRequest>,
    rx: broadcast::Receiver<WebhookRequest>,
    last_seq: u64,
    auto_ack: bool,
}

impl ChannelSubscription {
    pub async fn next_request(&mut self) -> Option<WebhookRequest> {
        if let Some(req) = self.pending.pop_front() {
            self.last_seq = self.last_seq.max(req.seq);
            return Some(req);
        }

        loop {
            match self.rx.recv().await {
                Ok(req) => {
                    if req.seq <= self.last_seq {
                        continue;
                    }
                    self.last_seq = req.seq;
                    if self.auto_ack {
                        let _ = self
                            .storage
                            .ack(&self.channel_id, Some(vec![req.seq]), None)
                            .await;
                    }
                    return Some(req);
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let missed = self
                        .storage
                        .fetch_pending(
                            &self.channel_id,
                            Some(self.last_seq),
                            100,
                            self.auto_ack,
                        )
                        .await
                        .unwrap_or_default();
                    self.pending.extend(missed);
                    if let Some(req) = self.pending.pop_front() {
                        self.last_seq = self.last_seq.max(req.seq);
                        return Some(req);
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::models::BodyEncoding;
    use crate::storage::memory::MemoryStorage;
    use crate::storage::now_ms;

    fn sample_req(request_id: &str, sync_reply: bool) -> NewWebhookRequest {
        NewWebhookRequest {
            request_id: request_id.to_string(),
            method: "POST".to_string(),
            path: "/hook".to_string(),
            query: None,
            headers: BTreeMap::new(),
            body: "hello".to_string(),
            body_encoding: BodyEncoding::Utf8,
            received_at: now_ms(),
            sync_reply,
        }
    }

    #[tokio::test]
    async fn poll_pending_wakes_when_webhook_ingested() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let relay = Arc::new(Relay::new(storage, 100, Duration::from_secs(5)));
        relay
            .ensure_channel("ch1", ChannelOptions::default())
            .await
            .unwrap();

        let relay_bg = Arc::clone(&relay);
        let poller = tokio::spawn(async move {
            relay_bg
                .poll_pending("ch1", None, 10, true, Duration::from_secs(2))
                .await
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        let outcome = relay
            .ingest_webhook("ch1", sample_req("r1", false))
            .await
            .unwrap();
        assert!(matches!(outcome, IngestOutcome::Accepted(_)));

        let polled = poller.await.unwrap().unwrap();
        assert_eq!(polled.len(), 1);
        assert_eq!(polled[0].request_id, "r1");
    }

    #[tokio::test]
    async fn sync_reply_roundtrip_and_delete_closes_waiter() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let relay = Arc::new(Relay::new(storage, 100, Duration::from_secs(5)));
        relay
            .ensure_channel("ch_sync", ChannelOptions::default())
            .await
            .unwrap();

        // 1. Roundtrip
        let relay_bg = Arc::clone(&relay);
        let waiter = tokio::spawn(async move {
            relay_bg
                .ingest_webhook("ch_sync", sample_req("req1", true))
                .await
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        relay
            .resolve_reply(
                "ch_sync",
                Some("req1"),
                WebhookReply {
                    request_id: Some("req1".to_string()),
                    status: 201,
                    headers: BTreeMap::new(),
                    body: Some("ok".to_string()),
                    body_encoding: BodyEncoding::Utf8,
                },
            )
            .await
            .unwrap();

        match waiter.await.unwrap().unwrap() {
            IngestOutcome::Reply(rep) => assert_eq!(rep.status, 201),
            other => panic!("unexpected outcome: {:?}", other),
        }

        // 2. Delete channel closes pending reply immediately
        let relay_bg2 = Arc::clone(&relay);
        let waiter2 = tokio::spawn(async move {
            relay_bg2
                .ingest_webhook("ch_sync", sample_req("req2", true))
                .await
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        relay.delete_channel("ch_sync").await.unwrap();

        assert!(matches!(
            waiter2.await.unwrap(),
            Err(IngestError::ReplyChannelClosed)
        ));
    }

    #[tokio::test]
    async fn subscribe_catches_up_and_streams_live_without_duplicates() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let relay = Arc::new(Relay::new(storage, 100, Duration::from_secs(5)));
        relay
            .ensure_channel("ch_sub", ChannelOptions::default())
            .await
            .unwrap();

        relay
            .ingest_webhook("ch_sub", sample_req("r1", false))
            .await
            .unwrap();

        let mut sub = relay.subscribe("ch_sub", None, true).await;
        let first = sub.next_request().await.unwrap();
        assert_eq!(first.seq, 1);

        relay
            .ingest_webhook("ch_sub", sample_req("r2", false))
            .await
            .unwrap();
        let second = sub.next_request().await.unwrap();
        assert_eq!(second.seq, 2);

        // Both were auto-acked
        let remaining = relay
            .poll_pending("ch_sub", None, 10, true, Duration::ZERO)
            .await
            .unwrap();
        assert!(remaining.is_empty());
    }

    #[tokio::test]
    async fn cleanup_expired_evicts_hubs_for_expired_channels() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let relay = Arc::new(Relay::new(storage, 100, Duration::from_secs(5)));
        relay
            .ensure_channel(
                "ch_exp",
                ChannelOptions {
                    max_requests: None,
                    ttl_ms: Some(1_000),
                },
            )
            .await
            .unwrap();

        // Populate hub
        let _ = relay.subscribe("ch_exp", None, true).await;
        assert_eq!(relay.hubs.lock().await.len(), 1);

        let stats = relay
            .cleanup_expired(now_ms() + 10_000, None, Some(1_000))
            .await
            .unwrap();
        assert_eq!(stats.removed_channels, 1);
        assert_eq!(relay.hubs.lock().await.len(), 0);
    }
}
