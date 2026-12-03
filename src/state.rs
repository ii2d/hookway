use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::Rng;
use rand::distributions::Alphanumeric;
use tokio::sync::{Mutex, Notify, broadcast, oneshot};

use crate::config::Config;
use crate::models::{WebhookReply, WebhookRequest};
use crate::storage::Storage;

pub struct ChannelHub {
    pub notify: Arc<Notify>,
    pub tx: broadcast::Sender<WebhookRequest>,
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

pub struct PendingReply {
    pub channel_id: String,
    pub sender: oneshot::Sender<WebhookReply>,
}

pub struct RateLimiter {
    limit_per_minute: u32,
    hits: Mutex<HashMap<IpAddr, VecDeque<Instant>>>,
}

impl RateLimiter {
    pub fn new(limit_per_minute: u32) -> Self {
        Self {
            limit_per_minute,
            hits: Mutex::new(HashMap::new()),
        }
    }

    pub async fn check(&self, ip: IpAddr) -> bool {
        if self.limit_per_minute == 0 {
            return true;
        }
        let now = Instant::now();
        let window = Duration::from_secs(60);
        let mut guard = self.hits.lock().await;
        let queue = guard.entry(ip).or_default();
        while let Some(&front) = queue.front() {
            if now.duration_since(front) > window {
                queue.pop_front();
            } else {
                break;
            }
        }
        if queue.len() >= self.limit_per_minute as usize {
            return false;
        }
        queue.push_back(now);
        true
    }
}

pub struct AppState {
    pub config: Config,
    pub storage: Arc<dyn Storage>,
    pub rate_limiter: RateLimiter,
    hubs: Mutex<HashMap<String, Arc<ChannelHub>>>,
    pending_replies: Mutex<HashMap<String, PendingReply>>,
}

impl AppState {
    pub fn new(config: Config, storage: Arc<dyn Storage>) -> Self {
        let rate_limiter = RateLimiter::new(config.rate_limit_per_minute);
        Self {
            config,
            storage,
            rate_limiter,
            hubs: Mutex::new(HashMap::new()),
            pending_replies: Mutex::new(HashMap::new()),
        }
    }

    pub async fn hub(&self, channel_id: &str) -> Arc<ChannelHub> {
        let mut guard = self.hubs.lock().await;
        guard
            .entry(channel_id.to_string())
            .or_insert_with(|| Arc::new(ChannelHub::new()))
            .clone()
    }

    pub async fn publish(&self, channel_id: &str, req: &WebhookRequest) {
        let hub = self.hub(channel_id).await;
        let _ = hub.tx.send(req.clone());
        hub.notify.notify_waiters();
    }

    pub async fn remove_hub(&self, channel_id: &str) {
        let mut guard = self.hubs.lock().await;
        guard.remove(channel_id);
    }

    pub async fn register_reply(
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

    pub async fn clear_reply(&self, request_id: &str) {
        let mut guard = self.pending_replies.lock().await;
        guard.remove(request_id);
    }
}

pub fn random_id(len: usize) -> String {
    rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(len)
        .map(char::from)
        .collect()
}
