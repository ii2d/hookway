use std::collections::{HashMap, VecDeque};

use async_trait::async_trait;
use tokio::sync::RwLock;

use crate::models::{ChannelInfo, ChannelOptions, CleanupStats, NewWebhookRequest, WebhookRequest};
use crate::storage::{Storage, StorageError, now_ms};

struct ChannelEntry {
    last_seen_at: u64,
    expires_at: Option<u64>,
    max_requests: Option<u64>,
    total_received: u64,
    next_seq: u64,
    queue: VecDeque<WebhookRequest>,
}

fn get_active_channel_mut<'a>(
    channels: &'a mut HashMap<String, ChannelEntry>,
    channel_id: &str,
    now: u64,
) -> Result<&'a mut ChannelEntry, StorageError> {
    let is_expired = channels
        .get(channel_id)
        .ok_or(StorageError::NotFound)?
        .expires_at
        .is_some_and(|exp| exp <= now);
    if is_expired {
        channels.remove(channel_id);
        return Err(StorageError::ChannelExpired);
    }
    Ok(channels
        .get_mut(channel_id)
        .expect("channel presence already verified"))
}

pub struct MemoryStorage {
    channels: RwLock<HashMap<String, ChannelEntry>>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self {
            channels: RwLock::new(HashMap::new()),
        }
    }
}

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Storage for MemoryStorage {
    async fn ensure_channel(
        &self,
        id: &str,
        opts: ChannelOptions,
    ) -> Result<ChannelInfo, StorageError> {
        let now = now_ms();
        let mut guard = self.channels.write().await;

        if let Some(entry) = guard.get_mut(id) {
            if let Some(exp) = entry.expires_at
                && exp <= now
            {
                guard.remove(id);
                return Err(StorageError::ChannelExpired);
            }
            entry.last_seen_at = now;
            return Ok(ChannelInfo {
                id: id.to_string(),
                created: false,
                total_received: entry.total_received,
                max_requests: entry.max_requests,
                expires_at: entry.expires_at,
            });
        }

        let expires_at = opts.ttl_ms.map(|ttl| now.saturating_add(ttl));
        let entry = ChannelEntry {
            last_seen_at: now,
            expires_at,
            max_requests: opts.max_requests,
            total_received: 0,
            next_seq: 1,
            queue: VecDeque::new(),
        };
        let info = ChannelInfo {
            id: id.to_string(),
            created: true,
            total_received: 0,
            max_requests: entry.max_requests,
            expires_at: entry.expires_at,
        };
        guard.insert(id.to_string(), entry);
        Ok(info)
    }

    async fn verify_channel(&self, id: &str) -> Result<ChannelInfo, StorageError> {
        let now = now_ms();
        let mut guard = self.channels.write().await;
        let entry = guard.get_mut(id).ok_or(StorageError::NotFound)?;

        if let Some(exp) = entry.expires_at
            && exp <= now
        {
            guard.remove(id);
            return Err(StorageError::ChannelExpired);
        }
        entry.last_seen_at = now;
        Ok(ChannelInfo {
            id: id.to_string(),
            created: false,
            total_received: entry.total_received,
            max_requests: entry.max_requests,
            expires_at: entry.expires_at,
        })
    }

    async fn delete_channel(&self, id: &str) -> Result<(), StorageError> {
        let mut guard = self.channels.write().await;
        guard.remove(id).ok_or(StorageError::NotFound)?;
        Ok(())
    }

    async fn push_request(
        &self,
        channel_id: &str,
        req: NewWebhookRequest,
        max_queue: usize,
    ) -> Result<WebhookRequest, StorageError> {
        let now = now_ms();
        let mut guard = self.channels.write().await;
        let entry = guard.get_mut(channel_id).ok_or(StorageError::NotFound)?;

        if let Some(exp) = entry.expires_at
            && exp <= now
        {
            guard.remove(channel_id);
            return Err(StorageError::ChannelExpired);
        }
        if let Some(max_req) = entry.max_requests
            && entry.total_received >= max_req
        {
            return Err(StorageError::MaxRequestsReached);
        }
        if entry.queue.len() >= max_queue {
            return Err(StorageError::QueueFull);
        }

        let seq = entry.next_seq;
        entry.next_seq += 1;
        entry.total_received += 1;
        entry.last_seen_at = now;

        let item = WebhookRequest {
            seq,
            request_id: req.request_id,
            channel_id: channel_id.to_string(),
            method: req.method,
            path: req.path,
            query: req.query,
            headers: req.headers,
            body: req.body,
            body_encoding: req.body_encoding,
            received_at: req.received_at,
            sync_reply: req.sync_reply,
        };
        entry.queue.push_back(item.clone());
        Ok(item)
    }

    async fn fetch_pending(
        &self,
        channel_id: &str,
        after_seq: Option<u64>,
        limit: usize,
        auto_ack: bool,
    ) -> Result<Vec<WebhookRequest>, StorageError> {
        let now = now_ms();
        let mut guard = self.channels.write().await;
        let entry = get_active_channel_mut(&mut guard, channel_id, now)?;
        let min_seq = after_seq.unwrap_or(0);

        let mut results = Vec::new();
        for item in entry.queue.iter() {
            if item.seq > min_seq {
                results.push(item.clone());
                if results.len() >= limit {
                    break;
                }
            }
        }

        if auto_ack && !results.is_empty() {
            let max_delivered = results.last().map(|r| r.seq).unwrap_or(0);
            entry
                .queue
                .retain(|item| !(item.seq > min_seq && item.seq <= max_delivered));
        }

        Ok(results)
    }

    async fn ack(
        &self,
        channel_id: &str,
        seqs: Option<Vec<u64>>,
        up_to_seq: Option<u64>,
    ) -> Result<u64, StorageError> {
        let now = now_ms();
        let mut guard = self.channels.write().await;
        let entry = get_active_channel_mut(&mut guard, channel_id, now)?;
        let before = entry.queue.len();

        if let Some(list) = seqs {
            entry.queue.retain(|item| !list.contains(&item.seq));
        } else if let Some(max_seq) = up_to_seq {
            entry.queue.retain(|item| item.seq > max_seq);
        } else {
            entry.queue.clear();
        }

        Ok((before - entry.queue.len()) as u64)
    }

    async fn cleanup_expired(
        &self,
        now_ms: u64,
        request_ttl_ms: Option<u64>,
        channel_ttl_ms: Option<u64>,
    ) -> Result<CleanupStats, StorageError> {
        let mut guard = self.channels.write().await;
        let mut stats = CleanupStats::default();

        let mut to_remove = Vec::new();
        for (id, entry) in guard.iter_mut() {
            let expired_by_ttl = entry.expires_at.map(|exp| exp <= now_ms).unwrap_or(false);
            let expired_by_idle = channel_ttl_ms
                .map(|ttl| entry.last_seen_at.saturating_add(ttl) <= now_ms)
                .unwrap_or(false);

            if expired_by_ttl || expired_by_idle {
                stats.removed_requests += entry.queue.len();
                to_remove.push(id.clone());
                continue;
            }

            if let Some(req_ttl) = request_ttl_ms {
                let before = entry.queue.len();
                entry
                    .queue
                    .retain(|item| item.received_at.saturating_add(req_ttl) > now_ms);
                stats.removed_requests += before - entry.queue.len();
            }
        }

        for id in to_remove {
            guard.remove(&id);
            stats.removed_channels += 1;
        }

        Ok(stats)
    }
}
