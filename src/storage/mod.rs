pub mod memory;
pub mod sqlite;

use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use thiserror::Error;

use crate::models::{
    ChannelInfo, ChannelOptions, CleanupStats, NewWebhookRequest, WebhookRequest,
};

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("channel not found")]
    NotFound,
    #[error("channel has expired")]
    ChannelExpired,
    #[error("channel max_requests limit reached")]
    MaxRequestsReached,
    #[error("channel queue is full")]
    QueueFull,
    #[error("storage backend error: {0}")]
    Backend(String),
}

#[async_trait]
pub trait Storage: Send + Sync {
    async fn ensure_channel(
        &self,
        id: &str,
        opts: ChannelOptions,
    ) -> Result<ChannelInfo, StorageError>;

    async fn verify_channel(&self, id: &str) -> Result<ChannelInfo, StorageError>;

    async fn delete_channel(&self, id: &str) -> Result<(), StorageError>;

    async fn push_request(
        &self,
        channel_id: &str,
        req: NewWebhookRequest,
        max_queue: usize,
    ) -> Result<WebhookRequest, StorageError>;

    async fn fetch_pending(
        &self,
        channel_id: &str,
        after_seq: Option<u64>,
        limit: usize,
        auto_ack: bool,
    ) -> Result<Vec<WebhookRequest>, StorageError>;

    async fn ack(
        &self,
        channel_id: &str,
        seqs: Option<Vec<u64>>,
        up_to_seq: Option<u64>,
    ) -> Result<u64, StorageError>;

    async fn cleanup_expired(
        &self,
        now_ms: u64,
        request_ttl_ms: Option<u64>,
        channel_ttl_ms: Option<u64>,
    ) -> Result<CleanupStats, StorageError>;
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
