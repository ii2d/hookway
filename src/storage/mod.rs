pub mod memory;
pub mod sqlite;

use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use thiserror::Error;

use crate::models::{ChannelInfo, ChannelOptions, CleanupStats, NewWebhookRequest, WebhookRequest};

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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use tempfile::NamedTempFile;

    use super::*;
    use crate::models::BodyEncoding;
    use crate::storage::memory::MemoryStorage;
    use crate::storage::sqlite::SqliteStorage;

    fn sample_req(request_id: &str, received_at: u64) -> NewWebhookRequest {
        NewWebhookRequest {
            request_id: request_id.to_string(),
            method: "POST".to_string(),
            path: "/hook".to_string(),
            query: None,
            headers: BTreeMap::new(),
            body: "payload".to_string(),
            body_encoding: BodyEncoding::Utf8,
            received_at,
            sync_reply: false,
        }
    }

    async fn run_storage_contract_suite(storage: Arc<dyn Storage>) {
        // 1. Missing channel errors across all operations
        assert!(matches!(
            storage.verify_channel("missing").await,
            Err(StorageError::NotFound)
        ));
        assert!(matches!(
            storage.delete_channel("missing").await,
            Err(StorageError::NotFound)
        ));
        assert!(matches!(
            storage.fetch_pending("missing", None, 10, false).await,
            Err(StorageError::NotFound)
        ));
        assert!(matches!(
            storage.ack("missing", None, None).await,
            Err(StorageError::NotFound)
        ));
        assert!(matches!(
            storage
                .push_request("missing", sample_req("r0", now_ms()), 10)
                .await,
            Err(StorageError::NotFound)
        ));

        // 2. Create channel, push up to queue limit, and enforce MaxRequestsReached
        let info = storage
            .ensure_channel(
                "ch1",
                ChannelOptions {
                    max_requests: Some(3),
                    ttl_ms: None,
                },
            )
            .await
            .unwrap();
        assert!(info.created);

        let now = now_ms();
        let r1 = storage
            .push_request("ch1", sample_req("r1", now), 2)
            .await
            .unwrap();
        let r2 = storage
            .push_request("ch1", sample_req("r2", now), 2)
            .await
            .unwrap();
        assert_eq!(r1.seq, 1);
        assert_eq!(r2.seq, 2);

        // QueueFull when max_queue=2
        assert!(matches!(
            storage
                .push_request("ch1", sample_req("r3", now), 2)
                .await,
            Err(StorageError::QueueFull)
        ));

        // Fetch without auto_ack, then manual ack
        let pending = storage
            .fetch_pending("ch1", None, 10, false)
            .await
            .unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(
            storage.ack("ch1", Some(vec![1]), None).await.unwrap(),
            1
        );
        let pending = storage
            .fetch_pending("ch1", Some(1), 10, true)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].seq, 2);

        // Now queue is empty; push 3rd request (total_received reaches 3)
        storage
            .push_request("ch1", sample_req("r3", now), 2)
            .await
            .unwrap();
        assert!(matches!(
            storage
                .push_request("ch1", sample_req("r4", now), 2)
                .await,
            Err(StorageError::MaxRequestsReached)
        ));

        // 3. Cleanup counts cascaded requests when an expired channel is removed
        storage
            .ensure_channel(
                "ch_exp",
                ChannelOptions {
                    max_requests: None,
                    ttl_ms: Some(1_000),
                },
            )
            .await
            .unwrap();
        storage
            .push_request("ch_exp", sample_req("e1", now), 10)
            .await
            .unwrap();
        storage
            .push_request("ch_exp", sample_req("e2", now), 10)
            .await
            .unwrap();

        let stats = storage
            .cleanup_expired(now + 5_000, None, None)
            .await
            .unwrap();
        assert_eq!(stats.removed_channels, 1);
        assert_eq!(stats.removed_requests, 2);
        assert!(matches!(
            storage.fetch_pending("ch_exp", None, 10, false).await,
            Err(StorageError::NotFound)
        ));
    }

    #[tokio::test]
    async fn memory_storage_satisfies_contract() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        run_storage_contract_suite(storage).await;
    }

    #[tokio::test]
    async fn sqlite_storage_satisfies_contract() {
        let tmp = NamedTempFile::new().unwrap();
        let storage: Arc<dyn Storage> =
            Arc::new(SqliteStorage::open(tmp.path().to_str().unwrap()).unwrap());
        run_storage_contract_suite(storage).await;
    }
}
