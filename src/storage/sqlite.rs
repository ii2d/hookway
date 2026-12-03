use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, params};

use crate::models::{
    BodyEncoding, ChannelInfo, ChannelOptions, CleanupStats, NewWebhookRequest, WebhookRequest,
};
use crate::storage::{Storage, StorageError, now_ms};

pub struct SqliteStorage {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteStorage {
    pub fn open(path: &str) -> Result<Self, StorageError> {
        if let Some(parent) = Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| StorageError::Backend(format!("mkdir {}: {}", parent.display(), e)))?;
        }

        let conn = Connection::open(path)
            .map_err(|e| StorageError::Backend(format!("open sqlite {}: {}", path, e)))?;

        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS channels (
                id TEXT PRIMARY KEY,
                created_at INTEGER NOT NULL,
                last_seen_at INTEGER NOT NULL,
                expires_at INTEGER,
                max_requests INTEGER,
                total_received INTEGER NOT NULL DEFAULT 0,
                next_seq INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
                seq INTEGER NOT NULL,
                request_id TEXT NOT NULL,
                method TEXT NOT NULL,
                path TEXT NOT NULL,
                query TEXT,
                headers_json TEXT NOT NULL,
                body TEXT NOT NULL,
                body_encoding TEXT NOT NULL,
                received_at INTEGER NOT NULL,
                sync_reply INTEGER NOT NULL DEFAULT 0,
                UNIQUE(channel_id, seq)
            );

            CREATE INDEX IF NOT EXISTS idx_requests_channel_seq ON requests(channel_id, seq);
            CREATE INDEX IF NOT EXISTS idx_requests_received_at ON requests(received_at);
            "#,
        )
        .map_err(|e| StorageError::Backend(format!("init sqlite schema: {}", e)))?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    async fn with_conn<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(&mut Connection) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut guard = conn
                .lock()
                .map_err(|e| StorageError::Backend(e.to_string()))?;
            f(&mut guard)
        })
        .await
        .map_err(|e| StorageError::Backend(format!("sqlite task join: {}", e)))?
    }
}

fn map_db_err(err: rusqlite::Error) -> StorageError {
    StorageError::Backend(err.to_string())
}

fn check_channel_active(
    tx: &rusqlite::Transaction<'_>,
    channel_id: &str,
    now: i64,
) -> Result<(), StorageError> {
    let expires_at: Option<Option<i64>> = tx
        .query_row(
            "SELECT expires_at FROM channels WHERE id = ?1",
            params![channel_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_db_err)?;

    let Some(exp_opt) = expires_at else {
        return Err(StorageError::NotFound);
    };

    if let Some(exp) = exp_opt
        && exp <= now
    {
        tx.execute("DELETE FROM channels WHERE id = ?1", params![channel_id])
            .map_err(map_db_err)?;
        return Err(StorageError::ChannelExpired);
    }

    Ok(())
}

#[async_trait]
impl Storage for SqliteStorage {
    async fn ensure_channel(
        &self,
        id: &str,
        opts: ChannelOptions,
    ) -> Result<ChannelInfo, StorageError> {
        let id = id.to_string();
        let now = now_ms() as i64;
        self.with_conn(move |conn| {
            let existing: Option<(Option<i64>, Option<i64>, i64)> = conn
                .query_row(
                    "SELECT expires_at, max_requests, total_received FROM channels WHERE id = ?1",
                    params![id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(map_db_err)?;

            if let Some((expires_at, max_requests, total_received)) = existing {
                if let Some(exp) = expires_at
                    && exp <= now
                {
                    conn.execute("DELETE FROM channels WHERE id = ?1", params![id])
                        .map_err(map_db_err)?;
                    return Err(StorageError::ChannelExpired);
                }
                conn.execute(
                    "UPDATE channels SET last_seen_at = ?1 WHERE id = ?2",
                    params![now, id],
                )
                .map_err(map_db_err)?;

                return Ok(ChannelInfo {
                    id,
                    created: false,
                    total_received: total_received as u64,
                    max_requests: max_requests.map(|v| v as u64),
                    expires_at: expires_at.map(|v| v as u64),
                });
            }

            let expires_at = opts.ttl_ms.map(|ttl| now.saturating_add(ttl as i64));
            let max_req = opts.max_requests.map(|v| v as i64);

            conn.execute(
                "INSERT INTO channels (id, created_at, last_seen_at, expires_at, max_requests, total_received, next_seq)
                 VALUES (?1, ?2, ?2, ?3, ?4, 0, 1)",
                params![id, now, expires_at, max_req],
            )
            .map_err(map_db_err)?;

            Ok(ChannelInfo {
                id,
                created: true,
                total_received: 0,
                max_requests: opts.max_requests,
                expires_at: expires_at.map(|v| v as u64),
            })
        })
        .await
    }

    async fn verify_channel(&self, id: &str) -> Result<ChannelInfo, StorageError> {
        let id = id.to_string();
        let now = now_ms() as i64;
        self.with_conn(move |conn| {
            let existing: Option<(Option<i64>, Option<i64>, i64)> = conn
                .query_row(
                    "SELECT expires_at, max_requests, total_received FROM channels WHERE id = ?1",
                    params![id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(map_db_err)?;

            let (expires_at, max_requests, total_received) =
                existing.ok_or(StorageError::NotFound)?;

            if let Some(exp) = expires_at
                && exp <= now
            {
                conn.execute("DELETE FROM channels WHERE id = ?1", params![id])
                    .map_err(map_db_err)?;
                return Err(StorageError::ChannelExpired);
            }

            conn.execute(
                "UPDATE channels SET last_seen_at = ?1 WHERE id = ?2",
                params![now, id],
            )
            .map_err(map_db_err)?;

            Ok(ChannelInfo {
                id,
                created: false,
                total_received: total_received as u64,
                max_requests: max_requests.map(|v| v as u64),
                expires_at: expires_at.map(|v| v as u64),
            })
        })
        .await
    }

    async fn delete_channel(&self, id: &str) -> Result<(), StorageError> {
        let id = id.to_string();
        self.with_conn(move |conn| {
            let deleted = conn
                .execute("DELETE FROM channels WHERE id = ?1", params![id])
                .map_err(map_db_err)?;
            if deleted == 0 {
                return Err(StorageError::NotFound);
            }
            Ok(())
        })
        .await
    }

    async fn push_request(
        &self,
        channel_id: &str,
        req: NewWebhookRequest,
        max_queue: usize,
    ) -> Result<WebhookRequest, StorageError> {
        let channel_id = channel_id.to_string();
        let now = now_ms() as i64;
        self.with_conn(move |conn| {
            let tx = conn.transaction().map_err(map_db_err)?;

            let row: Option<(Option<i64>, Option<i64>, i64, i64)> = tx
                .query_row(
                    "SELECT expires_at, max_requests, total_received, next_seq FROM channels WHERE id = ?1",
                    params![channel_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
                .map_err(map_db_err)?;

            let (expires_at, max_requests, total_received, next_seq) =
                row.ok_or(StorageError::NotFound)?;

            if let Some(exp) = expires_at
                && exp <= now
            {
                tx.execute("DELETE FROM channels WHERE id = ?1", params![channel_id])
                    .map_err(map_db_err)?;
                tx.commit().map_err(map_db_err)?;
                return Err(StorageError::ChannelExpired);
            }
            if let Some(max_req) = max_requests
                && total_received >= max_req
            {
                return Err(StorageError::MaxRequestsReached);
            }

            let queue_len: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM requests WHERE channel_id = ?1",
                    params![channel_id],
                    |r| r.get(0),
                )
                .map_err(map_db_err)?;
            if queue_len as usize >= max_queue {
                return Err(StorageError::QueueFull);
            }

            let headers_json = serde_json::to_string(&req.headers)
                .map_err(|e| StorageError::Backend(e.to_string()))?;
            let encoding_str = match req.body_encoding {
                BodyEncoding::Utf8 => "utf8",
                BodyEncoding::Base64 => "base64",
            };

            tx.execute(
                "INSERT INTO requests (channel_id, seq, request_id, method, path, query, headers_json, body, body_encoding, received_at, sync_reply)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    channel_id,
                    next_seq,
                    req.request_id,
                    req.method,
                    req.path,
                    req.query,
                    headers_json,
                    req.body,
                    encoding_str,
                    req.received_at as i64,
                    if req.sync_reply { 1i64 } else { 0i64 },
                ],
            )
            .map_err(map_db_err)?;

            tx.execute(
                "UPDATE channels SET next_seq = next_seq + 1, total_received = total_received + 1, last_seen_at = ?1 WHERE id = ?2",
                params![now, channel_id],
            )
            .map_err(map_db_err)?;

            tx.commit().map_err(map_db_err)?;

            Ok(WebhookRequest {
                seq: next_seq as u64,
                request_id: req.request_id,
                channel_id,
                method: req.method,
                path: req.path,
                query: req.query,
                headers: req.headers,
                body: req.body,
                body_encoding: req.body_encoding,
                received_at: req.received_at,
                sync_reply: req.sync_reply,
            })
        })
        .await
    }

    async fn fetch_pending(
        &self,
        channel_id: &str,
        after_seq: Option<u64>,
        limit: usize,
        auto_ack: bool,
    ) -> Result<Vec<WebhookRequest>, StorageError> {
        let channel_id = channel_id.to_string();
        let now = now_ms() as i64;
        self.with_conn(move |conn| {
            let tx = conn.transaction().map_err(map_db_err)?;
            match check_channel_active(&tx, &channel_id, now) {
                Ok(()) => {}
                Err(StorageError::ChannelExpired) => {
                    tx.commit().map_err(map_db_err)?;
                    return Err(StorageError::ChannelExpired);
                }
                Err(e) => return Err(e),
            }

            let min_seq = after_seq.unwrap_or(0) as i64;

            let mut stmt = tx
                .prepare(
                    "SELECT seq, request_id, method, path, query, headers_json, body, body_encoding, received_at, sync_reply
                     FROM requests
                     WHERE channel_id = ?1 AND seq > ?2
                     ORDER BY seq ASC
                     LIMIT ?3",
                )
                .map_err(map_db_err)?;

            let rows = stmt
                .query_map(params![channel_id, min_seq, limit as i64], |r| {
                    let seq: i64 = r.get(0)?;
                    let request_id: String = r.get(1)?;
                    let method: String = r.get(2)?;
                    let path: String = r.get(3)?;
                    let query: Option<String> = r.get(4)?;
                    let headers_json: String = r.get(5)?;
                    let body: String = r.get(6)?;
                    let encoding_str: String = r.get(7)?;
                    let received_at: i64 = r.get(8)?;
                    let sync_reply: i64 = r.get(9)?;
                    Ok((
                        seq,
                        request_id,
                        method,
                        path,
                        query,
                        headers_json,
                        body,
                        encoding_str,
                        received_at,
                        sync_reply,
                    ))
                })
                .map_err(map_db_err)?;

            let mut results = Vec::new();
            for row in rows {
                let (
                    seq,
                    request_id,
                    method,
                    path,
                    query,
                    headers_json,
                    body,
                    encoding_str,
                    received_at,
                    sync_reply,
                ) = row.map_err(map_db_err)?;
                let headers: BTreeMap<String, String> =
                    serde_json::from_str(&headers_json).unwrap_or_default();
                let body_encoding = if encoding_str == "base64" {
                    BodyEncoding::Base64
                } else {
                    BodyEncoding::Utf8
                };
                results.push(WebhookRequest {
                    seq: seq as u64,
                    request_id,
                    channel_id: channel_id.clone(),
                    method,
                    path,
                    query,
                    headers,
                    body,
                    body_encoding,
                    received_at: received_at as u64,
                    sync_reply: sync_reply != 0,
                });
            }
            drop(stmt);

            if auto_ack && !results.is_empty() {
                let max_delivered = results.last().map(|r| r.seq as i64).unwrap_or(0);
                tx.execute(
                    "DELETE FROM requests WHERE channel_id = ?1 AND seq > ?2 AND seq <= ?3",
                    params![channel_id, min_seq, max_delivered],
                )
                .map_err(map_db_err)?;
            }

            tx.commit().map_err(map_db_err)?;
            Ok(results)
        })
        .await
    }

    async fn ack(
        &self,
        channel_id: &str,
        seqs: Option<Vec<u64>>,
        up_to_seq: Option<u64>,
    ) -> Result<u64, StorageError> {
        let channel_id = channel_id.to_string();
        let now = now_ms() as i64;
        self.with_conn(move |conn| {
            let tx = conn.transaction().map_err(map_db_err)?;
            match check_channel_active(&tx, &channel_id, now) {
                Ok(()) => {}
                Err(StorageError::ChannelExpired) => {
                    tx.commit().map_err(map_db_err)?;
                    return Err(StorageError::ChannelExpired);
                }
                Err(e) => return Err(e),
            }

            let removed = if let Some(list) = seqs {
                let mut total = 0usize;
                let mut stmt = tx
                    .prepare("DELETE FROM requests WHERE channel_id = ?1 AND seq = ?2")
                    .map_err(map_db_err)?;
                for seq in list {
                    total += stmt
                        .execute(params![channel_id, seq as i64])
                        .map_err(map_db_err)?;
                }
                total
            } else if let Some(max_seq) = up_to_seq {
                tx.execute(
                    "DELETE FROM requests WHERE channel_id = ?1 AND seq <= ?2",
                    params![channel_id, max_seq as i64],
                )
                .map_err(map_db_err)?
            } else {
                tx.execute(
                    "DELETE FROM requests WHERE channel_id = ?1",
                    params![channel_id],
                )
                .map_err(map_db_err)?
            };

            tx.commit().map_err(map_db_err)?;
            Ok(removed as u64)
        })
        .await
    }

    async fn cleanup_expired(
        &self,
        now_ms: u64,
        request_ttl_ms: Option<u64>,
        channel_ttl_ms: Option<u64>,
    ) -> Result<CleanupStats, StorageError> {
        let now = now_ms as i64;
        self.with_conn(move |conn| {
            let tx = conn.transaction().map_err(map_db_err)?;
            let mut stats = CleanupStats::default();

            let idle_cutoff = channel_ttl_ms.map(|ch_ttl| now.saturating_sub(ch_ttl as i64));

            // Count requests in channels that are about to be deleted so CleanupStats matches MemoryStorage.
            let cascaded_requests: i64 = if let Some(cutoff) = idle_cutoff {
                tx.query_row(
                    "SELECT COUNT(*) FROM requests WHERE channel_id IN (
                        SELECT id FROM channels WHERE (expires_at IS NOT NULL AND expires_at <= ?1) OR last_seen_at <= ?2
                    )",
                    params![now, cutoff],
                    |r| r.get(0),
                )
                .map_err(map_db_err)?
            } else {
                tx.query_row(
                    "SELECT COUNT(*) FROM requests WHERE channel_id IN (
                        SELECT id FROM channels WHERE expires_at IS NOT NULL AND expires_at <= ?1
                    )",
                    params![now],
                    |r| r.get(0),
                )
                .map_err(map_db_err)?
            };
            stats.removed_requests += cascaded_requests as usize;

            let n_ttl = tx
                .execute(
                    "DELETE FROM channels WHERE expires_at IS NOT NULL AND expires_at <= ?1",
                    params![now],
                )
                .map_err(map_db_err)?;
            stats.removed_channels += n_ttl;

            if let Some(cutoff) = idle_cutoff {
                let n_idle = tx
                    .execute(
                        "DELETE FROM channels WHERE last_seen_at <= ?1",
                        params![cutoff],
                    )
                    .map_err(map_db_err)?;
                stats.removed_channels += n_idle;
            }

            if let Some(req_ttl) = request_ttl_ms {
                let cutoff = now.saturating_sub(req_ttl as i64);
                let n = tx
                    .execute(
                        "DELETE FROM requests WHERE received_at <= ?1",
                        params![cutoff],
                    )
                    .map_err(map_db_err)?;
                stats.removed_requests += n;
            }

            tx.commit().map_err(map_db_err)?;
            Ok(stats)
        })
        .await
    }
}
