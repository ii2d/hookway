pub mod config;
pub mod handlers;
pub mod models;
pub mod relay;
pub mod state;
pub mod storage;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::{any, get, post};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::config::Config;
use crate::state::AppState;
use crate::storage::memory::MemoryStorage;
use crate::storage::sqlite::SqliteStorage;
use crate::storage::{Storage, now_ms};

pub fn build_storage(config: &Config) -> Result<Arc<dyn Storage>, String> {
    let spec = config.storage.trim();
    if spec.eq_ignore_ascii_case("memory") {
        return Ok(Arc::new(MemoryStorage::new()));
    }
    if let Some(path) = spec
        .strip_prefix("sqlite://")
        .or_else(|| spec.strip_prefix("file:"))
    {
        let sqlite = SqliteStorage::open(path).map_err(|e| e.to_string())?;
        return Ok(Arc::new(sqlite));
    }
    Err(format!(
        "unsupported --storage '{}': use 'memory' or 'sqlite:///path/to/db'",
        spec
    ))
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(handlers::health))
        .route("/", get(handlers::root_handler))
        .route(
            "/{id}",
            get(handlers::channel_get_or_webhook)
                .post(handlers::webhook_root)
                .put(handlers::webhook_root)
                .patch(handlers::webhook_root)
                .delete(handlers::channel_delete_or_webhook),
        )
        .route("/{id}/ack", post(handlers::ack_handler))
        .route("/{id}/reply", post(handlers::reply_handler))
        .route("/{id}/{*subpath}", any(handlers::webhook_subpath))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

pub fn spawn_cleanup_task(state: Arc<AppState>) -> Result<tokio::task::JoinHandle<()>, String> {
    let request_ttl_ms = state
        .config
        .request_ttl_duration()?
        .map(|d| d.as_millis() as u64);
    let channel_ttl_ms = state
        .config
        .channel_ttl_duration()?
        .map(|d| d.as_millis() as u64);
    let interval = state.config.cleanup_interval_duration()?;
    let interval = if interval < Duration::from_secs(1) {
        Duration::from_secs(1)
    } else {
        interval
    };

    Ok(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            match state
                .relay
                .cleanup_expired(now_ms(), request_ttl_ms, channel_ttl_ms)
                .await
            {
                Ok(stats) => {
                    if stats.removed_requests > 0 || stats.removed_channels > 0 {
                        tracing::info!(
                            "cleanup: removed {} requests, {} channels",
                            stats.removed_requests,
                            stats.removed_channels
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!("cleanup error: {}", err);
                }
            }
        }
    }))
}
