use std::net::SocketAddr;
use std::sync::Arc;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use hookway::config::Config;
use hookway::state::AppState;
use hookway::{build_router, build_storage, spawn_cleanup_task};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("hookway=info")),
        )
        .init();

    let config = Config::parse();
    if config.token.is_none() && !is_loopback_bind(&config.bind) {
        tracing::warn!(
            "running without --token / TOKEN on {}; anyone who can reach this server can create and read tunnels",
            config.bind
        );
    }
    let storage = build_storage(&config)?;
    let state = Arc::new(AppState::try_new(config.clone(), storage)?);

    let _cleanup = spawn_cleanup_task(state.clone())?;

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(&config.bind).await?;
    tracing::info!("hookway listening on {}", listener.local_addr()?);

    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await?;

    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
}

fn is_loopback_bind(bind: &str) -> bool {
    bind.starts_with("127.0.0.1:")
        || bind.starts_with("[::1]:")
        || bind.starts_with("localhost:")
        || matches!(bind, "127.0.0.1" | "::1" | "localhost")
}
