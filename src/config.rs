use std::time::Duration;

use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "hookway",
    version,
    about = "Minimalist public webhook relay for private scripts"
)]
pub struct Config {
    /// Address and port to listen on
    #[arg(long, env = "BIND", default_value = "0.0.0.0:8080")]
    pub bind: String,

    /// Public base URL (e.g. https://hook.example.com). Derived from Host header if omitted.
    #[arg(long, env = "BASE_URL")]
    pub base_url: Option<String>,

    /// Storage backend: "memory" or "sqlite:///path/to/hookway.db" (or "file:/path/to/hookway.db")
    #[arg(long, env = "STORAGE", default_value = "memory")]
    pub storage: String,

    /// Optional server token required to create and listen on tunnels (no token needed if omitted)
    #[arg(long, env = "TOKEN")]
    pub token: Option<String>,

    /// Retention duration for stored request data ("24h", "30m", "0s" or "never" to disable)
    #[arg(long, env = "REQUEST_TTL", default_value = "24h")]
    pub request_ttl: String,

    /// Optional idle/lifetime TTL for channels ("none" / "0s" = no expiry by default)
    #[arg(long, env = "CHANNEL_TTL", default_value = "none")]
    pub channel_ttl: String,

    /// Background cleanup sweep interval
    #[arg(long, env = "CLEANUP_INTERVAL", default_value = "60s")]
    pub cleanup_interval: String,

    /// Maximum queued requests per channel
    #[arg(long, env = "MAX_QUEUE_PER_CHANNEL", default_value_t = 100)]
    pub max_queue_per_channel: usize,

    /// Maximum incoming webhook body size in bytes
    #[arg(long, env = "MAX_BODY_BYTES", default_value_t = 1_048_576)]
    pub max_body_bytes: usize,

    /// Maximum long-poll wait in seconds (capped <= 55s for Cloudflare Tunnel compatibility)
    #[arg(long, env = "MAX_POLL_TIMEOUT_SECS", default_value_t = 55)]
    pub max_poll_timeout_secs: u64,

    /// SSE / WebSocket keepalive heartbeat interval in seconds
    #[arg(long, env = "HEARTBEAT_SECS", default_value_t = 25)]
    pub heartbeat_secs: u64,

    /// Timeout in seconds when waiting for POST /{id}/reply in sync mode
    #[arg(long, env = "SYNC_REPLY_TIMEOUT_SECS", default_value_t = 30)]
    pub sync_reply_timeout_secs: u64,

    /// Per-IP requests per minute rate limit (0 disables)
    #[arg(long, env = "RATE_LIMIT_PER_MINUTE", default_value_t = 120)]
    pub rate_limit_per_minute: u32,
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub request_ttl_ms: Option<u64>,
    pub channel_ttl_ms: Option<u64>,
    pub cleanup_interval: Duration,
}

impl Config {
    pub fn validate(&self) -> Result<RuntimeConfig, String> {
        let request_ttl_ms = self.request_ttl_duration()?.map(|d| d.as_millis() as u64);
        let channel_ttl_ms = self.channel_ttl_duration()?.map(|d| d.as_millis() as u64);
        let interval = self.cleanup_interval_duration()?;
        let cleanup_interval = if interval < Duration::from_secs(1) {
            Duration::from_secs(1)
        } else {
            interval
        };
        Ok(RuntimeConfig {
            request_ttl_ms,
            channel_ttl_ms,
            cleanup_interval,
        })
    }

    pub fn request_ttl_duration(&self) -> Result<Option<Duration>, String> {
        parse_optional_duration(&self.request_ttl)
    }

    pub fn channel_ttl_duration(&self) -> Result<Option<Duration>, String> {
        parse_optional_duration(&self.channel_ttl)
    }

    pub fn cleanup_interval_duration(&self) -> Result<Duration, String> {
        humantime::parse_duration(&self.cleanup_interval).map_err(|e| {
            format!(
                "invalid CLEANUP_INTERVAL '{}': {}",
                self.cleanup_interval, e
            )
        })
    }
}

pub fn parse_optional_duration(raw: &str) -> Result<Option<Duration>, String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "none" || trimmed == "never" || trimmed == "0" {
        return Ok(None);
    }
    let d = humantime::parse_duration(&trimmed)
        .map_err(|e| format!("invalid duration '{}': {}", raw, e))?;
    if d.is_zero() { Ok(None) } else { Ok(Some(d)) }
}
