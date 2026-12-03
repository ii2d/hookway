use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::Rng;
use rand::distributions::Alphanumeric;
use tokio::sync::Mutex;

use crate::config::{Config, RuntimeConfig};
use crate::relay::Relay;
use crate::storage::Storage;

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
    pub runtime: RuntimeConfig,
    pub rate_limiter: RateLimiter,
    pub relay: Relay,
}

impl AppState {
    pub fn try_new(config: Config, storage: Arc<dyn Storage>) -> Result<Self, String> {
        let runtime = config.validate()?;
        let rate_limiter = RateLimiter::new(config.rate_limit_per_minute);
        let relay = Relay::new(
            storage,
            config.max_queue_per_channel,
            Duration::from_secs(config.sync_reply_timeout_secs),
        );
        Ok(Self {
            config,
            runtime,
            rate_limiter,
            relay,
        })
    }

    pub fn new(config: Config, storage: Arc<dyn Storage>) -> Self {
        Self::try_new(config, storage).expect("invalid config")
    }
}

pub fn random_id(len: usize) -> String {
    rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(len)
        .map(char::from)
        .collect()
}
