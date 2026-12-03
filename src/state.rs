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
        self.check_at(ip, Instant::now()).await
    }

    pub async fn check_at(&self, ip: IpAddr, now: Instant) -> bool {
        if self.limit_per_minute == 0 {
            return true;
        }
        let window = Duration::from_secs(60);
        let mut guard = self.hits.lock().await;

        if guard.len() >= 1024 {
            guard.retain(|_, q| {
                while let Some(&front) = q.front() {
                    if now.duration_since(front) > window {
                        q.pop_front();
                    } else {
                        break;
                    }
                }
                !q.is_empty()
            });
        }

        let queue = guard.entry(ip).or_default();
        while let Some(&front) = queue.front() {
            if now.duration_since(front) > window {
                queue.pop_front();
            } else {
                break;
            }
        }
        if queue.len() >= self.limit_per_minute as usize {
            if queue.is_empty() {
                guard.remove(&ip);
            }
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

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    #[tokio::test]
    async fn rate_limiter_zero_allows_all() {
        let rl = RateLimiter::new(0);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let now = Instant::now();
        for _ in 0..10 {
            assert!(rl.check_at(ip, now).await);
        }
    }

    #[tokio::test]
    async fn rate_limiter_enforces_sliding_window() {
        let rl = RateLimiter::new(2);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));
        let t0 = Instant::now();

        assert!(rl.check_at(ip, t0).await);
        assert!(rl.check_at(ip, t0 + Duration::from_secs(10)).await);
        assert!(!rl.check_at(ip, t0 + Duration::from_secs(20)).await);

        // Still inside 60s window for t0
        assert!(!rl.check_at(ip, t0 + Duration::from_secs(60)).await);
        // Past 60s window for t0
        assert!(rl.check_at(ip, t0 + Duration::from_secs(61)).await);
    }

    #[tokio::test]
    async fn rate_limiter_evicts_expired_ip_buckets() {
        let rl = RateLimiter::new(5);
        let t0 = Instant::now();

        for i in 0..1050u32 {
            let ip = IpAddr::V4(Ipv4Addr::from(i + 1));
            assert!(rl.check_at(ip, t0).await);
        }

        // Advance past window and trigger pruning on next check
        let t1 = t0 + Duration::from_secs(65);
        let fresh = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
        assert!(rl.check_at(fresh, t1).await);

        let guard = rl.hits.lock().await;
        assert_eq!(guard.len(), 1);
        assert!(guard.contains_key(&fresh));
    }
}
