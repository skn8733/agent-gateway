use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy)]
pub struct IdentityRateLimit {
    bytes_per_second: u64,
    burst_bytes: u64,
}

impl IdentityRateLimit {
    pub fn new(bytes_per_second: u64, burst_bytes: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            bytes_per_second > 0,
            "rate_limit.identity_bytes_per_second must be greater than zero"
        );
        anyhow::ensure!(
            burst_bytes > 0,
            "rate_limit.identity_burst_bytes must be greater than zero"
        );
        Ok(Self {
            bytes_per_second,
            burst_bytes,
        })
    }

    #[must_use]
    pub fn bytes_per_second(self) -> u64 {
        self.bytes_per_second
    }

    #[must_use]
    pub fn burst_bytes(self) -> u64 {
        self.burst_bytes
    }
}

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

impl BucketState {
    fn new(limit: IdentityRateLimit) -> Self {
        Self {
            tokens: limit.burst_bytes() as f64,
            last_refill: Instant::now(),
        }
    }

    fn refill(&mut self, limit: IdentityRateLimit, now: Instant) {
        let elapsed_secs = now.duration_since(self.last_refill).as_secs_f64();
        if elapsed_secs <= 0.0 {
            return;
        }
        let refill = elapsed_secs * limit.bytes_per_second() as f64;
        self.tokens = (self.tokens + refill).min(limit.burst_bytes() as f64);
        self.last_refill = now;
    }
}

#[derive(Debug)]
pub struct IdentityRateLimiter {
    limit: IdentityRateLimit,
    buckets: Mutex<HashMap<String, BucketState>>,
}

impl IdentityRateLimiter {
    #[must_use]
    pub fn new(limit: IdentityRateLimit) -> Arc<Self> {
        Arc::new(Self {
            limit,
            buckets: Mutex::new(HashMap::new()),
        })
    }

    pub async fn consume(&self, identity: &str, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let needed = bytes as f64;

        loop {
            let wait = {
                let mut buckets = self.buckets.lock().await;
                let now = Instant::now();
                let bucket = buckets
                    .entry(identity.to_owned())
                    .or_insert_with(|| BucketState::new(self.limit));

                bucket.refill(self.limit, now);
                if bucket.tokens >= needed {
                    bucket.tokens -= needed;
                    None
                } else {
                    let deficit = needed - bucket.tokens;
                    let seconds = deficit / self.limit.bytes_per_second() as f64;
                    let wait = Duration::from_secs_f64(seconds.max(0.001));
                    bucket.last_refill = now;
                    Some(wait)
                }
            };

            match wait {
                None => return,
                Some(duration) => tokio::time::sleep(duration).await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn consume_waits_when_bucket_empty() {
        let limit = IdentityRateLimit::new(100, 100).unwrap();
        let limiter = IdentityRateLimiter::new(limit);

        limiter.consume("agent-alpha", 100).await;
        let start = Instant::now();
        limiter.consume("agent-alpha", 100).await;

        assert!(
            start.elapsed() >= Duration::from_millis(900),
            "second consume should wait for refill"
        );
    }

    #[tokio::test]
    async fn identities_are_isolated() {
        let limit = IdentityRateLimit::new(100, 100).unwrap();
        let limiter = IdentityRateLimiter::new(limit);

        limiter.consume("agent-alpha", 100).await;
        let start = Instant::now();
        limiter.consume("agent-beta", 100).await;

        assert!(
            start.elapsed() < Duration::from_millis(100),
            "different identities should not share token buckets"
        );
    }
}
