//! A shared token bucket that caps how fast putsync pulls files from put.io,
//! across every download and every connection.

use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Bits in a megabit (decimal, as line speeds are quoted).
const BITS_PER_MEGABIT: f64 = 1_000_000.0;
const BITS_PER_BYTE: f64 = 8.0;
/// How long a burst at full speed the bucket can hold, in seconds.
const BURST_SECS: f64 = 1.0;

pub struct RateLimiter {
    /// Bytes per second.
    rate: f64,
    /// The most a burst may take at once, in bytes: `BURST_SECS` worth.
    burst: f64,
    state: Mutex<Bucket>,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

impl RateLimiter {
    /// A limiter for `mbps` megabits per second.
    pub fn from_mbps(mbps: f64) -> Option<Self> {
        if !(mbps.is_finite() && mbps > 0.0) {
            return None;
        }
        let rate = mbps * BITS_PER_MEGABIT / BITS_PER_BYTE;
        let burst = rate * BURST_SECS;
        Some(Self {
            rate,
            burst,
            state: Mutex::new(Bucket {
                tokens: burst,
                last: Instant::now(),
            }),
        })
    }

    /// Takes `n` bytes from the bucket, waiting as long as that costs. The
    /// bucket may go into debt, so a chunk larger than the burst still passes
    /// and the next caller waits for it instead.
    pub async fn acquire(&self, n: usize) {
        let wait = {
            let mut b = self.state.lock().await;
            let now = Instant::now();
            let refill = now.saturating_duration_since(b.last).as_secs_f64() * self.rate;
            b.tokens = (b.tokens + refill).min(self.burst);
            b.last = now;
            b.tokens -= n as f64;
            if b.tokens < 0.0 {
                Duration::from_secs_f64(-b.tokens / self.rate)
            } else {
                Duration::ZERO
            }
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_or_negative_means_no_limit() {
        assert!(RateLimiter::from_mbps(0.0).is_none());
        assert!(RateLimiter::from_mbps(-5.0).is_none());
        assert!(RateLimiter::from_mbps(f64::NAN).is_none());
    }

    #[actix_rt::test]
    async fn limits_throughput_to_the_rate() {
        // 8 Mbps = 1 MB/s. The first second is the burst; 1.5 MB more takes
        // about 1.5 s.
        let l = RateLimiter::from_mbps(8.0).unwrap();
        l.acquire(1_000_000).await;
        let start = Instant::now();
        for _ in 0..3 {
            l.acquire(500_000).await;
        }
        let took = start.elapsed().as_secs_f64();
        assert!(took > 1.3 && took < 2.0, "took {took}s");
    }
}
