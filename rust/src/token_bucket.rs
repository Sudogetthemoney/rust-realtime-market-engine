//! Token Bucket: предотвращение 429 при запросах к OKX.

use std::sync::Mutex;
use std::time::Instant;

pub struct TokenBucket {
    capacity: f64,
    refill_rate: f64,
    tokens: Mutex<(f64, Instant)>,
}

impl TokenBucket {
    pub fn new(capacity: u32, refill_per_sec: f64) -> Self {
        Self {
            capacity: capacity as f64,
            refill_rate: refill_per_sec,
            tokens: Mutex::new((capacity as f64, Instant::now())),
        }
    }

    /// Refill from elapsed time, then consume `n` tokens if available. Caller must hold `tokens` lock.
    fn refill_and_try_consume_inner(
        &self,
        state: &mut (f64, Instant),
        n: f64,
        now: Instant,
    ) -> bool {
        let (t, last) = *state;
        let elapsed = now.duration_since(last).as_secs_f64();
        let refilled = (t + elapsed * self.refill_rate).min(self.capacity);
        *state = (refilled, now);
        if refilled >= n {
            *state = (refilled - n, now);
            true
        } else {
            false
        }
    }

    pub fn consume(&self, n: u32) -> bool {
        let n = n as f64;
        let mut g = match self.tokens.lock() {
            Ok(g) => g,
            Err(_) => {
                tracing::warn!(
                    target: "token_bucket",
                    "[TOKEN_BUCKET_MUTEX_POISONED] component=state action=deny_consume function=consume policy=fail_closed"
                );
                return false;
            }
        };
        let now = Instant::now();
        self.refill_and_try_consume_inner(&mut *g, n, now)
    }

    /// Блокирует до появления хотя бы одного токена, затем забирает n.
    pub fn wait_and_consume(&self, n: u32) {
        let n = n as f64;
        loop {
            let now = Instant::now();
            let got = match self.tokens.lock() {
                Ok(mut g) => self.refill_and_try_consume_inner(&mut *g, n, now),
                Err(_) => {
                    tracing::warn!(
                        target: "token_bucket",
                        "[TOKEN_BUCKET_MUTEX_POISONED] component=state action=sleep_retry_lock function=wait_and_consume policy=fail_closed"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(50));
                    continue;
                }
            };
            if got {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}
