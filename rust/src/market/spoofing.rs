//! Этап 6: Anti-Spoofing — пометка уровней стакана как «спуфинг», если крупный объём на уровнях 4–6
//! исчез (Canceled) за < window_ms до подхода цены; такой объём не учитывается в расчёте давления.

use std::collections::VecDeque;

const MAX_ENTRIES: usize = 200;
const PRUNE_AGE_MS: u64 = 100;

fn price_key(p: f64) -> String {
    format!("{:.8}", p)
}

/// Трекер «поддельных» стенок: уровень помечен спуфингом, если на нём была отмена в последние window_ms мс.
#[derive(Clone, Debug, Default)]
pub struct SpoofingTracker {
    /// (is_bid, price_key, ts_ms)
    entries: VecDeque<(bool, String, u64)>,
    window_ms: u64,
}

impl SpoofingTracker {
    pub fn new(window_ms: u64) -> Self {
        Self {
            entries: VecDeque::with_capacity(MAX_ENTRIES.min(64)),
            window_ms: window_ms.max(1),
        }
    }

    /// Пометить уровень как спуфинг (отмена на уровнях 4–6 с объёмом >= min_volume).
    pub fn record(&mut self, is_bid: bool, price: f64, ts_ms: u64, now_ms: u64) {
        self.prune(now_ms);
        if self.entries.len() >= MAX_ENTRIES {
            let _ = self.entries.pop_front();
        }
        self.entries.push_back((is_bid, price_key(price), ts_ms));
    }

    /// Уровень считается спуфингом, если в последние window_ms на нём была отмена.
    #[inline]
    pub fn is_spoofed(&self, is_bid: bool, price: f64, now_ms: u64) -> bool {
        let key = price_key(price);
        self.entries.iter().any(|(b, k, ts)| {
            *b == is_bid && *k == key && now_ms.saturating_sub(*ts) < self.window_ms
        })
    }

    fn prune(&mut self, now_ms: u64) {
        while self
            .entries
            .front()
            .map(|(_, _, ts)| now_ms.saturating_sub(*ts) > self.window_ms + PRUNE_AGE_MS)
            .unwrap_or(false)
        {
            let _ = self.entries.pop_front();
        }
    }
}
