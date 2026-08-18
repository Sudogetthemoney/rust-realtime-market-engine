//! Sentinel 3.0 Phase 2: кэш ATR + SMA тренда по символам (обновляется ATR worker'ом вне горячего пути).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Clone, Debug, Default)]
pub struct AtrCacheEntry {
    pub atr: f64,
    pub sma_short: f64,
    pub sma_long: f64,
    /// Wall-clock ms (UNIX) последнего `update` / `update_with_sma`.
    pub updated_at_ms: u64,
}

pub struct AtrCache {
    data: Arc<RwLock<HashMap<String, AtrCacheEntry>>>,
}

impl AtrCache {
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    /// ATR по символу (обратная совместимость, без проверки возраста).
    pub fn get(&self, symbol: &str) -> Option<f64> {
        self.data
            .read()
            .ok()?
            .get(symbol)
            .map(|e| e.atr)
            .filter(|&a| a > 0.0)
    }

    /// ATR только если запись свежая. `max_age_ms == 0` — как [`Self::get`] (без проверки по времени).
    pub fn get_fresh(&self, symbol: &str, max_age_ms: u64) -> Option<f64> {
        if max_age_ms == 0 {
            return self.get(symbol);
        }
        let read = self.data.read().ok()?;
        let e = read.get(symbol)?;
        if e.atr <= 0.0 {
            return None;
        }
        if e.updated_at_ms == 0 {
            tracing::warn!(
                target: "alerts",
                "[ATR_STALE] {} no timestamp on entry — treating as stale (max_age_ms={})",
                symbol,
                max_age_ms
            );
            return None;
        }
        let age_ms = Self::now_ms().saturating_sub(e.updated_at_ms);
        if age_ms > max_age_ms {
            tracing::warn!(
                target: "alerts",
                "[ATR_STALE] {} age={}ms > max={}ms — ATR ignored for trade path (legacy sizing / R-ratio TP)",
                symbol,
                age_ms,
                max_age_ms
            );
            return None;
        }
        Some(e.atr)
    }

    /// Только ATR (как раньше).
    pub fn update(&self, symbol: &str, atr: f64) {
        if let Ok(mut map) = self.data.write() {
            let ts = Self::now_ms();
            let entry = map.entry(symbol.to_string()).or_default();
            entry.atr = atr;
            entry.updated_at_ms = ts;
        }
    }

    /// ATR + SMA для фильтра тренда (sma_short=5, sma_long=20).
    pub fn update_with_sma(&self, symbol: &str, atr: f64, sma_short: f64, sma_long: f64) {
        if let Ok(mut map) = self.data.write() {
            let ts = Self::now_ms();
            map.insert(
                symbol.to_string(),
                AtrCacheEntry {
                    atr,
                    sma_short,
                    sma_long,
                    updated_at_ms: ts,
                },
            );
        }
    }

    /// SMA короткая и длинная для тренд-фильтра. (0, 0) если нет данных.
    pub fn get_sma(&self, symbol: &str) -> Option<(f64, f64)> {
        self.data
            .read()
            .ok()?
            .get(symbol)
            .map(|e| (e.sma_short, e.sma_long))
            .filter(|(a, b)| *a > 0.0 && *b > 0.0)
    }
}

impl Default for AtrCache {
    fn default() -> Self {
        Self::new()
    }
}
