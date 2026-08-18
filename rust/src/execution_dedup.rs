//! P0-2: дедупликация `GatewayResult::Filled` при двойной доставке (REST verify + private WS execution).
//! Ключ: `order_id|cum_exec_qty` (нормализованная строка).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Дедуп исполнений по ключу (TTL + лимит размера; при переполнении — очистка).
pub struct FillEventDedup {
    entries: Mutex<HashMap<String, Instant>>,
    ttl: Duration,
    max_entries: usize,
}

impl FillEventDedup {
    pub fn new(ttl_ms: u64, max_entries: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl: Duration::from_millis(ttl_ms.max(1)),
            max_entries: max_entries.max(64).min(500_000),
        }
    }

    fn prune_locked(&self, m: &mut HashMap<String, Instant>, now: Instant) {
        m.retain(|_, t| now.duration_since(*t) < self.ttl);
        if m.len() >= self.max_entries {
            m.clear();
        }
    }

    /// Уже видели этот ключ в TTL (без вставки). Для WS: не «съедать» ключ до успешной доставки в strategy.
    pub fn is_seen(&self, key: &str) -> bool {
        if key.is_empty() {
            return false;
        }
        let now = Instant::now();
        let mut m = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        self.prune_locked(&mut m, now);
        m.contains_key(key)
    }

    /// Записать ключ после успешной доставки (согласованно с `fill_dedup_key`).
    pub fn mark_seen(&self, key: &str) {
        if key.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut m = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        self.prune_locked(&mut m, now);
        m.insert(key.to_string(), now);
    }

    /// `true` если такой ключ уже был в окне TTL (дубликат — не обрабатывать повторно).
    pub fn is_duplicate(&self, key: &str) -> bool {
        if key.is_empty() {
            return false;
        }
        let now = Instant::now();
        let mut m = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        self.prune_locked(&mut m, now);
        if m.contains_key(key) {
            return true;
        }
        m.insert(key.to_string(), now);
        false
    }
}

#[inline]
pub fn fill_dedup_key(order_id: &str, cum_exec_qty: f64) -> String {
    format!("{}|{:.8}", order_id, cum_exec_qty)
}
