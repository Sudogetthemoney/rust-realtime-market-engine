//! TP→protection idempotency (V3.1).
//!
//! A TP execution (keyed by open_order_id+leg, with execId as secondary) must arm
//! protection processing **exactly once**, even if WS and REST recovery both deliver
//! the fill with different synthetic orderIds.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

#[derive(Debug, Default)]
pub struct ProtectionOnceGuard {
    seen: Mutex<HashSet<String>>,
}

impl ProtectionOnceGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Legacy key (execId preferred). Prefer [`Self::tp0_key`] for BE arming.
    pub fn key(exec_id: &str, order_id: &str, leg: u8) -> String {
        if !exec_id.is_empty() {
            format!("exec:{exec_id}")
        } else {
            format!("oid:{order_id}:leg:{leg}")
        }
    }

    /// Position-scoped TP0 protection key — WS execId and REST `tp0_recov` share this.
    pub fn tp0_key(symbol: &str, open_order_id: &str, leg: u8) -> String {
        format!("tp0:{symbol}:{open_order_id}:leg:{leg}")
    }

    /// Returns true only on the first observation of this key.
    pub fn try_claim(&self, key: &str) -> bool {
        let mut g = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        g.insert(key.to_string())
    }

    /// Non-mutating probe: true if key was already claimed (WS processed).
    pub fn already_seen(&self, key: &str) -> bool {
        let g = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        g.contains(key)
    }
}

/// Process-wide guard so WS + REST recovery cannot double-arm TP0 protection.
pub fn global_protection_once() -> &'static ProtectionOnceGuard {
    static G: OnceLock<ProtectionOnceGuard> = OnceLock::new();
    G.get_or_init(ProtectionOnceGuard::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tp_execution_triggers_protection_exactly_once() {
        let g = ProtectionOnceGuard::new();
        let k = ProtectionOnceGuard::key("e1", "o1", 0);
        assert!(g.try_claim(&k));
        assert!(!g.try_claim(&k));
    }

    #[test]
    fn duplicate_ws_and_rest_no_duplicate_protection() {
        let g = ProtectionOnceGuard::new();
        // Same open entry → same tp0 key regardless of WS vs REST orderId.
        let ws = ProtectionOnceGuard::tp0_key("ADA/USDT:USDT", "entry-oid", 0);
        let rest = ProtectionOnceGuard::tp0_key("ADA/USDT:USDT", "entry-oid", 0);
        assert!(g.try_claim(&ws));
        assert!(!g.try_claim(&rest));
    }

    #[test]
    fn legacy_exec_keys_alone_do_not_bridge_ws_rest() {
        // Documents the overnight bug: exec vs tp0_recov oid keys diverge.
        let g = ProtectionOnceGuard::new();
        let ws = ProtectionOnceGuard::key("real-exec", "tp-oid", 0);
        let rest = ProtectionOnceGuard::key("", "tp0_recov", 0);
        assert!(g.try_claim(&ws));
        assert!(
            g.try_claim(&rest),
            "legacy keys do not collide — must use tp0_key"
        );
    }
}
