//! V3 limit order lifecycle: stable `setup_id`, one command per setup until gateway/setup clears.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fmt;

/// Stable id for a limit opportunity: symbol, side, impulse/breakout time, level, pullback zone.
#[must_use]
pub fn format_v3_setup_id(
    symbol: &str,
    direction_long: bool,
    breakout_ts_ms: u64,
    breakout_level_price: f64,
    zone_low: f64,
    zone_high: f64,
) -> String {
    let side = if direction_long { "L" } else { "S" };
    format!(
        "{}|{}|{}|{:.8}|{:.8}|{:.8}",
        symbol, side, breakout_ts_ms, breakout_level_price, zone_low, zone_high
    )
}

#[derive(Clone, Debug)]
pub struct V3LimitSetupCommit {
    pub setup_id: String,
    pub sent_at_ms: u64,
    pub order_link_id: String,
}

/// After `GatewayResult::Skipped` for V3: if `false`, keep strategy-local "sent for this setup" lock
/// so we do not hammer the gateway with identical post-only / no-oid rejects while the same pullback setup is alive.
#[inline]
pub fn v3_skip_reason_clears_setup_commit(reason: &str) -> bool {
    matches!(
        reason,
        "v3_ttl"
            | "v3_ttl_after_requote"
            | "v3_runaway"
            | "v3_spread"
            | "v3_zone_ran_away"
            | "v3_zone_broke"
            | "v3_zone_stale"
            | "v3_zone_spread"
            | "v3_requote_unsafe"
            | "v3_requote_no_improvement"
            | "v3_requote_ticker"
            | "maker timeout or cancelled"
    )
}

/// Minimal state machine for unit tests (mirrors strategy `v3_setup_commit` + risk backoff).
#[derive(Default)]
pub struct V3SetupSendGate {
    pub commit_setup_id: Option<String>,
    pub risk_backoff_until_ms: Option<u64>,
    pub n_cmd_sent: u32,
}

impl V3SetupSendGate {
    pub fn try_send(
        &mut self,
        now_ms: u64,
        setup_id: &str,
        _risk_backoff_ms: u64,
    ) -> Result<(), &'static str> {
        if self.risk_backoff_until_ms.is_some_and(|t| now_ms < t) {
            return Err("risk_backoff");
        }
        if self.commit_setup_id.as_deref() == Some(setup_id) {
            return Err("duplicate_setup");
        }
        self.commit_setup_id = Some(setup_id.to_string());
        self.n_cmd_sent = self.n_cmd_sent.saturating_add(1);
        Ok(())
    }

    pub fn on_gateway_skip(&mut self, reason: &str) {
        let sid = self.commit_setup_id.clone();
        let Some(s) = sid else {
            return;
        };
        if v3_skip_reason_clears_setup_commit(reason) {
            self.commit_setup_id = None;
        } else {
            self.commit_setup_id = Some(s);
        }
    }

    pub fn on_gateway_risk_error(&mut self, now_ms: u64, reason: &str, risk_backoff_ms: u64) {
        if reason.contains("max_exposure_usdt") {
            self.risk_backoff_until_ms = Some(now_ms.saturating_add(risk_backoff_ms));
        }
        self.commit_setup_id = None;
    }

    pub fn on_fill_or_setup_drop(&mut self) {
        self.commit_setup_id = None;
    }
}

// --- V3 pullback setup lifecycle (per symbol; survives orderbook ticks) -------------------------

/// High-level state for one active `setup_id` on a symbol (V3 limit pullback).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum V3PullbackSetupState {
    /// First observation of this `setup_id` for the symbol (same semantics as "Seen").
    New,
    CommandSent,
    LimitPlaced,
    RiskBackoff,
    GatewayRejected,
    ExpiredOrCancelled,
    Filled,
    Terminal,
}

impl fmt::Display for V3PullbackSetupState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            V3PullbackSetupState::New => write!(f, "New"),
            V3PullbackSetupState::CommandSent => write!(f, "CommandSent"),
            V3PullbackSetupState::LimitPlaced => write!(f, "LimitPlaced"),
            V3PullbackSetupState::RiskBackoff => write!(f, "RiskBackoff"),
            V3PullbackSetupState::GatewayRejected => write!(f, "GatewayRejected"),
            V3PullbackSetupState::ExpiredOrCancelled => write!(f, "ExpiredOrCancelled"),
            V3PullbackSetupState::Filled => write!(f, "Filled"),
            V3PullbackSetupState::Terminal => write!(f, "Terminal"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct V3PullbackLifecycleEntry {
    pub setup_id: String,
    pub state: V3PullbackSetupState,
    pub last_command_sent_ms: u64,
    pub backoff_until_ms: Option<u64>,
}

/// If `true`, caller must block another `MomentumV3LimitPullback` send for this `setup_id`.
#[must_use]
pub fn v3_pullback_blocks_resend(
    entry: &V3PullbackLifecycleEntry,
    setup_id: &str,
    now_ms: u64,
) -> Option<&'static str> {
    if entry.setup_id != setup_id {
        return None;
    }
    match entry.state {
        V3PullbackSetupState::RiskBackoff => {
            if let Some(until) = entry.backoff_until_ms {
                if now_ms < until {
                    return Some("risk_backoff_state");
                }
            }
            None
        }
        V3PullbackSetupState::CommandSent
        | V3PullbackSetupState::LimitPlaced
        | V3PullbackSetupState::Filled
        | V3PullbackSetupState::GatewayRejected
        | V3PullbackSetupState::ExpiredOrCancelled
        | V3PullbackSetupState::Terminal => Some("setup_state_blocks_resend"),
        V3PullbackSetupState::New => None,
    }
}

/// Map gateway skip reason to terminal lifecycle state when the setup should not retry.
#[must_use]
pub fn v3_gateway_skip_to_terminal_state(reason: &str) -> Option<V3PullbackSetupState> {
    if v3_skip_reason_clears_setup_commit(reason) {
        Some(V3PullbackSetupState::ExpiredOrCancelled)
    } else {
        None
    }
}

/// One lifecycle row per **symbol** (current V3 pullback `setup_id` + state).
#[inline]
pub fn v3_pullback_lifecycle_ensure_entry<'a>(
    map: &'a mut HashMap<String, V3PullbackLifecycleEntry>,
    symbol: &str,
    setup_id: &str,
    now_ms: u64,
) -> &'a mut V3PullbackLifecycleEntry {
    match map.entry(symbol.to_string()) {
        Entry::Vacant(e) => e.insert(V3PullbackLifecycleEntry {
            setup_id: setup_id.to_string(),
            state: V3PullbackSetupState::New,
            last_command_sent_ms: now_ms,
            backoff_until_ms: None,
        }),
        Entry::Occupied(mut o) => {
            if o.get().setup_id != setup_id {
                o.insert(V3PullbackLifecycleEntry {
                    setup_id: setup_id.to_string(),
                    state: V3PullbackSetupState::New,
                    last_command_sent_ms: now_ms,
                    backoff_until_ms: None,
                });
            }
            o.into_mut()
        }
    }
}

#[cfg(test)]
mod lifecycle_machine_tests {
    use super::*;

    fn entry(
        sid: &str,
        st: V3PullbackSetupState,
        sent: u64,
        backoff: Option<u64>,
    ) -> V3PullbackLifecycleEntry {
        V3PullbackLifecycleEntry {
            setup_id: sid.to_string(),
            state: st,
            last_command_sent_ms: sent,
            backoff_until_ms: backoff,
        }
    }

    #[test]
    fn same_setup_id_first_send_allowed() {
        let e = entry("A|L|1|1|0|2", V3PullbackSetupState::New, 0, None);
        assert!(v3_pullback_blocks_resend(&e, "A|L|1|1|0|2", 1000).is_none());
    }

    #[test]
    fn same_setup_id_second_tick_blocked_by_order_lock() {
        let e = entry("A|L|1|1|0|2", V3PullbackSetupState::CommandSent, 100, None);
        assert_eq!(
            v3_pullback_blocks_resend(&e, "A|L|1|1|0|2", 200),
            Some("setup_state_blocks_resend")
        );
    }

    #[test]
    fn same_setup_id_after_risk_reject_enters_backoff() {
        let mut g = V3SetupSendGate::default();
        g.on_gateway_risk_error(1000, "risk_gate:max_exposure_usdt", 300_000);
        assert!(g.risk_backoff_until_ms.is_some());
    }

    #[test]
    fn same_setup_id_during_backoff_does_not_send() {
        let e = entry(
            "A|L|1|1|0|2",
            V3PullbackSetupState::RiskBackoff,
            100,
            Some(5000),
        );
        assert_eq!(
            v3_pullback_blocks_resend(&e, "A|L|1|1|0|2", 4000),
            Some("risk_backoff_state")
        );
    }

    #[test]
    fn same_setup_id_after_backoff_allows_one_retry() {
        let e = entry(
            "A|L|1|1|0|2",
            V3PullbackSetupState::RiskBackoff,
            100,
            Some(5000),
        );
        assert!(v3_pullback_blocks_resend(&e, "A|L|1|1|0|2", 6000).is_none());
    }

    #[test]
    fn gateway_accept_moves_setup_to_limit_placed() {
        let mut e = entry("sid", V3PullbackSetupState::CommandSent, 10, None);
        e.state = V3PullbackSetupState::LimitPlaced;
        assert_eq!(
            v3_pullback_blocks_resend(&e, "sid", 20),
            Some("setup_state_blocks_resend")
        );
    }

    #[test]
    fn limit_placed_blocks_duplicate_send() {
        let e = entry("sid", V3PullbackSetupState::LimitPlaced, 10, None);
        assert!(v3_pullback_blocks_resend(&e, "sid", 20).is_some());
    }

    #[test]
    fn ttl_or_cancel_terminal_blocks_duplicate_send() {
        let e = entry("sid", V3PullbackSetupState::ExpiredOrCancelled, 10, None);
        assert_eq!(
            v3_pullback_blocks_resend(&e, "sid", 20),
            Some("setup_state_blocks_resend")
        );
    }

    #[test]
    fn new_setup_id_allows_new_send() {
        let e = entry("old_sid", V3PullbackSetupState::CommandSent, 10, None);
        assert!(v3_pullback_blocks_resend(&e, "new_sid", 20).is_none());
    }
}

// --- V3 INFO log rate limit (diagnostics only; does not affect order placement) ---------------

const V3_LIMIT_PRICE_LOG_MIN_INTERVAL_MS: u64 = 60_000;
const V3_LIMIT_PRICE_LOG_MIN_BPS_ABS: f64 = 0.5;

#[derive(Clone, Debug)]
pub struct V3LimitPriceDiagState {
    pub last_log_wall_ms: u64,
    pub last_logged_limit: f64,
    pub last_post_only_safe: bool,
}

impl Default for V3LimitPriceDiagState {
    fn default() -> Self {
        Self {
            last_log_wall_ms: 0,
            last_logged_limit: f64::NAN,
            last_post_only_safe: false,
        }
    }
}

/// Shared state for V3 orderbook INFO log sampling (one mutex per strategy shard).
#[derive(Debug, Default)]
pub struct V3OrderbookLogRateState {
    pub limit_price: HashMap<String, V3LimitPriceDiagState>,
    pub risk_backoff_skip: HashMap<String, u64>,
}

/// Returns `true` when caller should emit `[MOMENTUM_V3_LIMIT_PRICE]` at INFO.
#[must_use]
pub fn v3_limit_price_should_log_info(
    st: &mut V3LimitPriceDiagState,
    wall_ms: u64,
    limit_price: f64,
    tick_size: f64,
    mid: f64,
    post_only_safe: bool,
) -> bool {
    if !limit_price.is_finite() {
        return true;
    }
    let first = !st.last_logged_limit.is_finite();
    if first {
        st.last_log_wall_ms = wall_ms;
        st.last_logged_limit = limit_price;
        st.last_post_only_safe = post_only_safe;
        return true;
    }
    if post_only_safe != st.last_post_only_safe {
        st.last_log_wall_ms = wall_ms;
        st.last_logged_limit = limit_price;
        st.last_post_only_safe = post_only_safe;
        return true;
    }
    if wall_ms.saturating_sub(st.last_log_wall_ms) >= V3_LIMIT_PRICE_LOG_MIN_INTERVAL_MS {
        st.last_log_wall_ms = wall_ms;
        st.last_logged_limit = limit_price;
        st.last_post_only_safe = post_only_safe;
        return true;
    }
    if tick_size.is_finite() && tick_size > 0.0 {
        let dticks = (limit_price - st.last_logged_limit).abs() / tick_size;
        if dticks + f64::EPSILON >= 1.0 {
            st.last_log_wall_ms = wall_ms;
            st.last_logged_limit = limit_price;
            st.last_post_only_safe = post_only_safe;
            return true;
        }
    }
    if mid.is_finite() && mid > 0.0 {
        let bps = (limit_price - st.last_logged_limit).abs() / mid * 10_000.0;
        if bps >= V3_LIMIT_PRICE_LOG_MIN_BPS_ABS {
            st.last_log_wall_ms = wall_ms;
            st.last_logged_limit = limit_price;
            st.last_post_only_safe = post_only_safe;
            return true;
        }
    }
    false
}

const V3_RISK_BACKOFF_SKIP_LOG_MIN_INTERVAL_MS: u64 = 60_000;

/// Key: `symbol|setup_id|until_ms` — new backoff window ⇒ first log automatically.
#[must_use]
pub fn v3_risk_backoff_skip_log_key(symbol: &str, setup_id: &str, until_ms: u64) -> String {
    format!("{symbol}|{setup_id}|{until_ms}")
}

/// Returns `true` when caller should emit `[MOMENTUM_V3_RISK_BACKOFF_SKIP]` at INFO.
#[must_use]
pub fn v3_risk_backoff_skip_should_log_info(
    last_log_wall_ms: &mut u64,
    wall_ms: u64,
    _until_ms: u64,
    backoff_key_changed: bool,
) -> bool {
    if backoff_key_changed || *last_log_wall_ms == 0 {
        *last_log_wall_ms = wall_ms;
        return true;
    }
    if wall_ms.saturating_sub(*last_log_wall_ms) >= V3_RISK_BACKOFF_SKIP_LOG_MIN_INTERVAL_MS {
        *last_log_wall_ms = wall_ms;
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_id_stable_same_inputs() {
        let a = format_v3_setup_id("BTC/USDT:USDT", true, 1_700_000_000_000, 100.5, 99.0, 101.0);
        let b = format_v3_setup_id("BTC/USDT:USDT", true, 1_700_000_000_000, 100.5, 99.0, 101.0);
        assert_eq!(a, b);
    }

    #[test]
    fn setup_id_changes_side() {
        let long = format_v3_setup_id("ETH/USDT:USDT", true, 100, 50.0, 49.0, 51.0);
        let short = format_v3_setup_id("ETH/USDT:USDT", false, 100, 50.0, 49.0, 51.0);
        assert_ne!(long, short);
    }

    #[test]
    fn setup_id_changes_breakout_ts() {
        let a = format_v3_setup_id("X/USDT:USDT", true, 100, 1.0, 0.9, 1.1);
        let b = format_v3_setup_id("X/USDT:USDT", true, 200, 1.0, 0.9, 1.1);
        assert_ne!(a, b);
    }

    #[test]
    fn postonly_skip_keeps_commit() {
        assert!(!v3_skip_reason_clears_setup_commit("v3_postonly_reject"));
    }

    #[test]
    fn ttl_skip_clears_commit() {
        assert!(v3_skip_reason_clears_setup_commit("v3_ttl"));
    }

    #[test]
    fn gate_same_setup_100_ticks_one_send() {
        let sid = format_v3_setup_id("A/USDT:USDT", true, 1, 2.0, 1.9, 2.1);
        let mut g = V3SetupSendGate::default();
        for _ in 0..100 {
            let _ = g.try_send(0, &sid, 300_000);
        }
        assert_eq!(g.n_cmd_sent, 1);
    }

    #[test]
    fn gate_pending_lock_blocks_duplicate() {
        let sid = format_v3_setup_id("A/USDT:USDT", true, 1, 2.0, 1.9, 2.1);
        let mut g = V3SetupSendGate::default();
        assert!(g.try_send(0, &sid, 300_000).is_ok());
        assert_eq!(g.try_send(1, &sid, 300_000), Err("duplicate_setup"));
    }

    #[test]
    fn gate_risk_error_sets_backoff() {
        let sid = format_v3_setup_id("A/USDT:USDT", true, 1, 2.0, 1.9, 2.1);
        let mut g = V3SetupSendGate::default();
        assert!(g.try_send(0, &sid, 300_000).is_ok());
        g.on_gateway_risk_error(1000, "risk_gate: max_exposure_usdt", 300_000);
        assert_eq!(g.risk_backoff_until_ms, Some(301_000));
        assert_eq!(g.try_send(2000, &sid, 300_000), Err("risk_backoff"));
        assert_eq!(g.try_send(301_000, &sid, 300_000), Ok(()));
    }

    #[test]
    fn gate_new_setup_after_ttl_skip() {
        let sid1 = format_v3_setup_id("A/USDT:USDT", true, 1, 2.0, 1.9, 2.1);
        let sid2 = format_v3_setup_id("A/USDT:USDT", true, 2, 2.0, 1.9, 2.1);
        let mut g = V3SetupSendGate::default();
        assert!(g.try_send(0, &sid1, 300_000).is_ok());
        g.on_gateway_skip("v3_ttl");
        assert!(g.commit_setup_id.is_none());
        assert!(g.try_send(1, &sid2, 300_000).is_ok());
        assert_eq!(g.n_cmd_sent, 2);
    }

    #[test]
    fn gate_fill_clears_lock() {
        let sid = format_v3_setup_id("A/USDT:USDT", true, 1, 2.0, 1.9, 2.1);
        let mut g = V3SetupSendGate::default();
        assert!(g.try_send(0, &sid, 300_000).is_ok());
        g.on_fill_or_setup_drop();
        assert!(g.try_send(1, &sid, 300_000).is_ok());
        assert_eq!(g.n_cmd_sent, 2);
    }

    #[test]
    fn gate_postonly_skip_holds_commit_until_ttl() {
        let sid = format_v3_setup_id("A/USDT:USDT", true, 1, 2.0, 1.9, 2.1);
        let mut g = V3SetupSendGate::default();
        assert!(g.try_send(0, &sid, 300_000).is_ok());
        g.on_gateway_skip("v3_postonly_reject");
        assert_eq!(g.try_send(1, &sid, 300_000), Err("duplicate_setup"));
        g.on_gateway_skip("v3_ttl");
        assert!(g.try_send(2, &sid, 300_000).is_ok());
    }

    #[test]
    fn limit_price_log_first_then_suppress_within_60s() {
        let mut st = V3LimitPriceDiagState::default();
        let tick = 0.01;
        let mid = 100.0;
        assert!(v3_limit_price_should_log_info(
            &mut st, 1_000, 100.5, tick, mid, true
        ));
        for t in 2..100u64 {
            assert!(
                !v3_limit_price_should_log_info(&mut st, 1_000 + t, 100.5, tick, mid, true),
                "t={t}"
            );
        }
    }

    #[test]
    fn limit_price_log_after_60s_wall() {
        let mut st = V3LimitPriceDiagState::default();
        let tick = 0.01;
        let mid = 100.0;
        assert!(v3_limit_price_should_log_info(
            &mut st, 1_000, 100.5, tick, mid, true
        ));
        assert!(!v3_limit_price_should_log_info(
            &mut st,
            1_000 + 59_000,
            100.5,
            tick,
            mid,
            true
        ));
        assert!(v3_limit_price_should_log_info(
            &mut st,
            1_000 + 60_000,
            100.5,
            tick,
            mid,
            true
        ));
    }

    #[test]
    fn risk_backoff_skip_first_and_suppress_then_60s() {
        let mut last = 0_u64;
        assert!(v3_risk_backoff_skip_should_log_info(
            &mut last, 1000, 5000, true
        ));
        for w in 1001..2000 {
            assert!(!v3_risk_backoff_skip_should_log_info(
                &mut last, w, 5000, false
            ));
        }
        assert!(v3_risk_backoff_skip_should_log_info(
            &mut last,
            1000 + 60_000,
            5000,
            false
        ));
    }

    #[test]
    fn risk_backoff_skip_new_until_is_first_again() {
        let mut last = 0_u64;
        assert!(v3_risk_backoff_skip_should_log_info(
            &mut last, 100, 5000, true
        ));
        assert!(v3_risk_backoff_skip_should_log_info(
            &mut last, 101, 9000, true
        ));
    }
}
