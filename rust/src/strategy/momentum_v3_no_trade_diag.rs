//! 5-minute aggregate `[MOMENTUM_V3_NO_TRADE_DIAG]` — one line, no per-tick spam.
//! Counters use atomics; threads increment only (no execution-path changes).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use crate::config::Config;
use crate::strategy::momentum_v3::{
    MomentumV3EntryFunnelCounters, MomentumV3PreentryCounters, V3PassiveUnsafeReason,
};

#[derive(Debug)]
pub struct V3NoTradeDiagInner {
    pub bybit_ws_alive: AtomicBool,
    pub binance_ws_alive: AtomicBool,
    pub orderbook_updates: AtomicU64,
    pub ticker_updates: AtomicU64,
    pub trade_updates: AtomicU64,
    pub v3_entry_candidates: AtomicU64,
    pub limit_price_attempts: AtomicU64,
    pub postonly_safe_count: AtomicU64,
    pub postonly_unsafe_count: AtomicU64,
    pub block_v3_disabled: AtomicU64,
    pub block_symbol_not_enabled: AtomicU64,
    pub block_no_orderbook: AtomicU64,
    pub block_no_breakout: AtomicU64,
    pub block_no_pullback: AtomicU64,
    pub block_breakout_source_empty: AtomicU64,
    pub block_not_postonly_safe: AtomicU64,
    pub block_spread_too_wide: AtomicU64,
    pub block_zone_invalid: AtomicU64,
    pub block_runaway: AtomicU64,
    pub block_ttl: AtomicU64,
    pub block_risk_gate: AtomicU64,
    pub block_position_exists: AtomicU64,
    pub block_pending_order_exists: AtomicU64,
    pub block_gateway_reject: AtomicU64,
}

impl Default for V3NoTradeDiagInner {
    fn default() -> Self {
        Self {
            bybit_ws_alive: AtomicBool::new(false),
            binance_ws_alive: AtomicBool::new(false),
            orderbook_updates: AtomicU64::new(0),
            ticker_updates: AtomicU64::new(0),
            trade_updates: AtomicU64::new(0),
            v3_entry_candidates: AtomicU64::new(0),
            limit_price_attempts: AtomicU64::new(0),
            postonly_safe_count: AtomicU64::new(0),
            postonly_unsafe_count: AtomicU64::new(0),
            block_v3_disabled: AtomicU64::new(0),
            block_symbol_not_enabled: AtomicU64::new(0),
            block_no_orderbook: AtomicU64::new(0),
            block_no_breakout: AtomicU64::new(0),
            block_no_pullback: AtomicU64::new(0),
            block_breakout_source_empty: AtomicU64::new(0),
            block_not_postonly_safe: AtomicU64::new(0),
            block_spread_too_wide: AtomicU64::new(0),
            block_zone_invalid: AtomicU64::new(0),
            block_runaway: AtomicU64::new(0),
            block_ttl: AtomicU64::new(0),
            block_risk_gate: AtomicU64::new(0),
            block_position_exists: AtomicU64::new(0),
            block_pending_order_exists: AtomicU64::new(0),
            block_gateway_reject: AtomicU64::new(0),
        }
    }
}

#[derive(Clone, Default, Debug)]
pub struct V3NoTradeDiag {
    pub inner: Arc<V3NoTradeDiagInner>,
    /// Total TRADING_SYMBOLS count (process-wide), not per-shard.
    pub symbols_total: usize,
}

impl V3NoTradeDiag {
    pub fn new(symbols_total: usize) -> Self {
        Self {
            inner: Arc::new(V3NoTradeDiagInner::default()),
            symbols_total,
        }
    }

    #[inline]
    pub fn note_passive_skip_reason(&self, r: &V3PassiveUnsafeReason) {
        match r {
            V3PassiveUnsafeReason::InvalidBook => {
                self.inner
                    .block_no_orderbook
                    .fetch_add(1, Ordering::Relaxed);
            }
            V3PassiveUnsafeReason::ZoneBounds
            | V3PassiveUnsafeReason::OutsideZoneAfterPostOnlyBound => {
                self.inner
                    .block_zone_invalid
                    .fetch_add(1, Ordering::Relaxed);
            }
            V3PassiveUnsafeReason::PostOnlyCross => {
                self.inner
                    .block_not_postonly_safe
                    .fetch_add(1, Ordering::Relaxed);
            }
            V3PassiveUnsafeReason::LimitPriceNan => {
                self.inner
                    .block_not_postonly_safe
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[inline]
pub fn funnel_counters_since(
    prev: &MomentumV3EntryFunnelCounters,
    cur: &MomentumV3EntryFunnelCounters,
) -> MomentumV3EntryFunnelCounters {
    MomentumV3EntryFunnelCounters {
        breakout_detected: cur.breakout_detected.saturating_sub(prev.breakout_detected),
        pullback_seen: cur.pullback_seen.saturating_sub(prev.pullback_seen),
        limit_place_attempt: cur
            .limit_place_attempt
            .saturating_sub(prev.limit_place_attempt),
        limit_post_only_reject: cur
            .limit_post_only_reject
            .saturating_sub(prev.limit_post_only_reject),
        limit_placed: cur.limit_placed.saturating_sub(prev.limit_placed),
        limit_cancelled_ttl: cur
            .limit_cancelled_ttl
            .saturating_sub(prev.limit_cancelled_ttl),
        limit_cancelled_runaway: cur
            .limit_cancelled_runaway
            .saturating_sub(prev.limit_cancelled_runaway),
        limit_cancelled_spread: cur
            .limit_cancelled_spread
            .saturating_sub(prev.limit_cancelled_spread),
        limit_partial_fill: cur
            .limit_partial_fill
            .saturating_sub(prev.limit_partial_fill),
        limit_full_fill: cur.limit_full_fill.saturating_sub(prev.limit_full_fill),
        limit_full_fill_after_requote: cur
            .limit_full_fill_after_requote
            .saturating_sub(prev.limit_full_fill_after_requote),
        no_fill_after_requote_arm: cur
            .no_fill_after_requote_arm
            .saturating_sub(prev.no_fill_after_requote_arm),
        requote_requested: cur.requote_requested.saturating_sub(prev.requote_requested),
        requote_accepted: cur.requote_accepted.saturating_sub(prev.requote_accepted),
        requote_rejected: cur.requote_rejected.saturating_sub(prev.requote_rejected),
        zone_invalidated: cur.zone_invalidated.saturating_sub(prev.zone_invalidated),
        missed_winner: cur.missed_winner.saturating_sub(prev.missed_winner),
        good_skip_loser: cur.good_skip_loser.saturating_sub(prev.good_skip_loser),
        neutral_shadow: cur.neutral_shadow.saturating_sub(prev.neutral_shadow),
        inconclusive_shadow: cur
            .inconclusive_shadow
            .saturating_sub(prev.inconclusive_shadow),
        sum_wait_ms: cur.sum_wait_ms.saturating_sub(prev.sum_wait_ms),
        n_wait_samples: cur.n_wait_samples.saturating_sub(prev.n_wait_samples),
        sum_entry_improvement_bps: cur.sum_entry_improvement_bps - prev.sum_entry_improvement_bps,
        n_improvement_samples: cur
            .n_improvement_samples
            .saturating_sub(prev.n_improvement_samples),
        sum_queue_wait_ms: cur.sum_queue_wait_ms.saturating_sub(prev.sum_queue_wait_ms),
        n_queue_wait_samples: cur
            .n_queue_wait_samples
            .saturating_sub(prev.n_queue_wait_samples),
    }
}

#[inline]
pub fn preentry_counters_since(
    prev: &MomentumV3PreentryCounters,
    cur: &MomentumV3PreentryCounters,
) -> MomentumV3PreentryCounters {
    MomentumV3PreentryCounters {
        tick_seen: cur.tick_seen.saturating_sub(prev.tick_seen),
        symbol_allowed: cur.symbol_allowed.saturating_sub(prev.symbol_allowed),
        market_ready: cur.market_ready.saturating_sub(prev.market_ready),
        not_emergency_only: cur
            .not_emergency_only
            .saturating_sub(prev.not_emergency_only),
        feed_fresh: cur.feed_fresh.saturating_sub(prev.feed_fresh),
        atr_ready: cur.atr_ready.saturating_sub(prev.atr_ready),
        spread_ok: cur.spread_ok.saturating_sub(prev.spread_ok),
        breakout_eval_called: cur
            .breakout_eval_called
            .saturating_sub(prev.breakout_eval_called),
        breakout_candidate: cur
            .breakout_candidate
            .saturating_sub(prev.breakout_candidate),
        breakout_rejected: cur.breakout_rejected.saturating_sub(prev.breakout_rejected),
        pullback_fsm_active: cur
            .pullback_fsm_active
            .saturating_sub(prev.pullback_fsm_active),
        pullback_waiting: cur.pullback_waiting.saturating_sub(prev.pullback_waiting),
        pullback_ready: cur.pullback_ready.saturating_sub(prev.pullback_ready),
        reject_stale: cur.reject_stale.saturating_sub(prev.reject_stale),
        reject_emergency_only: cur
            .reject_emergency_only
            .saturating_sub(prev.reject_emergency_only),
        reject_no_atr: cur.reject_no_atr.saturating_sub(prev.reject_no_atr),
        reject_spread: cur.reject_spread.saturating_sub(prev.reject_spread),
        reject_volume: cur.reject_volume.saturating_sub(prev.reject_volume),
        reject_obi: cur.reject_obi.saturating_sub(prev.reject_obi),
        reject_no_breakout: cur
            .reject_no_breakout
            .saturating_sub(prev.reject_no_breakout),
        reject_pullback_not_ready: cur
            .reject_pullback_not_ready
            .saturating_sub(prev.reject_pullback_not_ready),
        reject_cooldown: cur.reject_cooldown.saturating_sub(prev.reject_cooldown),
        reject_other: cur.reject_other.saturating_sub(prev.reject_other),
        pullback_created_5m: cur
            .pullback_created_5m
            .saturating_sub(prev.pullback_created_5m),
        pullback_ready_evt_5m: cur
            .pullback_ready_evt_5m
            .saturating_sub(prev.pullback_ready_evt_5m),
        pullback_expired_5m: cur
            .pullback_expired_5m
            .saturating_sub(prev.pullback_expired_5m),
        pullback_cancelled_5m: cur
            .pullback_cancelled_5m
            .saturating_sub(prev.pullback_cancelled_5m),
        pullback_reject_zone_not_touched_5m: cur
            .pullback_reject_zone_not_touched_5m
            .saturating_sub(prev.pullback_reject_zone_not_touched_5m),
        pullback_reject_wrong_side_5m: cur
            .pullback_reject_wrong_side_5m
            .saturating_sub(prev.pullback_reject_wrong_side_5m),
        pullback_reject_ttl_5m: cur
            .pullback_reject_ttl_5m
            .saturating_sub(prev.pullback_reject_ttl_5m),
        pullback_reject_runaway_5m: cur
            .pullback_reject_runaway_5m
            .saturating_sub(prev.pullback_reject_runaway_5m),
        pullback_reject_spread_5m: cur
            .pullback_reject_spread_5m
            .saturating_sub(prev.pullback_reject_spread_5m),
        pullback_reject_no_orderbook_5m: cur
            .pullback_reject_no_orderbook_5m
            .saturating_sub(prev.pullback_reject_no_orderbook_5m),
        pullback_reject_symbol_mismatch_5m: cur
            .pullback_reject_symbol_mismatch_5m
            .saturating_sub(prev.pullback_reject_symbol_mismatch_5m),
        pullback_reject_state_overwrite_5m: cur
            .pullback_reject_state_overwrite_5m
            .saturating_sub(prev.pullback_reject_state_overwrite_5m),
        pullback_reject_unknown_5m: cur
            .pullback_reject_unknown_5m
            .saturating_sub(prev.pullback_reject_unknown_5m),
        pullback_fsm_ready_tick_5m: cur
            .pullback_fsm_ready_tick_5m
            .saturating_sub(prev.pullback_fsm_ready_tick_5m),
        limit_block_no_ready_5m: cur
            .limit_block_no_ready_5m
            .saturating_sub(prev.limit_block_no_ready_5m),
        limit_block_no_price_5m: cur
            .limit_block_no_price_5m
            .saturating_sub(prev.limit_block_no_price_5m),
        limit_block_waiting_5m: cur
            .limit_block_waiting_5m
            .saturating_sub(prev.limit_block_waiting_5m),
        limit_block_expired_5m: cur
            .limit_block_expired_5m
            .saturating_sub(prev.limit_block_expired_5m),
        limit_block_failed_5m: cur
            .limit_block_failed_5m
            .saturating_sub(prev.limit_block_failed_5m),
        limit_block_no_state_5m: cur
            .limit_block_no_state_5m
            .saturating_sub(prev.limit_block_no_state_5m),
        limit_block_unknown_5m: cur
            .limit_block_unknown_5m
            .saturating_sub(prev.limit_block_unknown_5m),
        shadow_runtime_gap_5m: cur
            .shadow_runtime_gap_5m
            .saturating_sub(prev.shadow_runtime_gap_5m),
        ready_to_limit_seen_5m: cur
            .ready_to_limit_seen_5m
            .saturating_sub(prev.ready_to_limit_seen_5m),
        ready_to_limit_attempt_5m: cur
            .ready_to_limit_attempt_5m
            .saturating_sub(prev.ready_to_limit_attempt_5m),
        ready_to_limit_block_m2_gate_5m: cur
            .ready_to_limit_block_m2_gate_5m
            .saturating_sub(prev.ready_to_limit_block_m2_gate_5m),
        ready_to_limit_block_v3_disabled_5m: cur
            .ready_to_limit_block_v3_disabled_5m
            .saturating_sub(prev.ready_to_limit_block_v3_disabled_5m),
        ready_to_limit_block_symbol_5m: cur
            .ready_to_limit_block_symbol_5m
            .saturating_sub(prev.ready_to_limit_block_symbol_5m),
        ready_to_limit_block_pending_order_5m: cur
            .ready_to_limit_block_pending_order_5m
            .saturating_sub(prev.ready_to_limit_block_pending_order_5m),
        ready_to_limit_block_position_exists_5m: cur
            .ready_to_limit_block_position_exists_5m
            .saturating_sub(prev.ready_to_limit_block_position_exists_5m),
        ready_to_limit_block_risk_gate_5m: cur
            .ready_to_limit_block_risk_gate_5m
            .saturating_sub(prev.ready_to_limit_block_risk_gate_5m),
        ready_to_limit_block_live_gate_5m: cur
            .ready_to_limit_block_live_gate_5m
            .saturating_sub(prev.ready_to_limit_block_live_gate_5m),
        ready_to_limit_block_no_orderbook_5m: cur
            .ready_to_limit_block_no_orderbook_5m
            .saturating_sub(prev.ready_to_limit_block_no_orderbook_5m),
        ready_to_limit_block_no_price_5m: cur
            .ready_to_limit_block_no_price_5m
            .saturating_sub(prev.ready_to_limit_block_no_price_5m),
        ready_to_limit_block_postonly_5m: cur
            .ready_to_limit_block_postonly_5m
            .saturating_sub(prev.ready_to_limit_block_postonly_5m),
        ready_to_limit_block_unknown_5m: cur
            .ready_to_limit_block_unknown_5m
            .saturating_sub(prev.ready_to_limit_block_unknown_5m),
        v3_order_command_sent_5m: cur
            .v3_order_command_sent_5m
            .saturating_sub(prev.v3_order_command_sent_5m),
        v3_order_lock_skip_5m: cur
            .v3_order_lock_skip_5m
            .saturating_sub(prev.v3_order_lock_skip_5m),
        v3_risk_backoff_skip_seen_5m: cur
            .v3_risk_backoff_skip_seen_5m
            .saturating_sub(prev.v3_risk_backoff_skip_seen_5m),
        v3_risk_backoff_skip_logged_5m: cur
            .v3_risk_backoff_skip_logged_5m
            .saturating_sub(prev.v3_risk_backoff_skip_logged_5m),
        v3_gateway_risk_reject_5m: cur
            .v3_gateway_risk_reject_5m
            .saturating_sub(prev.v3_gateway_risk_reject_5m),
        v3_gateway_other_reject_5m: cur
            .v3_gateway_other_reject_5m
            .saturating_sub(prev.v3_gateway_other_reject_5m),
        v3_risk_backoff_set_5m: cur
            .v3_risk_backoff_set_5m
            .saturating_sub(prev.v3_risk_backoff_set_5m),
        v3_duplicate_setup_skip_5m: cur
            .v3_duplicate_setup_skip_5m
            .saturating_sub(prev.v3_duplicate_setup_skip_5m),
        v3_pending_order_age_max_ms: cur
            .v3_pending_order_age_max_ms
            .saturating_sub(prev.v3_pending_order_age_max_ms),
        v3_setup_unique_seen_5m: cur
            .v3_setup_unique_seen_5m
            .saturating_sub(prev.v3_setup_unique_seen_5m),
        v3_limit_price_seen_5m: cur
            .v3_limit_price_seen_5m
            .saturating_sub(prev.v3_limit_price_seen_5m),
        v3_limit_price_logged_5m: cur
            .v3_limit_price_logged_5m
            .saturating_sub(prev.v3_limit_price_logged_5m),
    }
}

fn top3_from_rows(rows: &[(&str, u64)]) -> (String, String, String) {
    let mut v: Vec<(&str, u64)> = rows.to_vec();
    v.sort_by(|a, b| b.1.cmp(&a.1));
    let t1 = v
        .get(0)
        .map(|(n, c)| format!("{n}={c}"))
        .unwrap_or_else(|| "none=0".to_string());
    let t2 = v
        .get(1)
        .map(|(n, c)| format!("{n}={c}"))
        .unwrap_or_else(|| "none=0".to_string());
    let t3 = v
        .get(2)
        .map(|(n, c)| format!("{n}={c}"))
        .unwrap_or_else(|| "none=0".to_string());
    (t1, t2, t3)
}

/// Swap block + feed + passive counters to zero; leaves `bybit_ws_alive` / `binance_ws_alive` as live flags.
pub fn swap_window_for_log(diag: &V3NoTradeDiag) -> SwappedWindow {
    let i = &diag.inner;
    SwappedWindow {
        orderbook_updates: i.orderbook_updates.swap(0, Ordering::Relaxed),
        ticker_updates: i.ticker_updates.swap(0, Ordering::Relaxed),
        trade_updates: i.trade_updates.swap(0, Ordering::Relaxed),
        v3_entry_candidates: i.v3_entry_candidates.swap(0, Ordering::Relaxed),
        limit_price_attempts: i.limit_price_attempts.swap(0, Ordering::Relaxed),
        postonly_safe_count: i.postonly_safe_count.swap(0, Ordering::Relaxed),
        postonly_unsafe_count: i.postonly_unsafe_count.swap(0, Ordering::Relaxed),
        block_v3_disabled: i.block_v3_disabled.swap(0, Ordering::Relaxed),
        block_symbol_not_enabled: i.block_symbol_not_enabled.swap(0, Ordering::Relaxed),
        block_no_orderbook: i.block_no_orderbook.swap(0, Ordering::Relaxed),
        block_no_breakout: i.block_no_breakout.swap(0, Ordering::Relaxed),
        block_no_pullback: i.block_no_pullback.swap(0, Ordering::Relaxed),
        block_breakout_source_empty: i.block_breakout_source_empty.swap(0, Ordering::Relaxed),
        block_not_postonly_safe: i.block_not_postonly_safe.swap(0, Ordering::Relaxed),
        block_spread_too_wide: i.block_spread_too_wide.swap(0, Ordering::Relaxed),
        block_zone_invalid: i.block_zone_invalid.swap(0, Ordering::Relaxed),
        block_runaway: i.block_runaway.swap(0, Ordering::Relaxed),
        block_ttl: i.block_ttl.swap(0, Ordering::Relaxed),
        block_risk_gate: i.block_risk_gate.swap(0, Ordering::Relaxed),
        block_position_exists: i.block_position_exists.swap(0, Ordering::Relaxed),
        block_pending_order_exists: i.block_pending_order_exists.swap(0, Ordering::Relaxed),
        block_gateway_reject: i.block_gateway_reject.swap(0, Ordering::Relaxed),
    }
}

pub struct SwappedWindow {
    pub orderbook_updates: u64,
    pub ticker_updates: u64,
    pub trade_updates: u64,
    pub v3_entry_candidates: u64,
    pub limit_price_attempts: u64,
    pub postonly_safe_count: u64,
    pub postonly_unsafe_count: u64,
    pub block_v3_disabled: u64,
    pub block_symbol_not_enabled: u64,
    pub block_no_orderbook: u64,
    pub block_no_breakout: u64,
    pub block_no_pullback: u64,
    pub block_breakout_source_empty: u64,
    pub block_not_postonly_safe: u64,
    pub block_spread_too_wide: u64,
    pub block_zone_invalid: u64,
    pub block_runaway: u64,
    pub block_ttl: u64,
    pub block_risk_gate: u64,
    pub block_position_exists: u64,
    pub block_pending_order_exists: u64,
    pub block_gateway_reject: u64,
}

#[allow(clippy::too_many_arguments)]
pub fn log_momentum_v3_no_trade_diag(
    cfg: &Config,
    diag: &V3NoTradeDiag,
    funnel_d: &MomentumV3EntryFunnelCounters,
    pre_d: &MomentumV3PreentryCounters,
    w: &SwappedWindow,
) {
    let i = &diag.inner;
    let ws_bybit = i.bybit_ws_alive.load(Ordering::Relaxed);
    let ws_binance = i.binance_ws_alive.load(Ordering::Relaxed);
    let fills_5m = funnel_d
        .limit_full_fill
        .saturating_add(funnel_d.limit_partial_fill);
    let b_no_breakout = w.block_no_breakout.saturating_add(pre_d.reject_no_breakout);
    let b_no_pullback = w
        .block_no_pullback
        .saturating_add(pre_d.reject_pullback_not_ready);
    let b_spread = w
        .block_spread_too_wide
        .saturating_add(pre_d.reject_spread)
        .saturating_add(funnel_d.limit_cancelled_spread);
    let b_zone = w
        .block_zone_invalid
        .saturating_add(funnel_d.zone_invalidated);
    let b_runaway = w
        .block_runaway
        .saturating_add(funnel_d.limit_cancelled_runaway);
    let b_ttl = w.block_ttl.saturating_add(funnel_d.limit_cancelled_ttl);
    let b_not_po = w
        .block_not_postonly_safe
        .saturating_add(funnel_d.limit_post_only_reject);
    let b_risk = w
        .block_risk_gate
        .saturating_add(pre_d.reject_stale)
        .saturating_add(pre_d.reject_emergency_only)
        .saturating_add(pre_d.reject_no_atr)
        .saturating_add(pre_d.reject_obi)
        .saturating_add(pre_d.reject_cooldown)
        .saturating_add(pre_d.reject_other)
        .saturating_add(pre_d.reject_volume);
    let b_gw = w.block_gateway_reject;
    let rows: [(&str, u64); 15] = [
        ("block_v3_disabled", w.block_v3_disabled),
        ("block_symbol_not_enabled", w.block_symbol_not_enabled),
        ("block_no_orderbook", w.block_no_orderbook),
        ("block_no_breakout", b_no_breakout),
        ("block_no_pullback", b_no_pullback),
        ("block_breakout_source_empty", w.block_breakout_source_empty),
        ("block_not_postonly_safe", b_not_po),
        ("block_spread_too_wide", b_spread),
        ("block_zone_invalid", b_zone),
        ("block_runaway", b_runaway),
        ("block_ttl", b_ttl),
        ("block_risk_gate", b_risk),
        ("block_position_exists", w.block_position_exists),
        ("block_pending_order_exists", w.block_pending_order_exists),
        ("block_gateway_reject", b_gw),
    ];
    let (t1, t2, t3) = top3_from_rows(&rows);
    let limit_price_attempts_5m = w
        .limit_price_attempts
        .saturating_add(funnel_d.limit_place_attempt);
    tracing::info!(
        target: "strategy",
        "[MOMENTUM_V3_NO_TRADE_DIAG] v3_enabled={} symbols_total={} ws_bybit_alive={} ws_binance_alive={} orderbook_updates_5m={} ticker_updates_5m={} trade_updates_5m={} breakout_candidates_5m={} pullback_candidates_5m={} v3_entry_candidates_5m={} limit_price_attempts_5m={} postonly_safe_count_5m={} postonly_unsafe_count_5m={} limit_place_attempts_5m={} limit_placed_5m={} fills_5m={} block_v3_disabled={} block_symbol_not_enabled={} block_no_orderbook={} block_no_breakout={} block_no_pullback={} block_breakout_source_empty={} block_not_postonly_safe={} block_spread_too_wide={} block_zone_invalid={} block_runaway={} block_ttl={} block_risk_gate={} block_position_exists={} block_pending_order_exists={} block_gateway_reject={} main_block_reason_top1={} main_block_reason_top2={} main_block_reason_top3={}",
        cfg.momentum_v3_enabled,
        diag.symbols_total,
        ws_bybit,
        ws_binance,
        w.orderbook_updates,
        w.ticker_updates,
        w.trade_updates,
        pre_d.breakout_candidate,
        pre_d.pullback_ready.saturating_add(pre_d.pullback_waiting),
        w.v3_entry_candidates,
        limit_price_attempts_5m,
        w.postonly_safe_count,
        w.postonly_unsafe_count,
        funnel_d.limit_place_attempt,
        funnel_d.limit_placed,
        fills_5m,
        w.block_v3_disabled,
        w.block_symbol_not_enabled,
        w.block_no_orderbook,
        b_no_breakout,
        b_no_pullback,
        w.block_breakout_source_empty,
        b_not_po,
        b_spread,
        b_zone,
        b_runaway,
        b_ttl,
        b_risk,
        w.block_position_exists,
        w.block_pending_order_exists,
        b_gw,
        t1,
        t2,
        t3,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top3_orders_by_count() {
        let rows = [
            ("block_no_pullback", 5u64),
            ("block_risk_gate", 10u64),
            ("block_ttl", 3u64),
        ];
        let (a, b, c) = top3_from_rows(&rows);
        assert!(a.starts_with("block_risk_gate=10"));
        assert!(b.starts_with("block_no_pullback=5"));
        assert!(c.starts_with("block_ttl=3"));
    }
}
