//! Momentum V3 helpers (reconstructed May 2026 API, conservative defaults).

use std::collections::VecDeque;
#[cfg(not(test))]
use std::sync::OnceLock;
use std::sync::{Arc, Mutex};

use crate::config::{Config, MomentumV3LimitPriceMode};
use crate::strategy::momentum_v2::PullbackResult;

// --- Universe / applies ----------------------------------------------------

/// Effective V3 universe after resolution (see [`resolve_momentum_v3_universe`]).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MomentumV3UniverseResolution {
    pub effective_mode: String,
    pub symbols: Vec<String>,
}

/// Resolve V3 symbol universe (no config mutation).
///
/// Order: (1) non-empty `momentum_v3_symbols` → intersection with `global_trading`;
/// (2) `all_m2_universe` mode → `m2_runtime` list; (3) fallback → `global_trading`.
pub fn resolve_momentum_v3_universe(
    global_trading: &[String],
    m2_runtime: &[String],
    cfg_explicit: &Option<Vec<String>>,
    mode_raw: &str,
) -> MomentumV3UniverseResolution {
    let mode_trim = mode_raw.trim();
    let mut mode_lower = mode_trim.to_ascii_lowercase();
    if mode_lower.is_empty() {
        mode_lower = "all_m2_universe".to_string();
    }

    if let Some(list) = cfg_explicit {
        if !list.is_empty() {
            let syms: Vec<String> = global_trading
                .iter()
                .filter(|s| list.iter().any(|x| x == *s))
                .cloned()
                .collect();
            if !syms.is_empty() {
                return MomentumV3UniverseResolution {
                    effective_mode: "explicit".to_string(),
                    symbols: syms,
                };
            }
        }
    }

    if mode_lower == "all_m2_universe" && !m2_runtime.is_empty() {
        return MomentumV3UniverseResolution {
            effective_mode: "all_m2_universe".to_string(),
            symbols: m2_runtime.to_vec(),
        };
    }

    let syms = global_trading.to_vec();
    if !syms.is_empty() {
        return MomentumV3UniverseResolution {
            effective_mode: "global_fallback".to_string(),
            symbols: syms,
        };
    }

    MomentumV3UniverseResolution {
        effective_mode: "empty".to_string(),
        symbols: vec![],
    }
}

/// Reads raw `momentum_v3_symbols` / mode from `config`, resolves, writes `Some(resolved)` back
/// (and mirrors into `config.app.sentinel`), logs `[MOMENTUM_V3_UNIVERSE_RESOLVED]` or
/// `[MOMENTUM_V3_UNIVERSE_EMPTY]`.
pub fn resolve_and_apply_momentum_v3_universe(
    config: &mut Config,
    global_trading: &[String],
    m2_runtime: &[String],
) -> MomentumV3UniverseResolution {
    let raw_explicit = config.momentum_v3_symbols.clone();
    let mode_raw = config.momentum_v3_symbols_mode.clone();
    let cfg_explicit_len = raw_explicit.as_ref().map(|v| v.len()).unwrap_or(0);
    let m2_len = m2_runtime.len();
    let global_len = global_trading.len();

    let res = resolve_momentum_v3_universe(global_trading, m2_runtime, &raw_explicit, &mode_raw);

    let first10 = res
        .symbols
        .iter()
        .take(10)
        .cloned()
        .collect::<Vec<_>>()
        .join(",");

    if res.symbols.is_empty() {
        tracing::warn!(
            target: "strategy",
            "[MOMENTUM_V3_UNIVERSE_EMPTY] mode={} m2_symbols_count={} global_symbols_count={} config_v3_symbols_count={} reason=global_trading_universe_empty_after_resolution",
            res.effective_mode,
            m2_len,
            global_len,
            cfg_explicit_len,
        );
    } else {
        tracing::info!(
            target: "strategy",
            "[MOMENTUM_V3_UNIVERSE_RESOLVED] mode={} symbols_count={} first_10_symbols=[{}]",
            res.effective_mode,
            res.symbols.len(),
            first10,
        );
    }

    config.momentum_v3_symbols = Some(res.symbols.clone());
    config.app.sentinel.momentum_v3_symbols = Some(res.symbols.clone());

    res
}

/// Legacy helper: same as [`resolve_momentum_v3_universe`] with `m2 = global` and `all_m2_universe` mode,
/// except `Some(empty)` explicit list is treated as absent (full `global` after resolution).
pub fn resolved_v3_trading_symbols(symbols: &[String], v3: &Option<Vec<String>>) -> Vec<String> {
    resolve_momentum_v3_universe(symbols, symbols, v3, "all_m2_universe").symbols
}

/// Normalize Bybit linear identifiers to CCXT-style `BASE/USDT:USDT`.
/// Already-CCXT symbols (contain `'/'`) are returned unchanged.
#[inline]
pub fn normalize_ccxt_linear_symbol(symbol: &str) -> String {
    let t = symbol.trim();
    if t.contains('/') {
        return t.to_string();
    }
    let upper = t.to_ascii_uppercase();
    let base = upper.strip_suffix("USDT").unwrap_or(&upper);
    if base.is_empty() {
        return t.to_string();
    }
    format!("{}/USDT:USDT", base)
}

pub fn momentum_v3_symbol_in_universe(symbol: &str, v3: &Option<Vec<String>>) -> bool {
    match v3 {
        None => true,
        Some(v) if v.is_empty() => false,
        Some(v) => {
            let sn = normalize_ccxt_linear_symbol(symbol);
            v.iter().any(|cfg_sym| {
                cfg_sym == symbol || normalize_ccxt_linear_symbol(cfg_sym) == sn || cfg_sym == &sn
            })
        }
    }
}

pub fn momentum_v3_applies(
    enabled_flag: bool,
    live_trading: bool,
    v3_live: bool,
    symbol: &str,
    v3_symbols: &Option<Vec<String>>,
) -> bool {
    let sym_ok = momentum_v3_symbol_in_universe(symbol, v3_symbols);
    enabled_flag && sym_ok && (!live_trading || v3_live)
}

pub fn momentum_v3_exclusive_skip_v2(exclusive: bool, v3_sym_active: bool) -> bool {
    exclusive && v3_sym_active
}

// --- Spread / improvements -------------------------------------------------

/// `V3_LIMIT_DIAG=1` / `true` — подробные логи limit/pullback (`[MOMENTUM_V3_LIMIT_PRICE_DIAG]`, …).
#[inline]
pub fn v3_limit_diag_enabled() -> bool {
    #[cfg(test)]
    {
        return std::env::var("V3_LIMIT_DIAG")
            .map(|v| {
                let t = v.trim();
                t == "1" || t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("yes")
            })
            .unwrap_or(false);
    }
    #[cfg(not(test))]
    {
        static ON: OnceLock<bool> = OnceLock::new();
        *ON.get_or_init(|| {
            std::env::var("V3_LIMIT_DIAG")
                .map(|v| {
                    let t = v.trim();
                    t == "1" || t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("yes")
                })
                .unwrap_or(false)
        })
    }
}

pub fn spread_bps(bid: f64, ask: f64) -> f64 {
    if !(bid.is_finite() && ask.is_finite()) || bid <= 0.0 || ask <= 0.0 || ask < bid {
        return f64::NAN;
    }
    let mid = (bid + ask) / 2.0;
    if mid <= 0.0 {
        return f64::NAN;
    }
    (ask - bid) / mid * 10_000.0
}

pub fn fill_improvement_bps_vs_mid(dir_long: bool, signal_mid: f64, fill_px: f64) -> f64 {
    if !(signal_mid.is_finite() && fill_px.is_finite()) || signal_mid <= 0.0 {
        return 0.0;
    }
    let raw = (fill_px - signal_mid) / signal_mid * 10_000.0;
    if dir_long {
        raw
    } else {
        -raw
    }
}

pub fn fill_improvement_bps_vs_ioc(dir_long: bool, ioc_ref: f64, fill_px: f64) -> f64 {
    if !(ioc_ref.is_finite() && fill_px.is_finite()) || ioc_ref <= 0.0 {
        return 0.0;
    }
    let raw = (fill_px - ioc_ref) / ioc_ref * 10_000.0;
    if dir_long {
        raw
    } else {
        -raw
    }
}

pub fn requote_improvement_bps(dir_long: bool, old_lim: f64, new_lim: f64) -> f64 {
    if !(old_lim.is_finite() && new_lim.is_finite()) || old_lim <= 0.0 {
        return 0.0;
    }
    let raw = (new_lim - old_lim) / old_lim * 10_000.0;
    if dir_long {
        raw
    } else {
        -raw
    }
}

// --- Passive limit placement ---------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum V3PassiveUnsafeReason {
    PostOnlyCross,
    InvalidBook,
    ZoneBounds,
    /// Округление/коррекция дала не-finite цену; ордер не строим.
    LimitPriceNan,
    /// Post-only clamp (bid/ask) вывел цену за пределы pullback-зоны.
    OutsideZoneAfterPostOnlyBound,
}

impl V3PassiveUnsafeReason {
    pub fn as_diag_reason(self) -> &'static str {
        match self {
            V3PassiveUnsafeReason::PostOnlyCross => "post_only_would_cross",
            V3PassiveUnsafeReason::InvalidBook => "invalid_book",
            V3PassiveUnsafeReason::ZoneBounds => "outside_zone_bounds",
            V3PassiveUnsafeReason::LimitPriceNan => "limit_price_nan",
            V3PassiveUnsafeReason::OutsideZoneAfterPostOnlyBound => {
                "outside_zone_after_post_only_bound"
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum PassiveLimitDecision {
    Place {
        raw_price: f64,
        adjusted_price: f64,
        adjustment_note: u8,
    },
    Skip {
        reason: V3PassiveUnsafeReason,
        last_candidate_price: f64,
    },
}

pub fn raw_limit_from_mode(
    mode: MomentumV3LimitPriceMode,
    dir_long: bool,
    bid: f64,
    ask: f64,
    tick: f64,
    zone_low: f64,
    zone_high: f64,
    pullback_extreme: f64,
) -> f64 {
    let _ = mode;
    if !(bid.is_finite() && ask.is_finite()) || tick <= 0.0 {
        return f64::NAN;
    }
    let inside = pullback_extreme.is_finite()
        && pullback_extreme >= zone_low
        && pullback_extreme <= zone_high;
    let px = if inside {
        pullback_extreme
    } else if dir_long {
        bid + tick
    } else {
        ask - tick
    };
    px
}

pub fn compute_v3_passive_limit_price(
    symbol: &str,
    dir_long: bool,
    mode: MomentumV3LimitPriceMode,
    zone_low: f64,
    zone_high: f64,
    bid: f64,
    ask: f64,
    tick: f64,
    pullback_extreme: f64,
    tol_bps: f64,
) -> PassiveLimitDecision {
    let diag = v3_limit_diag_enabled();
    let side_s = if dir_long { "long" } else { "short" };
    let post_only = true;
    let mid = if bid.is_finite() && ask.is_finite() {
        (bid + ask) / 2.0
    } else {
        f64::NAN
    };
    let sp_bps = spread_bps(bid, ask);
    let fin = |x: f64| x.is_finite();

    let log_price_diag = |raw: f64,
                          rounded: f64,
                          final_px: f64,
                          outcome: &str,
                          detail_reason: &str| {
        if !diag {
            return;
        }
        tracing::info!(
            target: "strategy",
            "[MOMENTUM_V3_LIMIT_PRICE_DIAG] symbol={} side={} price_mode={:?} post_only={} bid={:.12} ask={:.12} mid={:.12} spread_bps={:.4} tick_size={:.12} raw_limit={:.12} rounded_limit={:.12} final_limit={:.12} is_bid_finite={} is_ask_finite={} is_mid_finite={} is_raw_finite={} is_rounded_finite={} is_final_finite={} pullback_extreme={:.12} zone_low={:.12} zone_high={:.12} outcome={} detail_reason={}",
            symbol,
            side_s,
            mode,
            post_only,
            bid,
            ask,
            mid,
            sp_bps,
            tick,
            raw,
            rounded,
            final_px,
            fin(bid),
            fin(ask),
            fin(mid),
            fin(raw),
            fin(rounded),
            fin(final_px),
            pullback_extreme,
            zone_low,
            zone_high,
            outcome,
            detail_reason,
        );
    };

    let log_price_nan = |source: &'static str,
                         raw: f64,
                         rounded: f64,
                         final_px: f64,
                         extra: &str| {
        if !diag {
            return;
        }
        tracing::warn!(
            target: "strategy",
            "[MOMENTUM_V3_LIMIT_PRICE_NAN] symbol={} side={} price_mode={:?} bid={:.12} ask={:.12} mid={:.12} raw_limit={:.12} rounded_limit={:.12} final_limit={:.12} tick_size={:.12} spread_bps={:.4} zone_low={:.12} zone_high={:.12} pullback_extreme={:.12} source={} action=skip {}",
            symbol,
            side_s,
            mode,
            bid,
            ask,
            mid,
            raw,
            rounded,
            final_px,
            tick,
            sp_bps,
            zone_low,
            zone_high,
            pullback_extreme,
            source,
            extra,
        );
    };

    let log_post_only_unsafe = |raw: f64,
                                rounded_initial: f64,
                                adj: f64,
                                safe_bound: f64,
                                would_cross: &'static str| {
        if !diag {
            return;
        }
        tracing::warn!(
            target: "strategy",
            "[MOMENTUM_V3_POST_ONLY_UNSAFE_DIAG] symbol={} side={} bid={:.12} ask={:.12} mid={:.12} limit_price={:.12} post_only_safe_bound={:.12} would_cross={} raw_limit={:.12} rounded_limit={:.12} adjusted_before_fail={:.12} tick_size={:.12} spread_bps={:.4} zone_low={:.12} zone_high={:.12} pullback_extreme={:.12} reason=post_only_would_cross",
            symbol,
            side_s,
            bid,
            ask,
            mid,
            adj,
            safe_bound,
            would_cross,
            raw,
            rounded_initial,
            adj,
            tick,
            sp_bps,
            zone_low,
            zone_high,
            pullback_extreme,
        );
    };

    let _ = mode;
    if !(bid.is_finite() && ask.is_finite() && tick > 0.0) || ask <= bid {
        log_price_diag(f64::NAN, f64::NAN, f64::NAN, "skip", "invalid_book");
        log_price_nan(
            "invalid_book_inputs",
            f64::NAN,
            f64::NAN,
            f64::NAN,
            "detail=bid_ask_tick_or_inverted_spread",
        );
        return PassiveLimitDecision::Skip {
            reason: V3PassiveUnsafeReason::InvalidBook,
            last_candidate_price: f64::NAN,
        };
    }
    let raw = raw_limit_from_mode(
        MomentumV3LimitPriceMode::AutoSide,
        dir_long,
        bid,
        ask,
        tick,
        zone_low,
        zone_high,
        pullback_extreme,
    );
    if !raw.is_finite() {
        log_price_diag(raw, f64::NAN, f64::NAN, "skip", "raw_limit_non_finite");
        log_price_nan(
            "raw_limit_from_mode",
            raw,
            f64::NAN,
            f64::NAN,
            "detail=non_finite_raw",
        );
        return PassiveLimitDecision::Skip {
            reason: V3PassiveUnsafeReason::ZoneBounds,
            last_candidate_price: f64::NAN,
        };
    }
    let tol = (tol_bps.max(0.0)) * 1e-4;
    let zl = zone_low * (1.0 - tol);
    let zh = zone_high * (1.0 + tol);
    if raw < zl || raw > zh {
        log_price_diag(raw, f64::NAN, raw, "skip", "outside_effective_zone");
        return PassiveLimitDecision::Skip {
            reason: V3PassiveUnsafeReason::ZoneBounds,
            last_candidate_price: raw,
        };
    }
    let rounded_initial = (raw / tick).round() * tick;
    let mut adj = rounded_initial;
    if dir_long {
        // Post-only buy: цена лимита должна быть строго < ask; предпочтительно bid (maker на bid).
        if adj >= ask {
            adj = (ask / tick).floor() * tick - tick;
        }
        if adj <= bid {
            if bid >= zl && bid <= zh {
                adj = bid;
            } else {
                log_price_diag(
                    raw,
                    rounded_initial,
                    adj,
                    "skip",
                    "outside_zone_after_post_only_bound_long",
                );
                return PassiveLimitDecision::Skip {
                    reason: V3PassiveUnsafeReason::OutsideZoneAfterPostOnlyBound,
                    last_candidate_price: adj,
                };
            }
        }
        if adj >= ask || adj <= 0.0 {
            let safe_bound = (ask / tick).floor() * tick - tick;
            log_price_diag(raw, rounded_initial, adj, "skip", "post_only_cross_long");
            log_post_only_unsafe(raw, rounded_initial, adj, safe_bound, "yes");
            return PassiveLimitDecision::Skip {
                reason: V3PassiveUnsafeReason::PostOnlyCross,
                last_candidate_price: adj,
            };
        }
    } else {
        // Post-only sell: цена лимита должна быть строго > bid; предпочтительно ask.
        if adj >= ask {
            if ask >= zl && ask <= zh {
                adj = ask;
            } else {
                log_price_diag(
                    raw,
                    rounded_initial,
                    adj,
                    "skip",
                    "outside_zone_after_post_only_bound_short",
                );
                return PassiveLimitDecision::Skip {
                    reason: V3PassiveUnsafeReason::OutsideZoneAfterPostOnlyBound,
                    last_candidate_price: adj,
                };
            }
        }
        if adj <= bid {
            let bumped = (bid / tick).ceil() * tick + tick;
            if bumped > bid && bumped < ask && bumped >= zl && bumped <= zh {
                adj = bumped;
            } else if ask >= zl && ask <= zh && ask > bid {
                adj = ask;
            } else {
                log_price_diag(
                    raw,
                    rounded_initial,
                    adj,
                    "skip",
                    "post_only_cross_short_setup",
                );
                return PassiveLimitDecision::Skip {
                    reason: V3PassiveUnsafeReason::PostOnlyCross,
                    last_candidate_price: adj,
                };
            }
        }
        if adj <= bid || adj <= 0.0 {
            let safe_bound = (bid / tick).ceil() * tick + tick;
            log_price_diag(raw, rounded_initial, adj, "skip", "post_only_cross_short");
            log_post_only_unsafe(raw, rounded_initial, adj, safe_bound, "yes");
            return PassiveLimitDecision::Skip {
                reason: V3PassiveUnsafeReason::PostOnlyCross,
                last_candidate_price: adj,
            };
        }
    }
    if !adj.is_finite() || adj <= 0.0 {
        log_price_diag(raw, rounded_initial, adj, "skip", "limit_price_nan");
        log_price_nan(
            "rounding_or_post_only_adjust",
            raw,
            rounded_initial,
            adj,
            "detail=non_finite_adjusted",
        );
        return PassiveLimitDecision::Skip {
            reason: V3PassiveUnsafeReason::LimitPriceNan,
            last_candidate_price: adj,
        };
    }
    let note = if (adj - raw).abs() > tick * 0.25 {
        1u8
    } else {
        0u8
    };
    log_price_diag(raw, rounded_initial, adj, "place", "ok");
    PassiveLimitDecision::Place {
        raw_price: raw,
        adjusted_price: adj,
        adjustment_note: note,
    }
}

// --- Zone validation (gateway) --------------------------------------------

#[derive(Clone, Copy, Debug)]
pub enum V3ZoneReject {
    MidOffZone,
    Stale,
    SpreadBlowout,
    Inversion,
}

impl V3ZoneReject {
    pub fn as_log_reason(self) -> &'static str {
        match self {
            V3ZoneReject::MidOffZone => "mid_off_zone",
            V3ZoneReject::Stale => "zone_stale_wall",
            V3ZoneReject::SpreadBlowout => "spread_blowout",
            V3ZoneReject::Inversion => "zone_inversion",
        }
    }

    pub fn as_skip_reason(self) -> &'static str {
        match self {
            V3ZoneReject::MidOffZone => "v3_zone_broke",
            V3ZoneReject::Stale => "v3_zone_stale",
            V3ZoneReject::SpreadBlowout => "v3_zone_spread",
            V3ZoneReject::Inversion => "v3_zone_ran_away",
        }
    }
}

pub fn validate_v3_pullback_zone(
    dir_long: bool,
    mid: f64,
    lim_px: f64,
    zone_low: f64,
    zone_high: f64,
    tol_bps: f64,
    inv_bps: f64,
    wall_ms: u64,
    zone_deadline_ms: u64,
    spread_bps: f64,
    baseline_spread_bps: f64,
    cancel_spread_widen_bps: f64,
) -> Result<(), V3ZoneReject> {
    if wall_ms > zone_deadline_ms {
        return Err(V3ZoneReject::Stale);
    }
    if !(mid.is_finite() && lim_px.is_finite() && zone_low.is_finite() && zone_high.is_finite()) {
        return Err(V3ZoneReject::MidOffZone);
    }
    if zone_high < zone_low {
        return Err(V3ZoneReject::Inversion);
    }
    let tol = tol_bps.max(0.0) * 1e-4;
    let zl = zone_low * (1.0 - tol);
    let zh = zone_high * (1.0 + tol);
    if mid < zl || mid > zh {
        return Err(V3ZoneReject::MidOffZone);
    }
    if dir_long {
        if lim_px > mid * (1.0 + inv_bps.max(0.0) * 1e-4) {
            return Err(V3ZoneReject::MidOffZone);
        }
    } else if lim_px < mid * (1.0 - inv_bps.max(0.0) * 1e-4) {
        return Err(V3ZoneReject::MidOffZone);
    }
    if spread_bps.is_finite()
        && baseline_spread_bps.is_finite()
        && cancel_spread_widen_bps > 0.0
        && spread_bps > baseline_spread_bps + cancel_spread_widen_bps
    {
        return Err(V3ZoneReject::SpreadBlowout);
    }
    Ok(())
}

// --- V2 bridge diagnostics -----------------------------------------------

pub fn classify_v3_v2_bridge_reason(
    _cfg: &Config,
    _symbol: &str,
    data_stale: bool,
    feed_stale: bool,
    stream_valid: bool,
    book_invalid: bool,
    risk_em: bool,
    vpin_hyst: bool,
    cooldown_ok: bool,
    atr: f64,
) -> &'static str {
    if data_stale || feed_stale {
        return "stale_feed";
    }
    if !stream_valid || book_invalid {
        return "book_invalid";
    }
    if risk_em {
        return "emergency_only";
    }
    if vpin_hyst {
        return "vpin_hysteresis";
    }
    if !cooldown_ok {
        return "cooldown";
    }
    if !(atr.is_finite() && atr > 0.0) {
        return "no_atr";
    }
    "ready"
}

pub fn log_momentum_v3_v2_ready_bridge_diag(
    symbol: &str,
    dir_long: bool,
    v3_enabled: bool,
    v3_sym_allowed: bool,
    exclusive_v2: bool,
    reason: &'static str,
    age_ms: u64,
    cooldown_ok: bool,
    feed_ok: bool,
    _warm_ok: bool,
    spread_bps: f64,
    atr_pct: f64,
) {
    tracing::info!(
        target: "strategy",
        "[MOMENTUM_V3_V2_BRIDGE] symbol={} dir={} v3_en={} v3_sym={} excl_v2={} reason={} age_ms={} cooldown_ok={} feed_ok={} spread_bps={:.4} atr_pct={:.4}",
        symbol,
        if dir_long { "LONG" } else { "SHORT" },
        v3_enabled,
        v3_sym_allowed,
        exclusive_v2,
        reason,
        age_ms,
        cooldown_ok,
        feed_ok,
        spread_bps,
        atr_pct,
    );
}

// --- Entry funnel --------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct MomentumV3EntryFunnelCounters {
    pub breakout_detected: u64,
    pub pullback_seen: u64,
    pub limit_place_attempt: u64,
    pub limit_post_only_reject: u64,
    pub limit_placed: u64,
    pub limit_cancelled_ttl: u64,
    pub limit_cancelled_runaway: u64,
    pub limit_cancelled_spread: u64,
    pub limit_partial_fill: u64,
    pub limit_full_fill: u64,
    pub limit_full_fill_after_requote: u64,
    pub no_fill_after_requote_arm: u64,
    pub requote_requested: u64,
    pub requote_accepted: u64,
    pub requote_rejected: u64,
    pub zone_invalidated: u64,
    pub missed_winner: u64,
    pub good_skip_loser: u64,
    pub neutral_shadow: u64,
    pub inconclusive_shadow: u64,
    pub sum_wait_ms: u64,
    pub n_wait_samples: u64,
    pub sum_entry_improvement_bps: f64,
    pub n_improvement_samples: u64,
    pub sum_queue_wait_ms: u64,
    pub n_queue_wait_samples: u64,
}

impl MomentumV3EntryFunnelCounters {
    pub fn fill_rate(&self) -> f64 {
        let d = self.limit_placed.max(1);
        self.limit_full_fill as f64 / d as f64
    }

    pub fn avg_wait_ms(&self) -> f64 {
        if self.n_wait_samples == 0 {
            0.0
        } else {
            self.sum_wait_ms as f64 / self.n_wait_samples as f64
        }
    }

    pub fn avg_entry_improvement_bps(&self) -> f64 {
        if self.n_improvement_samples == 0 {
            0.0
        } else {
            self.sum_entry_improvement_bps / self.n_improvement_samples as f64
        }
    }

    pub fn avg_queue_wait_ms(&self) -> f64 {
        if self.n_queue_wait_samples == 0 {
            0.0
        } else {
            self.sum_queue_wait_ms as f64 / self.n_queue_wait_samples as f64
        }
    }

    pub fn fill_rate_after_requote(&self) -> f64 {
        let d = self.requote_accepted.max(1);
        self.limit_full_fill_after_requote as f64 / d as f64
    }
}

#[derive(Debug)]
pub struct MomentumV3EntryFunnelAgg {
    pub c: MomentumV3EntryFunnelCounters,
    ws: u64,
}

impl Default for MomentumV3EntryFunnelAgg {
    fn default() -> Self {
        Self {
            c: MomentumV3EntryFunnelCounters::default(),
            ws: 0,
        }
    }
}

impl MomentumV3EntryFunnelAgg {
    pub fn maybe_flush(
        &mut self,
        now_ms: u64,
        win_ms: u64,
    ) -> Option<MomentumV3EntryFunnelCounters> {
        if self.ws == 0 {
            self.ws = now_ms;
            return None;
        }
        if now_ms.saturating_sub(self.ws) < win_ms {
            return None;
        }
        self.ws = now_ms;
        let out = self.c.clone();
        self.c = MomentumV3EntryFunnelCounters::default();
        Some(out)
    }
}

// --- Preentry --------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct MomentumV3PreentryCounters {
    pub tick_seen: u64,
    pub symbol_allowed: u64,
    pub market_ready: u64,
    pub not_emergency_only: u64,
    pub feed_fresh: u64,
    pub atr_ready: u64,
    pub spread_ok: u64,
    pub breakout_eval_called: u64,
    pub breakout_candidate: u64,
    pub breakout_rejected: u64,
    pub pullback_fsm_active: u64,
    pub pullback_waiting: u64,
    pub pullback_ready: u64,
    pub reject_stale: u64,
    pub reject_emergency_only: u64,
    pub reject_no_atr: u64,
    pub reject_spread: u64,
    pub reject_volume: u64,
    pub reject_obi: u64,
    pub reject_no_breakout: u64,
    pub reject_pullback_not_ready: u64,
    pub reject_cooldown: u64,
    pub reject_other: u64,
    /// V3 impulse → pullback FSM: pending created (1m path, V3 impulse only).
    pub pullback_created_5m: u64,
    /// FSM reached `PullbackResult::Ready` once per setup (confirmed transition).
    pub pullback_ready_evt_5m: u64,
    pub pullback_expired_5m: u64,
    pub pullback_cancelled_5m: u64,
    pub pullback_reject_zone_not_touched_5m: u64,
    pub pullback_reject_wrong_side_5m: u64,
    pub pullback_reject_ttl_5m: u64,
    pub pullback_reject_runaway_5m: u64,
    pub pullback_reject_spread_5m: u64,
    pub pullback_reject_no_orderbook_5m: u64,
    pub pullback_reject_symbol_mismatch_5m: u64,
    pub pullback_reject_state_overwrite_5m: u64,
    /// Detail string did not map to a known bucket (should stay near zero).
    pub pullback_reject_unknown_5m: u64,
    /// One increment per orderbook FSM tick while `PullbackResult::Ready`.
    pub pullback_fsm_ready_tick_5m: u64,
    pub limit_block_no_ready_5m: u64,
    pub limit_block_no_price_5m: u64,
    /// Sub-buckets: each `limit_block_no_ready_5m` tick maps to exactly one of these (when classified).
    pub limit_block_waiting_5m: u64,
    pub limit_block_expired_5m: u64,
    pub limit_block_failed_5m: u64,
    pub limit_block_no_state_5m: u64,
    pub limit_block_unknown_5m: u64,
    /// Strict shadow had pullback-shaped candidates but zero FSM ready transitions this window.
    pub shadow_runtime_gap_5m: u64,
    // --- Ready → passive limit bridge (V3 universe, pending breakout confirmed) ---
    pub ready_to_limit_seen_5m: u64,
    pub ready_to_limit_attempt_5m: u64,
    pub ready_to_limit_block_m2_gate_5m: u64,
    pub ready_to_limit_block_v3_disabled_5m: u64,
    pub ready_to_limit_block_symbol_5m: u64,
    pub ready_to_limit_block_pending_order_5m: u64,
    pub ready_to_limit_block_position_exists_5m: u64,
    pub ready_to_limit_block_risk_gate_5m: u64,
    pub ready_to_limit_block_live_gate_5m: u64,
    pub ready_to_limit_block_no_orderbook_5m: u64,
    pub ready_to_limit_block_no_price_5m: u64,
    pub ready_to_limit_block_postonly_5m: u64,
    pub ready_to_limit_block_unknown_5m: u64,
    /// V3 order lifecycle / funnel (5m window via [`MomentumV3PreentryAgg::maybe_flush`]).
    pub v3_order_command_sent_5m: u64,
    pub v3_order_lock_skip_5m: u64,
    /// Every orderbook evaluation tick that hits the risk-backoff gate (same as pre-rate-limit semantics).
    pub v3_risk_backoff_skip_seen_5m: u64,
    /// INFO lines actually emitted for `[MOMENTUM_V3_RISK_BACKOFF_SKIP]` after sampling.
    pub v3_risk_backoff_skip_logged_5m: u64,
    pub v3_gateway_risk_reject_5m: u64,
    /// V3: `[MOMENTUM_V3_RISK_BACKOFF_SET]` events (max_exposure backoff armed).
    pub v3_risk_backoff_set_5m: u64,
    /// V3: gateway `Error` for MomentumV3 pending where reason is **not** max_exposure risk.
    pub v3_gateway_other_reject_5m: u64,
    pub v3_duplicate_setup_skip_5m: u64,
    pub v3_pending_order_age_max_ms: u64,
    pub v3_setup_unique_seen_5m: u64,
    /// Pullback ready ticks that computed a limit price candidate (pre sampler).
    pub v3_limit_price_seen_5m: u64,
    /// `[MOMENTUM_V3_LIMIT_PRICE]` INFO lines emitted after sampling.
    pub v3_limit_price_logged_5m: u64,
}

impl MomentumV3PreentryCounters {
    /// Top pullback-block tags for `[MOMENTUM_V3_SIGNAL_FUNNEL_5M]`.
    pub fn pullback_block_top3(&self) -> (String, String, String) {
        let rows: [(&str, u64); 14] = [
            ("zone_not_touched", self.pullback_reject_zone_not_touched_5m),
            ("runaway_or_overshoot", self.pullback_reject_runaway_5m),
            ("ttl_expired", self.pullback_reject_ttl_5m),
            ("cancelled_failed", self.pullback_cancelled_5m),
            ("expired_fsm", self.pullback_expired_5m),
            ("wrong_side", self.pullback_reject_wrong_side_5m),
            ("spread", self.pullback_reject_spread_5m),
            ("no_orderbook", self.pullback_reject_no_orderbook_5m),
            ("symbol_mismatch", self.pullback_reject_symbol_mismatch_5m),
            ("state_overwrite", self.pullback_reject_state_overwrite_5m),
            ("unknown_detail", self.pullback_reject_unknown_5m),
            ("fsm_ready_tick", self.pullback_fsm_ready_tick_5m),
            ("limit_block_wait", self.limit_block_waiting_5m),
            ("limit_no_price", self.limit_block_no_price_5m),
        ];
        let mut v: Vec<(&str, u64)> = rows.into_iter().filter(|(_, c)| *c > 0).collect();
        v.sort_by(|a, b| b.1.cmp(&a.1));
        let pick = |i: usize| {
            v.get(i)
                .map(|(n, c)| format!("{n}:{c}"))
                .unwrap_or_else(|| "none:0".to_string())
        };
        (pick(0), pick(1), pick(2))
    }

    /// Top Ready→limit bridge block tags for `[MOMENTUM_V3_SIGNAL_FUNNEL_5M]`.
    pub fn ready_to_limit_block_top3(&self) -> (String, String, String) {
        let rows: [(&str, u64); 11] = [
            ("m2_gate", self.ready_to_limit_block_m2_gate_5m),
            ("v3_disabled", self.ready_to_limit_block_v3_disabled_5m),
            ("symbol", self.ready_to_limit_block_symbol_5m),
            ("pending_order", self.ready_to_limit_block_pending_order_5m),
            (
                "position_exists",
                self.ready_to_limit_block_position_exists_5m,
            ),
            ("risk_gate", self.ready_to_limit_block_risk_gate_5m),
            ("live_gate", self.ready_to_limit_block_live_gate_5m),
            ("no_orderbook", self.ready_to_limit_block_no_orderbook_5m),
            ("no_price", self.ready_to_limit_block_no_price_5m),
            ("postonly", self.ready_to_limit_block_postonly_5m),
            ("unknown", self.ready_to_limit_block_unknown_5m),
        ];
        let mut v: Vec<(&str, u64)> = rows.into_iter().filter(|(_, c)| *c > 0).collect();
        v.sort_by(|a, b| b.1.cmp(&a.1));
        let pick = |i: usize| {
            v.get(i)
                .map(|(n, c)| format!("{n}:{c}"))
                .unwrap_or_else(|| "none:0".to_string())
        };
        (pick(0), pick(1), pick(2))
    }
}

#[derive(Debug)]
pub struct MomentumV3PreentryAgg {
    ws: u64,
    pub c: MomentumV3PreentryCounters,
    /// Dedup for `v3_setup_unique_seen_5m` within the current 5m window.
    v3_setup_ids_this_window: std::collections::HashSet<String>,
}

impl Default for MomentumV3PreentryAgg {
    fn default() -> Self {
        Self {
            ws: 0,
            c: MomentumV3PreentryCounters::default(),
            v3_setup_ids_this_window: std::collections::HashSet::new(),
        }
    }
}

impl MomentumV3PreentryAgg {
    pub fn maybe_flush(&mut self, now_ms: u64, win_ms: u64) -> Option<MomentumV3PreentryCounters> {
        if self.ws == 0 {
            self.ws = now_ms;
            return None;
        }
        if now_ms.saturating_sub(self.ws) < win_ms {
            return None;
        }
        self.ws = now_ms;
        self.v3_setup_ids_this_window.clear();
        let out = self.c.clone();
        self.c = MomentumV3PreentryCounters::default();
        Some(out)
    }
}

// --- V3 pullback FSM diagnostics (orderbook tick; V3 universe only) ---------

struct V3PbFsmSampleState {
    window_key: u64,
    n_logged: u8,
}

static V3_PB_FSM_SAMPLE: Mutex<V3PbFsmSampleState> = Mutex::new(V3PbFsmSampleState {
    window_key: u64::MAX,
    n_logged: 0,
});

/// One 1m impulse → pending breakout created (V3 path only; caller filters).
pub fn bump_pullback_fsm_created(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.pullback_created_5m = g.c.pullback_created_5m.saturating_add(1);
    }
}

pub fn bump_pullback_fsm_ready_evt(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.pullback_ready_evt_5m = g.c.pullback_ready_evt_5m.saturating_add(1);
    }
}

pub fn bump_limit_block_no_price(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.limit_block_no_price_5m = g.c.limit_block_no_price_5m.saturating_add(1);
    }
}

// --- Ready → limit bridge (V3 universe, confirmed pending breakout) --------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadyToLimitBlockKind {
    M2Gate,
    V3Disabled,
    Symbol,
    PendingOrder,
    PositionExists,
    RiskGate,
    LiveGate,
    NoOrderbook,
    NoPrice,
    PostOnly,
    Unknown,
}

pub fn bump_ready_to_limit_seen(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.ready_to_limit_seen_5m = g.c.ready_to_limit_seen_5m.saturating_add(1);
    }
}

pub fn bump_ready_to_limit_attempt(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.ready_to_limit_attempt_5m = g.c.ready_to_limit_attempt_5m.saturating_add(1);
    }
}

pub fn bump_v3_order_command_sent(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_order_command_sent_5m = g.c.v3_order_command_sent_5m.saturating_add(1);
    }
}

pub fn bump_v3_order_lock_skip(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_order_lock_skip_5m = g.c.v3_order_lock_skip_5m.saturating_add(1);
    }
}

pub fn bump_v3_risk_backoff_skip_seen(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_risk_backoff_skip_seen_5m = g.c.v3_risk_backoff_skip_seen_5m.saturating_add(1);
    }
}

pub fn bump_v3_risk_backoff_skip_logged(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_risk_backoff_skip_logged_5m = g.c.v3_risk_backoff_skip_logged_5m.saturating_add(1);
    }
}

pub fn bump_v3_limit_price_seen(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_limit_price_seen_5m = g.c.v3_limit_price_seen_5m.saturating_add(1);
    }
}

pub fn bump_v3_limit_price_logged(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_limit_price_logged_5m = g.c.v3_limit_price_logged_5m.saturating_add(1);
    }
}

pub fn bump_v3_gateway_risk_reject(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_gateway_risk_reject_5m = g.c.v3_gateway_risk_reject_5m.saturating_add(1);
    }
}

pub fn bump_v3_risk_backoff_set(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_risk_backoff_set_5m = g.c.v3_risk_backoff_set_5m.saturating_add(1);
    }
}

pub fn bump_v3_gateway_other_reject(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_gateway_other_reject_5m = g.c.v3_gateway_other_reject_5m.saturating_add(1);
    }
}

pub fn bump_v3_duplicate_setup_skip(agg: &Arc<Mutex<MomentumV3PreentryAgg>>) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_duplicate_setup_skip_5m = g.c.v3_duplicate_setup_skip_5m.saturating_add(1);
    }
}

pub fn bump_v3_pending_order_age_max(agg: &Arc<Mutex<MomentumV3PreentryAgg>>, age_ms: u64) {
    if let Ok(mut g) = agg.lock() {
        g.c.v3_pending_order_age_max_ms = g.c.v3_pending_order_age_max_ms.max(age_ms);
    }
}

/// First time this `setup_id` appears in the current 5m preentry window → increment unique counter.
pub fn bump_v3_setup_unique_seen(agg: &Arc<Mutex<MomentumV3PreentryAgg>>, setup_id: &str) {
    if let Ok(mut g) = agg.lock() {
        if g.v3_setup_ids_this_window.insert(setup_id.to_string()) {
            g.c.v3_setup_unique_seen_5m = g.c.v3_setup_unique_seen_5m.saturating_add(1);
        }
    }
}

pub fn record_ready_to_limit_block(
    agg: &Arc<Mutex<MomentumV3PreentryAgg>>,
    k: ReadyToLimitBlockKind,
) {
    if let Ok(mut g) = agg.lock() {
        let c = &mut g.c;
        match k {
            ReadyToLimitBlockKind::M2Gate => {
                c.ready_to_limit_block_m2_gate_5m =
                    c.ready_to_limit_block_m2_gate_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::V3Disabled => {
                c.ready_to_limit_block_v3_disabled_5m =
                    c.ready_to_limit_block_v3_disabled_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::Symbol => {
                c.ready_to_limit_block_symbol_5m =
                    c.ready_to_limit_block_symbol_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::PendingOrder => {
                c.ready_to_limit_block_pending_order_5m =
                    c.ready_to_limit_block_pending_order_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::PositionExists => {
                c.ready_to_limit_block_position_exists_5m =
                    c.ready_to_limit_block_position_exists_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::RiskGate => {
                c.ready_to_limit_block_risk_gate_5m =
                    c.ready_to_limit_block_risk_gate_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::LiveGate => {
                c.ready_to_limit_block_live_gate_5m =
                    c.ready_to_limit_block_live_gate_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::NoOrderbook => {
                c.ready_to_limit_block_no_orderbook_5m =
                    c.ready_to_limit_block_no_orderbook_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::NoPrice => {
                c.ready_to_limit_block_no_price_5m =
                    c.ready_to_limit_block_no_price_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::PostOnly => {
                c.ready_to_limit_block_postonly_5m =
                    c.ready_to_limit_block_postonly_5m.saturating_add(1);
            }
            ReadyToLimitBlockKind::Unknown => {
                c.ready_to_limit_block_unknown_5m =
                    c.ready_to_limit_block_unknown_5m.saturating_add(1);
            }
        }
    }
}

/// Outer momentum entry pipeline (M2 candle path **or** V3-only passive path when M2 path is off).
#[inline]
pub fn momentum_entry_pipeline_outer_allow(
    m2_candle_path: bool,
    v3_enabled: bool,
    v3_sym_universe: bool,
    live_trading: bool,
    has_pending_open: bool,
    momentum_kill: bool,
    correlation_blocked: bool,
    disable_momentum: bool,
    count_positions: usize,
    max_concurrent: usize,
) -> bool {
    let v3_ob_limit_entry = v3_enabled && v3_sym_universe && !m2_candle_path;
    (m2_candle_path || v3_ob_limit_entry)
        && live_trading
        && !has_pending_open
        && !momentum_kill
        && !correlation_blocked
        && !disable_momentum
        && count_positions < max_concurrent
}

#[inline]
pub fn v3_ob_limit_entry_active(
    m2_candle_path: bool,
    v3_enabled: bool,
    v3_sym_universe: bool,
) -> bool {
    v3_enabled && v3_sym_universe && !m2_candle_path
}

/// When `momentum_v3_applies` is false, classify for Ready→limit bridge counters.
#[inline]
pub fn classify_v3_sym_inactive_block(
    v3_enabled: bool,
    sym_in_universe: bool,
    live_trading: bool,
    v3_live_trading: bool,
) -> ReadyToLimitBlockKind {
    if !v3_enabled {
        ReadyToLimitBlockKind::V3Disabled
    } else if !sym_in_universe {
        ReadyToLimitBlockKind::Symbol
    } else if live_trading && !v3_live_trading {
        ReadyToLimitBlockKind::LiveGate
    } else {
        ReadyToLimitBlockKind::Unknown
    }
}

struct V3ReadyToLimitSampleState {
    window_key: u64,
    n_logged: u8,
}

static V3_READY_TO_LIMIT_SAMPLE: Mutex<V3ReadyToLimitSampleState> =
    Mutex::new(V3ReadyToLimitSampleState {
        window_key: u64::MAX,
        n_logged: 0,
    });

#[allow(clippy::too_many_arguments)]
pub fn maybe_log_momentum_v3_ready_to_limit_sample(
    wall_ms: u64,
    symbol: &str,
    side_long: bool,
    ready_reason: &str,
    entry_mode_allows_m2: bool,
    momentum_v2_enabled: bool,
    momentum_v3_enabled: bool,
    symbol_allowed: bool,
    has_position: bool,
    has_pending_order: bool,
    risk_allows: bool,
    live_gate_allows: bool,
    has_orderbook: bool,
    computed_limit_price: f64,
    postonly_safe: bool,
    final_action: &'static str,
    block_reason: &str,
) {
    const WIN: u64 = 300_000;
    let win_key = wall_ms / WIN;
    let Ok(mut g) = V3_READY_TO_LIMIT_SAMPLE.lock() else {
        return;
    };
    if g.window_key != win_key {
        g.window_key = win_key;
        g.n_logged = 0;
    }
    if g.n_logged >= 3 {
        return;
    }
    g.n_logged = g.n_logged.saturating_add(1);
    drop(g);
    tracing::info!(
        target: "strategy",
        "[MOMENTUM_V3_READY_TO_LIMIT_SAMPLE] symbol={} side={} ready_reason={} entry_mode_allows_m2={} momentum_v2_enabled={} momentum_v3_enabled={} symbol_allowed={} has_position={} has_pending_order={} risk_allows={} live_gate_allows={} has_orderbook={} computed_limit_price={:.8} postonly_safe={} final_action={} block_reason={}",
        symbol,
        if side_long { "LONG" } else { "SHORT" },
        ready_reason,
        entry_mode_allows_m2,
        momentum_v2_enabled,
        momentum_v3_enabled,
        symbol_allowed,
        has_position,
        has_pending_order,
        risk_allows,
        live_gate_allows,
        has_orderbook,
        computed_limit_price,
        postonly_safe,
        final_action,
        block_reason,
    );
}

/// Classify outer guard when V3 Ready bridge is eligible but this tick cannot enter the pipeline.
#[inline]
pub fn classify_ready_to_limit_outer_block(
    predictive_sent: bool,
    live_trading: bool,
    has_pending_open: bool,
    momentum_kill: bool,
    correlation_blocked: bool,
    disable_momentum: bool,
    count_positions: usize,
    max_concurrent: usize,
) -> ReadyToLimitBlockKind {
    if predictive_sent {
        ReadyToLimitBlockKind::Unknown
    } else if !live_trading {
        ReadyToLimitBlockKind::LiveGate
    } else if has_pending_open {
        ReadyToLimitBlockKind::PendingOrder
    } else if count_positions >= max_concurrent {
        ReadyToLimitBlockKind::PositionExists
    } else if momentum_kill || correlation_blocked || disable_momentum {
        ReadyToLimitBlockKind::RiskGate
    } else {
        ReadyToLimitBlockKind::M2Gate
    }
}

#[inline]
fn pullback_result_variant_tag(res: PullbackResult) -> &'static str {
    match res {
        PullbackResult::Waiting => "Waiting",
        PullbackResult::InZone => "InZone",
        PullbackResult::Ready => "Ready",
        PullbackResult::Failed => "Failed",
        PullbackResult::Expired => "Expired",
    }
}

fn bump_pb_fsm_sample(
    wall_ms: u64,
    symbol: &str,
    dir_long: bool,
    res: PullbackResult,
    reason: &'static str,
    level_px: f64,
    breakout_price_px: f64,
    mid: f64,
    extreme: f64,
    _zone_low: f64,
    _zone_high: f64,
    zone_eff: f64,
    age_ms: u64,
    ttl_ms: u64,
) {
    const WIN: u64 = 300_000;
    let win_key = wall_ms / WIN;
    let would_ready = res == PullbackResult::Ready;
    let Ok(mut g) = V3_PB_FSM_SAMPLE.lock() else {
        return;
    };
    if g.window_key != win_key {
        g.window_key = win_key;
        g.n_logged = 0;
    }
    if g.n_logged >= 3 {
        return;
    }
    g.n_logged = g.n_logged.saturating_add(1);
    let plow = extreme.min(mid);
    let phigh = extreme.max(mid);
    let variant = pullback_result_variant_tag(res);
    tracing::info!(
        target: "strategy",
        "[MOMENTUM_V3_PULLBACK_FSM_SAMPLE] symbol={} side={} state={} result_variant={} reason={} breakout_level={:.8} breakout_price={:.8} current_mid={:.8} pullback_low={:.8} pullback_high={:.8} zone_pct={:.6} age_ms={} ttl_ms={} would_be_ready={}",
        symbol,
        if dir_long { "LONG" } else { "SHORT" },
        variant,
        variant,
        reason,
        level_px,
        breakout_price_px,
        mid,
        plow,
        phigh,
        zone_eff * 100.0,
        age_ms,
        ttl_ms,
        would_ready
    );
}

/// Ratio of accounted FSM buckets to `pullback_fsm_active` (diagnostics; target ≈ 1.0).
#[inline]
pub fn pullback_reason_coverage_ratio(pe: &MomentumV3PreentryCounters) -> f64 {
    let d = pe.pullback_fsm_active;
    if d == 0 {
        return 1.0;
    }
    let n = pe
        .pullback_reject_zone_not_touched_5m
        .saturating_add(pe.pullback_reject_wrong_side_5m)
        .saturating_add(pe.pullback_reject_ttl_5m)
        .saturating_add(pe.pullback_reject_runaway_5m)
        .saturating_add(pe.pullback_reject_spread_5m)
        .saturating_add(pe.pullback_reject_no_orderbook_5m)
        .saturating_add(pe.pullback_reject_symbol_mismatch_5m)
        .saturating_add(pe.pullback_reject_state_overwrite_5m)
        .saturating_add(pe.pullback_reject_unknown_5m)
        .saturating_add(pe.pullback_fsm_ready_tick_5m);
    n as f64 / d as f64
}

/// Count FSM outcome buckets (called once per `update_momentum_v2_pullback` orderbook/trade tick
/// while `had_pb_start`; pairs with `pullback_fsm_active` / limit-block preentry fields).
pub fn record_v3_pullback_fsm_orderbook_tick(
    agg: &Arc<Mutex<MomentumV3PreentryAgg>>,
    wall_ms: u64,
    cfg: &Config,
    symbol: &str,
    res: PullbackResult,
    detail: &'static str,
    dir_long: bool,
    level_px: f64,
    breakout_price_px: f64,
    mid_px: f64,
    extreme_snap: f64,
    zone_low_px: f64,
    zone_high_px: f64,
    zone_eff: f64,
    age_ms: u64,
    max_pullback_ms: u64,
    pre_confirmed: bool,
) {
    if !cfg.momentum_v3_enabled {
        return;
    }
    let sym_ok = momentum_v3_symbol_in_universe(symbol, &cfg.momentum_v3_symbols);
    let mut reason_for_sample: &'static str = detail;
    let Ok(mut g) = agg.lock() else {
        return;
    };
    let c = &mut g.c;
    c.pullback_fsm_active = c.pullback_fsm_active.saturating_add(1);

    if !sym_ok {
        c.pullback_reject_symbol_mismatch_5m =
            c.pullback_reject_symbol_mismatch_5m.saturating_add(1);
        reason_for_sample = "symbol_not_v3_universe";
    } else if !pre_confirmed {
        c.pullback_waiting = c.pullback_waiting.saturating_add(1);
        c.reject_pullback_not_ready = c.reject_pullback_not_ready.saturating_add(1);
        match res {
            PullbackResult::Ready => {}
            PullbackResult::Waiting | PullbackResult::InZone => {
                c.limit_block_no_ready_5m = c.limit_block_no_ready_5m.saturating_add(1);
                c.limit_block_waiting_5m = c.limit_block_waiting_5m.saturating_add(1);
            }
            PullbackResult::Expired => {
                c.limit_block_no_ready_5m = c.limit_block_no_ready_5m.saturating_add(1);
                c.limit_block_expired_5m = c.limit_block_expired_5m.saturating_add(1);
            }
            PullbackResult::Failed => {
                c.limit_block_no_ready_5m = c.limit_block_no_ready_5m.saturating_add(1);
                c.limit_block_failed_5m = c.limit_block_failed_5m.saturating_add(1);
            }
        }
    } else {
        c.pullback_ready = c.pullback_ready.saturating_add(1);
        match res {
            PullbackResult::Ready => {}
            _ => {
                c.pullback_reject_unknown_5m = c.pullback_reject_unknown_5m.saturating_add(1);
                c.limit_block_no_ready_5m = c.limit_block_no_ready_5m.saturating_add(1);
                c.limit_block_unknown_5m = c.limit_block_unknown_5m.saturating_add(1);
            }
        }
    }

    if sym_ok && (!pre_confirmed || res == PullbackResult::Ready) {
        match res {
            PullbackResult::Waiting => match detail {
                "waiting_long_price_above_zone_high" | "waiting_short_price_below_zone_low" => {
                    c.pullback_reject_runaway_5m = c.pullback_reject_runaway_5m.saturating_add(1);
                }
                "waiting_long_reclaim_pullback_not_started"
                | "waiting_short_reclaim_pullback_not_started" => {
                    c.pullback_reject_zone_not_touched_5m =
                        c.pullback_reject_zone_not_touched_5m.saturating_add(1);
                }
                _ => {
                    c.pullback_reject_unknown_5m = c.pullback_reject_unknown_5m.saturating_add(1);
                }
            },
            PullbackResult::InZone => {
                c.pullback_reject_zone_not_touched_5m =
                    c.pullback_reject_zone_not_touched_5m.saturating_add(1);
            }
            PullbackResult::Failed => {
                c.pullback_cancelled_5m = c.pullback_cancelled_5m.saturating_add(1);
                match detail {
                    "failed_long_price_below_zone_low" | "failed_short_price_above_zone_high" => {
                        c.pullback_reject_runaway_5m =
                            c.pullback_reject_runaway_5m.saturating_add(1);
                    }
                    _ => {
                        c.pullback_reject_zone_not_touched_5m =
                            c.pullback_reject_zone_not_touched_5m.saturating_add(1);
                    }
                }
            }
            PullbackResult::Expired => {
                c.pullback_expired_5m = c.pullback_expired_5m.saturating_add(1);
                c.pullback_reject_ttl_5m = c.pullback_reject_ttl_5m.saturating_add(1);
            }
            PullbackResult::Ready => {
                c.pullback_fsm_ready_tick_5m = c.pullback_fsm_ready_tick_5m.saturating_add(1);
            }
        }
    }
    drop(g);
    bump_pb_fsm_sample(
        wall_ms,
        symbol,
        dir_long,
        res,
        reason_for_sample,
        level_px,
        breakout_price_px,
        mid_px,
        extreme_snap,
        zone_low_px,
        zone_high_px,
        zone_eff,
        age_ms,
        max_pullback_ms,
    );
}

#[allow(clippy::too_many_arguments)]
pub fn record_v3_preentry_orderbook_tick(
    agg: &Arc<Mutex<MomentumV3PreentryAgg>>,
    cfg: &Config,
    symbol: &str,
    had_position: bool,
    data_stale: bool,
    book_invalid: bool,
    stream_valid: bool,
    feed_stale: bool,
    correlation_blocked: bool,
    count_positions: usize,
    max_concurrent: usize,
    momentum_kill: bool,
    disable_momentum: bool,
    has_pending_open: bool,
    entry_allows_m2: bool,
    live_trading: bool,
    risk_em: bool,
    vpin_hyst: bool,
    cooldown_ok: bool,
    bid: f64,
    ask: f64,
    spread_pct: f64,
    atr: f64,
    _pending_ex: bool,
    _pending_conf: bool,
    diag: Option<&Arc<crate::strategy::momentum_v3_no_trade_diag::V3NoTradeDiag>>,
) {
    if !cfg.momentum_v3_enabled {
        return;
    }
    let sym_ok = momentum_v3_symbol_in_universe(symbol, &cfg.momentum_v3_symbols);
    if !sym_ok {
        if let Some(d) = diag {
            d.inner
                .block_symbol_not_enabled
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        return;
    }
    if let Some(d) = diag {
        if cfg
            .app
            .sentinel
            .momentum_v3_breakout_source
            .trim()
            .is_empty()
        {
            d.inner
                .block_breakout_source_empty
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let Ok(mut g) = agg.lock() else {
        return;
    };
    let p = &mut g.c;
    p.tick_seen = p.tick_seen.saturating_add(1);
    if let Some(d) = diag {
        if live_trading && !cfg.momentum_v3_live_trading {
            d.inner
                .block_risk_gate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if had_position {
            d.inner
                .block_position_exists
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if has_pending_open {
            d.inner
                .block_pending_order_exists
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if book_invalid || !stream_valid {
            d.inner
                .block_no_orderbook
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if data_stale || feed_stale {
            d.inner
                .block_risk_gate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if correlation_blocked {
            d.inner
                .block_risk_gate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if count_positions >= max_concurrent {
            d.inner
                .block_risk_gate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if momentum_kill {
            d.inner
                .block_risk_gate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if disable_momentum {
            d.inner
                .block_risk_gate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if bid <= 0.0 || ask <= 0.0 {
            d.inner
                .block_no_orderbook
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    if sym_ok {
        p.symbol_allowed = p.symbol_allowed.saturating_add(1);
    }
    #[cfg(not(test))]
    {
        static V3_SYM_FMT_ONCE: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        if !V3_SYM_FMT_ONCE.swap(true, std::sync::atomic::Ordering::AcqRel) {
            let rf = cfg
                .momentum_v3_symbols
                .as_ref()
                .map(|v| v.iter().take(5).cloned().collect::<Vec<_>>().join(","))
                .unwrap_or_default();
            let norm = normalize_ccxt_linear_symbol(symbol);
            tracing::info!(
                target: "strategy",
                "[MOMENTUM_V3_SYMBOL_FORMAT] resolved_first_5=[{}] event_sample_first_seen={} normalized_sample={} match_ok={}",
                rf,
                symbol,
                norm,
                sym_ok
            );
        }
    }
    let entry_path_ok = entry_allows_m2 || (cfg.momentum_v3_enabled && sym_ok);
    let market_ok = !had_position
        && !data_stale
        && !book_invalid
        && stream_valid
        && !feed_stale
        && !correlation_blocked
        && count_positions < max_concurrent
        && !momentum_kill
        && !disable_momentum
        && !has_pending_open
        && entry_path_ok;
    if market_ok {
        p.market_ready = p.market_ready.saturating_add(1);
    }
    if !risk_em {
        p.not_emergency_only = p.not_emergency_only.saturating_add(1);
    }
    if stream_valid && !feed_stale {
        p.feed_fresh = p.feed_fresh.saturating_add(1);
    }
    if atr.is_finite() && atr > 0.0 {
        p.atr_ready = p.atr_ready.saturating_add(1);
    }
    if spread_pct.is_finite() && spread_pct >= 0.0 && spread_pct < 1.0 {
        p.spread_ok = p.spread_ok.saturating_add(1);
    }
    if data_stale || feed_stale {
        p.reject_stale = p.reject_stale.saturating_add(1);
    }
    if risk_em {
        p.reject_emergency_only = p.reject_emergency_only.saturating_add(1);
    }
    if !(atr.is_finite() && atr > 0.0) {
        p.reject_no_atr = p.reject_no_atr.saturating_add(1);
    }
    if !(spread_pct.is_finite() && spread_pct < 1.0) {
        p.reject_spread = p.reject_spread.saturating_add(1);
    }
    if bid <= 0.0 || ask <= 0.0 {
        p.reject_volume = p.reject_volume.saturating_add(1);
    }
    if !cooldown_ok {
        p.reject_cooldown = p.reject_cooldown.saturating_add(1);
    }
    if vpin_hyst {
        p.reject_obi = p.reject_obi.saturating_add(1);
    }
    let _ = (book_invalid, correlation_blocked);
}

// --- Entry context -------------------------------------------------------

#[derive(Debug, Default)]
pub struct MomentumV3EntryContextAgg {
    ws: u64,
    n: u64,
    sum_abs_ctx: f64,
}

impl MomentumV3EntryContextAgg {
    #[inline]
    pub fn running_entry_context_samples(&self) -> u64 {
        self.n
    }

    pub fn record_entry(
        &mut self,
        _dir_long: bool,
        _impulse_ok: bool,
        pvc: f64,
        prev: f64,
        r3: f64,
        r5: f64,
        dh: f64,
        dl: f64,
    ) {
        let v = pvc.abs() + prev.abs() + r3.abs() + r5.abs() + dh.abs() + dl.abs();
        if v.is_finite() {
            self.n = self.n.saturating_add(1);
            self.sum_abs_ctx += v;
        }
    }

    pub fn maybe_flush(&mut self, now_ms: u64, win_ms: u64) -> Option<MomentumV3EntryContextAgg> {
        if self.ws == 0 {
            self.ws = now_ms;
            return None;
        }
        if now_ms.saturating_sub(self.ws) < win_ms {
            return None;
        }
        self.ws = now_ms;
        let snap = MomentumV3EntryContextAgg {
            ws: 0,
            n: self.n,
            sum_abs_ctx: self.sum_abs_ctx,
        };
        *self = Self::default();
        self.ws = now_ms;
        Some(snap)
    }

    pub fn format_summary_line(ec: &MomentumV3EntryContextAgg) -> String {
        let avg = if ec.n > 0 {
            ec.sum_abs_ctx / ec.n as f64
        } else {
            0.0
        };
        format!(
            "[MOMENTUM_V3_ENTRY_CONTEXT_AGG] samples={} avg_abs_diag_sum={:.4}",
            ec.n, avg
        )
    }
}

/// Reachability snapshot (diagnostics only): how often the book/tick path vs impulse eval fired.
#[allow(clippy::too_many_arguments)]
pub fn format_v3_path_reachability_summary(
    symbol: &str,
    window_sec: u64,
    pe: &MomentumV3PreentryCounters,
    bars_1m_last: usize,
    impulse_eval_total: u64,
    impulse_candidate_long: u64,
    impulse_candidate_short: u64,
    impulse_reject_total: u64,
    entry_context_samples: u64,
    v3_enabled: bool,
    v3_live: bool,
    live_trading: bool,
    exclusive_with_v2: bool,
    in_v3_universe: bool,
) -> String {
    let v2_ready = pe.market_ready;
    let v2_not_ready = pe.tick_seen.saturating_sub(pe.market_ready);
    format!(
        "[MOMENTUM_V3_PATH_REACHABILITY_SUMMARY] symbol={} window_sec={} ticks_seen={} bars_1m_last_closed_hint={} in_v3_universe={} v3_enabled={} v3_live_trading={} sentinel_live_trading={} exclusive_with_v2={} v2_ready_ticks={} v2_not_ready_ticks={} impulse_eval_count={} impulse_candidate_long={} impulse_candidate_short={} impulse_reject_total={} preentry_breakout_eval_called={} preentry_breakout_candidate={} preentry_breakout_rejected={} entry_context_eval_count={}",
        symbol,
        window_sec,
        pe.tick_seen,
        bars_1m_last,
        in_v3_universe,
        v3_enabled,
        v3_live,
        live_trading,
        exclusive_with_v2,
        v2_ready,
        v2_not_ready,
        impulse_eval_total,
        impulse_candidate_long,
        impulse_candidate_short,
        impulse_reject_total,
        pe.breakout_eval_called,
        pe.breakout_candidate,
        pe.breakout_rejected,
        entry_context_samples,
    )
}

// --- Shadow fills --------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MissedLimitShadowClass {
    GoodSkipLoser,
    MissedWinner,
    Neutral,
    Inconclusive,
}

pub struct MomentumV3ShadowOutcome {
    pub classification: MissedLimitShadowClass,
}

pub enum MomentumV3ShadowTick {
    Log(String),
    Final(MomentumV3ShadowOutcome),
}

pub struct MomentumV3MissedShadow {
    ticks: u8,
    done: bool,
}

impl MomentumV3MissedShadow {
    pub fn new(
        _ts_ms: u64,
        _symbol: String,
        _dir_long: bool,
        _lim: f64,
        _tp0: f64,
        _sl: f64,
        _mid: f64,
    ) -> Self {
        Self {
            ticks: 0,
            done: false,
        }
    }

    pub fn on_mid(&mut self, _now_ms: u64, _mid: f64) -> Vec<MomentumV3ShadowTick> {
        self.ticks = self.ticks.saturating_add(1);
        if self.ticks >= 2 {
            self.done = true;
            return vec![MomentumV3ShadowTick::Final(MomentumV3ShadowOutcome {
                classification: MissedLimitShadowClass::Inconclusive,
            })];
        }
        vec![]
    }

    pub fn finished(&self) -> bool {
        self.done
    }
}

// --- Tail / impulse context ----------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
pub struct V3ClosedBarTailMetrics {
    pub last_3m_return_bps: f64,
    pub last_5m_return_bps: f64,
    pub distance_from_local_5m_high_bps: f64,
    pub distance_from_local_5m_low_bps: f64,
}

pub fn v3_entry_closed_bar_tail_metrics(
    tail: &VecDeque<(f64, f64, f64, f64, f64)>,
    mid: f64,
) -> V3ClosedBarTailMetrics {
    let mut m = V3ClosedBarTailMetrics::default();
    if !(mid.is_finite() && mid > 0.0) || tail.is_empty() {
        return m;
    }
    let last = tail.back().copied();
    if let Some((_, _, _, c, _)) = last {
        let r1m = (c - mid) / mid * 10_000.0;
        m.last_3m_return_bps = r1m;
        m.last_5m_return_bps = r1m;
    }
    let hi = tail.iter().map(|t| t.1).fold(f64::NEG_INFINITY, f64::max);
    let lo = tail.iter().map(|t| t.2).fold(f64::INFINITY, f64::min);
    if hi.is_finite() && hi > 0.0 {
        m.distance_from_local_5m_high_bps = (hi - mid) / mid * 10_000.0;
    }
    if lo.is_finite() && lo > 0.0 {
        m.distance_from_local_5m_low_bps = (mid - lo) / mid * 10_000.0;
    }
    m
}

#[derive(Clone, Copy, Debug, Default)]
pub struct V3ImpulseVsEntryBps {
    pub price_vs_impulse_close_bps: f64,
    pub price_vs_impulse_high_bps: f64,
    pub price_vs_impulse_low_bps: f64,
    pub price_reversal_from_impulse_extreme_bps: f64,
}

pub fn v3_impulse_vs_entry_bps(
    impulse_h: f64,
    impulse_l: f64,
    impulse_c: f64,
    mid: f64,
    dir_long: bool,
) -> V3ImpulseVsEntryBps {
    let mut o = V3ImpulseVsEntryBps::default();
    if !(mid.is_finite() && mid > 0.0) {
        return o;
    }
    if impulse_c.is_finite() {
        o.price_vs_impulse_close_bps = (mid - impulse_c) / impulse_c * 10_000.0;
    }
    if impulse_h.is_finite() {
        o.price_vs_impulse_high_bps = (impulse_h - mid) / mid * 10_000.0;
    }
    if impulse_l.is_finite() {
        o.price_vs_impulse_low_bps = (mid - impulse_l) / mid * 10_000.0;
    }
    let ext = if dir_long { impulse_h } else { impulse_l };
    if ext.is_finite() && ext > 0.0 {
        o.price_reversal_from_impulse_extreme_bps = (mid - ext) / ext * 10_000.0;
    }
    o
}

// Diagnostic-only label for post-candidate entry context (`[MOMENTUM_V3_ENTRY_CONTEXT_DIAG]`
// field `entry_context_diag_label`). Returned strings are logged/aggregated for analysis and
// are NOT an order gate. Actual gating is performed by upstream eval/bridge/PTRM/RiskGate checks.
pub fn v3_entry_context_bad_reason(
    dir_long: bool,
    impulse_ok: bool,
    tail_len: usize,
    pvc: f64,
    prev: f64,
    r3: f64,
    r5: f64,
    dh: f64,
    dl: f64,
    vpin: f64,
) -> &'static str {
    if !impulse_ok {
        return "no_impulse_bar";
    }
    if tail_len < 3 {
        return "short_tail";
    }
    if vpin.is_finite() && vpin > 0.85 {
        return "high_vpin";
    }
    if r3.abs() > 25.0 || r5.abs() > 35.0 {
        return "counter_trend_returns";
    }
    if dir_long && pvc < -8.0 {
        return "price_below_impulse_close";
    }
    if !dir_long && pvc > 8.0 {
        return "price_above_impulse_close";
    }
    if prev.abs() > 20.0 {
        return "reversal_from_extreme";
    }
    if dh.abs() < 5.0 && dl.abs() < 5.0 {
        return "flat_local_range";
    }
    "ok"
}

#[cfg(test)]
mod v3_entry_context_bad_reason_tests {
    use super::v3_entry_context_bad_reason;

    /// Baseline "healthy" numeric inputs that reach `"ok"` when no earlier rule fires.
    fn ok_baseline_vpin(vpin: f64) -> &'static str {
        v3_entry_context_bad_reason(true, true, 5, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, vpin)
    }

    #[test]
    fn returns_ok_for_normal_context() {
        assert_eq!(ok_baseline_vpin(0.5), "ok");
    }

    #[test]
    fn returns_high_vpin_when_above_threshold_and_no_earlier_reason() {
        assert_eq!(ok_baseline_vpin(0.851), "high_vpin");
    }

    #[test]
    fn boundary_vpin_085_is_not_high_vpin() {
        assert_eq!(ok_baseline_vpin(0.85), "ok");
    }

    #[test]
    fn priority_no_impulse_before_high_vpin() {
        assert_eq!(
            v3_entry_context_bad_reason(true, false, 5, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 0.99,),
            "no_impulse_bar"
        );
    }

    #[test]
    fn priority_short_tail_before_high_vpin() {
        assert_eq!(
            v3_entry_context_bad_reason(true, true, 2, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 0.99,),
            "short_tail"
        );
    }

    #[test]
    fn priority_high_vpin_before_counter_trend_returns() {
        assert_eq!(
            v3_entry_context_bad_reason(true, true, 5, 0.0, 0.0, 30.0, 0.0, 10.0, 10.0, 0.99,),
            "high_vpin"
        );
    }

    #[test]
    fn counter_trend_when_vpin_not_high() {
        assert_eq!(
            v3_entry_context_bad_reason(true, true, 5, 0.0, 0.0, 30.0, 0.0, 10.0, 10.0, 0.5,),
            "counter_trend_returns"
        );
    }

    #[test]
    fn non_finite_vpin_skips_high_vpin_branch() {
        assert_eq!(ok_baseline_vpin(f64::NAN), "ok");
        assert_eq!(ok_baseline_vpin(f64::INFINITY), "ok");
    }
}

#[cfg(test)]
mod post_only_geometry_tests {
    use super::*;
    use crate::config::MomentumV3LimitPriceMode;

    fn sym() -> &'static str {
        "SOL/USDT:USDT"
    }

    #[test]
    fn long_rounded_toward_ask_still_post_only_safe_place_on_bid() {
        let _ = std::env::remove_var("V3_LIMIT_DIAG");
        let bid = 83.91_f64;
        let ask = 83.92_f64;
        let tick = 0.01_f64;
        let zone_low = 83.6483_f64;
        let zone_high = 84.1517_f64;
        let pullback = 83.894662779895_f64;
        let d = compute_v3_passive_limit_price(
            sym(),
            true,
            MomentumV3LimitPriceMode::AutoSide,
            zone_low,
            zone_high,
            bid,
            ask,
            tick,
            pullback,
            5.0,
        );
        match d {
            PassiveLimitDecision::Place { adjusted_price, .. } => {
                assert!(
                    adjusted_price < ask,
                    "long post-only must be strictly below ask, got {}",
                    adjusted_price
                );
                assert!(
                    adjusted_price <= bid,
                    "maker long should rest at or below best bid, got {}",
                    adjusted_price
                );
            }
            PassiveLimitDecision::Skip { reason, .. } => {
                panic!("expected Place at bid, got Skip {:?}", reason);
            }
        }
    }

    #[test]
    fn long_never_passive_place_with_adjusted_at_or_above_ask() {
        let _ = std::env::remove_var("V3_LIMIT_DIAG");
        for (bid, ask, tick, zl, zh, pb) in [
            (83.91_f64, 83.92, 0.01, 83.64, 84.15, 83.894662779895_f64),
            (100.0_f64, 100.05, 0.05, 99.5, 100.5, 100.03_f64),
            (10.0_f64, 10.02, 0.01, 9.9, 10.3, 10.015_f64),
        ] {
            let d = compute_v3_passive_limit_price(
                sym(),
                true,
                MomentumV3LimitPriceMode::AutoSide,
                zl,
                zh,
                bid,
                ask,
                tick,
                pb,
                5.0,
            );
            if let PassiveLimitDecision::Place { adjusted_price, .. } = d {
                assert!(
                    adjusted_price < ask,
                    "bid={} ask={} adj={}",
                    bid,
                    ask,
                    adjusted_price
                );
            }
        }
    }

    #[test]
    fn short_never_passive_place_with_adjusted_at_or_below_bid() {
        let _ = std::env::remove_var("V3_LIMIT_DIAG");
        for (bid, ask, tick, zl, zh, pb) in [
            (83.91_f64, 83.92, 0.01, 83.64, 84.15, 83.95_f64),
            (100.0_f64, 100.05, 0.05, 99.5, 100.5, 100.04_f64),
        ] {
            let d = compute_v3_passive_limit_price(
                sym(),
                false,
                MomentumV3LimitPriceMode::AutoSide,
                zl,
                zh,
                bid,
                ask,
                tick,
                pb,
                5.0,
            );
            if let PassiveLimitDecision::Place { adjusted_price, .. } = d {
                assert!(
                    adjusted_price > bid,
                    "short post-only must be strictly above bid, got {}",
                    adjusted_price
                );
            }
        }
    }

    #[test]
    fn short_place_on_ask_side_when_valid_in_zone() {
        let _ = std::env::remove_var("V3_LIMIT_DIAG");
        let bid = 83.91_f64;
        let ask = 83.92_f64;
        let d = compute_v3_passive_limit_price(
            sym(),
            false,
            MomentumV3LimitPriceMode::AutoSide,
            83.64,
            84.15,
            bid,
            ask,
            0.01,
            83.95,
            5.0,
        );
        match d {
            PassiveLimitDecision::Place { adjusted_price, .. } => {
                assert!(adjusted_price > bid);
                assert!(adjusted_price <= ask + 1e-12);
            }
            PassiveLimitDecision::Skip { reason, .. } => {
                panic!("expected Place, got Skip {:?}", reason);
            }
        }
    }

    #[test]
    fn short_skip_when_post_only_cannot_sit_strictly_above_bid() {
        let _ = std::env::remove_var("V3_LIMIT_DIAG");
        // Зона целиком ниже best bid; ask вне [zh] после tol — нельзя безопасно встать maker sell > bid в зоне.
        let bid = 50.0_f64;
        let ask = 50.01_f64;
        // zh * (1+tol) < ask, чтобы ask не считался внутри зоны и не было Place на ask.
        let zone_low = 49.93_f64;
        let zone_high = 49.95_f64;
        let pullback = 49.94_f64;
        let d = compute_v3_passive_limit_price(
            sym(),
            false,
            MomentumV3LimitPriceMode::AutoSide,
            zone_low,
            zone_high,
            bid,
            ask,
            0.01,
            pullback,
            5.0,
        );
        assert!(
            matches!(
                d,
                PassiveLimitDecision::Skip {
                    reason: V3PassiveUnsafeReason::PostOnlyCross,
                    ..
                }
            ),
            "expected Skip PostOnlyCross, got {:?}",
            d
        );
    }

    #[test]
    fn invalid_book_skips_no_place() {
        let _ = std::env::remove_var("V3_LIMIT_DIAG");
        let d = compute_v3_passive_limit_price(
            sym(),
            true,
            MomentumV3LimitPriceMode::AutoSide,
            80.0,
            90.0,
            f64::NAN,
            85.0,
            0.01,
            84.0,
            5.0,
        );
        assert!(matches!(
            d,
            PassiveLimitDecision::Skip {
                reason: V3PassiveUnsafeReason::InvalidBook,
                ..
            }
        ));
    }
}

#[cfg(test)]
mod momentum_v3_universe_resolution_tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::config::{AppConfig, Config};

    #[test]
    fn explicit_momentum_v3_symbols_wins_over_m2_universe() {
        let global = vec![
            "A/USDT:USDT".into(),
            "B/USDT:USDT".into(),
            "C/USDT:USDT".into(),
        ];
        let m2 = vec!["A/USDT:USDT".into(), "C/USDT:USDT".into()];
        let explicit = Some(vec!["B/USDT:USDT".into()]);
        let r = resolve_momentum_v3_universe(&global, &m2, &explicit, "all_m2_universe");
        assert_eq!(r.effective_mode, "explicit");
        assert_eq!(r.symbols, vec!["B/USDT:USDT".to_string()]);
    }

    #[test]
    fn all_m2_universe_returns_m2_runtime_symbols() {
        let global = vec!["X/USDT:USDT".into()];
        let m2 = vec!["M2A/USDT:USDT".into(), "M2B/USDT:USDT".into()];
        let r = resolve_momentum_v3_universe(&global, &m2, &None, "all_m2_universe");
        assert_eq!(r.effective_mode, "all_m2_universe");
        assert_eq!(r.symbols, m2);
    }

    #[test]
    fn empty_explicit_all_m2_empty_m2_non_empty_global_fallback() {
        let global = vec!["G/USDT:USDT".into()];
        let m2: Vec<String> = vec![];
        let r = resolve_momentum_v3_universe(&global, &m2, &None, "all_m2_universe");
        assert_eq!(r.effective_mode, "global_fallback");
        assert_eq!(r.symbols, global);
    }

    #[test]
    fn empty_explicit_list_falls_through_like_absent() {
        let global = vec!["A/USDT:USDT".into()];
        let r = resolve_momentum_v3_universe(&global, &global, &Some(vec![]), "all_m2_universe");
        assert_eq!(r.effective_mode, "all_m2_universe");
        assert_eq!(r.symbols, global);
    }

    #[test]
    fn empty_everything_returns_empty() {
        let global: Vec<String> = vec![];
        let m2: Vec<String> = vec![];
        let r = resolve_momentum_v3_universe(&global, &m2, &None, "all_m2_universe");
        assert!(r.symbols.is_empty());
        assert_eq!(r.effective_mode, "empty");
    }

    #[test]
    fn resolved_legacy_matches_explicit_intersection() {
        let global = vec!["A/USDT:USDT".into(), "B/USDT:USDT".into()];
        let exp = Some(vec!["B/USDT:USDT".into()]);
        let r = resolve_momentum_v3_universe(&global, &global, &exp, "all_m2_universe");
        let legacy = resolved_v3_trading_symbols(&global, &exp);
        assert_eq!(r.symbols, legacy);
    }

    #[test]
    fn preentry_tick_for_symbol_in_resolved_universe() {
        let mut app = AppConfig::default();
        app.sentinel.momentum_v3_enabled = true;
        app.sentinel.momentum_v3_breakout_source = "v3_impulse".into();
        let mut cfg = Config::from_app_config(&app);
        cfg.momentum_v3_symbols = Some(vec!["Z/USDT:USDT".into()]);
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_preentry_orderbook_tick(
            &agg,
            &cfg,
            "Z/USDT:USDT",
            false,
            false,
            false,
            true,
            false,
            false,
            0,
            99,
            false,
            false,
            false,
            true,
            false,
            false,
            false,
            false,
            100.0,
            101.0,
            0.01,
            1.0,
            false,
            false,
            None,
        );
        assert_eq!(agg.lock().unwrap().c.tick_seen, 1);
    }

    #[test]
    fn v3_allowed_symbol_matches_bybit_linear_id() {
        let v = Some(vec!["BTC/USDT:USDT".to_string()]);
        assert!(momentum_v3_symbol_in_universe("BTCUSDT", &v));
        assert!(momentum_v3_symbol_in_universe("BTC/USDT:USDT", &v));
        assert_eq!(normalize_ccxt_linear_symbol("BTCUSDT"), "BTC/USDT:USDT");
    }

    #[test]
    fn preentry_counts_ticks_when_v3_live_trading_false_demo() {
        let mut app = AppConfig::default();
        app.sentinel.live_trading = true;
        app.sentinel.momentum_v3_enabled = true;
        app.sentinel.momentum_v3_live_trading = false;
        app.sentinel.momentum_v3_breakout_source = "v3_impulse".into();
        let mut cfg = Config::from_app_config(&app);
        cfg.momentum_v3_enabled = true;
        cfg.momentum_v3_live_trading = false;
        cfg.momentum_v3_symbols = Some(vec!["Z/USDT:USDT".into()]);
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_preentry_orderbook_tick(
            &agg,
            &cfg,
            "Z/USDT:USDT",
            false,
            false,
            false,
            true,
            false,
            false,
            0,
            99,
            false,
            false,
            false,
            false, // entry_allows_m2: V2 candle path off
            true,  // live_trading
            false,
            false,
            true,
            100.0,
            101.0,
            0.01,
            1.0,
            false,
            false,
            None,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.tick_seen, 1);
        assert_eq!(c.symbol_allowed, 1);
        assert_eq!(c.market_ready, 1);
    }

    #[test]
    fn pipeline_outer_allows_v3_when_m2_candle_path_disabled() {
        assert!(momentum_entry_pipeline_outer_allow(
            false, // m2 candle path off
            true, true, true, false, false, false, false, 0, 10,
        ));
    }

    #[test]
    fn ready_to_limit_seen_block_pending_order_counters() {
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        bump_ready_to_limit_seen(&agg);
        record_ready_to_limit_block(&agg, ReadyToLimitBlockKind::PendingOrder);
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.ready_to_limit_seen_5m, 1);
        assert_eq!(c.ready_to_limit_block_pending_order_5m, 1);
        assert_eq!(c.ready_to_limit_attempt_5m, 0);
    }

    #[test]
    fn ready_to_limit_attempt_bumps_separate_from_blocks() {
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        bump_ready_to_limit_attempt(&agg);
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.ready_to_limit_attempt_5m, 1);
    }

    #[test]
    fn preentry_agg_limit_price_and_risk_skip_seen_vs_logged() {
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        bump_v3_limit_price_seen(&agg);
        bump_v3_limit_price_seen(&agg);
        bump_v3_limit_price_logged(&agg);
        bump_v3_risk_backoff_skip_seen(&agg);
        bump_v3_risk_backoff_skip_seen(&agg);
        bump_v3_risk_backoff_skip_seen(&agg);
        bump_v3_risk_backoff_skip_logged(&agg);
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.v3_limit_price_seen_5m, 2);
        assert_eq!(c.v3_limit_price_logged_5m, 1);
        assert_eq!(c.v3_risk_backoff_skip_seen_5m, 3);
        assert_eq!(c.v3_risk_backoff_skip_logged_5m, 1);
    }

    #[test]
    fn classify_v3_sym_inactive_live_trading_requires_v3_live() {
        assert_eq!(
            classify_v3_sym_inactive_block(true, true, true, false),
            ReadyToLimitBlockKind::LiveGate
        );
    }
}

#[cfg(test)]
mod v3_pullback_fsm_instr_tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::config::{AppConfig, Config};
    use crate::strategy::momentum_v2::PullbackResult;

    fn cfg_v3(sym: &str) -> Config {
        let mut app = AppConfig::default();
        app.sentinel.momentum_v3_enabled = true;
        app.sentinel.momentum_v3_breakout_source = "v3_impulse".into();
        let mut cfg = Config::from_app_config(&app);
        cfg.momentum_v3_enabled = true;
        cfg.momentum_v3_symbols = Some(vec![sym.to_string()]);
        cfg
    }

    fn reset_sample_lock() {
        if let Ok(mut g) = super::V3_PB_FSM_SAMPLE.lock() {
            g.window_key = u64::MAX;
            g.n_logged = 0;
        }
    }

    #[test]
    fn waiting_runaway_increments_fsm_and_reason() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            500_000,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Waiting,
            "waiting_long_price_above_zone_high",
            true,
            100.0,
            100.2,
            101.0,
            99.0,
            97.0,
            100.5,
            0.003,
            50,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.pullback_fsm_active, 1);
        assert_eq!(c.pullback_waiting, 1);
        assert_eq!(c.pullback_reject_runaway_5m, 1);
        assert_eq!(c.limit_block_waiting_5m, 1);
        assert_eq!(c.limit_block_no_ready_5m, 1);
        assert!((pullback_reason_coverage_ratio(&c) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn in_zone_increments_zone_bucket() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            500_000,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::InZone,
            "in_zone_long",
            true,
            100.0,
            100.1,
            99.8,
            99.0,
            97.0,
            100.5,
            0.003,
            10,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.pullback_reject_zone_not_touched_5m, 1);
        assert_eq!(c.limit_block_waiting_5m, 1);
        assert!((pullback_reason_coverage_ratio(&c) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn expired_increments_ttl_and_limit_expired() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            500_000,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Expired,
            "expired_max_pullback_time_ms",
            true,
            100.0,
            100.0,
            100.0,
            100.0,
            97.0,
            103.0,
            0.003,
            999_000,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.pullback_expired_5m, 1);
        assert_eq!(c.pullback_reject_ttl_5m, 1);
        assert_eq!(c.limit_block_expired_5m, 1);
        assert_eq!(c.limit_block_no_ready_5m, 1);
        assert!((pullback_reason_coverage_ratio(&c) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn failed_increments_runaway_bucket_and_limit_failed() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            500_000,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Failed,
            "failed_long_price_below_zone_low",
            true,
            100.0,
            100.0,
            90.0,
            90.0,
            97.0,
            103.0,
            0.003,
            100,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.pullback_cancelled_5m, 1);
        assert_eq!(c.pullback_reject_runaway_5m, 1);
        assert_eq!(c.limit_block_failed_5m, 1);
        assert!((pullback_reason_coverage_ratio(&c) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn ready_tick_coverage_and_no_limit_block_when_not_pre_confirmed() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            500_000,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Ready,
            "ready_long_bounce_ok",
            true,
            100.0,
            100.0,
            100.05,
            99.9,
            97.0,
            103.0,
            0.003,
            200,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.pullback_fsm_ready_tick_5m, 1);
        assert_eq!(c.limit_block_no_ready_5m, 0);
        assert!((pullback_reason_coverage_ratio(&c) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn mixed_window_coverage_ratio_one() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        let w = 900_000u64;
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            w,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Waiting,
            "waiting_long_reclaim_pullback_not_started",
            true,
            100.0,
            100.0,
            99.9,
            99.9,
            97.0,
            103.0,
            0.003,
            1,
            60_000,
            false,
        );
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            w,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::InZone,
            "in_zone_long",
            true,
            100.0,
            100.0,
            99.85,
            99.8,
            97.0,
            103.0,
            0.003,
            2,
            60_000,
            false,
        );
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            w,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Ready,
            "ready_long_bounce_ok",
            true,
            100.0,
            100.0,
            100.1,
            99.8,
            97.0,
            103.0,
            0.003,
            3,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        assert_eq!(c.pullback_fsm_active, 3);
        assert!((pullback_reason_coverage_ratio(&c) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn limit_block_subcounts_sum_to_no_ready() {
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        let w = 1_200_000u64;
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            w,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Waiting,
            "waiting_short_price_below_zone_low",
            false,
            100.0,
            100.0,
            99.0,
            99.0,
            97.0,
            103.0,
            0.003,
            1,
            60_000,
            false,
        );
        record_v3_pullback_fsm_orderbook_tick(
            &agg,
            w,
            &cfg,
            "BTC/USDT:USDT",
            PullbackResult::Expired,
            "expired_max_pullback_time_ms",
            false,
            100.0,
            100.0,
            100.0,
            99.0,
            97.0,
            103.0,
            0.003,
            9_000_000,
            60_000,
            false,
        );
        let c = agg.lock().unwrap().c.clone();
        let sub = c
            .limit_block_waiting_5m
            .saturating_add(c.limit_block_expired_5m)
            .saturating_add(c.limit_block_failed_5m)
            .saturating_add(c.limit_block_unknown_5m)
            .saturating_add(c.limit_block_no_state_5m);
        assert_eq!(sub, c.limit_block_no_ready_5m);
    }

    #[test]
    fn fsm_sample_emits_up_to_three_per_wall_window() {
        reset_sample_lock();
        let cfg = cfg_v3("BTC/USDT:USDT");
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        let w = 2_000_000u64;
        for i in 0..4u64 {
            record_v3_pullback_fsm_orderbook_tick(
                &agg,
                w,
                &cfg,
                "BTC/USDT:USDT",
                PullbackResult::Waiting,
                "waiting_long_reclaim_pullback_not_started",
                true,
                100.0,
                100.0,
                99.9 + i as f64 * 0.001,
                99.9,
                97.0,
                103.0,
                0.003,
                i,
                60_000,
                false,
            );
        }
        let n = super::V3_PB_FSM_SAMPLE.lock().unwrap().n_logged;
        assert_eq!(n, 3);
    }

    #[test]
    fn order_lock_skip_counter_increments() {
        use std::sync::{Arc, Mutex};
        let agg = Arc::new(Mutex::new(MomentumV3PreentryAgg::default()));
        bump_v3_order_lock_skip(&agg);
        bump_v3_order_lock_skip(&agg);
        let g = agg.lock().unwrap();
        assert_eq!(g.c.v3_order_lock_skip_5m, 2);
    }

    #[test]
    fn tpsl_skip_zero_detail_for_strategy_reconcile() {
        let d = format!("{}: flat", crate::bybit::TPSL_SKIP_ZERO_POSITION_CONFIRMED);
        assert!(d.contains(crate::bybit::TPSL_SKIP_ZERO_POSITION_CONFIRMED));
    }
}
