//! Sentinel 3.0: Absorption Trap — вход при поглощении (CVD падает/растёт при плоском движении цены) + stable_obi + microprice_velocity.
//! P6-1: альтернатива — Weighted OFI + trade imbalance.

use crate::config::Config;
use crate::delta_engine::DeltaEngine;
use crate::market::weighted_ofi::TradeImbalance;
use crate::microprice::MicropriceCalc;
use crate::stable_obi::StableOBI;
use crate::weighted_orderbook::WeightedOrderbook;

/// Порог slope CVD для long: CVD падает (delta_slope < -threshold).
const CVD_SLOPE_THRESHOLD_LONG: f64 = -0.5;
/// Порог slope CVD для short: CVD растёт (delta_slope > +threshold).
const CVD_SLOPE_THRESHOLD_SHORT: f64 = 0.5;
/// Порог slope цены (после EMA и `slope_min` в [`crate::delta_engine::DeltaEngine`]): «не падает» / «не растёт».
/// Единицы — USDT/s; для типичного ETH это обычно порядка `1e-3…1`, не 1e-4 (см. модуль `delta_engine`).
const PRICE_SLOPE_EPSILON: f64 = 0.0001;

#[derive(Clone)]
pub struct AbsorptionSignal {
    pub direction_long: bool,
    pub entry_price: f64,
    pub stable_obi: f64,
    pub microprice_velocity: f64,
    pub cvd_slope: f64,
}

/// Проверка: цена не на локальном хае (long) или не на локальном лоу (short) последних 20 тиков.
fn not_on_extreme(current_price: f64, last_prices: &[f64], direction_long: bool) -> bool {
    if last_prices.len() < 5 {
        return true;
    }
    let extreme = if direction_long {
        last_prices.iter().fold(0.0_f64, |a, &b| a.max(b))
    } else {
        last_prices.iter().fold(f64::MAX, |a, &b| a.min(b))
    };
    if direction_long {
        current_price < extreme
    } else {
        current_price > extreme
    }
}

/// Setup long: реальное поглощение продаж — CVD падает (delta_slope < -threshold) И цена НЕ падает (price_slope > -epsilon).
/// Setup short: CVD растёт (delta_slope > +threshold) И цена НЕ растёт (price_slope < +epsilon).
/// Trigger: stable_obi > obi_min И microprice_velocity в сторону (long: > 0, short: < 0).
/// Context: цена НЕ на локальном хае (long) или лоу (short) последних 20 тиков.
pub fn check_absorption(
    delta_engine: &mut DeltaEngine,
    stable_obi: &StableOBI,
    microprice: &MicropriceCalc,
    orderbook: &WeightedOrderbook,
    now_ms: u64,
    obi_min: f64,
    current_price: f64,
    last_prices: &[f64],
    symbol: &str,
) -> Option<AbsorptionSignal> {
    let obi = stable_obi.compute(now_ms);
    if obi <= obi_min {
        return None;
    }
    let vel = microprice.velocity();
    let (price_slope, delta_slope) = delta_engine.slopes(now_ms as i64, Some(symbol));
    let (s_p, s_d) = match (price_slope, delta_slope) {
        (Some(p), Some(d)) => (p, d),
        _ => return None,
    };

    let (direction_long, vel_ok) = if s_d < CVD_SLOPE_THRESHOLD_LONG && s_p > -PRICE_SLOPE_EPSILON {
        if vel <= 0.0 {
            return None;
        }
        (true, true)
    } else if s_d > CVD_SLOPE_THRESHOLD_SHORT && s_p < PRICE_SLOPE_EPSILON {
        if vel >= 0.0 {
            return None;
        }
        (false, true)
    } else {
        return None;
    };

    if !vel_ok {
        return None;
    }
    if !not_on_extreme(current_price, last_prices, direction_long) {
        return None;
    }

    let (bids, asks) = orderbook.top_n_levels(5);
    let best_bid = bids.first().map(|(p, _)| *p).unwrap_or(0.0);
    let best_ask = asks.first().map(|(p, _)| *p).unwrap_or(0.0);
    if best_bid <= 0.0 || best_ask <= 0.0 {
        return None;
    }
    let tick = (best_ask - best_bid).max(0.0001);
    let entry_price = if direction_long {
        best_bid + tick
    } else {
        (best_ask - tick).max(0.0)
    };
    Some(AbsorptionSignal {
        direction_long,
        entry_price,
        stable_obi: obi,
        microprice_velocity: vel,
        cvd_slope: s_d,
    })
}

/// P6-1: WOFI + trade imbalance + OBI (без CVD slope).
pub fn check_absorption_wofi(
    stable_obi: &StableOBI,
    orderbook: &WeightedOrderbook,
    trade_imbalance: &TradeImbalance,
    wofi_smoothed: f64,
    now_ms: u64,
    obi_min_abs: f64,
    config: &Config,
    current_price: f64,
    last_prices: &[f64],
) -> Option<AbsorptionSignal> {
    let obi = stable_obi.compute(now_ms);
    let imb = trade_imbalance.imbalance();
    let w_th = config.wofi_threshold_long;
    let imb_min = config.trade_imbalance_min;

    let direction_long = if wofi_smoothed > w_th && imb > imb_min && obi > obi_min_abs {
        true
    } else if wofi_smoothed < -w_th && imb < -imb_min && obi < -obi_min_abs {
        false
    } else {
        return None;
    };

    if !not_on_extreme(current_price, last_prices, direction_long) {
        return None;
    }

    let (bids, asks) = orderbook.top_n_levels(5);
    let best_bid = bids.first().map(|(p, _)| *p).unwrap_or(0.0);
    let best_ask = asks.first().map(|(p, _)| *p).unwrap_or(0.0);
    if best_bid <= 0.0 || best_ask <= 0.0 {
        return None;
    }
    let tick = (best_ask - best_bid).max(0.0001);
    let entry_price = if direction_long {
        best_bid + tick
    } else {
        (best_ask - tick).max(0.0)
    };
    let vel = if direction_long { 1.0 } else { -1.0 };
    Some(AbsorptionSignal {
        direction_long,
        entry_price,
        stable_obi: obi,
        microprice_velocity: vel,
        cvd_slope: wofi_smoothed,
    })
}
