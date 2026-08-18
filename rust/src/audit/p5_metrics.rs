//! P5: чистые расчёты для записей аудита и Telegram.

use chrono::TimeZone;

pub fn ts_ms_to_utc_iso(ts_ms: u64) -> String {
    use chrono::Utc;
    let secs = (ts_ms / 1000) as i64;
    let nsec = ((ts_ms % 1000) * 1_000_000) as u32;
    Utc.timestamp_opt(secs, nsec)
        .single()
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| ts_ms.to_string())
}

pub fn calc_slippage_pct(limit_price: f64, fill_price: f64, direction_long: bool) -> f64 {
    let e = limit_price.max(1e-12);
    let raw = (fill_price - e) / e * 100.0;
    if direction_long {
        raw
    } else {
        -raw
    }
}

pub fn calc_spread_pct(bid: f64, ask: f64) -> f64 {
    crate::depth::spread_pct(bid, ask)
}

pub fn calc_atr_pct(atr: f64, price: f64) -> f64 {
    if price <= 0.0 {
        return 0.0;
    }
    atr / price * 100.0
}

/// R:R до TP1: расстояние до TP1 / расстояние до SL (по цене).
pub fn calc_rr_ratio(entry: f64, sl: f64, tp1: f64, direction_long: bool) -> f64 {
    if entry <= 0.0 || tp1 <= 0.0 {
        return 0.0;
    }
    let risk = if direction_long {
        (entry - sl).abs()
    } else {
        (sl - entry).abs()
    };
    if risk < 1e-12 {
        return 0.0;
    }
    let reward = if direction_long {
        (tp1 - entry).abs()
    } else {
        (entry - tp1).abs()
    };
    reward / risk
}

pub fn calc_pnl_pct_entry_exit(entry: f64, exit: f64, direction_long: bool) -> f64 {
    let e = entry.max(1e-12);
    if direction_long {
        (exit - e) / e * 100.0
    } else {
        (e - exit) / e * 100.0
    }
}
