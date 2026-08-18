//! Shared tick-aware price formatting for Bybit trading-stop (V3.2).

use crate::v3_2_execution_risk_integrity::format_price_tick_exact;

/// Format SL/TP for `/v5/position/trading-stop` using instrument tickSize.
/// No `{:.4}` fallback — missing tick is an error.
pub fn format_trading_stop_price(px: f64, tick: f64) -> Result<String, String> {
    format_price_tick_exact(px, tick).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trading_stop_price_tick_matrix() {
        for tick in [0.1, 0.01, 0.001, 0.0001, 0.00001] {
            let s = format_trading_stop_price(1.234567, tick).unwrap();
            let v: f64 = s.parse().unwrap();
            let n = (v / tick).round();
            assert!((n * tick - v).abs() < tick * 1e-6);
        }
    }
}
