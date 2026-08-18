//! Independent protection watchdog: exchange position size>0 must have covering StopLoss.
//! Not gated on emergency_lock / local OpenPosition (SOL TTL race failure mode).

use std::sync::Arc;
use std::time::Duration;

use crate::exchange::ExchangeClient;
use crate::risk_gate::RiskGate;
use crate::v3_ttl_fill_race::{
    clear_planned_sl, planned_sl_for, protection_watchdog_decide, ProtectionWatchdogAction,
};

const DEFAULT_INTERVAL_SEC: u64 = 5;

/// Exchange risk row: size + attached position stopLoss (if any).
#[derive(Debug, Clone)]
pub struct PositionRiskRow {
    pub symbol: String,
    pub side: String,
    pub size: f64,
    pub stop_loss: Option<f64>,
    pub entry: f64,
}

/// True when exchange stopLoss is set and a covering StopLoss order qty >= size (if known).
pub fn active_stop_covers_full_qty(
    position_size: f64,
    position_stop_loss: Option<f64>,
    stop_order_qty: Option<f64>,
) -> bool {
    if !(position_size.is_finite() && position_size.abs() > 1e-12) {
        return true;
    }
    let sl_px_ok = position_stop_loss
        .map(|p| p.is_finite() && p > 0.0)
        .unwrap_or(false);
    if !sl_px_ok {
        return false;
    }
    match stop_order_qty {
        Some(q) if q.is_finite() => q + 1e-9 >= position_size.abs(),
        // Position-attached stopLoss without separate qty: treat as covering full position.
        None => true,
        Some(_) => false,
    }
}

/// Is planned_sl still placeable vs mark (long: sl < mark; short: sl > mark) with tick room.
pub fn planned_sl_placeable(side_long: bool, planned_sl: f64, mark: f64) -> bool {
    if !(planned_sl.is_finite() && planned_sl > 0.0 && mark.is_finite() && mark > 0.0) {
        return false;
    }
    if side_long {
        planned_sl < mark
    } else {
        planned_sl > mark
    }
}

pub async fn run_protection_watchdog_loop(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    risk_gate: Arc<RiskGate>,
    interval_sec: u64,
) {
    let sec = if interval_sec > 0 {
        interval_sec
    } else {
        DEFAULT_INTERVAL_SEC
    };
    let mut interval = tokio::time::interval(Duration::from_secs(sec));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        if let Err(e) = sweep_once(client.as_ref(), &risk_gate).await {
            tracing::warn!(target: "strategy", "[PROTECTION_WATCHDOG] sweep_err={}", e);
        }
    }
}

async fn sweep_once(
    client: &dyn ExchangeClient,
    risk_gate: &RiskGate,
) -> Result<(), String> {
    let rows = client.get_positions_risk_snapshot().await?;
    for row in rows {
        if !(row.size.is_finite() && row.size.abs() > 1e-12) {
            clear_planned_sl(&row.symbol);
            continue;
        }
        let stop_qty = client
            .fetch_active_stoploss_qty(&row.symbol)
            .await
            .ok()
            .flatten();
        let covered = active_stop_covers_full_qty(row.size, row.stop_loss, stop_qty);
        if covered {
            continue;
        }

        let planned = planned_sl_for(&row.symbol);
        let side_long = row.side.eq_ignore_ascii_case("long")
            || row.side.eq_ignore_ascii_case("buy");
        let mark = client
            .fetch_ticker(&row.symbol)
            .await
            .ok()
            .map(|(b, a, _)| (b + a) / 2.0)
            .filter(|m| m.is_finite() && *m > 0.0)
            .unwrap_or(row.entry);
        let placeable = planned
            .map(|sl| planned_sl_placeable(side_long, sl, mark))
            .unwrap_or(false);
        let action = protection_watchdog_decide(row.size, false, planned, placeable);

        tracing::error!(
            target: "strategy",
            "[P0_UNPROTECTED_POSITION] symbol={} side={} size={:.8} position_sl={:?} stop_order_qty={:?} planned_sl={:?} action={:?}",
            row.symbol,
            row.side,
            row.size,
            row.stop_loss,
            stop_qty,
            planned,
            action
        );

        // Fail-closed: stop new entries immediately (independent of emergency_lock).
        risk_gate.begin_entries_drain();

        match action {
            ProtectionWatchdogAction::OkCovered => {}
            ProtectionWatchdogAction::RestorePlannedSl { planned_sl } => {
                match client
                    .set_trading_stop(
                        &row.symbol,
                        None,
                        Some(planned_sl),
                        Some(side_long),
                    )
                    .await
                {
                    Ok(()) => {
                        tracing::warn!(
                            target: "strategy",
                            "[PROTECTION_WATCHDOG_SL_RESTORED] symbol={} planned_sl={:.8}",
                            row.symbol,
                            planned_sl
                        );
                    }
                    Err(e) => {
                        tracing::error!(
                            target: "strategy",
                            "[PROTECTION_WATCHDOG_SL_RESTORE_FAIL] symbol={} err={} — fail-closed market close",
                            row.symbol,
                            e
                        );
                        fail_closed_close(client, &row).await;
                    }
                }
            }
            ProtectionWatchdogAction::FailClosedMarketClose => {
                fail_closed_close(client, &row).await;
            }
        }
    }
    Ok(())
}

async fn fail_closed_close(client: &dyn ExchangeClient, row: &PositionRiskRow) {
    let mgn = "cross";
    match client
        .close_position_order(&row.symbol, &row.side, row.size, Some(mgn), None)
        .await
    {
        Ok(_) => {
            tracing::error!(
                target: "strategy",
                "[PROTECTION_WATCHDOG_FAIL_CLOSED_CLOSE] symbol={} size={:.8}",
                row.symbol,
                row.size
            );
            clear_planned_sl(&row.symbol);
        }
        Err(e) => {
            tracing::error!(
                target: "strategy",
                "[PROTECTION_WATCHDOG_FAIL_CLOSED_CLOSE_ERR] symbol={} err={}",
                row.symbol,
                e
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn i_unprotected_without_sl() {
        assert!(!active_stop_covers_full_qty(65.0, None, None));
        assert!(!active_stop_covers_full_qty(65.0, Some(0.0), Some(65.0)));
        assert!(active_stop_covers_full_qty(65.0, Some(76.99), None));
        assert!(active_stop_covers_full_qty(65.0, Some(76.99), Some(65.0)));
        assert!(!active_stop_covers_full_qty(65.0, Some(76.99), Some(10.0)));
    }

    #[test]
    fn watchdog_full_coverage_ok() {
        assert!(active_stop_covers_full_qty(1.71, Some(1922.8), Some(1.71)));
        assert_eq!(
            protection_watchdog_decide(1.71, true, Some(1922.8), true),
            ProtectionWatchdogAction::OkCovered
        );
    }

    #[test]
    fn watchdog_partial_sl_qty_fail_closed_or_restore() {
        // Stop order qty < position → not covering.
        assert!(!active_stop_covers_full_qty(65.0, Some(76.99), Some(10.0)));
        let a = protection_watchdog_decide(65.0, false, Some(76.99), true);
        assert_eq!(a, ProtectionWatchdogAction::RestorePlannedSl { planned_sl: 76.99 });
    }

    #[test]
    fn watchdog_stale_planned_sl_not_placeable() {
        // Long: planned_sl above mark → not placeable → fail-closed.
        assert!(!planned_sl_placeable(true, 1930.0, 1920.0));
        let a = protection_watchdog_decide(1.0, false, Some(1930.0), false);
        assert_eq!(a, ProtectionWatchdogAction::FailClosedMarketClose);
    }

    #[test]
    fn placeable_side_aware() {
        assert!(planned_sl_placeable(false, 76.99, 76.5)); // short SL above mark
        assert!(!planned_sl_placeable(false, 76.99, 77.5));
        assert!(planned_sl_placeable(true, 1900.0, 1920.0));
        assert!(!planned_sl_placeable(true, 1930.0, 1920.0));
    }
}
