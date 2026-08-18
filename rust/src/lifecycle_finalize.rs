//! Generic trade lifecycle finalize FSM (runtime P0).
//!
//! OPEN → PARTIALLY_CLOSED → FLAT_PENDING_ACCOUNTING → ACCOUNTING_FINALIZED → TELEGRAM_NOTIFIED
//!
//! All exit paths (TP ladder, SL, BE, trail, emergency, external, REST reconcile)
//! converge on the same flat→accounting→telegram sequence.

use crate::trade_accounting::{is_trade_finalizable, ClosedPnlRow};

/// Lifecycle finalize FSM states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleFinalizeState {
    Open,
    PartiallyClosed,
    FlatPendingAccounting,
    AccountingFinalized,
    TelegramNotified,
}

/// Trigger FLAT_PENDING_ACCOUNTING when exit qty units match entry OR exchange position is zero.
pub fn should_enter_flat_pending_accounting(
    entry_qty_units: i64,
    exit_qty_units: i64,
    exchange_position_qty: f64,
    qty_tol: f64,
) -> bool {
    if entry_qty_units > 0 && exit_qty_units == entry_qty_units {
        return true;
    }
    exchange_position_qty.is_finite() && exchange_position_qty.abs() <= qty_tol
}

/// Advance FSM on new evidence. Never skips TELEGRAM_NOTIFIED without finalized accounting.
pub fn advance_finalize_state(
    current: LifecycleFinalizeState,
    exit_qty: f64,
    entry_qty: f64,
    exchange_position_qty: f64,
    accounting_final: bool,
    telegram_sent: bool,
    qty_tol: f64,
) -> LifecycleFinalizeState {
    use LifecycleFinalizeState::*;
    match current {
        TelegramNotified => TelegramNotified,
        AccountingFinalized => {
            if telegram_sent {
                TelegramNotified
            } else {
                AccountingFinalized
            }
        }
        FlatPendingAccounting => {
            if accounting_final {
                if telegram_sent {
                    TelegramNotified
                } else {
                    AccountingFinalized
                }
            } else {
                FlatPendingAccounting
            }
        }
        Open | PartiallyClosed => {
            let flat = is_trade_finalizable(exchange_position_qty, exit_qty, entry_qty, qty_tol)
                || (exchange_position_qty.is_finite() && exchange_position_qty.abs() <= qty_tol);
            if flat {
                if accounting_final {
                    if telegram_sent {
                        TelegramNotified
                    } else {
                        AccountingFinalized
                    }
                } else {
                    FlatPendingAccounting
                }
            } else if exit_qty > qty_tol {
                PartiallyClosed
            } else {
                Open
            }
        }
    }
}

/// CLOSED Telegram idempotency key: LifecycleId + CLOSED.
pub fn closed_telegram_idempotency_key(lifecycle_id: &str) -> String {
    format!("{}|CLOSED", lifecycle_id.trim())
}

/// True when ledger rows reconcile to a full-trade finalize (position assumed flat).
pub fn ledger_ready_for_finalize(
    rows: &[ClosedPnlRow],
    entry_px: f64,
    entry_qty: f64,
) -> Option<(f64, f64, f64)> {
    let (net, vwap, exit_qty, qty_ok) =
        crate::trade_accounting::aggregate_closed_pnl_rows(rows, entry_px, entry_qty);
    let tol = (entry_qty.abs() * 1e-6).max(1e-8);
    if qty_ok && is_trade_finalizable(0.0, exit_qty, entry_qty, tol) {
        Some((net, vwap, exit_qty))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trade_accounting::ClosedPnlRow;

    #[test]
    fn flat_by_exact_qty_units() {
        assert!(should_enter_flat_pending_accounting(24937, 24937, 1.0, 1e-8));
    }

    #[test]
    fn flat_by_exchange_zero_even_if_qty_incomplete() {
        assert!(should_enter_flat_pending_accounting(24937, 16707, 0.0, 1e-8));
    }

    #[test]
    fn eth_full_tp_ladder_enters_flat_pending() {
        // TP0+TP1+TP2 exact units → flat pending regardless of path name.
        let entry = 260; // 2.60 / 0.01
        let exit = 88 + 85 + 87;
        assert_eq!(exit, entry);
        assert!(should_enter_flat_pending_accounting(entry, exit, 0.87, 1e-8));
        let st = advance_finalize_state(
            LifecycleFinalizeState::PartiallyClosed,
            2.60,
            2.60,
            0.0,
            false,
            false,
            1e-8,
        );
        assert_eq!(st, LifecycleFinalizeState::FlatPendingAccounting);
    }

    #[test]
    fn no_provisional_telegram_before_accounting() {
        let st = advance_finalize_state(
            LifecycleFinalizeState::FlatPendingAccounting,
            2.60,
            2.60,
            0.0,
            false,
            true, // would-be telegram — FSM must not jump to notified without accounting
            1e-8,
        );
        assert_eq!(st, LifecycleFinalizeState::FlatPendingAccounting);
    }

    #[test]
    fn ada_delayed_rows_finalize() {
        let partial = vec![ClosedPnlRow {
            order_id: "tp0".into(),
            closed_qty: 8478.0,
            avg_entry_price: 0.1999,
            avg_exit_price: 0.2002,
            closed_pnl: 1.86499044,
            create_type: "CreateByUser".into(),
            stop_order_type: "".into(),
            order_type: "Limit".into(),
        }];
        assert!(ledger_ready_for_finalize(&partial, 0.1999, 24937.0).is_none());

        let full = vec![
            ClosedPnlRow {
                order_id: "sl".into(),
                closed_qty: 8230.0,
                avg_entry_price: 0.1999,
                avg_exit_price: 0.2,
                closed_pnl: -0.4113354,
                create_type: "CreateByStopLoss".into(),
                stop_order_type: "StopLoss".into(),
                order_type: "Market".into(),
            },
            ClosedPnlRow {
                order_id: "tp1".into(),
                closed_qty: 8229.0,
                avg_entry_price: 0.1999,
                avg_exit_price: 0.2004,
                closed_pnl: 3.45568626,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "tp0".into(),
                closed_qty: 8478.0,
                avg_entry_price: 0.1999,
                avg_exit_price: 0.2002,
                closed_pnl: 1.86499044,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
        ];
        let (net, _vwap, qty) = ledger_ready_for_finalize(&full, 0.1999, 24937.0).expect("final");
        assert!((net - 4.9093413).abs() < 1e-6);
        assert!((qty - 24937.0).abs() < 1e-6);
        let st = advance_finalize_state(
            LifecycleFinalizeState::FlatPendingAccounting,
            qty,
            24937.0,
            0.0,
            true,
            false,
            1e-6,
        );
        assert_eq!(st, LifecycleFinalizeState::AccountingFinalized);
        let st2 = advance_finalize_state(st, qty, 24937.0, 0.0, true, true, 1e-6);
        assert_eq!(st2, LifecycleFinalizeState::TelegramNotified);
    }

    #[test]
    fn eth_full_ladder_net() {
        let rows = vec![
            ClosedPnlRow {
                order_id: "tp0".into(),
                closed_qty: 0.88,
                avg_entry_price: 1919.1,
                avg_exit_price: 1916.95,
                closed_pnl: 1.2168552,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "tp1".into(),
                closed_qty: 0.85,
                avg_entry_price: 1919.1,
                avg_exit_price: 1914.81,
                closed_pnl: 2.9947353,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "sl".into(),
                closed_qty: 0.87,
                avg_entry_price: 1919.1,
                avg_exit_price: 1914.04,
                closed_pnl: 3.20465355,
                create_type: "CreateByStopLoss".into(),
                stop_order_type: "StopLoss".into(),
                order_type: "Market".into(),
            },
        ];
        let (net, vwap, qty) = ledger_ready_for_finalize(&rows, 1919.1, 2.6).expect("eth");
        assert!((net - 7.41624405).abs() < 1e-6);
        assert!((qty - 2.6).abs() < 1e-9);
        assert!(vwap > 1915.0 && vwap < 1916.0);
    }

    #[test]
    fn ada_eth_closed_payload_regressions() {
        use crate::core::notifications::format_exit_message_html;
        use crate::sentinel_types::{
            close_reason_buf, order_id_buf, strategy_name_buf, symbol_buf, NotifyExitRequest,
            NotifyTpFlags,
        };
        use crate::trade_tracker::StrategyStats;

        let ada_rows_net = 4.9093413;
        let eth_rows_net = 7.41624405;
        let st = StrategyStats {
            closed: 1,
            stops: 0,
            pnl: ada_rows_net,
        };
        let ada = NotifyExitRequest {
            symbol: symbol_buf("ADA/USDT:USDT"),
            order_id: order_id_buf("sl"),
            open_order_id: order_id_buf("life-ada"),
            direction_long: true,
            entry_price: 0.1999,
            fill_px: 0.2002, // approx exit vwap region
            exit_fill_estimated: false,
            synthetic_recovery: false,
            fill_sz: 24937.0,
            reason: close_reason_buf("BE_STOP"),
            hold_duration_ms: 60_000,
            tp0_hit: true,
            tp1_hit: true,
            tp2_hit: false,
            tp_flags: NotifyTpFlags {
                t0: true,
                t1: true,
                t2: false,
            },
            max_unrealized_pct: 0.0,
            max_adverse_pct: 0.0,
            sl_updates_count: 1,
            be_triggered: true,
            be_sl_pending_exchange_ack: false,
            be_sl_requested_not_confirmed: false,
            be_sl_exchange_reject_events: 0,
            strategy: strategy_name_buf("MOMENTUM_V3_LIMIT_PULLBACK"),
            confidence_score: 1,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            contracts_opened_max: 24937.0,
            close_latency_ms: 0,
            sl_price_final: 0.2,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: 0.0,
            initial_risk_px: 0.0004,
            initial_sl_price: 0.1995,
            tick_size: 0.0001,
            record_session_stats: true,
        };
        let ada_msg = format_exit_message_html(&ada, Some(ada_rows_net), None, 1.0, ada_rows_net, 1, 0, &st);
        assert!(ada_msg.contains("CLOSED") || ada_msg.contains("ADA"));
        assert!(
            ada_msg.contains("+4.91 USDT") || ada_msg.contains("4.91"),
            "ada msg={}",
            ada_msg
        );
        assert!(ada_msg.contains("TP0") || ada_msg.contains("TP1"));

        let eth = NotifyExitRequest {
            symbol: symbol_buf("ETH/USDT:USDT"),
            order_id: order_id_buf("sl"),
            open_order_id: order_id_buf("life-eth"),
            direction_long: false,
            entry_price: 1919.1,
            fill_px: 1915.3,
            exit_fill_estimated: false,
            synthetic_recovery: false,
            fill_sz: 2.6,
            reason: close_reason_buf("SL"),
            hold_duration_ms: 120_000,
            tp0_hit: true,
            tp1_hit: true,
            tp2_hit: true,
            tp_flags: NotifyTpFlags {
                t0: true,
                t1: true,
                t2: true,
            },
            max_unrealized_pct: 0.0,
            max_adverse_pct: 0.0,
            sl_updates_count: 1,
            be_triggered: true,
            be_sl_pending_exchange_ack: false,
            be_sl_requested_not_confirmed: false,
            be_sl_exchange_reject_events: 0,
            strategy: strategy_name_buf("MOMENTUM_V3_LIMIT_PULLBACK"),
            confidence_score: 1,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            contracts_opened_max: 2.6,
            close_latency_ms: 0,
            sl_price_final: 1918.36,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: 0.0,
            initial_risk_px: 3.0,
            initial_sl_price: 1923.0,
            tick_size: 0.01,
            record_session_stats: true,
        };
        let st2 = StrategyStats {
            closed: 2,
            stops: 0,
            pnl: ada_rows_net + eth_rows_net,
        };
        let eth_msg =
            format_exit_message_html(&eth, Some(eth_rows_net), None, 1.0, st2.pnl, 2, 0, &st2);
        assert!(eth_msg.contains("ETH"));
        assert!(
            eth_msg.contains("+7.42 USDT") || eth_msg.contains("7.42"),
            "eth msg={}",
            eth_msg
        );
        assert!(eth_msg.contains("TP2") || eth_msg.contains("TP1"));
        // Exactly one CLOSED key per lifecycle (policy).
        assert_eq!(closed_telegram_idempotency_key("life-ada"), "life-ada|CLOSED");
        assert_eq!(closed_telegram_idempotency_key("life-eth"), "life-eth|CLOSED");
    }
}
