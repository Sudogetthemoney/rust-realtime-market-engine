//! P5: Notification Worker — exchange-truth closed-PnL aggregation + Telegram exit.
//!
//! ACCOUNTING_PENDING never fabricates final PnL. Incomplete ledgers are enqueued to a
//! durable outbox and retried until full-trade reconcile, then CLOSED exactly once.

use std::sync::Arc;
use std::time::Duration;

use crate::accounting_outbox::AccountingOutbox;
use crate::core::{estimated_gross_closed_pnl_usd, NotificationManager};
use crate::exchange::ExchangeClient;
use crate::lifecycle_finalize::closed_telegram_idempotency_key;
use crate::sentinel_types::NotifyExitRequest;
use crate::trade_accounting::{
    aggregate_closed_pnl_rows, classify_exit_reason, exit_reason_telegram_label,
    is_trade_finalizable, ExitReasonCode,
};
use crate::trade_tracker::{StrategyKind, TradeTracker};

/// Pure policy (A2): decide whether to suppress normal user-facing CLOSE TG
/// for a synthetic reconciliation request that has no exchange-side PnL.
#[inline]
pub fn should_suppress_synthetic_close(
    synthetic_recovery: bool,
    actual_pnl_from_exchange: Option<f64>,
) -> bool {
    synthetic_recovery && actual_pnl_from_exchange.is_none()
}

/// Resolve full-trade NET + exit VWAP from exchange ledger rows.
pub fn resolve_full_trade_exchange_pnl(
    rows: &[crate::trade_accounting::ClosedPnlRow],
    entry_px: f64,
    entry_qty: f64,
) -> Option<(f64, f64, f64, bool)> {
    if rows.is_empty() || !(entry_px > 0.0) || !(entry_qty > 0.0) {
        return None;
    }
    let (net, exit_vwap, exit_qty, qty_ok) = aggregate_closed_pnl_rows(rows, entry_px, entry_qty);
    if exit_qty <= 0.0 {
        return None;
    }
    let finalizable = is_trade_finalizable(0.0, exit_qty, entry_qty, (entry_qty * 1e-6).max(1e-8));
    Some((net, exit_vwap, exit_qty, finalizable && qty_ok))
}

fn remap_exit_reason(req: &NotifyExitRequest) -> Option<&'static str> {
    let r = req.reason.as_str();
    if req.be_triggered
        && (r.eq_ignore_ascii_case("DUST")
            || r.eq_ignore_ascii_case("RECONCILED_DUST_AFTER_TP")
            || r.eq_ignore_ascii_case("closed_externally")
            || r.eq_ignore_ascii_case("SL")
            || r.is_empty())
    {
        return Some(exit_reason_telegram_label(ExitReasonCode::BeStop));
    }
    if r.eq_ignore_ascii_case("DUST") || r.eq_ignore_ascii_case("RECONCILED_DUST_AFTER_TP") {
        let entry_qty = req.contracts_opened_max.max(req.fill_sz);
        let residual = req.fill_sz;
        if residual > entry_qty * 0.05 {
            return Some(exit_reason_telegram_label(ExitReasonCode::ExternalReconciled));
        }
        let code = classify_exit_reason(
            "CreateByUser",
            "",
            req.be_triggered,
            true,
            residual,
            residual.max(1e-12),
            residual.max(1e-12),
        );
        return Some(exit_reason_telegram_label(code));
    }
    None
}

fn now_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

async fn emit_closed_once(
    outbox: &AccountingOutbox,
    client: &Arc<dyn ExchangeClient + Send + Sync>,
    notifications: &Option<Arc<NotificationManager>>,
    trade_tracker: &Option<Arc<TradeTracker>>,
    mut req: NotifyExitRequest,
    actual: f64,
    exit_vwap: f64,
) {
    let lifecycle_id = req.open_order_id.as_str().trim().to_string();
    if lifecycle_id.is_empty() {
        tracing::warn!(
            target: "strategy",
            "[CLOSED_SKIP_EMPTY_LIFECYCLE] symbol={}",
            req.symbol.as_str()
        );
        return;
    }
    if !outbox.mark_closed_emitted(&lifecycle_id) {
        tracing::info!(
            target: "strategy",
            "[CLOSED_TG_DEDUP] key={} — duplicate CLOSED suppressed",
            closed_telegram_idempotency_key(&lifecycle_id)
        );
        return;
    }

    if exit_vwap.is_finite() && exit_vwap > 1e-12 {
        req.fill_px = exit_vwap;
        req.exit_fill_estimated = false;
    }
    let entry_qty = req.contracts_opened_max.max(req.fill_sz).max(0.0);
    if entry_qty > 0.0 {
        req.fill_sz = entry_qty;
    }
    if let Some(label) = remap_exit_reason(&req) {
        req.reason = crate::sentinel_types::close_reason_buf(label);
    }

    if req.record_session_stats {
        if let Some(ref t) = trade_tracker {
            let sk = StrategyKind::from_str(req.strategy.as_str());
            let side = if req.direction_long { "long" } else { "short" };
            t.record_close(
                req.symbol.as_str(),
                side,
                req.fill_px,
                entry_qty,
                Some(actual),
                req.reason.as_str(),
                sk,
                req.hold_duration_ms,
                req.entry_price,
                None,
            );
        }
    }

    if let Some(ref n) = notifications {
        let ct_val = client
            .get_instrument_info_cached(req.symbol.as_str())
            .await
            .ok()
            .map(|(c, _, _, _, _, _, _)| c)
            .unwrap_or(1.0);
        let sk = StrategyKind::from_str(req.strategy.as_str());
        let st_stats = trade_tracker
            .as_ref()
            .map(|t| t.get_strategy_stats(sk))
            .unwrap_or(crate::trade_tracker::StrategyStats {
                closed: 0,
                stops: 0,
                pnl: 0.0,
            });
        let (session_pnl, closed, stops) = trade_tracker
            .as_ref()
            .map(|t| t.get_stats())
            .unwrap_or((0.0, 0, 0));
        let estimated_gross = estimated_gross_closed_pnl_usd(&req, ct_val);
        let recon = {
            use rust_decimal::Decimal;
            use std::str::FromStr;
            let net_d = Decimal::from_str(&format!("{:.8}", actual)).unwrap_or(Decimal::ZERO);
            let gross_d = estimated_gross
                .and_then(|g| Decimal::from_str(&format!("{:.8}", g)).ok())
                .unwrap_or(net_d);
            let inp = crate::usdt_balance_truth::UsdtReconInputs {
                usdt_wallet_start: Decimal::ZERO,
                usdt_wallet_end: Decimal::ZERO,
                transaction_changes: vec![],
                gross_price_pnl: gross_d,
                maker_fees: Decimal::ZERO,
                taker_fees: Decimal::ZERO,
                funding: Decimal::ZERO,
                closed_pnl_rows: vec![net_d],
                non_trade_cash_flows: Decimal::ZERO,
                concurrent_other_positions: false,
                external_transfer: false,
                bonus_borrow_interest: false,
                start_balance_reconstructed: false,
            };
            let mut r = crate::usdt_balance_truth::reconcile_usdt_session(&inp);
            // Per-trade wallet not available until session START/END snapshots exist.
            r.usdt_balance_reconciliation =
                crate::usdt_balance_truth::WalletReconStatus::NotApplicable;
            r.session_balance_reconciliation =
                crate::usdt_balance_truth::WalletReconStatus::NotApplicable;
            r.per_trade_wallet_delta_attributable = false;
            r
        };
        let _ = n
            .notify_exit_from_request_with_usdt_recon(
                &req,
                ct_val,
                Some(actual),
                estimated_gross,
                session_pnl,
                closed,
                stops,
                &st_stats,
                Some(&recon),
            )
            .await;
        tracing::info!(
            target: "strategy",
            "[TELEGRAM_CLOSED_EMITTED] lifecycle_id={} symbol={} net={:.8} key={}",
            lifecycle_id,
            req.symbol.as_str(),
            actual,
            closed_telegram_idempotency_key(&lifecycle_id)
        );
    }
    outbox.mark_done(&lifecycle_id, now_ms());
}

async fn try_resolve_full(
    client: &Arc<dyn ExchangeClient + Send + Sync>,
    req: &NotifyExitRequest,
) -> Option<(f64, f64, f64)> {
    let entry_qty = req.contracts_opened_max.max(req.fill_sz).max(0.0);
    for attempt in 0..8 {
        if let Ok(rows) = client.list_closed_pnl_rows(req.symbol.as_str()).await {
            if let Some((net, exit_vwap, exit_qty, finalizable)) =
                resolve_full_trade_exchange_pnl(&rows, req.entry_price, entry_qty)
            {
                if finalizable {
                    return Some((net, exit_vwap, exit_qty));
                }
                tracing::warn!(
                    target: "strategy",
                    "[ACCOUNTING_PENDING] lifecycle_id={} symbol={} entry_qty={:.6} exit_qty={:.6} net_partial={:.6} — waiting for full exchange ledger",
                    req.open_order_id.as_str(),
                    req.symbol.as_str(),
                    entry_qty,
                    exit_qty,
                    net
                );
            }
        }
        if attempt < 7 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    None
}

/// Managed reconciliation loop: independent of market heartbeats; runs during drain.
pub async fn run_accounting_reconciler(
    outbox: Arc<AccountingOutbox>,
    client: Arc<dyn ExchangeClient + Send + Sync>,
    notifications: Option<Arc<NotificationManager>>,
    trade_tracker: Option<Arc<TradeTracker>>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    tracing::info!(target: "strategy", "[ACCOUNTING_RECONCILER] started");
    loop {
        if *shutdown.borrow() && outbox.pending_count() == 0 {
            tracing::info!(target: "strategy", "[ACCOUNTING_RECONCILER] drain complete, exit");
            break;
        }
        let pending = outbox.snapshot_pending();
        for rec in pending {
            if outbox.is_closed_emitted(&rec.lifecycle_id) {
                outbox.mark_done(&rec.lifecycle_id, now_ms());
                continue;
            }
            match client.list_closed_pnl_rows(&rec.symbol).await {
                Ok(rows) => {
                    if let Some((net, vwap, _qty, wire)) =
                        outbox.try_finalize_from_rows(&rec, &rows)
                    {
                        let req = wire.to_request();
                        emit_closed_once(
                            &outbox,
                            &client,
                            &notifications,
                            &trade_tracker,
                            req,
                            net,
                            vwap,
                        )
                        .await;
                    } else {
                        tracing::info!(
                            target: "strategy",
                            "[ACCOUNTING_RECONCILER_RETRY] lifecycle_id={} symbol={} pending={}",
                            rec.lifecycle_id,
                            rec.symbol,
                            outbox.pending_count()
                        );
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        target: "strategy",
                        "[ACCOUNTING_RECONCILER_REST_ERR] lifecycle_id={} err={}",
                        rec.lifecycle_id,
                        e
                    );
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            _ = shutdown.changed() => {}
        }
    }
}

/// Обрабатывает запросы на уведомление о выходе: PnL с биржи и расширенный Telegram.
pub async fn run_notification_worker(
    rx: flume::Receiver<NotifyExitRequest>,
    client: Arc<dyn ExchangeClient + Send + Sync>,
    notifications: Option<Arc<NotificationManager>>,
    trade_tracker: Option<Arc<TradeTracker>>,
    notification_core: Option<usize>,
    outbox: Arc<AccountingOutbox>,
) {
    if let Some(core) = notification_core {
        crate::thread_affinity::pin_current_thread_to_core(core);
    }

    while let Ok(mut req) = rx.recv_async().await {
        let lifecycle_id = req.open_order_id.as_str().trim().to_string();
        if lifecycle_id.is_empty() {
            tracing::warn!(
                target: "strategy",
                "[NOTIFY_EXIT_MISSING_LIFECYCLE_ID] symbol={} order_id={} — cannot durable-dedupe; enqueue skipped",
                req.symbol.as_str(),
                req.order_id.as_str()
            );
        } else if outbox.is_closed_emitted(&lifecycle_id) {
            tracing::info!(
                target: "strategy",
                "[CLOSED_TG_DEDUP] key={} — duplicate CLOSED suppressed",
                closed_telegram_idempotency_key(&lifecycle_id)
            );
            continue;
        }

        if let Some(label) = remap_exit_reason(&req) {
            req.reason = crate::sentinel_types::close_reason_buf(label);
        }

        // Quick resolve; if incomplete → durable pending (NO provisional CLOSED).
        if let Some((net, vwap, _)) = try_resolve_full(&client, &req).await {
            if should_suppress_synthetic_close(req.synthetic_recovery, Some(net)) {
                // Should not happen with Some(net)
            }
            emit_closed_once(
                &outbox,
                &client,
                &notifications,
                &trade_tracker,
                req,
                net,
                vwap,
            )
            .await;
        } else {
            if should_suppress_synthetic_close(req.synthetic_recovery, None) {
                tracing::warn!(
                    target: "strategy",
                    "[SYNTHETIC_EXIT_SUPPRESSED] symbol={} reason={} — no exchange closed-PnL; enqueue skipped",
                    req.symbol.as_str(),
                    req.reason.as_str()
                );
                if let Some(ref n) = notifications {
                    n.send_warning_dedup(
                        "recovery_ghost",
                        &format!(
                            "{}: synthetic close with no matching exchange fill. Skipping CLOSE TG. Reason={}.",
                            req.symbol.as_str(),
                            req.reason.as_str()
                        ),
                        900,
                    )
                    .await;
                }
                continue;
            }
            // Flat observed → FLAT_PENDING_ACCOUNTING; never fabricate final PnL.
            outbox.enqueue_flat_pending(&req, now_ms());
            tracing::warn!(
                target: "strategy",
                "[FLAT_PENDING_ACCOUNTING] lifecycle_id={} symbol={} — durable outbox; CLOSED deferred until full ledger",
                lifecycle_id,
                req.symbol.as_str()
            );
            let _ = estimated_gross_closed_pnl_usd; // silence unused when TG deferred
        }
    }
    tracing::info!("[NOTIFICATION_WORKER] channel closed, worker stopped");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trade_accounting::ClosedPnlRow;

    #[test]
    fn synthetic_without_exchange_pnl_is_suppressed() {
        assert!(should_suppress_synthetic_close(true, None));
    }

    #[test]
    fn synthetic_with_exchange_pnl_is_not_suppressed() {
        assert!(!should_suppress_synthetic_close(true, Some(-3.2)));
        assert!(!should_suppress_synthetic_close(true, Some(0.0)));
    }

    #[test]
    fn real_close_without_exchange_pnl_is_not_suppressed() {
        assert!(!should_suppress_synthetic_close(false, None));
    }

    #[test]
    fn real_close_with_exchange_pnl_is_not_suppressed() {
        assert!(!should_suppress_synthetic_close(false, Some(1.5)));
    }

    #[test]
    fn near_aggregate_full_trade_not_first_row() {
        let rows = vec![
            ClosedPnlRow {
                order_id: "a".into(),
                closed_qty: 1042.1,
                avg_entry_price: 1.6306,
                avg_exit_price: 1.6323,
                closed_pnl: 1.09151638,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "b".into(),
                closed_qty: 2023.1,
                avg_entry_price: 1.6306,
                avg_exit_price: 1.6307,
                closed_pnl: -2.27195143,
                create_type: "CreateByStopLoss".into(),
                stop_order_type: "StopLoss".into(),
                order_type: "Market".into(),
            },
        ];
        let (net, vwap, qty, ok) =
            resolve_full_trade_exchange_pnl(&rows, 1.6306, 3065.2).expect("agg");
        assert!(ok);
        assert!((net - (-1.18043505)).abs() < 1e-6);
        assert!((qty - 3065.2).abs() < 1e-6);
        assert!(vwap > 1.63 && vwap < 1.632);
    }

    #[test]
    fn apt_partial_only_not_final() {
        let rows = vec![ClosedPnlRow {
            order_id: "a".into(),
            closed_qty: 2782.77,
            avg_entry_price: 0.6103,
            avg_exit_price: 0.6111,
            closed_pnl: 1.54644095,
            create_type: "CreateByUser".into(),
            stop_order_type: "".into(),
            order_type: "Limit".into(),
        }];
        let (_net, _vwap, _qty, ok) =
            resolve_full_trade_exchange_pnl(&rows, 0.6103, 8184.64).expect("agg");
        assert!(!ok, "partial TP must not finalize full trade");
    }

    #[test]
    fn no_market_events_still_finalizes_from_rows() {
        // C: reconciliation does not require new market ticks — pure ledger gate.
        let rows = vec![
            ClosedPnlRow {
                order_id: "a".into(),
                closed_qty: 0.88,
                avg_entry_price: 1919.1,
                avg_exit_price: 1916.95,
                closed_pnl: 1.2168552,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "b".into(),
                closed_qty: 0.85,
                avg_entry_price: 1919.1,
                avg_exit_price: 1914.81,
                closed_pnl: 2.9947353,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "c".into(),
                closed_qty: 0.87,
                avg_entry_price: 1919.1,
                avg_exit_price: 1914.04,
                closed_pnl: 3.20465355,
                create_type: "CreateByStopLoss".into(),
                stop_order_type: "StopLoss".into(),
                order_type: "Market".into(),
            },
        ];
        let (net, _, qty, ok) = resolve_full_trade_exchange_pnl(&rows, 1919.1, 2.6).unwrap();
        assert!(ok);
        assert!((net - 7.41624405).abs() < 1e-6);
        assert!((qty - 2.6).abs() < 1e-9);
    }
}
