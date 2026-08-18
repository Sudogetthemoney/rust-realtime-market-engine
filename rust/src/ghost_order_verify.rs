//! P11: после таймаута ghost — REST `fetch_order` перед освобождением маржи.

use std::sync::Arc;

use crate::core::NotificationManager;
use crate::exchange::ExchangeClient;
use crate::shadow_ledger::ShadowLedger;

/// After max REST attempts: classify how to reconcile shadow pending (unit-tested).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum GhostTerminalDisposition {
    /// All `fetch_order` OK with `live` — order still open; do not release; re-arm shadow pending.
    RearmStillLive,
    /// Repeated `order not found` — likely terminal on exchange (filled/cancelled); release with WARN.
    ReleaseOrderNotFound,
    /// Default: release and keep ERROR severity (true inconsistency / transport errors).
    ForceReleaseError,
}

#[must_use]
pub(crate) fn ghost_terminal_disposition(
    n_ok: u32,
    all_ok_live: bool,
    last_err: &str,
) -> GhostTerminalDisposition {
    if n_ok == 3 && all_ok_live && last_err.is_empty() {
        return GhostTerminalDisposition::RearmStillLive;
    }
    if !last_err.is_empty() && last_err.to_lowercase().contains("order not found") {
        return GhostTerminalDisposition::ReleaseOrderNotFound;
    }
    GhostTerminalDisposition::ForceReleaseError
}

/// Асинхронная верификация: ордер исчез из pending при таймауте — уточняем статус на бирже.
pub async fn verify_ghost_order_after_timeout(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    shadow: Arc<ShadowLedger>,
    order_id: String,
    pr: crate::shadow_ledger::PendingReserve,
    notifications: Option<Arc<NotificationManager>>,
    now_ms: u64,
) {
    let symbol = pr.symbol.clone();
    let notional = pr.notional;
    let age_ms = now_ms.saturating_sub(pr.ts_sent_ms);
    let strategy_s = pr.strategy.as_deref().unwrap_or("n/a");
    let setup_s = pr.setup_id.as_deref().unwrap_or("n/a");
    tracing::warn!(
        target: "alerts",
        "[GHOST_PENDING_VERIFY] order_id={} symbol={} age_ms={} strategy={} setup_id={}",
        order_id,
        symbol,
        age_ms,
        strategy_s,
        setup_s
    );
    let mut last_err = String::new();
    let mut n_ok: u32 = 0;
    let mut all_ok_live = true;
    let mut last_exchange_state = String::from("n/a");
    for attempt in 0..3 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        match client.fetch_order(symbol.as_str(), order_id.as_str()).await {
            Ok((state, _avg, _cum, _fee)) => {
                n_ok = n_ok.saturating_add(1);
                last_exchange_state.clone_from(&state);
                if state != "live" {
                    all_ok_live = false;
                }
                if state == "filled" || state == "partially_filled" {
                    tracing::warn!(
                        target: "alerts",
                        "[REST_VERIFIED_FILL_AWAIT_WS] order_id={} symbol={} state={} — REST confirmed fill; WS fill event still pending; margin reserved until WS path",
                        order_id,
                        symbol,
                        state
                    );
                    if let Some(ref n) = notifications {
                        let _ = n
                            .send_warning_dedup(
                                &format!("rest_verified_fill_await_ws_{}", order_id),
                                &format!(
                                    "[REST_VERIFIED_FILL_AWAIT_WS] order_id={} symbol={} — REST fill confirmed, awaiting private WS execution (not a ghost inconsistency)",
                                    order_id,
                                    symbol
                                ),
                                120,
                            )
                            .await;
                    }
                    // Маржа уже зарезервирована; факт фила подтвердит WS / не дублируем release.
                    return;
                }
                if state == "canceled" {
                    shadow.release(notional);
                    tracing::info!(
                        target: "alerts",
                        "[GHOST_VERIFIED_CANCEL] order_id={} symbol={}",
                        order_id,
                        symbol
                    );
                    return;
                }
                tracing::debug!(
                    "[GHOST_PENDING_VERIFY] order_id={} symbol={} state={} attempt={}",
                    order_id,
                    symbol,
                    state,
                    attempt + 1
                );
            }
            Err(e) => {
                last_err = e.clone();
                tracing::warn!(
                    "[GHOST_PENDING_VERIFY] order_id={} symbol={} attempt={} err={}",
                    order_id,
                    symbol,
                    attempt + 1,
                    e
                );
            }
        }
    }
    let disp = ghost_terminal_disposition(n_ok, all_ok_live, last_err.as_str());
    match disp {
        GhostTerminalDisposition::RearmStillLive => {
            shadow.register_pending_meta(
                order_id.as_str(),
                notional,
                now_ms,
                symbol.as_str(),
                pr.strategy.as_deref(),
                pr.setup_id.as_deref(),
            );
            tracing::warn!(
                target: "alerts",
                "[GHOST_SHADOW_PENDING_REARM] reason=rest_all_live_open_order \
                 order_id={} symbol={} notional={:.2} strategy={} setup_id={} \
                 local_pending_state=n/a gateway_pending_state=n/a exchange_order_status={} \
                 had_fill_quality_seen=n/a position_exists=n/a last_err={}",
                order_id,
                symbol,
                notional,
                strategy_s,
                setup_s,
                last_exchange_state,
                last_err
            );
            return;
        }
        GhostTerminalDisposition::ReleaseOrderNotFound => {
            shadow.release(notional);
            tracing::warn!(
                target: "alerts",
                "[GHOST_FORCE_RELEASE] reason=order_not_found_post_fill_suspected severity=warn \
                 order_id={} symbol={} notional={:.2} strategy={} setup_id={} \
                 local_pending_state=n/a gateway_pending_state=n/a exchange_order_status=n/a \
                 had_fill_quality_seen=n/a position_exists=n/a last_err={}",
                order_id,
                symbol,
                notional,
                strategy_s,
                setup_s,
                last_err
            );
            if let Some(ref n) = notifications {
                let _ = n
                    .send_warning_dedup(
                        &format!("ghost_force_release_{}", order_id),
                        &format!(
                            "[GHOST_FORCE_RELEASE] reason=order_not_found_post_fill_suspected order_id={} symbol={} notional={:.2} last_err={}",
                            order_id, symbol, notional, last_err
                        ),
                        300,
                    )
                    .await;
            }
            return;
        }
        GhostTerminalDisposition::ForceReleaseError => {
            shadow.release(notional);
            tracing::error!(
                target: "alerts",
                "[GHOST_FORCE_RELEASE] reason=verify_failed_or_inconsistent severity=error \
                 order_id={} symbol={} notional={:.2} strategy={} setup_id={} \
                 local_pending_state=n/a gateway_pending_state=n/a exchange_order_status={} \
                 had_fill_quality_seen=n/a position_exists=n/a last_err={}",
                order_id,
                symbol,
                notional,
                strategy_s,
                setup_s,
                last_exchange_state,
                last_err
            );
            if let Some(ref n) = notifications {
                let _ = n
                    .send_warning_dedup(
                        &format!("ghost_force_release_{}", order_id),
                        &format!(
                            "[GHOST_FORCE_RELEASE] reason=verify_failed_or_inconsistent order_id={} symbol={} notional={:.2} last_err={}",
                            order_id, symbol, notional, last_err
                        ),
                        300,
                    )
                    .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ghost_all_live_rearms_not_error_path() {
        assert_eq!(
            ghost_terminal_disposition(3, true, ""),
            GhostTerminalDisposition::RearmStillLive
        );
    }

    #[test]
    fn ghost_order_not_found_warn_release() {
        assert_eq!(
            ghost_terminal_disposition(0, false, "order not found"),
            GhostTerminalDisposition::ReleaseOrderNotFound
        );
    }

    #[test]
    fn ghost_mixed_errors_force_error() {
        assert_eq!(
            ghost_terminal_disposition(2, false, "timeout"),
            GhostTerminalDisposition::ForceReleaseError
        );
    }

    #[test]
    fn ghost_three_ok_but_not_all_live_force_error() {
        assert_eq!(
            ghost_terminal_disposition(3, false, ""),
            GhostTerminalDisposition::ForceReleaseError
        );
    }
}
