//! Position Reconciler (Reconciliation Service) — сверка позиций с биржей с active_trades (sentinel_positions).
//! Ghost: на бирже size > 0, в локальной мапе записи нет. Size Mismatch: запись есть, но size на бирже ≠ локальный.
//! При emergency_mode — интервал короче (10–30 с), агрессивное закрытие до нулевой экспозиции.
//! Этап 2 Deep Audit: при sentinel_reconciler_audit_only=true только логируем расхождения, не закрываем (интервал audit_interval_sec, напр. 600).

use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::config::Config;
use crate::exchange::ExchangeClient;
use crate::instrument_cache_sync::InstrumentCacheSync;
use crate::state_persistence::SentinelSnapshot;

const DEFAULT_MIN_SZ: f64 = 0.001;
/// Порог расхождения контрактов для признания Size Mismatch (доля от размера).
const SIZE_MISMATCH_EPSILON: f64 = 0.001;

/// Кандидат на закрытие: symbol, side, contracts, mgn_mode, reason, local_contracts (для лога).
#[derive(Clone)]
struct ToClose {
    symbol: String,
    side: String,
    real_contracts: f64,
    local_contracts: Option<f64>,
    mgn_mode: String,
    reason: &'static str,
}

/// Фоновая задача: раз в interval_sec (или чаще при emergency_mode) сверяет биржу с sentinel_positions,
/// закрывает маркетом Ghost / Size Mismatch / micro.
pub async fn run_position_reconciler_loop(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    sentinel_positions: Arc<
        tokio::sync::RwLock<std::collections::HashMap<String, SentinelSnapshot>>,
    >,
    instrument_cache_sync: Arc<InstrumentCacheSync>,
    config_swap: Arc<ArcSwap<Config>>,
    wake_rx: Option<flume::Receiver<()>>,
) {
    loop {
        let config = config_swap.load_full();
        let audit_only = config.app.sentinel.reconciler_audit_only;
        let interval_sec = if audit_only {
            config.app.sentinel.reconciler_audit_interval_sec
        } else if config.emergency_mode {
            config.app.sentinel.reconciler_emergency_interval_sec
        } else {
            config.app.sentinel.reconciler_interval_sec
        };
        let sleep_sec = interval_sec.max(1);
        let sleep = tokio::time::sleep(std::time::Duration::from_secs(sleep_sec));
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            _ = async {
                match &wake_rx {
                    Some(rx) => {
                        rx.recv_async().await.ok();
                    }
                    None => std::future::pending::<()>().await,
                }
            } => {
                tracing::info!("[RECONCILER] immediate run (WS disconnect wake)");
            }
            _ = &mut sleep => {}
        }
        if interval_sec > 0 {
            if let Err(e) = reconcile_once(
                client.as_ref(),
                &sentinel_positions,
                &instrument_cache_sync,
                audit_only,
            )
            .await
            {
                tracing::warn!("[RECONCILER] reconcile failed: {}", e);
            }
        }
    }
}

async fn reconcile_once(
    client: &(dyn ExchangeClient + Send + Sync),
    sentinel_positions: &Arc<
        tokio::sync::RwLock<std::collections::HashMap<String, SentinelSnapshot>>,
    >,
    instrument_cache_sync: &InstrumentCacheSync,
    audit_only: bool,
) -> Result<(), String> {
    let positions = client.get_positions().await?;
    if positions.is_empty() {
        return Ok(());
    }
    let guard = sentinel_positions.read().await;
    let mut to_close: Vec<ToClose> = Vec::new();
    for (symbol, side, real_contracts, _entry, _imr, mgn_mode, _upl, _mark, _liq, _created) in
        &positions
    {
        let real_contracts = *real_contracts;
        if real_contracts < 1e-12 {
            continue;
        }
        let min_sz = instrument_cache_sync
            .get(symbol)
            .map(|r| r.1)
            .unwrap_or(DEFAULT_MIN_SZ);
        let local = guard.get(symbol);
        let local_contracts = local.map(|s| s.contracts);
        let is_micro = real_contracts < min_sz;
        let is_ghost = local.is_none();
        let size_mismatch = local
            .map(|s| {
                let diff = (real_contracts - s.contracts).abs();
                diff > SIZE_MISMATCH_EPSILON && diff > s.contracts * SIZE_MISMATCH_EPSILON
            })
            .unwrap_or(false);

        if is_ghost {
            to_close.push(ToClose {
                symbol: symbol.clone(),
                side: side.clone(),
                real_contracts,
                local_contracts: None,
                mgn_mode: mgn_mode.clone(),
                reason: "ghost",
            });
        } else if size_mismatch {
            to_close.push(ToClose {
                symbol: symbol.clone(),
                side: side.clone(),
                real_contracts,
                local_contracts: local_contracts,
                mgn_mode: mgn_mode.clone(),
                reason: "size_mismatch",
            });
        } else if is_micro {
            to_close.push(ToClose {
                symbol: symbol.clone(),
                side: side.clone(),
                real_contracts,
                local_contracts: local_contracts,
                mgn_mode: mgn_mode.clone(),
                reason: "micro",
            });
        }
    }
    drop(guard);

    for t in to_close {
        let local_str = t
            .local_contracts
            .map(|c| format!("{:.6}", c))
            .unwrap_or_else(|| "none".to_string());
        if audit_only {
            tracing::info!(
                "[RECONCILER] Audit: mismatch for {}. Real: {:.6}, Local: {}. (reason: {}) — no close (audit_only)",
                t.symbol,
                t.real_contracts,
                local_str,
                t.reason
            );
        } else {
            tracing::info!(
                "[RECONCILER] Mismatch detected for {}. Real: {:.6}, Local: {}. Executing Market Close. (reason: {})",
                t.symbol,
                t.real_contracts,
                local_str,
                t.reason
            );
            match client
                .close_position_order(
                    &t.symbol,
                    &t.side,
                    t.real_contracts,
                    Some(&t.mgn_mode),
                    None,
                )
                .await
            {
                Ok(_) => {
                    sentinel_positions.write().await.remove(&t.symbol);
                }
                Err(e) => {
                    tracing::warn!(
                        "[RECONCILER] close_position_order {} failed: {}",
                        t.symbol,
                        e
                    );
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    Ok(())
}
