//! REST-сверка кошелька: equity в [WalletPositionState], available в [ShadowLedger], risk gate.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::exchange::bybit_private_ws::WalletPositionState;
use crate::exchange::ExchangeClient;
use crate::risk_gate::RiskGate;
use crate::shadow_ledger::ShadowLedger;

/// Вызов `get_balance`, обновление runtime-снимка (без изменения `Config`).
///
/// Используется из фоновой задачи в `main` по сигналу канала: периодика идёт из
/// [crate::strategy_thread::StrategyContext::on_idle_tick] (shard 0) и по `PositionClosed` (любой шард).
pub async fn sync_wallet_state(
    client: &Arc<dyn ExchangeClient + Send + Sync>,
    wallet: &Arc<WalletPositionState>,
    shadow: &Arc<ShadowLedger>,
    risk: &Arc<RiskGate>,
) {
    match client.get_balance().await {
        Ok((_total, avail, usdt_eq, _)) => {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            wallet
                .equity_bits
                .store(usdt_eq.to_bits(), Ordering::Relaxed);
            wallet.last_update_ts_ms.store(now_ms, Ordering::Relaxed);
            shadow.set_available(avail.max(0.0));
            risk.update_current_equity(usdt_eq);
            tracing::info!(
                target: "strategy",
                "[BALANCE_SYNC] REST equity={:.4} available={:.4}",
                usdt_eq,
                avail
            );
        }
        Err(e) => tracing::warn!("[BALANCE_SYNC] REST get_balance failed: {}", e),
    }
}
