//! Step 8 / Iron Sentinel 5.0 Core: Position Sweeper — сверка WS/биржевых данных и локального стейта.
//! При расхождении (orphan: нет в sentinel; micro: объём < min lot) — MarketClose (маркет-ордер).

use std::sync::Arc;

use crate::exchange::ExchangeClient;
use crate::instrument_cache_sync::InstrumentCacheSync;
use crate::state_persistence::SentinelSnapshot;

const SWEEPER_INTERVAL_SEC: u64 = 300; // 5 минут
const DEFAULT_MIN_SZ: f64 = 0.001;

/// Раз в interval_sec получает позиции с биржи, сверяет с sentinel_positions.
/// Закрывает маркетом: (1) позиции, которых нет локально (orphan), (2) контракты < min_sz (micro).
pub async fn run_position_sweeper_loop(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    sentinel_positions: Arc<
        tokio::sync::RwLock<std::collections::HashMap<String, SentinelSnapshot>>,
    >,
    instrument_cache_sync: Arc<InstrumentCacheSync>,
    interval_sec: u64,
) {
    let sec = if interval_sec > 0 {
        interval_sec
    } else {
        SWEEPER_INTERVAL_SEC
    };
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(sec));
    interval.tick().await; // первый тик сразу не ждём
    loop {
        interval.tick().await;
        if let Err(e) =
            sweep_once(client.as_ref(), &sentinel_positions, &instrument_cache_sync).await
        {
            tracing::warn!("[POSITION_SWEEPER] sweep failed: {}", e);
        }
    }
}

/// Кандидат на закрытие: symbol, side, contracts, mgn_mode, reason (orphan | micro).
struct ToClose(String, String, f64, String, &'static str);

async fn sweep_once(
    client: &(dyn ExchangeClient + Send + Sync),
    sentinel_positions: &Arc<
        tokio::sync::RwLock<std::collections::HashMap<String, SentinelSnapshot>>,
    >,
    instrument_cache_sync: &InstrumentCacheSync,
) -> Result<(), String> {
    let positions = client.get_positions().await?;
    if positions.is_empty() {
        return Ok(());
    }
    tracing::debug!(
        "[POSITION_SWEEPER] sync: exchange vs local sentinel_state ({} positions on exchange)",
        positions.len()
    );
    let guard = sentinel_positions.read().await;
    let mut to_close: Vec<ToClose> = Vec::new();
    for (symbol, side, contracts, _entry, _imr, mgn_mode, _upl, _mark, _liq, _created) in &positions
    {
        let contracts = *contracts;
        if contracts < 1e-12 {
            continue;
        }
        let min_sz = instrument_cache_sync
            .get(symbol)
            .map(|r| r.1)
            .unwrap_or(DEFAULT_MIN_SZ);
        let in_sentinel = guard.contains_key(symbol);
        let is_micro = contracts < min_sz;
        let is_orphan = !in_sentinel;
        if is_orphan || is_micro {
            let reason = if is_orphan { "orphan" } else { "micro" };
            to_close.push(ToClose(
                symbol.clone(),
                side.clone(),
                contracts,
                mgn_mode.clone(),
                reason,
            ));
        }
    }
    drop(guard);

    for ToClose(symbol, side, contracts, mgn_mode, reason) in to_close {
        tracing::info!(
            "[POSITION_SWEEPER] MarketClose {} {} contracts={} ({} — exchange vs sentinel mismatch)",
            symbol, side, contracts, reason
        );
        match client
            .close_position_order(&symbol, &side, contracts, Some(&mgn_mode), None)
            .await
        {
            Ok(_) => {
                sentinel_positions.write().await.remove(&symbol);
            }
            Err(e) => {
                tracing::warn!(
                    "[POSITION_SWEEPER] close_position_order {} failed: {}",
                    symbol,
                    e
                );
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    Ok(())
}
