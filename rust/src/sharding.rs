//! 4.1 Symbol Sharding: роутинг событий по hash(symbol) % N.
//! Step 4: Lock-free — Market Data приходит по crossbeam, роутер в sync-потоке (recv без await), рассылка в flume shards.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use crate::pool_manager::PooledEvent;
use crate::sentinel_types::{GatewayResult, MarketEventEnvelope};
use crossbeam_channel::{Receiver as CrossbeamReceiver, Sender as CrossbeamSender};

/// Детерминированный шард по символу: один символ всегда в одном шарде.
#[inline]
pub fn shard_for(symbol: &str, num_shards: usize) -> usize {
    if num_shards == 0 {
        return 0;
    }
    let mut h = DefaultHasher::new();
    symbol.hash(&mut h);
    (h.finish() as usize) % num_shards
}

/// Router (async, flume): забирает из rx_market, по shard_for(symbol) отправляет в tx_shards[i]. Оставлен для совместимости.
pub async fn run_market_router(
    rx: flume::Receiver<MarketEventEnvelope>,
    tx_shards: Vec<flume::Sender<MarketEventEnvelope>>,
) {
    let n = tx_shards.len();
    while let Ok(envelope) = rx.recv_async().await {
        let shard = shard_for(envelope.symbol(), n);
        if let Some(tx) = tx_shards.get(shard) {
            let _ = tx.send(envelope);
        }
    }
    tracing::info!("[SHARDING] Market router stopped");
}

/// Lock-free router: sync-поток, crossbeam → crossbeam шарды. P5: `PooledEvent` (возврат в пул по Drop).
pub fn run_market_router_sync(
    rx: CrossbeamReceiver<PooledEvent>,
    tx_shards: Vec<CrossbeamSender<PooledEvent>>,
) {
    let n = tx_shards.len();
    while let Ok(pooled) = rx.recv() {
        let shard = shard_for(pooled.symbol.as_str(), n);
        if let Some(tx) = tx_shards.get(shard) {
            let _ = tx.send(pooled);
        }
    }
    tracing::info!("[SHARDING] Market router (sync) stopped");
}

/// Result Dispatcher: забирает из rx_result, по данным результата (symbol) отправляет в соответствующий tx_shard.
pub async fn run_result_dispatcher(
    rx: flume::Receiver<GatewayResult>,
    tx_shards: Vec<flume::Sender<GatewayResult>>,
) {
    let n = tx_shards.len();
    while let Ok(result) = rx.recv_async().await {
        let shard = shard_for(result.symbol(), n);
        if let Some(tx) = tx_shards.get(shard) {
            let _ = tx.send(result);
        }
    }
    tracing::info!("[SHARDING] Result dispatcher stopped");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_for_deterministic() {
        assert_eq!(shard_for("BTC/USDT:USDT", 4), shard_for("BTC/USDT:USDT", 4));
        assert_eq!(shard_for("ETH/USDT:USDT", 4), shard_for("ETH/USDT:USDT", 4));
    }

    #[test]
    fn shard_for_in_range() {
        for n in 1..=16 {
            let s = shard_for("BTC/USDT:USDT", n);
            assert!(s < n, "shard {} must be < {}", s, n);
        }
    }

    #[test]
    fn shard_for_zero_shards() {
        assert_eq!(shard_for("BTC/USDT:USDT", 0), 0);
    }
}
