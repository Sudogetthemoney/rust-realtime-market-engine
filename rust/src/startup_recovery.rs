//! Восстановление состояния позиций после рестарта: синхронизация с биржей, проверка/восстановление SL и TP.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tracing::{info, warn};

use crate::config::Config;
use crate::core::NotificationManager;
use crate::engine;
use crate::exchange::ExchangeClient;
use crate::state_persistence::{
    effective_sentinel_state_path, save_sentinel_state_sync, SentinelSnapshot, SentinelTpLevel,
};

/// Default conservative staleness threshold for the startup stale-drop guard (A4).
/// Positions older than this AND not present on the exchange are silently purged.
pub const DEFAULT_STALE_RECOVERY_THRESHOLD_MS: u64 = 48 * 60 * 60 * 1000;

/// Pure logic of the A4 stale-drop guard — used by `recover_positions` and by tests.
///
/// A restored snapshot is classified as "stale orphan" if ALL are true:
///   1. exchange has no matching open position for this symbol (flat),
///   2. the snapshot is marked `RECOVERED` OR is older than `stale_threshold_ms`
///      (so we never drop a fresh legitimate position that momentarily looks
///      mis-synced with REST — only obviously abandoned ones),
///
/// Returns `(kept, dropped)`. The caller is responsible for rewriting
/// `sentinel_state.bin` with `kept` and logging each drop.
pub fn classify_stale_orphans(
    restored: &HashMap<String, SentinelSnapshot>,
    exchange_symbols: &HashSet<String>,
    now_ms: u64,
    stale_threshold_ms: u64,
) -> (
    HashMap<String, SentinelSnapshot>,
    Vec<(String, &'static str, u64)>,
) {
    let mut kept: HashMap<String, SentinelSnapshot> = HashMap::new();
    let mut dropped: Vec<(String, &'static str, u64)> = Vec::new();
    for (sym, snap) in restored.iter() {
        if exchange_symbols.contains(sym) {
            kept.insert(sym.clone(), snap.clone());
            continue;
        }
        let age_ms = now_ms.saturating_sub(snap.entry_ts_ms);
        let is_recovered_tag = snap.strategy == "RECOVERED";
        let is_stale_by_age = age_ms >= stale_threshold_ms;
        if is_recovered_tag || is_stale_by_age {
            let reason: &'static str = if is_recovered_tag {
                "recovered_tag"
            } else {
                "stale_age"
            };
            dropped.push((sym.clone(), reason, age_ms));
        } else {
            // Not on exchange, not old, not RECOVERED → conservative: keep.
            // The watchdog / feed-stale path will reconcile later.
            kept.insert(sym.clone(), snap.clone());
        }
    }
    (kept, dropped)
}

/// При старте бота до начала торговли: полная синхронизация с биржей.
/// Заполняет sentinel_positions по данным REST, при необходимости восстанавливает SL и TP.
pub async fn recover_positions(
    client: &(dyn ExchangeClient + Send + Sync),
    config: &Config,
    sentinel_positions: Arc<tokio::sync::RwLock<HashMap<String, SentinelSnapshot>>>,
    notifications: Option<Arc<NotificationManager>>,
) -> Result<(), String> {
    let positions = client.get_positions().await?;

    // A3 + A4: stale-drop guard. Run BEFORE the add loop so that a snapshot
    // restored from `sentinel_state.bin` but not present on the exchange is
    // silently purged from the runtime map AND the persisted file (write-through).
    // Conservative: RECOVERED-tagged snapshots OR snapshots older than the stale
    // threshold are dropped. Fresh legitimate positions are kept and normally
    // reconciled with exchange data below.
    let exchange_symbols: HashSet<String> = positions.iter().map(|p| p.0.clone()).collect();
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let stale_threshold_ms = DEFAULT_STALE_RECOVERY_THRESHOLD_MS;
    let (purged_kept, purged_drops) = {
        let guard = sentinel_positions.read().await.clone();
        classify_stale_orphans(&guard, &exchange_symbols, now_ms, stale_threshold_ms)
    };
    if !purged_drops.is_empty() {
        let mut guard = sentinel_positions.write().await;
        *guard = purged_kept.clone();
        drop(guard);
        // Synchronous write-through so next restart cannot replay ghosts even
        // if the process is killed before the periodic saver runs.
        if let Err(e) = save_sentinel_state_sync(effective_sentinel_state_path(), &purged_kept) {
            warn!(
                "[STARTUP_RECOVERY_STALE_DROP] write-through failed (will retry on next periodic save): {}",
                e
            );
        }
        for (sym, reason, age_ms) in &purged_drops {
            info!(
                "[STARTUP_RECOVERY_STALE_DROP] symbol={} reason={} age_ms={} exchange_flat=true — purged from runtime + sentinel_state.bin",
                sym, reason, age_ms
            );
        }
        if let Some(ref n) = notifications {
            n.send_warning_dedup(
                "recovery_stale_drop",
                &format!(
                    "Startup: purged {} stale recovered positions (exchange flat, no match).",
                    purged_drops.len()
                ),
                900,
            )
            .await;
        }
    }

    if positions.is_empty() {
        return Ok(());
    }

    let mut recovered = 0u32;
    for (
        symbol,
        side,
        contracts,
        entry_price,
        _imr,
        mgn_mode,
        _upl_ratio,
        _mark_px,
        _liq_price,
        created_ms,
    ) in positions
    {
        if contracts < 1e-9 {
            continue;
        }
        let direction_long = side == "long";
        let close_side = if direction_long { "Sell" } else { "Buy" };

        let orders = client.get_open_orders_for_recovery(&symbol).await?;
        let sl_order = orders.sl_order.as_ref();
        let tp_orders = &orders.tp_orders;

        let sl_pct = config.app.sentinel.absorption_sl_pct;
        let expected_sl = engine::calc_sl_price(entry_price, sl_pct, direction_long);
        let mut sl_price = sl_order.map(|o| o.trigger_price).unwrap_or(0.0);

        // 4. Проверить и при необходимости восстановить SL
        if sl_order.is_none() {
            warn!(
                "[RECOVERY] {} SL missing, placing sl={}",
                symbol, expected_sl
            );
            if let Err(e) = client
                .place_conditional_order(
                    &symbol,
                    close_side,
                    contracts,
                    expected_sl,
                    true,
                    &mgn_mode,
                )
                .await
            {
                warn!("[RECOVERY] {} failed to place SL: {}", symbol, e);
            } else {
                sl_price = expected_sl;
            }
            if let Some(ref n) = notifications {
                n.send_warning_dedup(
                    "recovery_sl",
                    &format!("{} SL was missing, restored", symbol),
                    300,
                )
                .await;
            }
        } else if let Some(sl) = sl_order {
            let deviation = (sl.trigger_price - expected_sl).abs() / expected_sl.max(1e-12);
            if deviation > 0.001 {
                warn!(
                    "[RECOVERY] {} SL mismatch: found={} expected={}",
                    symbol, sl.trigger_price, expected_sl
                );
                let _ = client.cancel_order(&symbol, &sl.order_id).await;
                if client
                    .place_conditional_order(
                        &symbol,
                        close_side,
                        contracts,
                        expected_sl,
                        true,
                        &mgn_mode,
                    )
                    .await
                    .is_ok()
                {
                    sl_price = expected_sl;
                }
            }
        }

        // 5. Проверить TP ордера
        let tp_ratios = [
            config.momentum_v2_tp0_r,
            config.momentum_v2_tp1_r,
            config.momentum_v2_tp2_r,
        ];
        let tp_close_pcts = [
            config.momentum_v2_tp0_close_pct,
            config.momentum_v2_tp1_close_pct,
            config.momentum_v2_tp2_close_pct,
        ];
        let fee_total = config.exchange_fee_total;
        let be_extra = config.be_extra_tick_pct;

        let (tp_levels, tp_done, tp_verified_on_exchange) = if tp_orders.is_empty() {
            warn!(
                "[RECOVERY] {} TP orders missing, placing from entry={}",
                symbol, entry_price
            );
            let tp_prices = engine::calc_tp_prices(
                entry_price,
                sl_pct,
                &tp_ratios,
                direction_long,
                fee_total,
                be_extra,
            );
            let (_, min_sz, lot_sz, _, _, _, _) = client
                .get_instrument_info_cached(&symbol)
                .await
                .unwrap_or((0.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
            let qty_step = lot_sz.max(0.001);
            let n = tp_prices.len().min(tp_close_pcts.len());
            let tp_qtys = crate::qty_step_units::allocate_tp_leg_qtys(
                contracts,
                &tp_close_pcts[..n],
                qty_step,
            );
            let mut any_tp_placed = false;
            for (i, (price, qty)) in tp_prices
                .iter()
                .copied()
                .zip(tp_qtys.iter().copied())
                .enumerate()
            {
                if qty >= qty_step && qty >= min_sz {
                    if client
                        .place_limit_order_reduce_only(&symbol, close_side, qty, price)
                        .await
                        .is_ok()
                    {
                        any_tp_placed = true;
                    } else {
                        warn!("[RECOVERY] {} failed to place TP{} at {}", symbol, i, price);
                    }
                }
            }
            let levels: Vec<SentinelTpLevel> = tp_prices
                .iter()
                .zip(tp_close_pcts.iter())
                .map(|(&price, &close_pct)| SentinelTpLevel { price, close_pct })
                .collect();
            let done = vec![false; levels.len()];
            (levels, done, any_tp_placed)
        } else {
            let levels: Vec<SentinelTpLevel> = tp_orders
                .iter()
                .map(|o| {
                    let close_pct = 1.0 / tp_orders.len().max(1) as f64;
                    SentinelTpLevel {
                        price: o.price,
                        close_pct,
                    }
                })
                .collect();
            let done = vec![false; levels.len()];
            (levels, done, true)
        };

        let tp_count = tp_levels.len();
        info!(
            "[RECOVERY] {} restored: entry={} sl={} tp_count={}",
            symbol, entry_price, sl_price, tp_count
        );

        let entry_ts_ms =
            created_ms.unwrap_or_else(|| chrono::Utc::now().timestamp_millis().max(0) as u64);
        // P11: не помечать «защищено», пока на бирже нет валидного SL и хотя бы одного TP (или восстановление TP прошло).
        let tp_sl_confirmed = sl_price > 1e-12 && tp_verified_on_exchange;
        let snapshot = SentinelSnapshot {
            symbol: symbol.clone(),
            direction_long,
            entry_price,
            contracts,
            sl_price,
            tp_levels,
            tp_done,
            be_sl_sent: true,
            be_sl_exchange_confirmed: true,
            max_unrealized_pnl_pct: 0.0,
            max_adverse_pnl_pct: 0.0,
            entry_ts_ms,
            strategy: "RECOVERED".to_string(),
            entry_context_obi: 0.0,
            entry_context_vpin: 0.0,
            confidence_score: 0,
            sl_update_count: 0,
            order_link_id: String::new(),
            regime_at_open: String::new(),
            planned_entry_price: entry_price,
            entry_was_maker: false,
            tp_sl_confirmed,
            entry_mid_price: entry_price,
            entry_microprice: entry_price,
            contracts_opened_max: contracts,
            close_market_wall_ms: 0,
            initial_sl_price: sl_price,
            v3_post_tp0_sl_stage_done: false,
            v3_tp1_profit_lock_done: false,
        };

        let mut guard = sentinel_positions.write().await;
        guard.insert(symbol.clone(), snapshot);
        recovered += 1;
    }

    if recovered > 0 {
        if let Some(ref n) = notifications {
            n.send_warning_dedup(
                "recovery",
                &format!(
                    "Bot restarted. Recovered {} positions. Check SL/TP.",
                    recovered
                ),
                300,
            )
            .await;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_persistence::{save_sentinel_state_sync, SentinelSnapshot};
    use std::collections::HashMap;

    fn snap(sym: &str, strategy: &str, age_ms: u64, now_ms: u64) -> SentinelSnapshot {
        SentinelSnapshot {
            symbol: sym.to_string(),
            direction_long: true,
            entry_price: 1.0,
            contracts: 1.0,
            sl_price: 0.9,
            tp_levels: vec![],
            tp_done: vec![],
            be_sl_sent: false,
            be_sl_exchange_confirmed: false,
            max_unrealized_pnl_pct: 0.0,
            max_adverse_pnl_pct: 0.0,
            entry_ts_ms: now_ms.saturating_sub(age_ms),
            strategy: strategy.to_string(),
            entry_context_obi: 0.0,
            entry_context_vpin: 0.0,
            confidence_score: 0,
            sl_update_count: 0,
            order_link_id: String::new(),
            regime_at_open: String::new(),
            planned_entry_price: 1.0,
            entry_was_maker: false,
            tp_sl_confirmed: false,
            entry_mid_price: 1.0,
            entry_microprice: 1.0,
            contracts_opened_max: 1.0,
            close_market_wall_ms: 0,
            initial_sl_price: 0.0,
            v3_post_tp0_sl_stage_done: false,
            v3_tp1_profit_lock_done: false,
        }
    }

    #[test]
    fn stale_recovered_drop_when_exchange_flat() {
        let now_ms: u64 = 1_700_000_000_000;
        let mut restored = HashMap::new();
        restored.insert(
            "BCH/USDT:USDT".to_string(),
            snap("BCH/USDT:USDT", "RECOVERED", 1_000, now_ms),
        );
        let exchange: std::collections::HashSet<String> = std::collections::HashSet::new();
        let (kept, dropped) = classify_stale_orphans(
            &restored,
            &exchange,
            now_ms,
            DEFAULT_STALE_RECOVERY_THRESHOLD_MS,
        );
        assert!(kept.is_empty(), "ghost must be purged");
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].0, "BCH/USDT:USDT");
        assert_eq!(dropped[0].1, "recovered_tag");
    }

    #[test]
    fn stale_by_age_drop_when_exchange_flat() {
        let now_ms: u64 = 1_700_000_000_000;
        let threshold = DEFAULT_STALE_RECOVERY_THRESHOLD_MS;
        let mut restored = HashMap::new();
        restored.insert(
            "DOGE/USDT:USDT".to_string(),
            snap("DOGE/USDT:USDT", "MOMENTUM_V2", threshold + 1_000, now_ms),
        );
        let exchange: std::collections::HashSet<String> = std::collections::HashSet::new();
        let (kept, dropped) = classify_stale_orphans(&restored, &exchange, now_ms, threshold);
        assert!(kept.is_empty());
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].1, "stale_age");
    }

    #[test]
    fn fresh_non_recovered_kept_when_exchange_flat() {
        // Conservative guard: a fresh, non-RECOVERED position that momentarily
        // doesn't show on REST is NOT dropped — feed-stale / watchdog reconciles.
        let now_ms: u64 = 1_700_000_000_000;
        let mut restored = HashMap::new();
        restored.insert(
            "XRP/USDT:USDT".to_string(),
            snap("XRP/USDT:USDT", "MOMENTUM_V2", 5_000, now_ms),
        );
        let exchange: std::collections::HashSet<String> = std::collections::HashSet::new();
        let (kept, dropped) = classify_stale_orphans(
            &restored,
            &exchange,
            now_ms,
            DEFAULT_STALE_RECOVERY_THRESHOLD_MS,
        );
        assert_eq!(kept.len(), 1);
        assert!(dropped.is_empty());
    }

    #[test]
    fn position_kept_when_exchange_has_it() {
        let now_ms: u64 = 1_700_000_000_000;
        let mut restored = HashMap::new();
        restored.insert(
            "AVAX/USDT:USDT".to_string(),
            snap("AVAX/USDT:USDT", "RECOVERED", 60 * 60 * 1000, now_ms),
        );
        let mut exchange = std::collections::HashSet::new();
        exchange.insert("AVAX/USDT:USDT".to_string());
        let (kept, dropped) = classify_stale_orphans(
            &restored,
            &exchange,
            now_ms,
            DEFAULT_STALE_RECOVERY_THRESHOLD_MS,
        );
        assert_eq!(kept.len(), 1);
        assert!(dropped.is_empty());
    }

    #[test]
    fn purged_ghost_does_not_reappear_after_writethrough() {
        // Simulates: purge ghost → save_sentinel_state_sync(empty-kept) → load
        // back from disk → no ghost re-imported.
        use crate::state_persistence::restore_sentinel_state;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sentinel_state.bin");
        let path_str = path.to_str().unwrap().to_string();

        let now_ms: u64 = 1_700_000_000_000;
        let mut original = HashMap::new();
        original.insert(
            "BCH/USDT:USDT".to_string(),
            snap("BCH/USDT:USDT", "RECOVERED", 1_000, now_ms),
        );
        save_sentinel_state_sync(&path_str, &original).unwrap();

        let exchange: std::collections::HashSet<String> = std::collections::HashSet::new();
        let (kept, dropped) = classify_stale_orphans(
            &original,
            &exchange,
            now_ms,
            DEFAULT_STALE_RECOVERY_THRESHOLD_MS,
        );
        assert_eq!(dropped.len(), 1);
        save_sentinel_state_sync(&path_str, &kept).unwrap();

        let reloaded = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(restore_sentinel_state(&path_str))
            .unwrap();
        assert!(
            reloaded.is_empty(),
            "ghost must not reappear after write-through + reload"
        );
    }
}
