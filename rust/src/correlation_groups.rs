//! P2-4: cross-shard correlation groups (JSON `symbol_groups`).

use std::collections::HashMap;

use crate::state_persistence::SentinelSnapshot;

/// `BTC/USDT:USDT` → `BTCUSDT` for group map keys from config JSON.
pub fn ccxt_to_group_lookup(sym: &str) -> String {
    let base = sym.split('/').next().unwrap_or(sym).trim();
    format!("{base}USDT")
}

/// `true` if a new open on `opening_symbol` is allowed (fewer than `max_correlated` other open positions in the same group).
pub fn check_correlated_entry_allowed(
    opening_symbol: &str,
    positions: &HashMap<String, SentinelSnapshot>,
    groups: &HashMap<String, String>,
    max_correlated: usize,
) -> bool {
    if max_correlated == 0 || groups.is_empty() {
        return true;
    }
    let lookup = ccxt_to_group_lookup(opening_symbol);
    let Some(group_name) = groups.get(&lookup) else {
        return true;
    };
    let open_in_group = positions
        .iter()
        .filter(|(sym, snap)| {
            *sym != opening_symbol
                && snap.contracts > 1e-12
                && groups.get(&ccxt_to_group_lookup(sym)).map(|g| g.as_str())
                    == Some(group_name.as_str())
        })
        .count();
    open_in_group < max_correlated
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_block_third_in_group() {
        let raw = r#"{"BTCUSDT":"majors","ETHUSDT":"majors","BNBUSDT":"majors","DOGEUSDT":"meme"}"#;
        let groups: HashMap<String, String> = serde_json::from_str(raw).unwrap();
        assert_eq!(groups.get("BTCUSDT").map(String::as_str), Some("majors"));

        let mut pos = HashMap::new();
        pos.insert(
            "BTC/USDT:USDT".to_string(),
            SentinelSnapshot {
                symbol: "BTC/USDT:USDT".to_string(),
                direction_long: true,
                entry_price: 1.0,
                contracts: 1.0,
                sl_price: 0.0,
                tp_levels: vec![],
                tp_done: vec![],
                be_sl_sent: false,
                be_sl_exchange_confirmed: false,
                max_unrealized_pnl_pct: 0.0,
                max_adverse_pnl_pct: 0.0,
                entry_ts_ms: 0,
                strategy: "X".to_string(),
                entry_context_obi: 0.0,
                entry_context_vpin: 0.0,
                confidence_score: 0,
                sl_update_count: 0,
                order_link_id: String::new(),
                regime_at_open: String::new(),
                planned_entry_price: 1.0,
                entry_was_maker: false,
                tp_sl_confirmed: true,
                entry_mid_price: 0.0,
                entry_microprice: 0.0,
                contracts_opened_max: 1.0,
                close_market_wall_ms: 0,
                initial_sl_price: 0.0,
                v3_post_tp0_sl_stage_done: false,
                v3_tp1_profit_lock_done: false,
            },
        );
        pos.insert(
            "ETH/USDT:USDT".to_string(),
            SentinelSnapshot {
                symbol: "ETH/USDT:USDT".to_string(),
                direction_long: true,
                entry_price: 1.0,
                contracts: 1.0,
                sl_price: 0.0,
                tp_levels: vec![],
                tp_done: vec![],
                be_sl_sent: false,
                be_sl_exchange_confirmed: false,
                max_unrealized_pnl_pct: 0.0,
                max_adverse_pnl_pct: 0.0,
                entry_ts_ms: 0,
                strategy: "X".to_string(),
                entry_context_obi: 0.0,
                entry_context_vpin: 0.0,
                confidence_score: 0,
                sl_update_count: 0,
                order_link_id: String::new(),
                regime_at_open: String::new(),
                planned_entry_price: 1.0,
                entry_was_maker: false,
                tp_sl_confirmed: true,
                entry_mid_price: 0.0,
                entry_microprice: 0.0,
                contracts_opened_max: 1.0,
                close_market_wall_ms: 0,
                initial_sl_price: 0.0,
                v3_post_tp0_sl_stage_done: false,
                v3_tp1_profit_lock_done: false,
            },
        );
        assert!(!check_correlated_entry_allowed(
            "BNB/USDT:USDT",
            &pos,
            &groups,
            2
        ));
        assert!(check_correlated_entry_allowed(
            "DOGE/USDT:USDT",
            &pos,
            &groups,
            2
        ));
    }
}
