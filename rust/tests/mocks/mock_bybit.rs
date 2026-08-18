//! Mock API для Bybit: place_order, cancel_order, get_positions, get_open_orders, get_recent_closed_pnl, get_balance.
//! Симуляции: fill, partial fill, reject, timeout, cancel.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use neuro_surgeon_core::exchange::{ExchangeClient, OpenOrderRecovery, OpenOrdersForRecovery};

/// Исход ордера для симуляции.
#[derive(Clone, Debug, PartialEq)]
#[allow(dead_code)]
pub enum OrderOutcome {
    Fill {
        fill_px: f64,
        fill_sz: f64,
    },
    PartialFill {
        fill_px: f64,
        fill_sz: f64,
        remaining: f64,
    },
    Reject,
    Timeout,
    Cancel,
}

/// Запись ордера в моке.
#[derive(Clone, Debug)]
pub struct MockOrder {
    pub symbol: String,
    pub side: String,
    pub sz: f64,
    pub px: Option<f64>,
    pub state: String, // "live" | "filled" | "canceled" | "partially_filled"
    pub fill_px: Option<f64>,
    pub fill_sz: f64,
    pub fee_usdt: Option<f64>,
}

/// Mock Bybit API для тестов workflow.
pub struct MockBybitClient {
    /// Баланс: (total_eq, free, equity_for_sizing, usdt_equity_for_cb).
    pub balance: Mutex<(f64, f64, f64, Option<f64>)>,
    /// Позиции: symbol -> (side, contracts, entry_avg_px, imr, mgn, upl, mark, created_ms).
    pub positions: Mutex<
        HashMap<
            String,
            (
                String,
                f64,
                f64,
                f64,
                String,
                Option<f64>,
                Option<f64>,
                Option<u64>,
            ),
        >,
    >,
    /// Ордера: order_id -> MockOrder.
    pub orders: Mutex<HashMap<String, MockOrder>>,
    /// Следующий исход при place_* (по порядку вызовов). Если пусто — Fill по умолчанию.
    pub place_outcomes: Mutex<Vec<OrderOutcome>>,
    /// Закрытый PnL по symbol: (pnl_usd, pnl_pct).
    pub closed_pnl: Mutex<HashMap<String, (f64, f64)>>,
    /// Задержка при place (симуляция timeout при большой задержке).
    pub place_delay_ms: Mutex<u64>,
    /// Счётчик вызовов place (для индекса outcomes).
    place_call_count: Mutex<u64>,
}

impl Default for MockBybitClient {
    fn default() -> Self {
        Self {
            balance: Mutex::new((100_000.0, 80_000.0, 100_000.0, Some(100_000.0))),
            positions: Mutex::new(HashMap::new()),
            orders: Mutex::new(HashMap::new()),
            place_outcomes: Mutex::new(vec![]),
            closed_pnl: Mutex::new(HashMap::new()),
            place_delay_ms: Mutex::new(0),
            place_call_count: Mutex::new(0),
        }
    }
}

impl MockBybitClient {
    pub fn new() -> Self {
        Self::default()
    }

    /// Настроить следующий исход при place (fill, reject, timeout, cancel).
    pub fn push_outcome(&self, outcome: OrderOutcome) {
        self.place_outcomes.lock().unwrap().push(outcome);
    }

    /// Симулировать задержку place (мс). При большой задержке verify_order_filled_with_timeout может получить timeout.
    #[allow(dead_code)]
    pub fn set_place_delay_ms(&self, ms: u64) {
        *self.place_delay_ms.lock().unwrap() = ms;
    }

    /// Добавить позицию для get_positions / get_position_for_symbol.
    pub fn set_position(&self, symbol: &str, side: &str, contracts: f64, entry_avg_px: f64) {
        self.positions.lock().unwrap().insert(
            symbol.to_string(),
            (
                side.to_string(),
                contracts,
                entry_avg_px,
                0.0,
                "cross".to_string(),
                None,
                None,
                None,
            ),
        );
    }

    /// Установить закрытый PnL по символу (для get_recent_closed_pnl).
    #[allow(dead_code)]
    pub fn set_closed_pnl(&self, symbol: &str, pnl_usd: f64, pnl_pct: f64) {
        self.closed_pnl
            .lock()
            .unwrap()
            .insert(symbol.to_string(), (pnl_usd, pnl_pct));
    }

    fn next_outcome(&self) -> OrderOutcome {
        let mut count = self.place_call_count.lock().unwrap();
        let idx = *count as usize;
        *count += 1;
        drop(count);
        let outcomes = self.place_outcomes.lock().unwrap();
        outcomes.get(idx).cloned().unwrap_or(OrderOutcome::Fill {
            fill_px: 50_000.0,
            fill_sz: 0.1,
        })
    }

    fn apply_delay(&self) {
        let ms = *self.place_delay_ms.lock().unwrap();
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
}

#[async_trait]
impl ExchangeClient for MockBybitClient {
    async fn get_balance(&self) -> Result<(f64, f64, f64, Option<f64>), String> {
        Ok(*self.balance.lock().unwrap())
    }

    async fn get_positions(
        &self,
    ) -> Result<
        Vec<(
            String,
            String,
            f64,
            f64,
            f64,
            String,
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<u64>,
        )>,
        String,
    > {
        let pos = self.positions.lock().unwrap();
        Ok(pos
            .iter()
            .map(|(s, v)| {
                (
                    s.clone(),
                    v.0.clone(),
                    v.1,
                    v.2,
                    v.3,
                    v.4.clone(),
                    v.5,
                    v.6,
                    None,
                    v.7,
                )
            })
            .collect())
    }

    async fn get_position_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Option<(String, f64, String)>, String> {
        let pos = self.positions.lock().unwrap();
        Ok(pos.get(symbol).map(|v| (v.0.clone(), v.1, v.4.clone())))
    }

    async fn get_recent_closed_pnl(
        &self,
        symbol: &str,
        _order_id: Option<&str>,
    ) -> Result<Option<(f64, f64)>, String> {
        Ok(self.closed_pnl.lock().unwrap().get(symbol).copied())
    }

    async fn get_account_position_risk(&self) -> Result<Option<(f64, f64)>, String> {
        let b = self.balance.lock().unwrap();
        Ok(Some((b.0, b.1)))
    }

    async fn place_limit_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        _order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.apply_delay();
        let outcome = self.next_outcome();
        match outcome {
            OrderOutcome::Reject => return Err("mock reject".to_string()),
            OrderOutcome::Timeout => return Err("mock timeout".to_string()),
            OrderOutcome::Fill { fill_px, fill_sz }
            | OrderOutcome::PartialFill {
                fill_px, fill_sz, ..
            } => {
                let id = format!(
                    "mock_limit_{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                );
                self.orders.lock().unwrap().insert(
                    id.clone(),
                    MockOrder {
                        symbol: symbol.to_string(),
                        side: side.to_string(),
                        sz,
                        px: Some(px),
                        state: "filled".to_string(),
                        fill_px: Some(fill_px),
                        fill_sz,
                        fee_usdt: Some(0.0),
                    },
                );
                Ok(Some(id))
            }
            OrderOutcome::Cancel => {
                let id = format!(
                    "mock_limit_cancel_{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                );
                self.orders.lock().unwrap().insert(
                    id.clone(),
                    MockOrder {
                        symbol: symbol.to_string(),
                        side: side.to_string(),
                        sz,
                        px: Some(px),
                        state: "canceled".to_string(),
                        fill_px: None,
                        fill_sz: 0.0,
                        fee_usdt: None,
                    },
                );
                Ok(Some(id))
            }
        }
    }

    async fn place_limit_order_ioc(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        limit_px: f64,
        _order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.apply_delay();
        let outcome = self.next_outcome();
        match outcome {
            OrderOutcome::Reject => return Err("mock reject".to_string()),
            OrderOutcome::Timeout => return Err("mock timeout".to_string()),
            OrderOutcome::Fill { fill_px, fill_sz }
            | OrderOutcome::PartialFill {
                fill_px, fill_sz, ..
            } => {
                let id = format!(
                    "mock_ioc_{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                );
                self.orders.lock().unwrap().insert(
                    id.clone(),
                    MockOrder {
                        symbol: symbol.to_string(),
                        side: side.to_string(),
                        sz,
                        px: Some(limit_px),
                        state: "filled".to_string(),
                        fill_px: Some(fill_px),
                        fill_sz,
                        fee_usdt: Some(0.0),
                    },
                );
                Ok(Some(id))
            }
            OrderOutcome::Cancel => {
                let id = format!(
                    "mock_ioc_cancel_{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                );
                self.orders.lock().unwrap().insert(
                    id.clone(),
                    MockOrder {
                        symbol: symbol.to_string(),
                        side: side.to_string(),
                        sz,
                        px: Some(limit_px),
                        state: "canceled".to_string(),
                        fill_px: None,
                        fill_sz: 0.0,
                        fee_usdt: None,
                    },
                );
                Ok(Some(id))
            }
        }
    }

    async fn place_limit_order_post_only(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.place_limit_order(symbol, side, sz, px, order_link_id)
            .await
    }

    async fn place_market_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        slippage: Option<(f64, f64)>,
        _order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.apply_delay();
        let outcome = self.next_outcome();
        let (fill_px, fill_sz) = match outcome {
            OrderOutcome::Reject => return Err("mock reject".to_string()),
            OrderOutcome::Timeout => return Err("mock timeout".to_string()),
            OrderOutcome::Fill { fill_px, fill_sz }
            | OrderOutcome::PartialFill {
                fill_px, fill_sz, ..
            } => (fill_px, fill_sz),
            OrderOutcome::Cancel => (0.0, 0.0),
        };
        let id = format!(
            "mock_mkt_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let _ = slippage;
        self.orders.lock().unwrap().insert(
            id.clone(),
            MockOrder {
                symbol: symbol.to_string(),
                side: side.to_string(),
                sz,
                px: None,
                state: "filled".to_string(),
                fill_px: Some(fill_px),
                fill_sz,
                fee_usdt: Some(0.0),
            },
        );
        Ok(Some(id))
    }

    async fn close_position_order(
        &self,
        symbol: &str,
        pos_side: &str,
        sz: f64,
        mgn_mode: Option<&str>,
        _order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.apply_delay();
        let outcome = self.next_outcome();
        let _ = (pos_side, mgn_mode);
        match outcome {
            OrderOutcome::Reject => return Err("mock reject".to_string()),
            OrderOutcome::Timeout => return Err("mock timeout".to_string()),
            _ => {}
        }
        let id = format!(
            "close_{}_{}",
            symbol,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        self.orders.lock().unwrap().insert(
            id.clone(),
            MockOrder {
                symbol: symbol.to_string(),
                side: pos_side.to_string(),
                sz,
                px: None,
                state: "filled".to_string(),
                fill_px: Some(50_000.0),
                fill_sz: sz,
                fee_usdt: Some(0.0),
            },
        );
        self.positions.lock().unwrap().remove(symbol);
        Ok(Some(id))
    }

    async fn cancel_order(&self, _symbol: &str, ord_id: &str) -> Result<(), String> {
        let mut orders = self.orders.lock().unwrap();
        if let Some(o) = orders.get_mut(ord_id) {
            o.state = "canceled".to_string();
        }
        Ok(())
    }

    async fn amend_order(&self, _symbol: &str, order_id: &str, price: f64) -> Result<(), String> {
        let mut orders = self.orders.lock().unwrap();
        if let Some(o) = orders.get_mut(order_id) {
            o.px = Some(price);
        }
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &str) -> Result<(), String> {
        let mut orders = self.orders.lock().unwrap();
        for o in orders.values_mut() {
            if o.symbol == symbol {
                o.state = "canceled".to_string();
            }
        }
        Ok(())
    }

    async fn fetch_order(
        &self,
        _symbol: &str,
        ord_id: &str,
    ) -> Result<(String, Option<f64>, f64, Option<f64>), String> {
        let orders = self.orders.lock().unwrap();
        let o = orders
            .get(ord_id)
            .ok_or_else(|| "order not found".to_string())?;
        Ok((o.state.clone(), o.fill_px, o.fill_sz, o.fee_usdt))
    }

    async fn verify_order_filled_with_timeout(
        &self,
        symbol: &str,
        ord_id: &str,
        timeout_secs: u64,
        _cancel_rx: Option<&flume::Receiver<neuro_surgeon_core::sentinel_types::SymbolBuf>>,
        _cancel_partial_remainder: bool,
    ) -> Result<(String, f64, f64, Option<f64>), String> {
        let delay_ms = *self.place_delay_ms.lock().unwrap();
        if delay_ms > timeout_secs * 1000 {
            return Err("timeout".to_string());
        }
        let (state, fill_px, fill_sz, fee) = self.fetch_order(symbol, ord_id).await?;
        let fill_px = fill_px.unwrap_or(0.0);
        Ok((state, fill_px, fill_sz, fee))
    }

    async fn get_pending_orders_margin(&self) -> Result<f64, String> {
        Ok(0.0)
    }

    async fn get_pending_limit_orders_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Vec<(String, f64, f64)>, String> {
        let orders = self.orders.lock().unwrap();
        Ok(orders
            .iter()
            .filter(|(_, o)| o.symbol == symbol && o.state == "live")
            .map(|(id, o)| (id.clone(), o.px.unwrap_or(0.0), o.sz))
            .collect())
    }

    async fn get_pending_maker_orders_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Vec<(String, f64, f64, bool)>, String> {
        let orders = self.orders.lock().unwrap();
        Ok(orders
            .iter()
            .filter(|(_, o)| o.symbol == symbol && o.state == "live" && o.px.is_some())
            .map(|(id, o)| {
                (
                    id.clone(),
                    o.px.unwrap_or(0.0),
                    o.sz,
                    o.side.eq_ignore_ascii_case("Buy"),
                )
            })
            .collect())
    }

    async fn get_open_orders_for_recovery(
        &self,
        symbol: &str,
    ) -> Result<OpenOrdersForRecovery, String> {
        let orders = self.orders.lock().unwrap();
        let mut out = OpenOrdersForRecovery::default();
        for (id, o) in orders.iter() {
            if o.symbol != symbol || o.state != "live" {
                continue;
            }
            out.tp_orders.push(OpenOrderRecovery {
                order_id: id.clone(),
                order_type: "Limit".to_string(),
                side: o.side.clone(),
                price: o.px.unwrap_or(0.0),
                qty: o.sz,
                trigger_price: 0.0,
                reduce_only: true,
            });
        }
        Ok(out)
    }

    async fn place_conditional_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        trigger_px: f64,
        is_sl: bool,
        mgn_mode: &str,
    ) -> Result<Option<String>, String> {
        self.apply_delay();
        let _ = (side, trigger_px, is_sl, mgn_mode);
        let id = format!(
            "mock_cond_{}_{}",
            symbol,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        self.orders.lock().unwrap().insert(
            id.clone(),
            MockOrder {
                symbol: symbol.to_string(),
                side: side.to_string(),
                sz,
                px: None,
                state: "live".to_string(),
                fill_px: None,
                fill_sz: 0.0,
                fee_usdt: None,
            },
        );
        Ok(Some(id))
    }

    async fn place_limit_order_reduce_only(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
    ) -> Result<Option<String>, String> {
        self.place_limit_order(symbol, side, sz, px, None).await
    }

    async fn cancel_reduce_only_limit_orders(&self, symbol: &str) -> Result<u32, String> {
        let mut orders = self.orders.lock().unwrap();
        let ids: Vec<String> = orders
            .iter()
            .filter(|(_, o)| o.symbol == symbol && o.state == "live" && o.px.is_some())
            .map(|(id, _)| id.clone())
            .collect();
        let n = ids.len() as u32;
        for id in ids {
            orders.remove(&id);
        }
        Ok(n)
    }

    async fn place_chase_exit_limit(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.place_limit_order(symbol, side, sz, px, order_link_id)
            .await
    }

    async fn cancel_all_algo_orders(&self, symbol: &str) -> Result<(), String> {
        self.cancel_all_orders(symbol).await
    }

    async fn cancel_stop_loss_orders_only(&self, symbol: &str) -> Result<(), String> {
        self.cancel_all_orders(symbol).await
    }

    async fn fetch_settlement_cashflows_since(
        &self,
        _start_time_ms: Option<i64>,
    ) -> Result<Vec<(f64, u64)>, String> {
        Ok(vec![])
    }

    async fn fetch_ohlcv(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _limit: u32,
    ) -> Result<Vec<Vec<f64>>, String> {
        Ok(vec![])
    }

    async fn fetch_ticker(&self, _symbol: &str) -> Result<(f64, f64, f64), String> {
        Ok((50_000.0, 49_990.0, 50_000.0))
    }

    async fn fetch_ticker_turnover_24h(&self, _symbol: &str) -> Result<f64, String> {
        Ok(1_000_000.0)
    }

    async fn fetch_order_book(
        &self,
        _symbol: &str,
        _limit: u32,
    ) -> Result<(Vec<(f64, f64)>, Vec<(f64, f64)>), String> {
        Ok((vec![(49_990.0, 1.0)], vec![(50_010.0, 1.0)]))
    }

    async fn fetch_recent_trades(
        &self,
        _symbol: &str,
        _limit: u32,
    ) -> Result<Vec<(i64, f64, bool, f64)>, String> {
        Ok(vec![])
    }

    async fn fetch_mark_price(&self, _symbol: &str) -> Result<Option<f64>, String> {
        Ok(Some(50_000.0))
    }

    async fn fetch_funding_rate_and_next(&self, _symbol: &str) -> Result<(f64, i64), String> {
        Ok((0.0001, 0))
    }

    async fn get_instrument_info_cached(
        &self,
        _symbol: &str,
    ) -> Result<(f64, f64, f64, f64, f64, f64, f64), String> {
        Ok((1.0, 0.001, 0.001, 100.0, 100.0, 0.1, 5.0))
    }

    async fn load_instrument_cache(&self, _symbols: &[&str]) -> Result<(), String> {
        Ok(())
    }

    async fn set_leverage(
        &self,
        _inst_id_or_symbol: &str,
        _leverage: i32,
        _mgn_mode: &str,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn switch_isolated_margin(
        &self,
        _inst_id_or_symbol: &str,
        _leverage: i32,
        _use_isolated: bool,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn set_position_mode(&self, _mode: &str) -> Result<(), String> {
        Ok(())
    }

    async fn clear_trading_stop_tp_sl(
        &self,
        _symbol: &str,
        _direction_long: Option<bool>,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_get_balance() {
        let m = MockBybitClient::new();
        let (t, f, e, u) = m.get_balance().await.unwrap();
        assert!(t > 0.0 && e > 0.0);
        assert!(u.unwrap() > 0.0);
        let _ = (t, f);
    }

    #[tokio::test]
    async fn mock_place_ioc_fill() {
        let m = MockBybitClient::new();
        let id = m
            .place_limit_order_ioc("BTC/USDT:USDT", "Buy", 0.1, 50_000.0, None)
            .await
            .unwrap()
            .unwrap();
        let (state, fill_px, fill_sz, _) = m.fetch_order("BTC/USDT:USDT", &id).await.unwrap();
        assert_eq!(state, "filled");
        assert!(fill_px.is_some() && fill_sz > 0.0);
    }

    #[tokio::test]
    async fn mock_place_reject() {
        let m = MockBybitClient::new();
        m.push_outcome(OrderOutcome::Reject);
        let r = m
            .place_limit_order_ioc("BTC/USDT:USDT", "Buy", 0.1, 50_000.0, None)
            .await;
        assert!(r.is_err());
    }
}
