//! Trait абстракция биржевого клиента. Реализации: OkxClient (okx.rs), BybitClient (bybit.rs).
//! Движок (engine) и main работают через &dyn ExchangeClient.

use async_trait::async_trait;

use crate::sentinel_types::SymbolBuf;

/// Один открытый ордер для recovery: SL (Stop) или TP (Limit reduce_only).
#[derive(Debug, Clone)]
pub struct OpenOrderRecovery {
    pub order_id: String,
    pub order_type: String,
    pub side: String,
    pub price: f64,
    pub qty: f64,
    pub trigger_price: f64,
    pub reduce_only: bool,
}

/// Результат запроса открытых ордеров по символу для восстановления позиции.
#[derive(Debug, Default, Clone)]
pub struct OpenOrdersForRecovery {
    pub sl_order: Option<OpenOrderRecovery>,
    pub tp_orders: Vec<OpenOrderRecovery>,
}

/// Контракт транспорта: баланс, позиции, ордера, рыночные данные.
/// Сигнатуры совместимы с текущим использованием в engine.rs и main.rs.
#[async_trait]
pub trait ExchangeClient: Send + Sync {
    /// Runtime check: true = реальный биржевой API, false = mock. В live-тестах: assert!(client.is_live()).
    fn is_live(&self) -> bool {
        false
    }

    /// Проверка, что используется testnet (никогда не торговать на mainnet случайно).
    fn is_testnet(&self) -> bool {
        false
    }

    /// Демо-счёт (api-demo.bybit.com) — ключи с bybit.com, раздел Демо.
    fn is_demo(&self) -> bool {
        false
    }

    // --- Баланс и позиции ---
    /// (total_eq, free, equity_for_sizing, usdt_equity_for_cb)
    async fn get_balance(&self) -> Result<(f64, f64, f64, Option<f64>), String>;

    /// USDT coin.walletBalance snapshot (SoT for wallet_delta). Default: unsupported.
    async fn get_usdt_wallet_snapshot(
        &self,
    ) -> Result<crate::usdt_balance_truth::UsdtWalletSnapshot, String> {
        Err("get_usdt_wallet_snapshot not supported".into())
    }

    /// Count open linear USDT orders (limit+stop). Default: unsupported.
    async fn count_open_orders_usdt_linear(&self) -> Result<usize, String> {
        Err("count_open_orders_usdt_linear not supported".into())
    }

    /// Transaction-log rows for reconciliation / start reconstruction.
    async fn list_transaction_log_rows(
        &self,
        _start_time_ms: Option<i64>,
        _limit: u32,
    ) -> Result<Vec<crate::usdt_balance_truth::TransactionLogRow>, String> {
        Err("list_transaction_log_rows not supported".into())
    }

    /// START wallet snapshot when flat. Default: no-op unsupported.
    async fn try_log_usdt_wallet_start_snapshot(&self) -> Result<(), String> {
        Err("try_log_usdt_wallet_start_snapshot not supported".into())
    }

    /// END wallet snapshot when flat. Default: no-op unsupported.
    async fn try_log_usdt_wallet_end_snapshot(&self) -> Result<(), String> {
        Err("try_log_usdt_wallet_end_snapshot not supported".into())
    }

    /// Список позиций: (symbol, side, contracts, entry_avg_px, imr, mgn_mode, upl_ratio, mark_px, liq_price, created_time_ms)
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
    >;

    /// По одному символу: (side, contracts, mgn_mode). None если позиции нет.
    async fn get_position_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Option<(String, f64, String)>, String>;

    /// Закрытый PnL с биржи. order_id: при закрытии своим ордером — искать запись по orderId (точный PnL этого закрытия); None — последняя запись по символу.
    ///
    /// **P0:** Never use a single partial row as full-trade PnL. Prefer
    /// [`Self::list_closed_pnl_rows`] + `trade_accounting::aggregate_closed_pnl_rows`.
    async fn get_recent_closed_pnl(
        &self,
        symbol: &str,
        order_id: Option<&str>,
    ) -> Result<Option<(f64, f64)>, String>;

    /// All recent closed-PnL rows for a symbol (exchange ledger). Default empty;
    /// live Bybit implements full list for full-trade aggregation.
    async fn list_closed_pnl_rows(
        &self,
        symbol: &str,
    ) -> Result<Vec<crate::trade_accounting::ClosedPnlRow>, String> {
        let _ = symbol;
        Ok(Vec::new())
    }

    /// Account fee rate for a linear symbol: `(maker_rate_fraction, taker_rate_fraction)`.
    /// Source: Bybit `GET /v5/account/fee-rate`. Default `None` (unavailable).
    async fn get_account_fee_rate(
        &self,
        symbol: &str,
    ) -> Result<Option<(f64, f64)>, String> {
        let _ = symbol;
        Ok(None)
    }

    /// totalEq, availEq для расчёта in_use / Circuit Breaker. Option — если API не отдал.
    async fn get_account_position_risk(&self) -> Result<Option<(f64, f64)>, String>;

    // --- Ордера ---
    /// `order_link_id`: P0-1 Bybit идемпотентность (`orderLinkId`); `None` — не передавать в API.
    async fn place_limit_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String>;
    /// Limit с timeInForce=IOC: исполнить по лимиту или отменить (для входа без taker-комиссии маркета).
    async fn place_limit_order_ioc(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        limit_px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String>;
    /// Limit GTC с `postOnly=true` (maker-only); при пересечении спреда биржа отклонит.
    async fn place_limit_order_post_only(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String>;
    async fn place_market_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        slippage: Option<(f64, f64)>,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String>;
    /// pos_side "long"|"short", mgn_mode для td_mode при закрытии.
    async fn close_position_order(
        &self,
        symbol: &str,
        pos_side: &str,
        sz: f64,
        mgn_mode: Option<&str>,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String>;
    async fn cancel_order(&self, symbol: &str, ord_id: &str) -> Result<(), String>;
    /// Изменить цену открытого лимитного ордера (amend). Для Order Chasing.
    async fn amend_order(&self, symbol: &str, order_id: &str, price: f64) -> Result<(), String>;
    async fn cancel_all_orders(&self, symbol: &str) -> Result<(), String>;
    /// (state, fill_px, fill_sz, fee_usdt). state: "live"|"filled"|"canceled"|"partially_filled"
    async fn fetch_order(
        &self,
        symbol: &str,
        ord_id: &str,
    ) -> Result<(String, Option<f64>, f64, Option<f64>), String>;
    /// (state, fill_px, fill_sz, fee). state для проверки filled/partially_filled.
    /// `cancel_rx`: если приходит `symbol` (как в Strategy), ордер отменяется и возвращается Err (как при таймауте).
    /// `cancel_partial_remainder`: false для IOC на входе — не вызывать cancel_order при partially_filled (биржа сама снимает остаток).
    async fn verify_order_filled_with_timeout(
        &self,
        symbol: &str,
        ord_id: &str,
        timeout_secs: u64,
        cancel_rx: Option<&flume::Receiver<SymbolBuf>>,
        cancel_partial_remainder: bool,
    ) -> Result<(String, f64, f64, Option<f64>), String>;
    async fn get_pending_orders_margin(&self) -> Result<f64, String>;
    async fn get_pending_limit_orders_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Vec<(String, f64, f64)>, String>;
    /// Открытые лимитные ордера по символу без reduceOnly (только Maker на вход). (order_id, price, qty, is_buy).
    async fn get_pending_maker_orders_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Vec<(String, f64, f64, bool)>, String>;

    /// Для recovery: открытые ордера по символу (Limit reduce_only = TP, Stop/Market с trigger = SL).
    async fn get_open_orders_for_recovery(
        &self,
        symbol: &str,
    ) -> Result<OpenOrdersForRecovery, String>;

    // --- Алго (условные SL/TP) ---
    async fn place_conditional_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        trigger_px: f64,
        is_sl: bool,
        mgn_mode: &str,
    ) -> Result<Option<String>, String>;
    /// Лимитный ордер с reduceOnly: true для Take Profit (Bybit V5). OKX: stub возвращает Ok(None).
    async fn place_limit_order_reduce_only(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
    ) -> Result<Option<String>, String>;
    /// TIME_EXIT smart-exit: снять только Limit reduceOnly (TP), SL / StopOrder не трогаем.
    async fn cancel_reduce_only_limit_orders(&self, _symbol: &str) -> Result<u32, String> {
        Err("cancel_reduce_only_limit_orders not supported".to_string())
    }
    /// Post-Only + reduce-only лимит для maker-выхода (чейзер).
    async fn place_chase_exit_limit(
        &self,
        _symbol: &str,
        _side: &str,
        _sz: f64,
        _px: f64,
        _order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        Err("place_chase_exit_limit not supported".to_string())
    }
    async fn cancel_all_algo_orders(&self, symbol: &str) -> Result<(), String>;

    /// P3-3: отменить только SL-ордера (не take-profit) по символу. По умолчанию не поддерживается.
    async fn cancel_stop_loss_orders_only(&self, _symbol: &str) -> Result<(), String> {
        Err("cancel_stop_loss_orders_only not supported".to_string())
    }

    /// P3-1: записи SETTLEMENT (funding) с биржи с указанного времени (ms). (cash_flow, transaction_time_ms).
    async fn fetch_settlement_cashflows_since(
        &self,
        _start_time_ms: Option<i64>,
    ) -> Result<Vec<(f64, u64)>, String> {
        Err("fetch_settlement_cashflows_since not supported".to_string())
    }

    // --- Рыночные данные ---
    async fn fetch_ohlcv(
        &self,
        symbol: &str,
        timeframe: &str,
        limit: u32,
    ) -> Result<Vec<Vec<f64>>, String>;
    async fn fetch_ticker(&self, symbol: &str) -> Result<(f64, f64, f64), String>;
    /// Объём 24h в USDT (turnover24h) для фильтра ликвидности.
    async fn fetch_ticker_turnover_24h(&self, symbol: &str) -> Result<f64, String>;
    async fn fetch_order_book(
        &self,
        symbol: &str,
        limit: u32,
    ) -> Result<(Vec<(f64, f64)>, Vec<(f64, f64)>), String>;
    /// V3.2 Order Flow: последние сделки (ts_ms, price, is_buy, size). limit до 1000. Для DeltaEngine/CVD.
    async fn fetch_recent_trades(
        &self,
        symbol: &str,
        limit: u32,
    ) -> Result<Vec<(i64, f64, bool, f64)>, String>;
    async fn fetch_mark_price(&self, symbol: &str) -> Result<Option<f64>, String>;
    /// (funding_rate, next_funding_time_ms). next_funding_time_ms 0 если нет в ответе.
    async fn fetch_funding_rate_and_next(&self, symbol: &str) -> Result<(f64, i64), String>;

    // --- Инструменты и настройки ---
    /// (ct_val, min_sz, lot_sz, max_order_qty, max_mkt_order_qty, tick_size, exchange_min_notional_usdt)
    async fn get_instrument_info_cached(
        &self,
        symbol: &str,
    ) -> Result<(f64, f64, f64, f64, f64, f64, f64), String>;
    async fn load_instrument_cache(&self, symbols: &[&str]) -> Result<(), String>;
    async fn set_leverage(
        &self,
        inst_id_or_symbol: &str,
        leverage: i32,
        mgn_mode: &str,
    ) -> Result<(), String>;
    /// Переключить маржу в isolated (Bybit V5 switch-isolated). По умолчанию вызывать после set_leverage при margin_mode_isolated.
    async fn switch_isolated_margin(
        &self,
        inst_id_or_symbol: &str,
        leverage: i32,
        use_isolated: bool,
    ) -> Result<(), String>;
    async fn set_position_mode(&self, mode: &str) -> Result<(), String>;

    /// Установка TP/SL по позиции (Bybit V5 Set Trading Stop). direction_long для Hedge Mode (positionIdx).
    async fn set_trading_stop(
        &self,
        _symbol: &str,
        _take_profit: Option<f64>,
        _stop_loss: Option<f64>,
        _direction_long: Option<bool>,
    ) -> Result<(), String> {
        Err("set_trading_stop not supported".to_string())
    }

    /// Снять TP/SL, выставленные через `/v5/position/trading-stop` (Bybit: `"0"` = cancel).
    async fn clear_trading_stop_tp_sl(
        &self,
        _symbol: &str,
        _direction_long: Option<bool>,
    ) -> Result<(), String> {
        Err("clear_trading_stop_tp_sl not supported".to_string())
    }

    /// P0 protection watchdog: open positions with exchange `stopLoss` field.
    async fn get_positions_risk_snapshot(
        &self,
    ) -> Result<Vec<crate::protection_watchdog::PositionRiskRow>, String> {
        Err("get_positions_risk_snapshot not supported".to_string())
    }

    /// Qty of active exchange StopLoss conditional order for symbol (if any).
    async fn fetch_active_stoploss_qty(&self, _symbol: &str) -> Result<Option<f64>, String> {
        Ok(None)
    }
}

#[cfg(feature = "live_test")]
pub mod bybit_live_client;

#[cfg(feature = "live_test")]
pub mod bybit_ws_feed;

/// Step 5: Binance Lead-Lag — AggTrade WS, CVD, флаги BINANCE_PUMP_LONG/DUMP_SHORT.
pub mod binance_feed;

/// Step 7: Real-time Wallet & Position — приватный WS (wallet, position), обновление ShadowLedger без REST.
pub mod bybit_private_ws;
