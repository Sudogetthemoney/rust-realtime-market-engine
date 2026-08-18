use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Once;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use arrayvec::{ArrayString, ArrayVec};
use neuro_surgeon_core::config::Config;
use neuro_surgeon_core::exchange::bybit_private_ws::WalletPositionState;
use neuro_surgeon_core::instrument_cache_sync::InstrumentCacheSync;
use neuro_surgeon_core::local_ohlcv::LocalOhlcvBuilder;
use neuro_surgeon_core::pool_manager::EventPool;
use neuro_surgeon_core::risk::CircuitBreaker;
use neuro_surgeon_core::sentinel_types::{
    GatewayResult, MarketDataV2, OrderCommand, PriceLevel, TradeSide,
};
use neuro_surgeon_core::strategy_thread::run_strategy_loop;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn init_test_tracing() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
            .with_test_writer()
            .try_init();
    });
}

#[test]
#[ignore = "Legacy env-driven behavior removed; migrate this test to typed AppConfig fixture"]
fn debug_zero_force_momentum_v2_reaches_order_send() {
    init_test_tracing();
    // Zero-force: только рыночные данные (L2 + trades), без форс-флагов.
    std::env::set_var("SENTINEL_MIN_ORDER_INTERVAL_MS", "0");
    std::env::set_var("SENTINEL_SPREAD_GUARD_PCT", "1.0");
    std::env::set_var("SENTINEL_ADAPTIVE_SPREAD_ENABLED", "false");
    std::env::set_var("REGIME_QUIET_SPREAD_GUARD", "1.0");
    std::env::set_var("REGIME_NORMAL_SPREAD_GUARD", "1.0");
    std::env::set_var("REGIME_TRENDING_SPREAD_GUARD", "1.0");
    std::env::set_var("VOLATILE_SPREAD_GUARD_PCT", "1.0");
    std::env::set_var("SENTINEL_VPIN_THRESHOLD_ENTER", "0.8");
    std::env::set_var("SENTINEL_VPIN_THRESHOLD_EXIT", "0.6");
    std::env::set_var("MOMENTUM_MIN_VOLUME_3S_USDT", "10000");
    std::env::set_var("MOMENTUM_V2_ENABLED", "true");
    std::env::set_var("MOMENTUM_V2_OBI_MIN_LONG", "0.6");
    std::env::set_var("MOMENTUM_V2_OBI_MIN_SHORT", "0.6");
    std::env::set_var("MOMENTUM_V2_MIN_VOLUME_RATIO", "1.0");
    std::env::set_var("MOMENTUM_V2_BLOCK_FLAT_REGIME", "false");
    std::env::set_var("SESSION_ASIAN_DISABLE_MOMENTUM", "false");
    std::env::set_var("ADVERSE_SELECTION_ENABLED", "false");
    std::env::set_var("REGIME_FILTER_ENABLED", "false");
    std::env::set_var("SENTINEL_LIVE_TRADING", "true");
    std::env::set_var("SENTINEL_DEBUG_ENTRY", "1");

    let mut cfg_v = Config::default();
    cfg_v.app.sentinel.live_trading = true;
    cfg_v.momentum_v2_enabled = true;
    cfg_v.momentum_v2_obi_min_long = 0.6;
    cfg_v.momentum_v2_obi_min_short = 0.6;
    cfg_v.momentum_v2_min_volume_ratio = 1.0;
    cfg_v.momentum_v2_pullback_zone_pct = 0.003;
    cfg_v.momentum_v2_max_pullback_time_ms = 900_000;
    cfg_v.momentum_v2_min_bounce_pct = 0.001;
    cfg_v.momentum_v2_sl_buffer_pct = 0.002;
    cfg_v.momentum_v2_block_flat_regime = false;
    cfg_v.session_asian_disable_momentum = false;
    cfg_v.adverse_selection_enabled = false;
    cfg_v.regime_filter_enabled = false;
    cfg_v.app.sentinel.adaptive_spread_enabled = false;
    cfg_v.app.sentinel.spread_guard_max_pct = 1.0;
    cfg_v.regime_quiet_spread_guard = 1.0;
    cfg_v.regime_normal_spread_guard = 1.0;
    cfg_v.regime_trending_spread_guard = 1.0;
    cfg_v.volatile_spread_guard_pct = 1.0;
    cfg_v.app.sentinel.vpin_threshold_enter = 0.8;
    cfg_v.app.sentinel.vpin_threshold_exit = 0.6;
    cfg_v.momentum_min_volume_3s_usdt = 10_000.0;
    cfg_v.app.risk_management.margin_per_trade_min_pct = 0.005;
    cfg_v.app.risk_management.margin_per_trade_max_pct = 0.02;
    cfg_v.app.risk_management.margin_safety_factor = 0.95;
    cfg_v.app.risk_management.risk_per_trade_percent = 0.01;
    cfg_v.app.risk_management.leverage_btc_eth_max = 20;
    cfg_v.app.risk_management.leverage_alts_max = 5;
    cfg_v.app.risk_management.leverage_momentum_v2_max = 5;
    cfg_v.app.sentinel.max_contracts_per_symbol = 500.0;
    let cfg = Arc::new(cfg_v);
    let config_swap: Arc<ArcSwap<Config>> = Arc::new(ArcSwap::from(cfg.clone()));

    let (tx_market, rx_market) = crossbeam_channel::bounded(8);
    let (tx_order, rx_order) = flume::bounded(8);
    let (_tx_gw, rx_gw) = flume::bounded::<GatewayResult>(8);
    let cb = Arc::new(CircuitBreaker::new(
        10_000.0,
        cfg.app.risk_management.daily_circuit_breaker_pct,
    ));
    let wallet = Arc::new(WalletPositionState::new());
    wallet
        .equity_bits
        .store(10_000.0_f64.to_bits(), Ordering::Relaxed);
    wallet.last_update_ts_ms.store(now_ms(), Ordering::Relaxed);
    let local_ohlcv = Arc::new(LocalOhlcvBuilder::new());
    let mut inst_map = HashMap::new();
    inst_map.insert(
        "BTC/USDT:USDT".to_string(),
        // (ct_val, min_sz, lot_sz, max_order_qty, max_mkt_order_qty, tick_size, exchange_min_notional_usdt)
        (1.0, 0.001, 0.001, 100_000.0, 100_000.0, 0.1, 5.0),
    );
    let instrument_cache_sync = Arc::new(InstrumentCacheSync::new(inst_map));

    let th = std::thread::spawn(move || {
        let _ = run_strategy_loop(
            rx_market,                         // 1
            tx_order,                          // 2
            rx_gw,                             // 3
            config_swap,                       // 4
            cb,                                // 5
            vec!["BTC/USDT:USDT".to_string()], // 6
            Some(wallet),      // 7 wallet_ws_state (fake balance for calc_contracts)
            None,              // 8 shadow_ledger
            None,              // 9 tx_circuit_breaker_triggered
            None,              // 10 tx_cancel_all_active
            None,              // 11 notifications
            None,              // 12 client
            None,              // 13 sentinel_positions
            None,              // 14 atr_cache
            None,              // 15 slippage_tracker
            None,              // 16 regime_cache
            None,              // 17 gateway_busy
            None,              // 18 tx_cancel_maker
            Some(local_ohlcv), // 19 local_ohlcv (for MOMENTUM_V2 breakout bootstrap)
            None,              // 20 initial_equity_for_ptrm
            None,              // 21 ptrm_emergency_only
            None,              // 22 risk_gate
            None,              // 23 risk_emergency
            None,              // 24 recovery_in_progress
            Some(instrument_cache_sync), // 25 instrument_cache_sync
            None,              // 26 max_processing_time_ns
            None,              // 27 tx_sync_positions
            None,              // 28 market_context
            None,              // 29 latency_sink
            None,              // 30 pipeline_latency_sink
            None,              // 31 initial_state
            0,                 // 32 shard_id
            None,              // 33 trade_tracker
            None,              // 34 entry_auditor
            None,              // 35 exit_auditor
            None,              // 36 tx_notify
            None,              // 37 signal_logger
            false,             // 38 signal_log_blocked
            None,              // 39 signal_last_prices
            None,              // 40 book_snapshot
            None,              // 41 binance_lead_lag
            None,              // 42 market_breadth
            None,              // 43 breadth_symbol_index
            None,              // 44 trade_auditor
            None,              // 45 trading_metrics
            None,              // 46 order_rate_limiter
            None,              // 47 last_market_ts_ms
            None,              // 48 tx_audit
            None,              // 49 vpin_flow_telemetry
            None,              // 50 momentum_v2_pullback_agg
            None,              // 51 momentum_v2_breakout_diag_agg
            None,              // 52 momentum_v2_entry_tail_agg
            None,              // 53 momentum_v2_post_fill_agg
            None,              // 54 momentum_v2_param_source_agg
            None,              // 55 emergency_truncation_auditor
            None,              // 56 rx_io_stale
            None,              // 57 lee_ready_stats
            None,              // 58 tx_balance_rest_sync
            None,              // 59 tx_orderbook_resync
            None,              // 60 latency_events
            None,              // 61 adaptive_layer
            None,              // 62 v3_no_trade_diag
        );
    });

    let pool = EventPool::new(16);
    let send_trade = |price: f64, size: f64, is_buy: bool, ts: u64| {
        let mut ev = pool.pull();
        let mut symbol = ArrayString::<24>::new();
        let _ = symbol.try_push_str("BTC/USDT:USDT");
        ev.symbol = symbol;
        ev.ts_exchange = ts;
        ev.ts_local = now_ms();
        ev.data = MarketDataV2::Trade {
            price,
            size,
            side: if is_buy {
                TradeSide::Buy
            } else {
                TradeSide::Sell
            },
        };
        tx_market.send(ev).expect("send trade");
    };
    let send_book = |bid_px: f64, ask_px: f64, bid_sz: f64, ask_sz: f64, ts: u64, snap: bool| {
        let mut ev = pool.pull();
        let mut symbol = ArrayString::<24>::new();
        let _ = symbol.try_push_str("BTC/USDT:USDT");
        ev.symbol = symbol;
        ev.ts_exchange = ts;
        ev.ts_local = now_ms();
        let bids: ArrayVec<PriceLevel, 50> = ArrayVec::from_iter([PriceLevel {
            price: bid_px,
            size: bid_sz,
        }]);
        let asks: ArrayVec<PriceLevel, 50> = ArrayVec::from_iter([PriceLevel {
            price: ask_px,
            size: ask_sz,
        }]);
        ev.data = MarketDataV2::OrderBook {
            bids,
            asks,
            is_snapshot: snap,
            update_id: None,
            cross_seq: None,
        };
        tx_market.send(ev).expect("send orderbook");
    };

    let base = now_ms();
    // Нужно >=240 закрытых 1m свечей (см. on_local_1m_candle_closed -> get_last_n_candles(symbol, 240)).
    // 242 trade-тика = 241 закрытая свеча.
    for i in 0..242_u64 {
        let ts = base + i * 60_000;
        let px = if i < 239 {
            99_200.0 + ((i % 10) as f64) * 3.0
        } else if i == 239 {
            99_800.0
        } else if i == 240 {
            100_320.0 // breakout close above round level 100_000
        } else {
            100_360.0
        };
        let sz = if i == 240 { 1.0 } else { 0.2 };
        send_trade(px, sz, i % 2 == 0, ts);
    }

    // Pullback + bounce внутри зоны breakout для confirm.
    let ts_pb = base + 242 * 60_000;
    send_trade(99_900.0, 0.25, false, ts_pb + 50);
    send_trade(100_140.0, 0.25, true, ts_pb + 150);

    // 10 orderbook ticks: OBI from ~0.5 to ~0.95 + tight spread + high recent volume.
    for i in 0..10_u64 {
        let ts = ts_pb + 500 + i * 200;
        let obi = 0.5 + (i as f64) * 0.05;
        let sum = 200.0;
        let bid_sz = ((1.0 + obi) * 0.5 * sum).max(1.0);
        let ask_sz = ((1.0 - obi) * 0.5 * sum).max(1.0);
        send_book(100_100.0, 100_110.0, bid_sz, ask_sz, ts, i == 0);
        send_trade(100_105.0, 0.20, i % 2 == 0, ts + 20); // keeps VPIN calm, volume >= threshold
        println!(
            "[DEBUG] Input Signal Tick {i}: OBI {:.2}, VPIN 0.1, VOL_3S ~20000+, SPREAD 0.0001",
            obi
        );
    }
    // Явный pullback+bounce после серии OBI (на случай, если breakout подтвердился позже по очереди обработки).
    let ts_confirm = ts_pb + 5_000;
    send_book(99_910.0, 99_920.0, 160.0, 40.0, ts_confirm, false);
    send_trade(99_915.0, 0.25, false, ts_confirm + 20);
    send_book(100_160.0, 100_170.0, 190.0, 10.0, ts_confirm + 200, false);
    send_trade(100_165.0, 0.25, true, ts_confirm + 220);

    let cmd = rx_order
        .recv_timeout(Duration::from_secs(12))
        .expect("expected order command from strategy");
    match cmd {
        OrderCommand::OpenLimitIOC { symbol, .. } => {
            println!(
                "[INFO] strategy: >>> [ORDER] Creating limit order for {}...",
                symbol.as_str()
            );
        }
        other => panic!("expected OpenLimitIOC, got {other:?}"),
    }

    drop(tx_market);
    let _ = th.join();
}
