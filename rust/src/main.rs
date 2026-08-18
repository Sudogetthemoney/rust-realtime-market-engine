//! Sentinel 3.0 — бинарник Bybit: IO → Strategy → Gateway. Без Hunter цикла.
//!
//! Аудит A1 / Production Grade: API-ключи загружаются только через secret_loader (env или
//! BYBIT_API_KEY_FILE / BYBIT_SECRET_KEY_FILE). config.json никогда не содержит ключей.

use arc_swap::ArcSwap;
use dashmap::DashMap;
use neuro_surgeon_core::atr_cache::AtrCache;
use neuro_surgeon_core::atr_worker;
use neuro_surgeon_core::bybit::BybitClient;
use neuro_surgeon_core::config::{
    config_json_path, diff_overrides, load_runtime_overrides_raw, log_config_changes_to_audit,
    Config,
};
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::instrument_cache_sync::InstrumentCacheSync;
use neuro_surgeon_core::order_rate_limiter::OrderRateLimiter;
use neuro_surgeon_core::regime_cache::RegimeCache;
use neuro_surgeon_core::risk::{max_leverage, CircuitBreaker};
use neuro_surgeon_core::slippage_tracker::SlippageTracker;
use neuro_surgeon_core::startup_recovery;
use neuro_surgeon_core::state_persistence::{
    effective_sentinel_state_path, load_global_status_sync, restore_sentinel_state, restore_state,
    save_full_state_dump, save_global_status_atomic, save_sentinel_state, GlobalStatus,
    FULL_STATE_DUMP_PATH, SENTINEL_GLOBAL_STATUS_PATH,
};
use neuro_surgeon_core::token_bucket::TokenBucket;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::info;

const BYBIT_DEMO_UNSUPPORTED: &[&str] = &["FLOKI/USDT:USDT", "PEPE/USDT:USDT"];
/// First/last candle **open** time (ms) among rows that are fully closed as of `now_ms` (same rule as local OHLCV seed).
fn ohlcv_closed_rows_ts_first_last_ms(rows: &[Vec<f64>], now_ms: u64) -> (u64, u64) {
    const MINUTE_MS: u64 = 60_000;
    let mut first: u64 = 0;
    let mut last: u64 = 0;
    let mut any = false;
    for row in rows {
        if row.len() < 6 {
            continue;
        }
        let t = row[0].max(0.0).round() as u64;
        if t.saturating_add(MINUTE_MS) > now_ms {
            continue;
        }
        if !any {
            first = t;
            any = true;
        }
        last = t;
    }
    (first, last)
}
/// Backpressure Fix: размер очереди ордеров (tx_order) и событий (market shards) — 4096, чтобы не «захлебнуться» при пампе.
const ORDER_CHANNEL_CAPACITY: usize = 4096;
const MARKET_SHARD_CHANNEL_CAPACITY: usize = 4096;
const RESULT_CHANNEL_CAPACITY: usize = 4096;

/// Аудит A2: при срабатывании watchdog или потере связи — закрыть все позиции по рынку.
/// Аудит Stage 2: не использует gateway_busy — вызывается только из main, работает напрямую с API (get_positions, close_position_order).
async fn emergency_close_all(
    client: &(dyn neuro_surgeon_core::exchange::ExchangeClient + Send + Sync),
    notifications: Option<&neuro_surgeon_core::core::NotificationManager>,
) {
    let positions = match client.get_positions().await {
        Ok(p) => p,
        Err(e) => {
            tracing::error!("[EMERGENCY_CLOSE] get_positions failed: {}", e);
            if let Some(n) = notifications {
                let _ = n
                    .send_warning_dedup(
                        "emergency_close",
                        &format!("Emergency close: get_positions failed: {}", e),
                        60,
                    )
                    .await;
            }
            return;
        }
    };
    if positions.is_empty() {
        tracing::info!("[EMERGENCY_CLOSE] no open positions");
        return;
    }
    let num_positions = positions.len();
    tracing::warn!(
        "[EMERGENCY_CLOSE] closing {} positions by market",
        num_positions
    );
    for (symbol, side, contracts, _entry, _imr, mgn_mode, _upl, _mark, _liq, _created) in positions
    {
        if let Err(e) = client
            .close_position_order(&symbol, &side, contracts, Some(&mgn_mode), None)
            .await
        {
            tracing::error!("[EMERGENCY_CLOSE] {} failed: {}", symbol, e);
        } else {
            tracing::info!("[EMERGENCY_CLOSE] closed {} {}", symbol, side);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    if let Some(notif) = notifications {
        let _ = notif
            .send_warning_dedup(
                "emergency_close",
                &format!(
                    "Emergency close: closed {} positions. Check positions.",
                    num_positions
                ),
                60,
            )
            .await;
    }
}

fn load_trading_symbols(config: &Config) -> Vec<String> {
    let limit: Option<usize> = std::env::var("TRADING_SYMBOLS_LIMIT")
        .ok()
        .and_then(|s| s.trim().parse().ok());
    let list: Vec<String> = match std::env::var("TRADING_SYMBOLS")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(raw) => raw
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(|s| {
                if s.contains("/USDT:USDT") {
                    s
                } else if s.ends_with("-USDT-SWAP") {
                    let base = s.trim_end_matches("-USDT-SWAP");
                    format!("{}/USDT:USDT", base)
                } else {
                    let u = s.to_ascii_uppercase();
                    // Bybit linear: BTCUSDT → внутренний ключ BTC/USDT:USDT (не BTCUSDT/USDT:USDT — invalid на API).
                    if !s.contains('/') && u.ends_with("USDT") && u.len() > 4 {
                        if let Some(base) = u.strip_suffix("USDT") {
                            if !base.is_empty() {
                                return format!("{}/USDT:USDT", base);
                            }
                        }
                    }
                    format!("{}/USDT:USDT", s)
                }
            })
            .collect(),
        None => {
            if limit == Some(20) {
                neuro_surgeon_core::config::DEFAULT_SYMBOLS_20
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            } else {
                neuro_surgeon_core::config::DEFAULT_SYMBOLS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            }
        }
    };
    let list: Vec<String> = if config
        .app
        .exchange_settings
        .exchange
        .eq_ignore_ascii_case("bybit")
        && config.app.exchange_settings.bybit_demo
    {
        let unsupported: std::collections::HashSet<&str> =
            BYBIT_DEMO_UNSUPPORTED.iter().copied().collect();
        list.into_iter()
            .filter(|s| !unsupported.contains(s.as_str()))
            .collect()
    } else {
        list
    };
    match limit {
        Some(n) if n > 0 => list.into_iter().take(n).collect(),
        _ => list,
    }
}

fn load_env() {
    let _ = dotenvy::dotenv();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(mut dir) = exe.parent() {
            for _ in 0..4 {
                let env_path = dir.join(".env");
                if env_path.exists() {
                    let _ = dotenvy::from_path(&env_path);
                    break;
                }
                dir = match dir.parent() {
                    Some(p) => p,
                    None => break,
                };
            }
        }
    }
    if let Ok(path) = std::env::var("ENV_FILE") {
        if std::path::Path::new(&path).exists() {
            let _ = dotenvy::from_path(&path);
        }
    }
    let _ = dotenvy::from_path(".env");
    let _ = dotenvy::from_path("../.env");
}

struct Secrets {
    api_key: String,
    secret: String,
    secret_locked: neuro_surgeon_core::secret_loader::LockedSecret,
}

impl Secrets {
    fn from_env() -> Result<Self, String> {
        let (api_key, secret, lock) = neuro_surgeon_core::secret_loader::load_bybit_credentials()
            .map_err(|e| {
            format!(
                "Secrets: {}. Use BYBIT_API_KEY/BYBIT_SECRET_KEY or BYBIT_*_FILE paths.",
                e
            )
        })?;
        Ok(Self {
            api_key,
            secret,
            secret_locked: lock,
        })
    }
}

fn log_startup_cwd_and_sentinel_state_path() {
    use std::path::Path;
    let cwd = std::env::current_dir()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "<unknown>".to_string());
    tracing::info!(target: "neuro_surgeon_bybit", "[STARTUP_CWD] cwd={}", cwd);
    let sp = neuro_surgeon_core::state_persistence::effective_sentinel_state_path();
    let p = Path::new(sp);
    let exists = p.exists();
    let parent = p
        .parent()
        .filter(|x| !x.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let _ = std::fs::create_dir_all(parent);
    let probe = format!("{}.___writetest___", sp);
    let writable = match std::fs::File::create(&probe) {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    };
    tracing::info!(
        target: "neuro_surgeon_bybit",
        "[SENTINEL_STATE_PATH] path={} exists={} writable={}",
        sp,
        exists,
        writable
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    load_env();
    let base_config =
        match neuro_surgeon_core::config::reload_merged_config_from_path(config_json_path()) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("{}", e);
                std::process::exit(1);
            }
        };
    if !base_config
        .app
        .exchange_settings
        .exchange
        .eq_ignore_ascii_case("bybit")
    {
        eprintln!("Sentinel 3.0 supports only EXCHANGE=bybit");
        std::process::exit(1);
    }
    let _file_log_guards = match neuro_surgeon_core::audit_logging::init_tracing_with_file_sinks() {
        Ok(guards) => {
            tracing::info!(
                target: "neuro_surgeon_bybit",
                "[STARTUP] rolling audit logs OK log_dir={} (sentinel.yyyy-MM-dd, alerts.yyyy-MM-dd)",
                neuro_surgeon_core::audit_logging::resolved_log_dir().display()
            );
            tracing::info!(
                "Multi-sink audit logging active (stderr + rolling sentinel/alerts + alerts-only file); SENTINEL_LOG_DIR={}",
                std::env::var("SENTINEL_LOG_DIR").unwrap_or_else(|_| ".".to_string())
            );
            Some(guards)
        }
        Err(e) => {
            eprintln!(
                "neuro_surgeon_bybit: file log sinks disabled ({e}); stderr only — set SENTINEL_LOG_DIR to a writable directory"
            );
            let mut ef = tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
            for d in [
                "neuro_surgeon_core=info",
                "neuro_surgeon_bybit=info",
                "strategy=info",
                "alerts=warn",
            ] {
                if let Ok(x) = d.parse() {
                    ef = ef.add_directive(x);
                }
            }
            tracing_subscriber::fmt().with_env_filter(ef).init();
            None
        }
    };

    let config_swap: Arc<ArcSwap<Config>> = Arc::new(ArcSwap::from_pointee(base_config));
    let config = config_swap.load_full();

    let symbols = load_trading_symbols(&config);
    let v3_universe = {
        let mut c = (*config).clone();
        let u = neuro_surgeon_core::strategy::momentum_v3::resolve_and_apply_momentum_v3_universe(
            &mut c, &symbols, &symbols,
        );
        config_swap.store(Arc::new(c));
        u
    };
    let config = config_swap.load_full();

    let v3_symbols_mode = v3_universe.effective_mode.as_str();
    let v3_symbols_count = v3_universe.symbols.len();
    tracing::info!(
        target: "strategy",
        "[MOMENTUM_V3_CONFIG] enabled={} exclusive_with_v2={} symbols_mode={} symbols_count={} limit_ttl_ms={} max_requotes={} post_only=true demo={} live_trading={} v3_live_override={:?}",
        config.momentum_v3_enabled,
        config.momentum_v3_exclusive_with_momentum_v2,
        v3_symbols_mode,
        v3_symbols_count,
        config.momentum_v3_limit_ttl_ms,
        config.momentum_v3_max_requotes,
        config.app.exchange_settings.bybit_demo,
        config.app.sentinel.live_trading,
        config.momentum_v3_live_trading,
    );

    if config.momentum_v3_enabled {
        let p = neuro_surgeon_core::strategy::momentum_v3_impulse::MomentumV3ImpulseParams::from(
            &*config,
        );
        let max_body_s = if p.max_body_pct.is_finite() {
            format!("{:.6}", p.max_body_pct)
        } else {
            "inf".to_string()
        };
        tracing::info!(
            target: "neuro_surgeon_bybit",
            "[MOMENTUM_V3_THRESHOLD_CONFIG] impulse_min_body_pct={:.6} impulse_min_range_pct={:.6} impulse_min_volume_ratio={:.6} impulse_min_volume_mult={:.6} impulse_min_close_pos_long={:.6} impulse_max_close_pos_short={:.6} impulse_max_body_pct={} obi_threshold=floor_long:{:.6}_floor_short:{:.6}_adaptive:{} pullback_zone_pct={:.6} limit_ttl_ms={} post_only=true max_requotes={} symbols_count={}",
            p.min_body_pct,
            p.min_range_pct,
            p.min_volume_ratio,
            p.min_volume_mult,
            p.min_close_pos_long,
            p.max_close_pos_short,
            max_body_s,
            config.momentum_v2_obi_min_long,
            config.momentum_v2_obi_min_short,
            config.momentum_v2_adaptive_toxic_enabled,
            config.momentum_v2_pullback_zone_pct,
            config.momentum_v3_limit_ttl_ms,
            config.momentum_v3_max_requotes,
            v3_symbols_count,
        );
    }

    log_startup_cwd_and_sentinel_state_path();

    if config.entry_mode_allows_momentum_v2_candle_path() {
        info!(
            target: "neuro_surgeon_bybit",
            "[MOMENTUM_V2] candle path ENABLED (entry_mode={:?}, momentum_v2_enabled={}, live_trading={})",
            config.app.general.entry_mode,
            config.momentum_v2_enabled,
            config.app.sentinel.live_trading
        );
    } else {
        info!(
            target: "neuro_surgeon_bybit",
            "[MOMENTUM_V2] candle path DISABLED (entry_mode={:?}, momentum_v2_enabled={})",
            config.app.general.entry_mode,
            config.momentum_v2_enabled
        );
    }

    if config.momentum_v3_enabled
        && config.sentinel_needs_rest_seed_1m_closed_bars()
        && !config.entry_mode_allows_momentum_v2_candle_path()
    {
        info!(
            target: "neuro_surgeon_bybit",
            "[MOMENTUM_V3] REST 1m seed enabled for local OHLCV (momentum_v2_rest_seed_1m_limit={}, entry_mode={:?})",
            config.app.sentinel.momentum_v2_rest_seed_1m_limit,
            config.app.general.entry_mode
        );
    }

    // Этап 5 DeadManSwitch: при FatalHalt (Circuit Breaker) не стартовать до ручного сброса файла.
    if load_global_status_sync(SENTINEL_GLOBAL_STATUS_PATH)
        == Some(GlobalStatus::FatalHalt.as_byte())
    {
        eprintln!("CRITICAL_HALT: Manual Reset Required");
        eprintln!(
            "Delete or clear {} to allow restart after Circuit Breaker / panic exit.",
            SENTINEL_GLOBAL_STATUS_PATH
        );
        std::process::exit(1);
    }

    // derive(Default) на Config даёт token_bucket_* = 0 → wait_and_consume зацикливается на первом REST.
    let bucket = Arc::new(TokenBucket::new(
        config.token_bucket_capacity.max(1),
        config.token_bucket_refill.max(1.0),
    ));
    let secrets = match Secrets::from_env() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", e);
            std::process::exit(1);
        }
    };
    // держим в scope: API secret в mlock, не уходит в swap (Этап 5).
    let _secret_locked = secrets.secret_locked;
    let api_key_ws = secrets.api_key.clone();
    let secret_ws = secrets.secret.clone();
    let ex = &config.app.exchange_settings;
    let endpoint_matrix = match neuro_surgeon_core::endpoint_matrix::resolve_endpoint_matrix(
        ex.bybit_demo,
        ex.bybit_testnet,
    ) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("ENDPOINT_MATRIX_FAIL_CLOSED: {}", e);
            std::process::exit(1);
        }
    };
    let base = endpoint_matrix
        .rest_trading
        .trim_start_matches("https://");
    let data_mainnet = ex.bybit_demo && ex.bybit_use_mainnet_for_data;
    info!(
        "Exchange: Bybit {} (demo={}, testnet={}, data={})",
        base,
        ex.bybit_demo,
        ex.bybit_testnet,
        if data_mainnet { "mainnet" } else { "same" }
    );
    info!(
        target: "neuro_surgeon_bybit",
        "[ENDPOINT_MATRIX] profile={:?} rest={} private_ws={} public_linear_ws={}",
        endpoint_matrix.profile,
        endpoint_matrix.rest_trading,
        endpoint_matrix.private_ws,
        endpoint_matrix.public_linear_ws
    );
    let client: Arc<dyn ExchangeClient + Send + Sync> = match BybitClient::new(
        secrets.api_key,
        secrets.secret,
        ex.bybit_testnet,
        ex.bybit_demo,
        ex.bybit_use_mainnet_for_data,
        ex.bybit_td_mode.clone(),
        ex.bybit_pos_mode.clone(),
        bucket,
    ) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("{}", e);
            std::process::exit(1);
        }
    };

    info!("Symbols: {} (TRADING_SYMBOLS or default)", symbols.len());
    let v3_no_trade_diag = std::sync::Arc::new(
        neuro_surgeon_core::strategy::momentum_v3_no_trade_diag::V3NoTradeDiag::new(symbols.len()),
    );

    let binance_lead_lag_s: Option<
        std::sync::Arc<neuro_surgeon_core::exchange::binance_feed::BinanceLeadLagState>,
    > = if config.binance_lead_lag_enabled {
        Some(std::sync::Arc::new(
            neuro_surgeon_core::exchange::binance_feed::BinanceLeadLagState::from_trading_universe(
                symbols.clone(),
                config.binance_lead_lag_momentum_window_ms,
            ),
        ))
    } else {
        None
    };
    let market_breadth_s = std::sync::Arc::new(
        neuro_surgeon_core::market_breadth::MarketBreadth::new(symbols.len()),
    );
    let breadth_index_s: std::sync::Arc<rustc_hash::FxHashMap<String, usize>> = std::sync::Arc::new(
        symbols
            .iter()
            .enumerate()
            .map(|(i, s)| (s.clone(), i))
            .collect(),
    );

    client
        .set_position_mode(&config.pos_mode)
        .await
        .map_err(|e| e.to_string())?;
    let (total_eq, _free, usdt_equity, usdt_for_cb) =
        client.get_balance().await.map_err(|e| e.to_string())?;
    if usdt_equity <= 0.0 {
        return Err("USDT equity is zero. Fund the account.".into());
    }
    info!("USDT equity: {:.2}", usdt_equity);
    // Future runs: START USDT walletBalance snapshot (flat-only). Does not change strategy/thresholds.
    match client.try_log_usdt_wallet_start_snapshot().await {
        Ok(()) => {}
        Err(e) => tracing::warn!(
            target: "accounting",
            "[USDT_WALLET_START_ERR] {}",
            e
        ),
    }

    let leverage_cache: Arc<RwLock<HashMap<String, i32>>> = Arc::new(RwLock::new(HashMap::new()));
    for symbol in &symbols {
        let is_btc_eth = Config::is_btc_eth(symbol);
        let lev = max_leverage(
            is_btc_eth,
            config.app.risk_management.leverage_btc_eth_max,
            config.app.risk_management.leverage_alts_max,
        );
        let inst_id = format!("{}-USDT-SWAP", symbol.split('/').next().unwrap_or_default());
        let _ = client
            .set_leverage(&inst_id, lev, &config.app.exchange_settings.bybit_td_mode)
            .await;
        leverage_cache.write().await.insert(symbol.clone(), lev);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if config
        .app
        .exchange_settings
        .exchange
        .eq_ignore_ascii_case("bybit")
        && config.margin_mode_isolated
        && !config.app.exchange_settings.bybit_demo
    {
        info!("Enforcing isolated margin for all symbols (MARGIN_MODE_ISOLATED)");
        for symbol in &symbols {
            let lev = leverage_cache
                .read()
                .await
                .get(symbol)
                .copied()
                .unwrap_or_else(|| {
                    max_leverage(
                        Config::is_btc_eth(symbol),
                        config.app.risk_management.leverage_btc_eth_max,
                        config.app.risk_management.leverage_alts_max,
                    )
                });
            let inst_id = format!("{}-USDT-SWAP", symbol.split('/').next().unwrap_or_default());
            if let Err(e) = client.switch_isolated_margin(&inst_id, lev, true).await {
                tracing::warn!("switch_isolated_margin {}: {} (continuing)", symbol, e);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    } else if config
        .app
        .exchange_settings
        .exchange
        .eq_ignore_ascii_case("bybit")
        && config.margin_mode_isolated
        && config.app.exchange_settings.bybit_demo
    {
        tracing::debug!("switch_isolated_margin skipped (BYBIT_DEMO unsupported on API)");
    }
    let symbol_refs: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let _ = client.load_instrument_cache(&symbol_refs).await;

    // Горячий путь: lock-free кэш инструментов (ArcSwap<HashMap>, минимум contention между шардами). Обновляется при старте.
    let mut instrument_cache_hm: HashMap<
        String,
        neuro_surgeon_core::instrument_cache_sync::InstrumentInfoRow,
    > = HashMap::new();
    for s in &symbols {
        if let Ok(info) = client.get_instrument_info_cached(s).await {
            instrument_cache_hm.insert(s.clone(), info);
        }
    }
    let instrument_cache_sync: Arc<InstrumentCacheSync> =
        Arc::new(InstrumentCacheSync::new(instrument_cache_hm));
    info!(
        "Instrument cache sync: {} symbols (lock-free hot path)",
        instrument_cache_sync.len()
    );

    // Account fee-rate SOT (read-only). Demo may use execution-derived schedule when linear API 10001.
    let fee_report = neuro_surgeon_core::fee_rate_sot::load_account_fee_rates(
        client.as_ref(),
        &symbols,
    )
    .await;
    if !fee_report.startup_allowed {
        tracing::error!(
            target: "strategy",
            "[FEE_RATE_STARTUP_BLOCKED] DIRECT={}/{} DEMO_DERIVED={}/{} EFFECTIVE={}/{} source={} — refusing start (no PRICE_BE invent)",
            fee_report.direct_api_ok,
            fee_report.direct_api_total,
            fee_report.demo_derived_ok,
            fee_report.demo_derived_total,
            fee_report.effective_ok,
            fee_report.effective_total,
            fee_report.source
        );
        return Err(format!(
            "FEE_RATE_STARTUP_BLOCKED effective={}/{} source={}",
            fee_report.effective_ok, fee_report.effective_total, fee_report.source
        )
        .into());
    }

    let max_processing_time_ns: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));

    let cb_initial = if total_eq > 0.0 {
        total_eq
    } else {
        usdt_for_cb.unwrap_or(usdt_equity)
    };
    let circuit_breaker: Arc<CircuitBreaker> = Arc::new(CircuitBreaker::new(
        cb_initial,
        config.app.risk_management.daily_circuit_breaker_pct,
    ));

    let exit_state: Arc<RwLock<HashMap<String, neuro_surgeon_core::PositionExitState>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let sqs_at_entry: Arc<RwLock<HashMap<String, u8>>> = Arc::new(RwLock::new(HashMap::new()));
    let mut position_state: HashMap<String, (bool, f64)> = HashMap::new();

    let startup_positions = client.get_positions().await.unwrap_or_default();
    if !startup_positions.is_empty() {
        info!(
            "Startup: {} open positions from exchange",
            startup_positions.len()
        );
        if let Err(e) = restore_state(
            FULL_STATE_DUMP_PATH,
            &exit_state,
            &mut position_state,
            sqs_at_entry.as_ref(),
            &startup_positions,
        )
        .await
        {
            tracing::warn!("restore_state failed: {} (cold start)", e);
        }
    }

    let core_notifications: Arc<neuro_surgeon_core::core::NotificationManager> =
        Arc::new(neuro_surgeon_core::core::NotificationManager::new(&config));
    core_notifications.check_token().await;
    core_notifications
        .notify_started("bybit", usdt_equity, symbols.len())
        .await;

    // P5: Market Data — EventPool + crossbeam bounded (IO → sync router → shard receivers). PooledEvent → Drop возвращает слот в пул.
    let market_event_pool: Arc<neuro_surgeon_core::pool_manager::EventPool> = Arc::new(
        neuro_surgeon_core::pool_manager::EventPool::new(MARKET_SHARD_CHANNEL_CAPACITY),
    );
    let (tx_market, rx_market) = crossbeam_channel::bounded::<
        neuro_surgeon_core::pool_manager::PooledEvent,
    >(MARKET_SHARD_CHANNEL_CAPACITY);
    let (tx_order, rx_order) =
        flume::bounded::<neuro_surgeon_core::sentinel_types::OrderCommand>(ORDER_CHANNEL_CAPACITY);
    let (tx_result, rx_result) = flume::bounded::<neuro_surgeon_core::sentinel_types::GatewayResult>(
        RESULT_CHANNEL_CAPACITY,
    );
    let (tx_maker_fill, rx_maker_fill) =
        flume::bounded::<neuro_surgeon_core::sentinel_types::MakerFillEvent>(256);

    let restored_positions = restore_sentinel_state(effective_sentinel_state_path())
        .await
        .unwrap_or_else(|_| HashMap::new());
    let sentinel_positions: Arc<
        tokio::sync::RwLock<
            HashMap<String, neuro_surgeon_core::state_persistence::SentinelSnapshot>,
        >,
    > = Arc::new(tokio::sync::RwLock::new(restored_positions.clone()));

    // B4: recovery до старта Strategy — чтобы initial_states включал позиции с биржи при пустом файле.
    let recovery_in_progress: Arc<std::sync::atomic::AtomicBool> =
        Arc::new(std::sync::atomic::AtomicBool::new(true));
    {
        let result = startup_recovery::recover_positions(
            client.as_ref(),
            &config,
            sentinel_positions.clone(),
            Some(core_notifications.clone()),
        )
        .await;
        match &result {
            Ok(()) => info!("[STARTUP_RECOVERY] finished (sync before Strategy spawn)"),
            Err(e) => tracing::warn!("[STARTUP_RECOVERY] {} (continuing)", e),
        }
        recovery_in_progress.store(false, std::sync::atomic::Ordering::Relaxed);
    }
    let positions_after_recovery: HashMap<
        String,
        neuro_surgeon_core::state_persistence::SentinelSnapshot,
    > = {
        let guard = sentinel_positions.read().await;
        guard.clone()
    };

    // 4.1 Symbol Sharding: N воркеров Strategy, роутинг по hash(symbol) % N. Backpressure (send().await), события не дропаются.
    let num_shards = std::env::var("SENTINEL_NUM_SHARDS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .unwrap_or(1)
        .max(1)
        .min(16);
    let mut tx_market_shards = Vec::with_capacity(num_shards);
    let mut rx_market_shards = Vec::with_capacity(num_shards);
    for _ in 0..num_shards {
        let (tx, rx) = crossbeam_channel::bounded::<neuro_surgeon_core::pool_manager::PooledEvent>(
            MARKET_SHARD_CHANNEL_CAPACITY,
        );
        tx_market_shards.push(tx);
        rx_market_shards.push(rx);
    }
    let mut tx_result_shards = Vec::with_capacity(num_shards);
    let mut rx_result_shards = Vec::with_capacity(num_shards);
    for _ in 0..num_shards {
        let (tx, rx) = flume::bounded::<neuro_surgeon_core::sentinel_types::GatewayResult>(
            RESULT_CHANNEL_CAPACITY,
        );
        tx_result_shards.push(tx);
        rx_result_shards.push(rx);
    }
    let mut tx_io_stale_shards = Vec::with_capacity(num_shards);
    let mut rx_io_stale_shards = Vec::with_capacity(num_shards);
    for _ in 0..num_shards {
        let (tx_s, rx_s) = crossbeam_channel::bounded::<String>(64);
        tx_io_stale_shards.push(tx_s);
        rx_io_stale_shards.push(rx_s);
    }
    let io_backpressure = Arc::new(neuro_surgeon_core::io_thread::IoBackpressureHandles {
        drop_counts: Arc::new(dashmap::DashMap::new()),
        total_drops: Arc::new(AtomicU64::new(0)),
        stale_tx: Arc::new(tx_io_stale_shards),
    });
    let (tx_orderbook_resync, rx_orderbook_resync) = crossbeam_channel::bounded::<String>(256);
    let initial_states: Vec<
        HashMap<String, neuro_surgeon_core::state_persistence::SentinelSnapshot>,
    > = (0..num_shards)
        .map(|i| {
            positions_after_recovery
                .iter()
                .filter(|(s, _)| neuro_surgeon_core::sharding::shard_for(s, num_shards) == i)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
        .collect();

    std::thread::spawn(move || {
        neuro_surgeon_core::sharding::run_market_router_sync(rx_market, tx_market_shards);
    });
    tokio::spawn(async move {
        neuro_surgeon_core::sharding::run_result_dispatcher(rx_result, tx_result_shards).await;
    });
    info!(
        "Sharding: Market router P5 (pooled/crossbeam bounded {}) and Result Dispatcher started, num_shards={}",
        MARKET_SHARD_CHANNEL_CAPACITY,
        num_shards
    );

    // Синхронизация позиций в фоне — без .await в горячем пути Strategy. 4.1: (shard_id, partial_map) → merge в sentinel_positions.
    type SyncPositionsMsg = (
        usize,
        HashMap<String, neuro_surgeon_core::state_persistence::SentinelSnapshot>,
    );
    let (tx_sync_positions, rx_sync_positions) = flume::bounded::<SyncPositionsMsg>(256);
    {
        let sentinel_positions_worker = sentinel_positions.clone();
        let n_shards_agg = num_shards;
        tokio::spawn(async move {
            while let Ok((shard_id, partial)) = rx_sync_positions.recv_async().await {
                let snapshot_after: HashMap<
                    String,
                    neuro_surgeon_core::state_persistence::SentinelSnapshot,
                > = {
                    let mut guard = sentinel_positions_worker.write().await;
                    let to_remove: Vec<String> = guard
                        .keys()
                        .filter(|k| {
                            neuro_surgeon_core::sharding::shard_for(k, n_shards_agg) == shard_id
                        })
                        .cloned()
                        .collect();
                    for k in to_remove {
                        guard.remove(&k);
                    }
                    guard.extend(partial);
                    guard.clone()
                };
                // A3: write-through to sentinel_state.bin on every strategy-side update,
                // so close_already_flat / synthetic purge cannot be lost if the host is
                // killed before the 60s periodic saver fires. `save_sentinel_state` now
                // writes even an empty map, so ghosts truly disappear from disk.
                if let Err(e) =
                    save_sentinel_state(effective_sentinel_state_path(), &snapshot_after).await
                {
                    tracing::warn!(
                        "[SENTINEL_STATE_WRITETHROUGH] save failed after shard {} update: {}",
                        shard_id,
                        e
                    );
                }
            }
        });
    }

    let (tx_connection_lost, rx_connection_lost) = if config.emergency_close_on_watchdog {
        let (tx, rx) = flume::bounded::<()>(1);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let (tx_reconcile_wake, rx_reconcile_wake) = flume::bounded::<()>(16);
    let sequence_manager: Arc<neuro_surgeon_core::sequence_manager::SequenceManager> =
        Arc::new(neuro_surgeon_core::sequence_manager::SequenceManager::new());

    {
        let symbols_io = symbols.clone();
        let config_io = config.clone();
        let tx_cl = tx_connection_lost.clone();
        let tx_rec_io = tx_reconcile_wake.clone();
        let pool_io = market_event_pool.clone();
        let io_bp = io_backpressure.clone();
        let v3_nd_io = v3_no_trade_diag.inner.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::io_thread::run_io_thread(
                symbols_io,
                tx_market,
                pool_io,
                config_io,
                tx_cl,
                Some(io_bp),
                Some(tx_rec_io),
                Some(rx_orderbook_resync),
                Some(v3_nd_io),
            )
            .await
        });
    }
    if config.binance_lead_lag_enabled {
        if let Some(ref binance_state) = binance_lead_lag_s {
            let config_binance = config.clone();
            let binance_state = binance_state.clone();
            let v3_nd_binance = v3_no_trade_diag.inner.clone();
            tokio::spawn(async move {
                let _ = neuro_surgeon_core::exchange::binance_feed::run_binance_feed(
                    config_binance,
                    binance_state,
                    Some(v3_nd_binance),
                )
                .await;
            });
            info!("Binance Lead-Lag feed started (AggTrade BTC/ETH), before strategy shards");
        }
    }
    let atr_cache: Arc<AtrCache> = Arc::new(AtrCache::new());
    let slippage_tracker: Arc<SlippageTracker> = Arc::new(SlippageTracker::new());
    let regime_cache: Arc<RegimeCache> = Arc::new(RegimeCache::new());
    let gateway_busy: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    if config.app.sentinel.atr_worker_interval_sec > 0 {
        let symbols_atr = symbols.clone();
        let client_atr = client.clone();
        let cache_atr = atr_cache.clone();
        let config_atr = config.clone();
        let regime_atr = Some(regime_cache.clone());
        let gateway_busy_atr = Some(gateway_busy.clone());
        tokio::spawn(async move {
            atr_worker::run_atr_worker(
                client_atr,
                symbols_atr,
                cache_atr,
                config_atr,
                regime_atr,
                gateway_busy_atr,
            )
            .await;
        });
        info!(
            "ATR worker started: interval={}s concurrency={}, regime BTC 5m every 5min",
            config.app.sentinel.atr_worker_interval_sec, config.app.sentinel.atr_worker_concurrency
        );
    }
    // Кэш баланса и 24h volume для Strategy (без .await в горячем пути). Воркер обновляет раз в 15 с.
    let market_context_cache: Arc<
        std::sync::RwLock<neuro_surgeon_core::market_context::MarketContext>,
    > = Arc::new(std::sync::RwLock::new(
        neuro_surgeon_core::market_context::MarketContext::new(),
    ));
    if let Ok(mut guard) = market_context_cache.write() {
        guard.balance_usdt = usdt_equity;
    }
    {
        let client_mc = client.clone();
        let symbols_mc = symbols.clone();
        let config_mc = config.clone();
        let cache_mc = market_context_cache.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::market_context::run_market_context_worker(
                client_mc, symbols_mc, cache_mc, config_mc,
            )
            .await
        });
    }
    info!("Market context worker started (balance + 24h volume, leverage once)");

    // Канал латентности стратегии (µs): StrategyContext шлёт в tx_lat, стат-воркер раз в 30 с пишет PERF REPORT (Mean/p99).
    let (tx_lat, rx_lat) = flume::bounded::<u64>(10_000);
    // P5: задержка IO→Strategy (мс): `recv_now_ms - pooled.ts_local` после drain gateway в `handle_market_pooled`.
    let (tx_pipe_lat, rx_pipe_lat) = flume::bounded::<u64>(10_000);
    let latency_histogram_opt: Option<Arc<std::sync::Mutex<hdrhistogram::Histogram<u64>>>> = None;
    let tx_latency_opt = Some(tx_lat.clone());
    let tx_pipeline_opt = Some(tx_pipe_lat.clone());
    // P5.2: снимок VPIN по символам → строка `>>> STATUS VPIN` в том же 30-сек тике, что PERF REPORT.
    let vpin_flow_telemetry =
        Arc::new(neuro_surgeon_core::strategy_thread::VpinFlowTelemetry::default());
    let momentum_v2_pullback_agg =
        Arc::new(neuro_surgeon_core::strategy::momentum_v2::MomentumV2PullbackAgg::default());
    let momentum_v2_breakout_diag_agg =
        Arc::new(neuro_surgeon_core::strategy::momentum_v2::MomentumV2BreakoutDiagAgg::default());
    let momentum_v2_entry_tail_agg =
        Arc::new(neuro_surgeon_core::strategy::momentum_v2::MomentumV2EntryTailAgg::default());
    let momentum_v2_post_fill_agg =
        Arc::new(neuro_surgeon_core::strategy::momentum_v2::MomentumV2PostFillAgg::default());
    // Cohort attribution (task TAG EVERY MOMENTUM_V2 TRADE): агрегатор cohort-метрик
    // `[MOMENTUM_V2_PARAM_SOURCE_OPEN/_CLOSE]`. Эмитим ground-truth безусловно
    // каждые 5m (как и entry/post-fill funnel) в strategy-stats loop ниже.
    let momentum_v2_param_source_agg =
        Arc::new(neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::new());
    let _ = std::fs::create_dir_all("logs");
    let emergency_truncation_auditor = Arc::new(
        neuro_surgeon_core::audit::EmergencyTruncationAuditor::new("logs"),
    );

    // Cancel-on-Invalid: Strategy → Gateway, отмена Maker-ордера при невалидном сигнале (OBI/velocity)
    let (tx_cancel_maker, rx_cancel_maker) =
        flume::unbounded::<neuro_surgeon_core::sentinel_types::SymbolBuf>();
    // Этап 8 / PRE_72H: OPS global mutation limiter.
    // Launch env overrides frozen config without editing strategy JSON / .env file:
    //   GLOBAL_ORDER_MUTATION_LIMIT, ORDER_MUTATION_BURST
    let order_rate_limiter: Option<Arc<OrderRateLimiter>> = {
        use neuro_surgeon_core::order_rate_limiter::{
            install_global_mutation_limiter, GlobalMutationLimiter, MutationLimiterConfig,
        };
        let env_cfg = MutationLimiterConfig::from_env();
        let (active, max_ps, burst) = if let Some(c) = env_cfg {
            (true, c.max_per_sec, c.burst)
        } else if config.app.sentinel.max_orders_per_second > 0 {
            let m = config.app.sentinel.max_orders_per_second;
            (true, m, m)
        } else {
            (false, 0, 0)
        };
        if active {
            let global = GlobalMutationLimiter::new(max_ps, burst);
            install_global_mutation_limiter(global.clone());
            tracing::info!(
                target: "strategy",
                "[RATE_LIMITER_ACTIVE] YES max_per_sec={} burst={} source={}",
                max_ps,
                burst,
                if MutationLimiterConfig::from_env().is_some() {
                    "LAUNCH_ENV"
                } else {
                    "CONFIG"
                }
            );
            Some(Arc::new(OrderRateLimiter::from_global(global)))
        } else {
            tracing::info!(target: "strategy", "[RATE_LIMITER_ACTIVE] NO");
            None
        }
    };
    // Observation-only shadow recorder (no gateway / order-send access).
    {
        use neuro_surgeon_core::shadow_obs_recorder::{
            install_shadow_obs_recorder, ProvenanceShas, SHADOW_CAN_SEND_ORDER,
        };
        let path = std::env::var("SHADOW_OBS_PATH").unwrap_or_else(|_| {
            "artifacts/shadow_obs/shadow_events.jsonl".to_string()
        });
        let head = std::env::var("GIT_HEAD_SHA")
            .ok()
            .or_else(|| std::env::var("HEAD_SHA").ok());
        let binary = std::env::var("BINARY_SHA256").ok();
        let config_sha = std::env::var("CONFIG_SHA256").ok();
        let ok = install_shadow_obs_recorder(
            &path,
            ProvenanceShas {
                head_sha: head,
                binary_sha: binary,
                config_sha,
            },
        );
        tracing::info!(
            target: "shadow_obs",
            "[SHADOW_OBS_INSTALL] ok={} path={} SHADOW_CAN_SEND_ORDER={}",
            ok,
            path,
            SHADOW_CAN_SEND_ORDER
        );
    }
    // Этап 8 Heartbeat Fail-safe: Strategy обновляет при каждом событии; задача ниже проверяет stale → Cancel All.
    let last_market_ts_ms: Arc<std::sync::atomic::AtomicU64> =
        Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (tx_cancel_all_active, rx_cancel_all_active) = flume::unbounded::<Vec<String>>();
    // Risk Engine Hot Path: Strategy вызывает check_critical_risks на каждом тике; при срабатывании CB шлёт сюда → Panic Exit.
    // Этап 5: записываем FatalHalt в sentinel_global_status.bin (atomic), чтобы рестарт Docker не запускал торговлю.
    let (tx_circuit_breaker_triggered, rx_circuit_breaker_triggered) = flume::bounded::<()>(1);
    let shadow_ledger = Arc::new(neuro_surgeon_core::shadow_ledger::ShadowLedger::new(
        usdt_equity,
    ));
    // Step 6: stats_snapshot — только PnL/счётчики/funding/PTRM (ниже); available ShadowLedger только REST + wallet WS.
    let risk_gate = Arc::new(
        neuro_surgeon_core::risk_gate::RiskGate::new(
            usdt_equity,
            config.app.risk_management.max_concurrent_trades as usize,
            0.01, // max_drawdown_ratio; ограничивается HARD_MAX_DRAWDOWN_RATIO в risk_gate
            config.app.sentinel.max_exposure_usdt,
        )
        .with_shadow_ledger(shadow_ledger.clone())
        .with_sequence_manager(sequence_manager.clone())
        .with_daily_portfolio_stop_pct(config.app.risk_management.daily_portfolio_stop_pct),
    );
    {
        let rg = risk_gate.clone();
        neuro_surgeon_core::fee_rate_sot::register_drift_entries_drain_hook(std::sync::Arc::new(
            move || {
                rg.begin_entries_drain();
            },
        ));
    }
    let (risk_emergency, risk_emergency_rx) =
        neuro_surgeon_core::risk_coordinator::risk_emergency_channel();
    if !positions_after_recovery.is_empty() {
        risk_gate.update_positions_count(positions_after_recovery.len());
    }
    let graceful_shutdown = neuro_surgeon_core::graceful_shutdown::GracefulShutdown::new();
    let (acct_shutdown_tx, acct_shutdown_rx) = tokio::sync::watch::channel(false);
    {
        let risk_gate_drain = risk_gate.clone();
        let graceful_shutdown_sig = graceful_shutdown.clone();
        let acct_shutdown_tx_sig = acct_shutdown_tx.clone();
        tokio::spawn(async move {
            let mut sigterm = match tokio::signal::unix::signal(
                tokio::signal::unix::SignalKind::terminate(),
            ) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!("[SIGNAL_DRAIN] cannot install SIGTERM handler: {}", e);
                    return;
                }
            };
            // First signal begins drain; further signals are idempotent (handled inside).
            loop {
                tokio::select! {
                    _ = sigterm.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
                graceful_shutdown_sig.on_signal_begin_drain(&risk_gate_drain);
                if let Some(lim) = neuro_surgeon_core::order_rate_limiter::global_mutation_limiter() {
                    lim.shutdown();
                }
                let _ = acct_shutdown_tx_sig.send(true);
                tracing::warn!(
                    target: "strategy",
                    "[SIGNAL_DRAIN] SIGTERM/SIGINT received — NO_NEW_ENTRY_AFTER_DRAIN begin phase={}",
                    graceful_shutdown_sig.phase().as_str()
                );
            }
        });
    }
    let fill_event_dedup = Arc::new(neuro_surgeon_core::execution_dedup::FillEventDedup::new(
        config.exec_dedup_ttl_ms,
        config.exec_dedup_max_entries,
    ));
    let order_rtt = Arc::new(neuro_surgeon_core::order_rtt_tracker::OrderRttTracker::new());
    {
        let order_rtt_hb = order_rtt.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                order_rtt_hb.log_aggregate_stats();
            }
        });
    }
    // Step 7: Real-time Wallet & Position (WS). REST только при старте; в цикле — данные из WS.
    let wallet_ws_state: Arc<neuro_surgeon_core::exchange::bybit_private_ws::WalletPositionState> =
        Arc::new(neuro_surgeon_core::exchange::bybit_private_ws::WalletPositionState::new());
    wallet_ws_state
        .equity_bits
        .store(usdt_equity.to_bits(), std::sync::atomic::Ordering::Relaxed);
    wallet_ws_state.positions_count.store(
        startup_positions.len(),
        std::sync::atomic::Ordering::Relaxed,
    );
    wallet_ws_state.last_update_ts_ms.store(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        std::sync::atomic::Ordering::Relaxed,
    );
    // REST hard sync: по сигналу канала — периодика из Strategy shard 0 (`on_idle_tick`) + сразу после закрытия сделки.
    let (tx_wallet_rest_sync, rx_wallet_rest_sync) = flume::unbounded::<()>();
    let client_balance_sync = client.clone();
    let wallet_balance_sync = wallet_ws_state.clone();
    let shadow_balance_sync = shadow_ledger.clone();
    let risk_balance_sync = risk_gate.clone();
    tokio::spawn(async move {
        use neuro_surgeon_core::wallet_balance_sync::sync_wallet_state;
        while rx_wallet_rest_sync.recv_async().await.is_ok() {
            sync_wallet_state(
                &client_balance_sync,
                &wallet_balance_sync,
                &shadow_balance_sync,
                &risk_balance_sync,
            )
            .await;
        }
    });
    // Shared IOC fill waiter map: gateway регистрирует orderLinkId ДО REST,
    // private WS сигналит при execution → bypass REST polling (~1s → ~50ms).
    let ioc_fill_waiters: std::sync::Arc<neuro_surgeon_core::gateway_thread::IocFillWaiters> =
        std::sync::Arc::new(dashmap::DashMap::new());
    neuro_surgeon_core::exchange::bybit_private_ws::spawn_wallet_position_ws(
        api_key_ws,
        secret_ws,
        config.app.exchange_settings.bybit_testnet,
        config.app.exchange_settings.bybit_demo,
        shadow_ledger.clone(),
        wallet_ws_state.clone(),
        Some(tx_result.clone()),
        Some(sequence_manager.clone()),
        fill_event_dedup.clone(),
        Some(risk_emergency.clone()),
        config.ws_result_drop_panic_threshold,
        Some(tx_maker_fill.clone()),
        Some(tx_reconcile_wake.clone()),
        Some(order_rtt.clone()),
        Some(ioc_fill_waiters.clone()),
    );
    // P11: Ghost — после timeout без WS: REST `fetch_order` в фоне, затем release / fill / force.
    let ghost_timeout_ms = config.app.sentinel.ghost_order_timeout_ms;
    if ghost_timeout_ms > 0 {
        let shadow_ghost = shadow_ledger.clone();
        let client_ghost = client.clone();
        let notif_ghost = Some(core_notifications.clone());
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let stale = shadow_ghost.pop_stale_pending_for_verify(now_ms, ghost_timeout_ms);
                for (order_id, pr) in stale {
                    let c = client_ghost.clone();
                    let s = shadow_ghost.clone();
                    let n = notif_ghost.clone();
                    let oid = order_id.clone();
                    tokio::spawn(
                        neuro_surgeon_core::ghost_order_verify::verify_ghost_order_after_timeout(
                            c, s, oid, pr, n, now_ms,
                        ),
                    );
                }
            }
        });
    }
    let trade_tracker: Option<Arc<neuro_surgeon_core::trade_tracker::TradeTracker>> =
        match neuro_surgeon_core::trade_tracker::TradeTracker::with_ptrm_and_alpha(
            config.ptrm_rolling_window,
            config.ptrm_min_sample,
            config.ptrm_min_win_rate_pct,
            config.ptrm_recovery_win_rate_pct,
            config.alpha_decay_window,
            config.alpha_decay_min_sample,
        ) {
            Ok(t) => {
                let tr = Arc::new(t);
                if let Some(snap) = neuro_surgeon_core::audit::load_stats_snapshot(
                    neuro_surgeon_core::audit::STATS_SNAPSHOT_PATH,
                ) {
                    tr.load_snapshot(
                        snap.total_pnl_usd,
                        snap.closed_count,
                        snap.stop_count,
                        &snap.recent_trade_results,
                        Some(&snap.slippage_stats),
                    );
                    info!(
                        "TradeTracker restored: PnL={:.2} closed={} stops={} win_rate={:.1}%",
                        snap.total_pnl_usd,
                        snap.closed_count,
                        snap.stop_count,
                        snap.win_rate_pct()
                    );
                }
                Some(tr)
            }
            Err(e) => {
                tracing::warn!("TradeTracker init failed (stats/trades disabled): {}", e);
                None
            }
        };
    let funding_tracker = neuro_surgeon_core::audit::funding_tracker::FundingTracker::new();
    if let Some(snap) = neuro_surgeon_core::audit::load_stats_snapshot(
        neuro_surgeon_core::audit::STATS_SNAPSHOT_PATH,
    ) {
        funding_tracker.set_total_usdt(snap.total_funding_paid_usdt);
    }
    if config.app.sentinel.funding_sync_interval_sec > 0 {
        let ft = funding_tracker.clone();
        let cl = client.clone();
        let interval = config.app.sentinel.funding_sync_interval_sec;
        tokio::spawn(async move {
            neuro_surgeon_core::audit::funding_sync::run_funding_sync_loop(cl, ft, interval).await;
        });
        info!(
            "Funding sync started: every {}s",
            config.app.sentinel.funding_sync_interval_sec
        );
    }
    let trade_auditor = Arc::new(neuro_surgeon_core::audit::TradeAuditor::new(
        neuro_surgeon_core::audit::TRADES_JSONL_PATH,
    ));
    let io_total_drops_hb = io_backpressure.total_drops.clone();
    {
        let rx_cb = rx_circuit_breaker_triggered;
        let client_cb = client.clone();
        let notif_cb = core_notifications.clone();
        let config_swap_cb = config_swap.clone();
        let trade_auditor_cb = trade_auditor.clone();
        tokio::spawn(async move {
            if rx_cb.recv_async().await.is_ok() {
                tracing::error!("[EMERGENCY] Circuit Breaker triggered — throttled close + exit");
                let cfg = config_swap_cb.load_full();
                let _ = std::fs::create_dir_all("logs");
                let log_path = std::path::Path::new("logs/emergency_close.log");
                let state_path = std::path::Path::new("emergency_state.json");
                let report =
                    neuro_surgeon_core::emergency_close::close_all_throttled_from_exchange(
                        client_cb.as_ref(),
                        cfg.app.sentinel.emergency_close_rate_ms,
                        log_path,
                        state_path,
                    )
                    .await;
                trade_auditor_cb.signal_flush();
                tokio::time::sleep(Duration::from_secs(3)).await;
                if let Err(e) = save_global_status_atomic(
                    SENTINEL_GLOBAL_STATUS_PATH,
                    GlobalStatus::FatalHalt.as_byte(),
                )
                .await
                {
                    tracing::warn!(
                        "[EMERGENCY] Failed to persist FatalHalt: {} (exit anyway)",
                        e
                    );
                }
                if !report.failed.is_empty() {
                    let syms: Vec<&str> = report.failed.iter().map(|(s, _)| s.as_str()).collect();
                    notif_cb
                        .send_warning_dedup(
                            "emergency_close_unclosed",
                            &format!(
                                "🚨 EMERGENCY CLOSE: closed={} UNCLOSED={:?}",
                                report.closed.len(),
                                syms
                            ),
                            60,
                        )
                        .await;
                }
                tracing::error!(
                    "[EMERGENCY] closed={} failed={} — exiting",
                    report.closed.len(),
                    report.failed.len()
                );
                std::process::exit(1);
            }
        });
    }
    if let Some(rx_conn_lost) = rx_connection_lost {
        let client_ec = client.clone();
        let notif_ec = core_notifications.clone();
        let sm_conn = sequence_manager.clone();
        let config_swap_conn = config_swap.clone();
        let trade_auditor_conn = trade_auditor.clone();
        tokio::spawn(async move {
            if rx_conn_lost.recv_async().await.is_ok() {
                sm_conn.set_connection_lost();
                tracing::error!("[EMERGENCY] Connection lost (IO) — throttled close + exit");
                let cfg = config_swap_conn.load_full();
                let _ = std::fs::create_dir_all("logs");
                let _ = neuro_surgeon_core::emergency_close::close_all_throttled_from_exchange(
                    client_ec.as_ref(),
                    cfg.app.sentinel.emergency_close_rate_ms,
                    std::path::Path::new("logs/emergency_close.log"),
                    std::path::Path::new("emergency_state.json"),
                )
                .await;
                trade_auditor_conn.signal_flush();
                tokio::time::sleep(Duration::from_secs(3)).await;
                let _ = notif_ec
                    .send_warning_dedup(
                        "connection_lost",
                        "IO connection lost — emergency close attempted, exiting",
                        60,
                    )
                    .await;
                std::process::exit(1);
            }
        });
    }
    let trading_metrics: Arc<neuro_surgeon_core::audit::TradingMetrics> =
        Arc::new(neuro_surgeon_core::audit::TradingMetrics::new());
    let book_snapshot = Arc::new(neuro_surgeon_core::gateway::BookSnapshot::new());
    // P4.2 Variant A: канал аудита — стратегия шлёт события try_send, воркер вызывает notifications.await (zero-latency для hot path).
    let (tx_audit, rx_audit) =
        flume::bounded::<neuro_surgeon_core::strategy_thread::StrategyAuditEvent>(256);
    let notif_audit = core_notifications.clone();
    tokio::spawn(async move {
        while let Ok(event) = rx_audit.recv_async().await {
            match event {
                neuro_surgeon_core::strategy_thread::StrategyAuditEvent::WarningDedup {
                    key,
                    message,
                    cooldown_sec,
                } => {
                    notif_audit
                        .send_warning_dedup(&key, &message, cooldown_sec)
                        .await;
                }
                neuro_surgeon_core::strategy_thread::StrategyAuditEvent::VpinToxicEscalated {
                    message,
                } => {
                    notif_audit.send_vpin_toxic_escalated(&message).await;
                }
                neuro_surgeon_core::strategy_thread::StrategyAuditEvent::VpinRiskGateOpenCalm => {
                    notif_audit.on_vpin_risk_gate_opened().await;
                }
                neuro_surgeon_core::strategy_thread::StrategyAuditEvent::TpLegHit {
                    symbol,
                    leg,
                    fill_price,
                    pnl_r,
                    latency_ms,
                    strategy,
                } => {
                    notif_audit
                        .notify_tp_leg_hit(
                            symbol.as_str(),
                            leg,
                            fill_price,
                            pnl_r,
                            latency_ms,
                            strategy.as_str(),
                        )
                        .await;
                }
            }
        }
    });
    info!("StrategyAuditWorker started (WarningDedup, VPIN, TpLegHit → Telegram)");

    // Adaptive Layer Phase 1 — стартуем в Observe: считаем и логируем, но не применяем.
    // Переключение в Active — только вручную после набора статистики (Design Doc v0.2 §8).
    // Создаём ЗАРАНЕЕ (до perf-воркера), чтобы тот же worker мог выполнять
    // задачу ADD SELF-PROTECTION (авто-демоушн из Active в Observe по cohort-edge).
    let adaptive_layer = Arc::new(neuro_surgeon_core::adaptive::AdaptiveLayer::new(
        neuro_surgeon_core::adaptive::AdaptiveMode::Observe,
    ));
    info!("[ADAPTIVE_LAYER] started in Observe mode (Phase 1, MOMENTUM_V2 only)");

    // Стат-воркер латентности: раз в 30 с — PERF (внутр. µs) + PIPELINE (IO→Strategy, мс) + STATUS VPIN.
    let config_swap_perf = config_swap.clone();
    let risk_gate_perf = risk_gate.clone();
    let vpin_tel_perf = vpin_flow_telemetry.clone();
    let m2_pullback_agg_perf = momentum_v2_pullback_agg.clone();
    let m2_breakout_diag_agg_perf = momentum_v2_breakout_diag_agg.clone();
    let m2_entry_tail_agg_perf = momentum_v2_entry_tail_agg.clone();
    let m2_post_fill_agg_perf = momentum_v2_post_fill_agg.clone();
    let m2_param_source_agg_perf = momentum_v2_param_source_agg.clone();
    let emergency_truncation_summary_perf = emergency_truncation_auditor.summary.clone();
    let adaptive_layer_perf = adaptive_layer.clone();
    tokio::spawn(async move {
        let mut buffer = Vec::with_capacity(5000);
        let mut pipe_buf = Vec::with_capacity(5000);
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(30));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let deploy_at = std::time::Instant::now();
        let mut vpin_5m_logged = false;
        let mut m2_stats_last = std::time::Instant::now();
        // Self-protection (task ADD SELF-PROTECTION): runtime-state для streak
        // «плохих» cohort-окон. Живёт внутри perf-воркера (single-threaded по
        // отношению к tick'ам), поэтому plain `u64` достаточно.
        let mut m2_auto_demote_bad_streak: u64 = 0;
        loop {
            tokio::select! {
                Ok(lat) = rx_lat.recv_async() => {
                    if buffer.len() < 5000 {
                        buffer.push(lat);
                    }
                }
                Ok(ms) = rx_pipe_lat.recv_async() => {
                    if pipe_buf.len() < 5000 {
                        pipe_buf.push(ms);
                    }
                }
                _ = ticker.tick() => {
                    if !buffer.is_empty() {
                        buffer.sort_unstable();
                        let mean = buffer.iter().sum::<u64>() / buffer.len() as u64;
                        let p99_idx = (buffer.len() as f64 * 0.99) as usize;
                        let p99 = buffer[p99_idx.min(buffer.len().saturating_sub(1))];
                        info!(
                            ">>> PERF REPORT: Mean {}µs, p99 {}µs, Samples {}",
                            mean,
                            p99,
                            buffer.len()
                        );
                        buffer.clear();
                    }
                    if !pipe_buf.is_empty() {
                        pipe_buf.sort_unstable();
                        let mean = pipe_buf.iter().sum::<u64>() / pipe_buf.len() as u64;
                        let p99_idx = (pipe_buf.len() as f64 * 0.99) as usize;
                        let p99 = pipe_buf[p99_idx.min(pipe_buf.len().saturating_sub(1))];
                        info!(
                            ">>> PIPELINE IO→STRATEGY: Mean {}ms, p99 {}ms, Samples {} (ts_local → after gateway drain)",
                            mean,
                            p99,
                            pipe_buf.len()
                        );
                        pipe_buf.clear();
                    }
                    let cfg = config_swap_perf.load_full();
                    let exit_r = cfg.app.sentinel.vpin_zscore_exit_ratio.max(0.0);
                    let z_sigma_base = cfg.app.sentinel.vpin_zscore_sigma;
                    let emergency = risk_gate_perf.is_emergency_only();
                    if let Some((max_v, any_hyst, max_z, max_sigma_eff)) =
                        vpin_tel_perf.snapshot_for_log()
                    {
                        let gate = if emergency { "LOCKED" } else { "OPEN" };
                        let sigma_show = if max_sigma_eff > 0.0 {
                            max_sigma_eff
                        } else {
                            z_sigma_base
                        };
                        let z_exit_line = sigma_show * exit_r;
                        info!(
                            ">>> STATUS VPIN | max={:.4} | zscore={:.2} | risk_gate={} | hysteresis_any={} | z_toxic_if_z>σ_eff (σ_eff={:.2} σ_base={:.2}) z_calm_if_z<{:.2}",
                            max_v, max_z, gate, any_hyst, sigma_show, z_sigma_base, z_exit_line
                        );
                    }
                    if !vpin_5m_logged && deploy_at.elapsed() >= std::time::Duration::from_secs(300) {
                        vpin_5m_logged = true;
                        let cfg = config_swap_perf.load_full();
                        let mode = if cfg.app.sentinel.vpin_bucket_volume > 0.0 {
                            format!("volume_buckets({:.4})", cfg.app.sentinel.vpin_bucket_volume)
                        } else if let Some(ms) = cfg.app.sentinel.vpin_time_window_ms {
                            format!("time_window({}ms)", ms)
                        } else {
                            "tick_window(100)".to_string()
                        };
                        let rows = vpin_tel_perf.per_symbol_sorted();
                        let z_s = cfg.app.sentinel.vpin_zscore_sigma;
                        let exit_r5 = cfg.app.sentinel.vpin_zscore_exit_ratio.max(0.0);
                        info!(
                            ">>> STATUS VPIN (5m post-deploy) | mode={} | warmup_ticks={} warmup_buckets={} | use_zscore={} σ_base={:.2} (per-symbol σ_eff in rows) | symbols={}",
                            mode,
                            cfg.app.sentinel.vpin_min_warmup_ticks,
                            cfg.app.sentinel.vpin_min_warmup_buckets,
                            cfg.app.sentinel.use_vpin_zscore,
                            z_s,
                            rows.len()
                        );
                        for (sym, v, h, z, se) in &rows {
                            let z_el = (*se).max(0.0) * exit_r5;
                            let se_show = if *se > 0.0 { *se } else { z_s };
                            info!(
                                ">>> STATUS VPIN (5m) | {} | vpin={:.4} zscore={:.2} hysteresis={} σ_eff={:.2} z_calm<{:.2}",
                                sym, v, z, h, se_show, z_el
                            );
                        }
                        if rows.is_empty() {
                            info!(">>> STATUS VPIN (5m) | no per-symbol samples yet (no trades since start?)");
                        }
                    }
                    if m2_stats_last.elapsed() >= std::time::Duration::from_secs(300) {
                        let cfg_m2 = config_swap_perf.load_full();
                        let snap = m2_pullback_agg_perf.take_snapshot();
                        let line = neuro_surgeon_core::strategy::momentum_v2::MomentumV2PullbackAgg::format_5m_line(&snap).unwrap_or_else(|| {
                            "[MOMENTUM_V2_STATS] 5m pullback funnel: BREAKOUT=0 PULLBACK_READY=0 IN_ZONE_FIRST=0 | (no events in window)".to_string()
                        });
                        tracing::info!(target: "strategy", "{}", line);
                        let diag_snap = m2_breakout_diag_agg_perf.take_snapshot();
                        if cfg_m2.app.sentinel.momentum_v2_breakout_diag_log {
                            tracing::info!(
                                target: "strategy",
                                "{}",
                                neuro_surgeon_core::strategy::momentum_v2::MomentumV2BreakoutDiagAgg::format_5m_line(
                                    &diag_snap,
                                    Some(&snap),
                                )
                            );
                        }
                        let entry_tail_snap = m2_entry_tail_agg_perf.take_snapshot();
                        if cfg_m2.app.sentinel.momentum_v2_entry_tail_diag_log {
                            tracing::info!(
                                target: "strategy",
                                "{}",
                                neuro_surgeon_core::strategy::momentum_v2::MomentumV2EntryTailAgg::format_5m_line(
                                    &entry_tail_snap,
                                )
                            );
                        }
                        // Ground-truth entry funnel (Fix 1 + Fix 2 causal debug). Эмитится
                        // безусловно и каждые 5m — нужно чтобы всегда знать, где реально
                        // теряются сделки (до send / после send / на fill). Тот же snapshot,
                        // что и у TAIL_STATS — counters уже обнулены одним swap.
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2EntryTailAgg::format_5m_entry_funnel_line(
                                &entry_tail_snap,
                            )
                        );
                        // Ground-truth breakdown per-bucket (task: ADD EXACT FILTER-BREAKDOWN).
                        // Безусловно, same 5m snapshot что и ENTRY_FUNNEL / TAIL_STATS —
                        // counters уже обнулены одним `swap` выше.
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2EntryTailAgg::format_5m_filter_breakdown_line(
                                &entry_tail_snap,
                            )
                        );
                        let post_fill_snap = m2_post_fill_agg_perf.take_snapshot();
                        if cfg_m2.app.sentinel.momentum_v2_post_fill_diag_log {
                            tracing::info!(
                                target: "strategy",
                                "{}",
                                neuro_surgeon_core::strategy::momentum_v2::MomentumV2PostFillAgg::format_5m_line(
                                    &post_fill_snap,
                                )
                            );
                        }
                        // Ground-truth post-fill funnel (task ADD POST-FILL OUTCOME METRICS).
                        // Эмитится безусловно на том же snapshot-окне, что и `[MOMENTUM_V2_POST_FILL_STATS]`
                        // — counters уже обнулены одним `swap` в take_snapshot() выше.
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2PostFillAgg::format_5m_post_fill_funnel_line(
                                &post_fill_snap,
                            )
                        );
                        // Cohort attribution (task TAG EVERY MOMENTUM_V2 TRADE):
                        // отдельный 5m snapshot + reset cohort-аггрегатора.
                        // Unconditional; эмитим оба лога open/close в одном окне,
                        // чтобы opened vs closed можно было сравнивать.
                        let param_src_snap = m2_param_source_agg_perf.take_snapshot();
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::format_5m_param_source_open_line(
                                &param_src_snap,
                            )
                        );
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::format_5m_param_source_close_line(
                                &param_src_snap,
                            )
                        );
                        // Edge / PnL by cohort (task ADD PNL / EDGE BY COHORT) — financial
                        // ground-truth: реальный realized edge% по когортам на тот же
                        // 5m snapshot, что и open/close cohort counters. `edge_delta_*_vs_static`
                        // — прямой A/B-ответ «adaptive vs static» в тех же %.
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::format_5m_edge_by_cohort_line(
                                &param_src_snap,
                            )
                        );
                        // Forensics (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS):
                        // unconditional 5m-лог с точными значениями TOXIC threshold / TP
                        // ladder, реально применёнными на open'е, в разрезе static vs
                        // adaptive. Тот же `param_src_snap`, counters уже обнулены
                        // одним swap — консистентно с open/close/edge-логами выше.
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::format_5m_open_param_forensics_line(
                                &param_src_snap,
                            )
                        );
                        let trunc_snap = emergency_truncation_summary_perf.take_snapshot();
                        tracing::info!(
                            target: "strategy",
                            "{}",
                            neuro_surgeon_core::audit::emergency_truncation::EmergencyTruncationSummaryAgg::format_5m_line(
                                &trunc_snap,
                            )
                        );
                        // Self-protection (task ADD SELF-PROTECTION): авто-демоушн
                        // Active → Observe по cohort edge. Используем ТОТ ЖЕ
                        // `param_src_snap`, который только что ушёл в логи — значит
                        // авто-решение и лог `[MOMENTUM_V2_EDGE_BY_COHORT]` консистентны
                        // по одному 5m окну.
                        let current_mode_pre = adaptive_layer_perf.mode();
                        let avg_static = neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::avg_pnl_pct(
                            param_src_snap.sum_pnl_micro_static,
                            param_src_snap.count_pnl_static,
                        );
                        let avg_both = neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::avg_pnl_pct(
                            param_src_snap.sum_pnl_micro_both,
                            param_src_snap.count_pnl_both,
                        );
                        let avg_toxic_only = neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::avg_pnl_pct(
                            param_src_snap.sum_pnl_micro_toxic_only,
                            param_src_snap.count_pnl_toxic_only,
                        );
                        let avg_tp_only = neuro_surgeon_core::strategy::momentum_v2::MomentumV2ParamSourceAgg::avg_pnl_pct(
                            param_src_snap.sum_pnl_micro_tp_only,
                            param_src_snap.count_pnl_tp_only,
                        );
                        let decision = neuro_surgeon_core::adaptive::evaluate_auto_demote(
                            cfg_m2.app.sentinel.momentum_v2_adaptive_auto_demote_enabled,
                            current_mode_pre,
                            cfg_m2
                                .app
                                .sentinel
                                .momentum_v2_adaptive_auto_demote_min_static_closes,
                            cfg_m2
                                .app
                                .sentinel
                                .momentum_v2_adaptive_auto_demote_min_adaptive_closes,
                            cfg_m2
                                .app
                                .sentinel
                                .momentum_v2_adaptive_auto_demote_edge_delta_threshold_pct,
                            cfg_m2
                                .app
                                .sentinel
                                .momentum_v2_adaptive_auto_demote_consecutive_windows,
                            param_src_snap.count_pnl_static,
                            avg_static,
                            param_src_snap.count_pnl_both,
                            avg_both,
                            param_src_snap.count_pnl_toxic_only,
                            avg_toxic_only,
                            param_src_snap.count_pnl_tp_only,
                            avg_tp_only,
                            m2_auto_demote_bad_streak,
                        );
                        match decision {
                            neuro_surgeon_core::adaptive::AutoDemoteDecision::NoDecision {
                                new_bad_streak,
                            } => {
                                // Ни feature off, ни mode != Active, ни insufficient
                                // sample не считаются «плохим окном» — reset streak.
                                m2_auto_demote_bad_streak = new_bad_streak;
                            }
                            neuro_surgeon_core::adaptive::AutoDemoteDecision::KeepActive {
                                checked_cohort,
                                edge_delta_pct,
                                new_bad_streak,
                            } => {
                                m2_auto_demote_bad_streak = new_bad_streak;
                                let (adaptive_count, adaptive_avg) = match checked_cohort {
                                    neuro_surgeon_core::adaptive::AutoDemoteCohort::AdaptiveBoth => (
                                        param_src_snap.count_pnl_both,
                                        avg_both,
                                    ),
                                    neuro_surgeon_core::adaptive::AutoDemoteCohort::AdaptiveToxicOnly => (
                                        param_src_snap.count_pnl_toxic_only,
                                        avg_toxic_only,
                                    ),
                                    neuro_surgeon_core::adaptive::AutoDemoteCohort::AdaptiveTpOnly => (
                                        param_src_snap.count_pnl_tp_only,
                                        avg_tp_only,
                                    ),
                                };
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V2_ADAPTIVE_AUTO_DEMOTE_CHECK] \
                                    checked_cohort={} static_count={} adaptive_count={} \
                                    avg_pnl_static={:.6} avg_pnl_adaptive={:.6} edge_delta_pct={:.6} \
                                    threshold_pct={:.6} bad_streak={} consecutive_required={} current_mode={}",
                                    checked_cohort.as_str(),
                                    param_src_snap.count_pnl_static,
                                    adaptive_count,
                                    avg_static,
                                    adaptive_avg,
                                    edge_delta_pct,
                                    cfg_m2
                                        .app
                                        .sentinel
                                        .momentum_v2_adaptive_auto_demote_edge_delta_threshold_pct,
                                    new_bad_streak,
                                    cfg_m2
                                        .app
                                        .sentinel
                                        .momentum_v2_adaptive_auto_demote_consecutive_windows,
                                    current_mode_pre.as_str(),
                                );
                            }
                            neuro_surgeon_core::adaptive::AutoDemoteDecision::DemoteToObserve {
                                checked_cohort,
                                edge_delta_pct,
                                new_bad_streak,
                            } => {
                                let (adaptive_count, adaptive_avg) = match checked_cohort {
                                    neuro_surgeon_core::adaptive::AutoDemoteCohort::AdaptiveBoth => (
                                        param_src_snap.count_pnl_both,
                                        avg_both,
                                    ),
                                    neuro_surgeon_core::adaptive::AutoDemoteCohort::AdaptiveToxicOnly => (
                                        param_src_snap.count_pnl_toxic_only,
                                        avg_toxic_only,
                                    ),
                                    neuro_surgeon_core::adaptive::AutoDemoteCohort::AdaptiveTpOnly => (
                                        param_src_snap.count_pnl_tp_only,
                                        avg_tp_only,
                                    ),
                                };
                                // Логим CHECK перед самим переключением — чтобы поле
                                // `current_mode` отражало состояние до action'а.
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V2_ADAPTIVE_AUTO_DEMOTE_CHECK] \
                                    checked_cohort={} static_count={} adaptive_count={} \
                                    avg_pnl_static={:.6} avg_pnl_adaptive={:.6} edge_delta_pct={:.6} \
                                    threshold_pct={:.6} bad_streak={} consecutive_required={} current_mode={}",
                                    checked_cohort.as_str(),
                                    param_src_snap.count_pnl_static,
                                    adaptive_count,
                                    avg_static,
                                    adaptive_avg,
                                    edge_delta_pct,
                                    cfg_m2
                                        .app
                                        .sentinel
                                        .momentum_v2_adaptive_auto_demote_edge_delta_threshold_pct,
                                    new_bad_streak,
                                    cfg_m2
                                        .app
                                        .sentinel
                                        .momentum_v2_adaptive_auto_demote_consecutive_windows,
                                    current_mode_pre.as_str(),
                                );
                                // `set_mode` сам пишет `[ADAPTIVE_MODE_SWITCH]`,
                                // но только если mode реально сменился. `[MOMENTUM_V2_ADAPTIVE_AUTO_DEMOTED]`
                                // мы эмитим только при реальном переключении — это гарантируется
                                // `Some(..)` от `set_mode`.
                                let switched = adaptive_layer_perf.set_mode(
                                    neuro_surgeon_core::adaptive::AdaptiveMode::Observe,
                                );
                                m2_auto_demote_bad_streak = 0;
                                if let Some((old_m, new_m)) = switched {
                                    tracing::info!(
                                        target: "strategy",
                                        "[MOMENTUM_V2_ADAPTIVE_AUTO_DEMOTED] \
                                        old_mode={} new_mode={} checked_cohort={} \
                                        edge_delta_pct={:.6} bad_streak={} threshold_pct={:.6}",
                                        old_m.as_str(),
                                        new_m.as_str(),
                                        checked_cohort.as_str(),
                                        edge_delta_pct,
                                        new_bad_streak,
                                        cfg_m2
                                            .app
                                            .sentinel
                                            .momentum_v2_adaptive_auto_demote_edge_delta_threshold_pct,
                                    );
                                }
                            }
                        }
                        m2_stats_last = std::time::Instant::now();
                    }
                }
            }
        }
    });
    info!("Strategy latency stat worker started (PERF REPORT + PIPELINE + STATUS VPIN every 30s)");

    let lee_ready_stats = neuro_surgeon_core::lee_ready_stats::LeeReadyStats::new_arc();

    let _ = std::fs::create_dir_all("logs");
    let (tx_notify, rx_notify) = flume::unbounded();
    let entry_log_path = std::env::var("SENTINEL_ENTRY_LOG_PATH")
        .unwrap_or_else(|_| "logs/trades_entry.jsonl".to_string());
    let exit_log_path = std::env::var("SENTINEL_EXIT_LOG_PATH")
        .unwrap_or_else(|_| "logs/trades_exit.jsonl".to_string());
    let entry_auditor = Arc::new(neuro_surgeon_core::audit::EntryAuditor::new(
        &entry_log_path,
    ));
    let exit_auditor = Arc::new(neuro_surgeon_core::audit::ExitAuditor::new(&exit_log_path));
    // Adaptive Layer создан выше (до perf-воркера), чтобы тот же воркер мог делать auto-demote.

    // Runtime switch (task ENABLE RUNTIME SWITCH): 10s-поллер файла
    // `/app/config/adaptive_mode.txt` (переопределяется `ADAPTIVE_MODE_FILE`). Содержимое
    // парсится через `AdaptiveMode::parse` → `off` / `observe` / `active`. Пустое /
    // неизвестное / отсутствующий файл / I/O-ошибка — молчаливый no-op (без паники).
    // Лог `[ADAPTIVE_MODE_SWITCH]` пишется только при смене режима.
    let adaptive_mode_file_path = std::env::var("ADAPTIVE_MODE_FILE")
        .unwrap_or_else(|_| "/app/config/adaptive_mode.txt".to_string());
    {
        let al = adaptive_layer.clone();
        let path = adaptive_mode_file_path.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_raw: Option<String> = None;
            loop {
                interval.tick().await;
                let contents = match tokio::fs::read_to_string(&path).await {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                if last_raw.as_deref() == Some(contents.as_str()) {
                    continue;
                }
                last_raw = Some(contents.clone());
                let _ = al.apply_mode_from_file_value(&contents);
            }
        });
    }
    info!(
        "[ADAPTIVE_MODE_POLL] polling adaptive mode file every 10s path={} (off|observe|active, missing/invalid ignored)",
        adaptive_mode_file_path,
    );
    // SENTINEL_SIGNAL_LOG_ENABLED; алиас STRATEGY_SIGNAL_LOG=true|1 (если явный SENTINEL_* не задан).
    let signal_enabled = match std::env::var("SENTINEL_SIGNAL_LOG_ENABLED") {
        Ok(v) => {
            let t = v.trim().to_lowercase();
            t != "false" && t != "0"
        }
        Err(_) => match std::env::var("STRATEGY_SIGNAL_LOG") {
            Ok(v) => {
                let t = v.trim().to_lowercase();
                t == "true" || t == "1"
            }
            Err(_) => true,
        },
    };
    let signal_log_blocked =
        std::env::var("SENTINEL_SIGNAL_LOG_BLOCKED").ok().as_deref() != Some("false");
    let signal_log_path = std::env::var("SENTINEL_SIGNAL_LOG_PATH")
        .unwrap_or_else(|_| "logs/signals.jsonl".to_string());
    let signal_log_throttle_ms: u64 = std::env::var("SIGNAL_LOG_THROTTLE_MS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    let signal_logger = if signal_enabled {
        neuro_surgeon_core::audit::signal_logger::new_signal_logger(
            &signal_log_path,
            signal_log_throttle_ms,
        )
    } else {
        None
    };
    let signal_last_prices: Arc<DashMap<String, f64>> = Arc::new(DashMap::new());
    if let Some(ref sl) = signal_logger {
        let sl_w = sl.clone();
        let px_w = signal_last_prices.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::audit::signal_followup_worker::run_signal_followup_worker(
                sl_w, px_w,
            )
            .await;
        });
        info!(
            "P5 SignalLogger on {} (blocked={} throttle_ms={}) + follow-up worker",
            signal_log_path, signal_log_blocked, signal_log_throttle_ms
        );
    }

    let cfg_lat = config_swap.load_full();
    let data_dir = std::env::var("DATA_DIR").unwrap_or_else(|_| ".".to_string());
    let latency_sqlite_resolved = {
        let p = &cfg_lat.app.sentinel.latency_sqlite_path;
        if std::path::Path::new(p).is_absolute() {
            p.clone()
        } else {
            std::path::Path::new(&data_dir)
                .join(p)
                .to_string_lossy()
                .into_owned()
        }
    };
    let latency_events_shared: Option<
        Arc<neuro_surgeon_core::audit::latency_events::LatencyEventSink>,
    > = if cfg_lat.app.sentinel.latency_tracking_enabled {
        neuro_surgeon_core::audit::latency_events::start_latency_writer(&latency_sqlite_resolved)
            .map(|h| {
                info!(
                    "E2E latency SQLite: {} (hourly_telegram={} http_port={})",
                    latency_sqlite_resolved,
                    cfg_lat.app.sentinel.latency_hourly_telegram,
                    cfg_lat.app.sentinel.latency_http_port
                );
                Arc::new(h.sink)
            })
    } else {
        None
    };

    for (shard_id, ((rx_ev, rx_res), rx_io_stale)) in rx_market_shards
        .into_iter()
        .zip(rx_result_shards.into_iter())
        .zip(rx_io_stale_shards.into_iter())
        .enumerate()
    {
        let config_swap_s = config_swap.clone();
        let cb = circuit_breaker.clone();
        let symbols_s = symbols.clone();
        let notif_s = core_notifications.clone();
        let client_s = client.clone();
        let sentinel_pos_s = sentinel_positions.clone();
        let atr_cache_s = atr_cache.clone();
        let slippage_tracker_s = slippage_tracker.clone();
        let regime_cache_s = regime_cache.clone();
        let gateway_busy_s = Some(gateway_busy.clone());
        let tx_cancel_maker_s = tx_cancel_maker.clone();
        let order_rate_limiter_s = order_rate_limiter.clone();
        let last_market_ts_ms_s = last_market_ts_ms.clone();
        let wallet_ws_state_s = wallet_ws_state.clone();
        let shadow_ledger_s = shadow_ledger.clone();
        let tx_circuit_breaker_triggered_s = tx_circuit_breaker_triggered.clone();
        let tx_cancel_all_active_s = tx_cancel_all_active.clone();
        let local_ohlcv = Arc::new(neuro_surgeon_core::local_ohlcv::LocalOhlcvBuilder::new());
        let seed_1m_limit = config.app.sentinel.momentum_v2_rest_seed_1m_limit;
        if seed_1m_limit > 0 && config.sentinel_needs_rest_seed_1m_closed_bars() {
            let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
            let lim = seed_1m_limit.max(30).min(1000);
            let my_syms: Vec<String> = symbols
                .iter()
                .filter(|s| {
                    neuro_surgeon_core::sharding::shard_for(s.as_str(), num_shards) == shard_id
                })
                .cloned()
                .collect();
            let log_v3_seed = config.momentum_v3_enabled;
            let mut v3_total: u32 = 0;
            let mut v3_ok: u32 = 0;
            let mut v3_min_bars: u32 = u32::MAX;
            let mut v3_max_bars: u32 = 0;
            for sym in my_syms {
                let in_v3 = log_v3_seed
                    && neuro_surgeon_core::strategy::momentum_v3::momentum_v3_symbol_in_universe(
                        sym.as_str(),
                        &config.momentum_v3_symbols,
                    );
                if in_v3 {
                    v3_total = v3_total.saturating_add(1);
                }
                match client.fetch_ohlcv(sym.as_str(), "1m", lim).await {
                    Ok(rows) => {
                        let n = local_ohlcv.seed_1m_from_rest_rows(sym.as_str(), &rows, now_ms);
                        if n > 0 && config.entry_mode_allows_momentum_v2_candle_path() {
                            info!(
                                target: "neuro_surgeon_bybit",
                                "[MOMENTUM_V2_REST_SEED_1M] shard={} symbol={} closed_bars_seeded={}",
                                shard_id, sym, n
                            );
                        }
                        if in_v3 {
                            let (first_ts, last_ts) =
                                ohlcv_closed_rows_ts_first_last_ms(&rows, now_ms);
                            let ok = n >= 21;
                            if ok {
                                v3_ok = v3_ok.saturating_add(1);
                            }
                            v3_min_bars = v3_min_bars.min(n as u32);
                            v3_max_bars = v3_max_bars.max(n as u32);
                            let (reason, ok_s) = if ok {
                                ("ok", "true")
                            } else if n == 0 {
                                ("zero_bars_seeded", "false")
                            } else {
                                ("below_21_bars", "false")
                            };
                            info!(
                                target: "neuro_surgeon_bybit",
                                "[MOMENTUM_V3_REST_SEED_1M] symbol={} bars_loaded={} first_ts={} last_ts={} ok={} reason={}",
                                sym, n, first_ts, last_ts, ok_s, reason
                            );
                        }
                    }
                    Err(e) => {
                        if config.entry_mode_allows_momentum_v2_candle_path() {
                            tracing::warn!(
                                target: "neuro_surgeon_bybit",
                                "[MOMENTUM_V2_REST_SEED_1M] shard={} symbol={} err={}",
                                shard_id,
                                sym,
                                e
                            );
                        }
                        if in_v3 {
                            v3_min_bars = 0;
                            tracing::warn!(
                                target: "neuro_surgeon_bybit",
                                "[MOMENTUM_V3_REST_SEED_1M] symbol={} bars_loaded=0 first_ts=0 last_ts=0 ok=false reason=fetch_failed fetch_err={}",
                                sym,
                                e
                            );
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
            if log_v3_seed && v3_total > 0 {
                let min_rep = if v3_min_bars == u32::MAX {
                    0
                } else {
                    v3_min_bars
                };
                let failed = v3_total.saturating_sub(v3_ok);
                info!(
                    target: "neuro_surgeon_bybit",
                    "[MOMENTUM_V3_REST_SEED_1M_SUMMARY] symbols_total={} symbols_ok={} symbols_failed={} min_bars_loaded={} max_bars_loaded={} required_bars=21",
                    v3_total, v3_ok, failed, min_rep, v3_max_bars
                );
            }
        }
        let initial_equity_ptrm = if usdt_equity > 0.0 {
            Some(usdt_equity)
        } else {
            None
        };
        let ptrm_emergency_only = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let risk_gate_s = risk_gate.clone();
        let risk_emergency_s = risk_emergency.clone();
        let recovery_in_progress_s = recovery_in_progress.clone();
        let instrument_cache_sync_s = instrument_cache_sync.clone();
        let max_processing_time_ns_s = max_processing_time_ns.clone();
        let tx_sync_positions_s = tx_sync_positions.clone();
        let market_context_cache_s = market_context_cache.clone();
        let latency_sink_s = tx_latency_opt.clone();
        let pipeline_latency_sink_s = tx_pipeline_opt.clone();
        let initial_state_i = initial_states[shard_id].clone();
        let tx_order_s = tx_order.clone();
        let trade_tracker_s = trade_tracker.clone();
        let book_snapshot_s = book_snapshot.clone();
        let binance_lead_lag_s = binance_lead_lag_s.clone();
        let market_breadth_sh = market_breadth_s.clone();
        let breadth_index_sh = breadth_index_s.clone();
        let trade_auditor_s = trade_auditor.clone();
        let trading_metrics_s = trading_metrics.clone();
        let tx_audit_s = tx_audit.clone();
        let vpin_tel_s = vpin_flow_telemetry.clone();
        let momentum_v2_pullback_agg_s = momentum_v2_pullback_agg.clone();
        let momentum_v2_breakout_diag_agg_s = momentum_v2_breakout_diag_agg.clone();
        let momentum_v2_entry_tail_agg_s = momentum_v2_entry_tail_agg.clone();
        let momentum_v2_post_fill_agg_s = momentum_v2_post_fill_agg.clone();
        let momentum_v2_param_source_agg_s = momentum_v2_param_source_agg.clone();
        let emergency_truncation_auditor_s = emergency_truncation_auditor.clone();
        let lee_ready_s = lee_ready_stats.clone();
        let entry_auditor_s = entry_auditor.clone();
        let exit_auditor_s = exit_auditor.clone();
        let adaptive_layer_s = adaptive_layer.clone();
        let v3_no_trade_diag_s = Some(v3_no_trade_diag.clone());
        let tx_notify_s = tx_notify.clone();
        let signal_logger_s = signal_logger.clone();
        let latency_events_s = latency_events_shared.clone();
        let signal_last_prices_s = signal_last_prices.clone();
        let tx_wallet_rest_sync_s = tx_wallet_rest_sync.clone();
        let tx_orderbook_resync_s = tx_orderbook_resync.clone();
        // P4 (TZ 5.1): Strategy в выделенном std::thread с собственным Runtime и core_affinity внутри run_strategy_thread.
        std::thread::spawn(move || {
            if let Err(e) = neuro_surgeon_core::strategy_thread::run_strategy_loop(
                rx_ev,
                tx_order_s,
                rx_res,
                config_swap_s,
                cb,
                symbols_s.clone(),
                Some(wallet_ws_state_s),
                Some(shadow_ledger_s),
                Some(tx_circuit_breaker_triggered_s),
                Some(tx_cancel_all_active_s),
                Some(notif_s),
                Some(client_s),
                Some(sentinel_pos_s),
                Some(atr_cache_s),
                Some(slippage_tracker_s),
                Some(regime_cache_s),
                gateway_busy_s,
                Some(tx_cancel_maker_s),
                Some(local_ohlcv),
                initial_equity_ptrm,
                Some(ptrm_emergency_only),
                Some(risk_gate_s),
                Some(risk_emergency_s),
                Some(recovery_in_progress_s),
                Some(instrument_cache_sync_s),
                Some(max_processing_time_ns_s),
                Some(tx_sync_positions_s),
                Some(market_context_cache_s),
                latency_sink_s,
                pipeline_latency_sink_s,
                Some(initial_state_i),
                shard_id,
                trade_tracker_s,
                Some(entry_auditor_s),
                Some(exit_auditor_s),
                Some(tx_notify_s),
                signal_logger_s,
                signal_log_blocked,
                Some(signal_last_prices_s),
                Some(book_snapshot_s),
                binance_lead_lag_s,
                Some(market_breadth_sh),
                Some(breadth_index_sh),
                Some(trade_auditor_s),
                Some(trading_metrics_s),
                order_rate_limiter_s,
                Some(last_market_ts_ms_s),
                Some(tx_audit_s),
                Some(vpin_tel_s),
                Some(momentum_v2_pullback_agg_s),
                Some(momentum_v2_breakout_diag_agg_s),
                Some(momentum_v2_entry_tail_agg_s),
                Some(momentum_v2_post_fill_agg_s),
                Some(momentum_v2_param_source_agg_s),
                Some(emergency_truncation_auditor_s),
                Some(rx_io_stale),
                Some(lee_ready_s),
                Some(tx_wallet_rest_sync_s),
                Some(tx_orderbook_resync_s),
                latency_events_s,
                Some(adaptive_layer_s),
                v3_no_trade_diag_s,
            ) {
                tracing::error!(
                    target: "strategy",
                    "[STRATEGY_RUNTIME_START_FAILED] action=exit_process error={}",
                    e
                );
                eprintln!("strategy thread: failed to start Tokio runtime: {e}");
                std::process::exit(1);
            }
        });
    }

    if cfg_lat.app.sentinel.latency_tracking_enabled && cfg_lat.app.sentinel.latency_hourly_telegram
    {
        let path_h = latency_sqlite_resolved.clone();
        let notif_h = core_notifications.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(3600));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Ok(conn) = neuro_surgeon_core::audit::latency_events::open_latency_db(&path_h)
                else {
                    continue;
                };
                let to = chrono::Utc::now().timestamp_millis();
                let from = to - 3_600_000;
                let Ok(agg) =
                    neuro_surgeon_core::audit::latency_events::hourly_aggregate(&conn, from, to)
                else {
                    continue;
                };
                let mut body = neuro_surgeon_core::audit::latency_events::format_hourly_report_text(
                    &agg, "last 1h",
                );
                if let Ok(by_src) =
                    neuro_surgeon_core::audit::latency_events::hourly_aggregate_by_source(
                        &conn, from, to,
                    )
                {
                    for (st, a) in by_src {
                        if a.samples == 0 {
                            continue;
                        }
                        let p90 = a
                            .end_to_end_order
                            .p90_ms
                            .map(|x| x.to_string())
                            .unwrap_or_else(|| "n/a".to_string());
                        body.push_str(&format!(
                            "\n\n[{}] samples={} end-to-end p90={}ms",
                            st, a.samples, p90
                        ));
                    }
                }
                notif_h.send_latency_digest(&body).await;
            }
        });
    }

    let exit_log_resolved_lifecycle = {
        let p = exit_log_path.as_str();
        if std::path::Path::new(p).is_absolute() {
            p.to_string()
        } else {
            std::path::Path::new(&data_dir)
                .join(p)
                .to_string_lossy()
                .into_owned()
        }
    };

    if cfg_lat.app.sentinel.lifecycle_telegram_enabled {
        let config_swap_lc = config_swap.clone();
        let notif_lc = core_notifications.clone();
        let path_lc = exit_log_resolved_lifecycle.clone();
        let digest_sidecar_path: std::path::PathBuf = std::path::Path::new(&data_dir)
            .join(neuro_surgeon_core::audit::lifecycle_digest_gate::LIFECYCLE_DIGEST_SIDECAR);
        tokio::spawn(async move {
            loop {
                let cfg = config_swap_lc.load_full();
                let wait_sec = cfg
                    .app
                    .sentinel
                    .lifecycle_telegram_interval_sec
                    .clamp(300, 604_800);
                if !cfg.app.sentinel.lifecycle_telegram_enabled {
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    continue;
                }
                let last_n = cfg.app.sentinel.lifecycle_report_last_n.max(1).min(10_000);
                let strat = cfg
                    .app
                    .sentinel
                    .lifecycle_report_strategy
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let mut buf: Vec<u8> = Vec::new();
                let gen_ok = match std::fs::File::open(&path_lc) {
                    Ok(f) => {
                        let reader = std::io::BufReader::new(f);
                        let records =
                            neuro_surgeon_core::audit::trade_lifecycle::parse_trades_exit_jsonl(
                                reader,
                            );
                        neuro_surgeon_core::audit::trade_lifecycle::write_trade_lifecycle_report(
                            records,
                            strat,
                            Some(last_n),
                            &mut buf,
                        )
                        .is_ok()
                    }
                    Err(e) => {
                        tracing::warn!("[LIFECYCLE_TG] cannot open {}: {}", path_lc, e);
                        false
                    }
                };
                if gen_ok {
                    let report = String::from_utf8_lossy(&buf).into_owned();
                    // Persisted dedup: never re-send identical digest after a restart.
                    if neuro_surgeon_core::audit::lifecycle_digest_gate::should_send_and_commit(
                        &digest_sidecar_path,
                        &report,
                    ) {
                        notif_lc.send_trade_lifecycle_report_digest(&report).await;
                        tracing::info!(
                            "[LIFECYCLE_TG] telegram digest sent ({} bytes) file={}",
                            report.len(),
                            path_lc
                        );
                    } else {
                        tracing::info!(
                            "[LIFECYCLE_TG_DEDUP_SKIP] identical digest already sent ({} bytes) file={}",
                            report.len(),
                            path_lc
                        );
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(wait_sec)).await;
            }
        });
        info!(
            "LIFECYCLE Telegram digest: every {}s from {}",
            cfg_lat
                .app
                .sentinel
                .lifecycle_telegram_interval_sec
                .clamp(300, 604_800),
            exit_log_resolved_lifecycle
        );
    }

    if cfg_lat.app.sentinel.latency_tracking_enabled && cfg_lat.app.sentinel.latency_http_port > 0 {
        let path_a = std::sync::Arc::new(latency_sqlite_resolved.clone());
        let port = cfg_lat.app.sentinel.latency_http_port;
        tokio::spawn(async move {
            use axum::extract::State;
            use axum::routing::post;
            use axum::Json;
            use axum::Router;

            #[derive(serde::Deserialize)]
            struct LatencyMarkBody {
                signal_id: String,
                order_sent_at_ms: Option<i64>,
                order_ack_at_ms: Option<i64>,
            }

            async fn latency_mark_handler(
                State(db_path): State<std::sync::Arc<String>>,
                Json(body): Json<LatencyMarkBody>,
            ) -> axum::http::StatusCode {
                let Ok(conn) =
                    neuro_surgeon_core::audit::latency_events::open_latency_db(db_path.as_str())
                else {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR;
                };
                if neuro_surgeon_core::audit::latency_events::db_mark_order(
                    &conn,
                    &body.signal_id,
                    body.order_sent_at_ms,
                    body.order_ack_at_ms,
                )
                .is_err()
                {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR;
                }
                axum::http::StatusCode::NO_CONTENT
            }

            let app = Router::new()
                .route("/latency/mark-order", post(latency_mark_handler))
                .with_state(path_a);
            let addr = (std::net::IpAddr::from([0, 0, 0, 0]), port);
            let listener = match tokio::net::TcpListener::bind(addr).await {
                Ok(l) => l,
                Err(e) => {
                    tracing::error!("[LATENCY_HTTP] bind {} failed: {}", port, e);
                    return;
                }
            };
            tracing::info!(
                "[LATENCY_HTTP] POST http://0.0.0.0:{}/latency/mark-order",
                port
            );
            let _ = axum::serve(listener, app).await;
        });
    }

    // Этап 8 Heartbeat Fail-safe: при stale фиде — Cancel All и режим ожидания.
    if config.app.sentinel.feed_stale_ms > 0 {
        let last_ts = last_market_ts_ms.clone();
        let tx_cancel = tx_cancel_all_active.clone();
        let symbols_feed = symbols.clone();
        let risk_emergency_feed = risk_emergency.clone();
        let feed_stale_ms = config.app.sentinel.feed_stale_ms;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(500));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let last = last_ts.load(std::sync::atomic::Ordering::Relaxed);
                if last == 0 {
                    continue;
                }
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                if now_ms.saturating_sub(last) > feed_stale_ms {
                    let age_ms = now_ms.saturating_sub(last);
                    tracing::error!(
                        "[FEED_STALE] Market data not updated for {} ms > {} ms — Cancel All, EmergencyOnly",
                        age_ms,
                        feed_stale_ms
                    );
                    match tx_cancel.try_send(symbols_feed.clone()) {
                        Ok(()) => {}
                        Err(e) => {
                            tracing::error!(
                                target: "main",
                                "[FEED_STALE_CANCEL_SEND_FAILED] reason=cancel_channel_send_failed age_ms={} feed_stale_ms={} symbols={:?} err={}",
                                age_ms,
                                feed_stale_ms,
                                symbols_feed,
                                e
                            );
                        }
                    }
                    risk_emergency_feed.set_emergency_only(true, "feed_stale_market_data");
                }
            }
        });
        info!(
            "Feed stale guard started: cancel_all + EmergencyOnly if no data > {} ms",
            config.app.sentinel.feed_stale_ms
        );
    }
    {
        let client_cancel = client.clone();
        tokio::spawn(async move {
            while let Ok(symbols_to_cancel) = rx_cancel_all_active.recv_async().await {
                for symbol in symbols_to_cancel {
                    if let Err(e) = client_cancel.cancel_all_orders(&symbol).await {
                        tracing::warn!("[FEED_STALE] cancel_all_orders {} failed: {}", symbol, e);
                    }
                }
            }
        });
    }

    if config.app.sentinel.chaser_enabled {
        let (_tx_chaser_cancel, rx_chaser_cancel) = tokio::sync::watch::channel(false);
        let chaser = Arc::new(neuro_surgeon_core::gateway::OrderChaser::new(
            client.clone(),
            config.clone(),
            book_snapshot.clone(),
            symbols.clone(),
        ));
        tokio::spawn(async move {
            chaser.run_loop(rx_chaser_cancel).await;
        });
        info!(
            "Order Chaser started (interval {} ms, max {} amend/s per symbol)",
            config.app.sentinel.chaser_interval_ms, config.app.sentinel.chaser_max_amend_per_sec
        );
    }
    // P5: Notification Worker + durable accounting reconciler (survives drain).
    let notif_core = config.thread_affinity_notification_core;
    let state_path = neuro_surgeon_core::state_persistence::effective_sentinel_state_path();
    let outbox_dir = std::path::Path::new(&state_path)
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| std::path::PathBuf::from("."));
    let accounting_outbox = std::sync::Arc::new(
        neuro_surgeon_core::accounting_outbox::AccountingOutbox::open(&outbox_dir),
    );
    {
        let client_nw = client.clone();
        let notif_nw = core_notifications.clone();
        let tracker_nw = trade_tracker.clone();
        let outbox_nw = accounting_outbox.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::notification_worker::run_notification_worker(
                rx_notify,
                client_nw,
                Some(notif_nw),
                tracker_nw,
                notif_core,
                outbox_nw,
            )
            .await;
        });
    }
    {
        let client_ar = client.clone();
        let notif_ar = core_notifications.clone();
        let tracker_ar = trade_tracker.clone();
        let outbox_ar = accounting_outbox.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::notification_worker::run_accounting_reconciler(
                outbox_ar,
                client_ar,
                Some(notif_ar),
                tracker_ar,
                acct_shutdown_rx,
            )
            .await;
        });
    }
    // Keep sender alive: SIGTERM already clones it; drop here would close channel early.
    let _acct_shutdown_tx = acct_shutdown_tx;
    {
        let client_gw = client.clone();
        let config_gw = config.clone();
        let notif_gw = core_notifications.clone();
        let slippage_tracker_gw = slippage_tracker.clone();
        let atr_cache_gw = atr_cache.clone();
        let risk_gate_gw = risk_gate.clone();
        let risk_emergency_gw = risk_emergency.clone();
        let shadow_ledger_gw = shadow_ledger.clone();
        let sequence_manager_gw = sequence_manager.clone();
        let fill_dedup_gw = fill_event_dedup.clone();
        let v3_nd_gateway = v3_no_trade_diag.inner.clone();
        let graceful_shutdown_gw = graceful_shutdown.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::gateway_thread::run_gateway_thread(
                rx_order,
                tx_result,
                client_gw,
                config_gw,
                Some(notif_gw),
                Some(slippage_tracker_gw),
                Some(atr_cache_gw),
                rx_cancel_maker,
                Some(risk_gate_gw),
                Some(risk_emergency_gw),
                Some(shadow_ledger_gw),
                Some(sequence_manager_gw),
                fill_dedup_gw,
                Some(rx_maker_fill),
                Some(order_rtt.clone()),
                Some(ioc_fill_waiters.clone()),
                Some(v3_nd_gateway),
                Some(graceful_shutdown_gw),
            )
            .await
        });
    }
    // RiskCoordinator (4.x): лимиты по ShadowLedger (Optimistic Ledger, нулевая задержка) + экспозиция по sentinel_positions.
    {
        let sentinel_rc = sentinel_positions.clone();
        let risk_gate_rc = risk_gate.clone();
        let config_swap_rc = config_swap.clone();
        let shadow_ledger_rc = shadow_ledger.clone();
        let risk_emergency_rc = risk_emergency.clone();
        let emergency_truncation_auditor_rc = emergency_truncation_auditor.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::risk_coordinator::run_risk_coordinator_loop(
                sentinel_rc,
                risk_gate_rc,
                config_swap_rc,
                Some(shadow_ledger_rc),
                0,
                risk_emergency_rx,
                risk_emergency_rc,
                Some(emergency_truncation_auditor_rc),
            )
            .await
        });
        info!(
            "RiskCoordinator started (ShadowLedger + exposure every {}s, logs on state change)",
            neuro_surgeon_core::risk_coordinator::DEFAULT_INTERVAL_SEC
        );
    }
    // Step 8 / Position Reconciler: сверка биржа vs active_trades (ghost/size_mismatch/micro), hot-reload интервала и emergency_mode.
    if config.app.sentinel.reconciler_interval_sec > 0 {
        let client_rec = client.clone();
        let sentinel_rec = sentinel_positions.clone();
        let cache_rec = instrument_cache_sync.clone();
        let config_swap_rec = config_swap.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::risk::sweeper::run_position_reconciler_loop(
                client_rec,
                sentinel_rec,
                cache_rec,
                config_swap_rec,
                Some(rx_reconcile_wake),
            )
            .await
        });
        info!(
            "Position Reconciler started (interval {}s, emergency {}s)",
            config.app.sentinel.reconciler_interval_sec,
            config.app.sentinel.reconciler_emergency_interval_sec
        );
    } else {
        // Fallback: старый Position Sweeper раз в 5 мин, если реконсилер выключен.
        let client_sw = client.clone();
        let sentinel_sw = sentinel_positions.clone();
        let cache_sw = instrument_cache_sync.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::position_sweeper::run_position_sweeper_loop(
                client_sw,
                sentinel_sw,
                cache_sw,
                300,
            )
            .await
        });
        info!("PositionSweeper started (sync every 5 min, reconciler disabled)");
    }
    // P0: independent protection watchdog — exchange position must have covering StopLoss.
    {
        let client_pw = client.clone();
        let risk_gate_pw = risk_gate.clone();
        tokio::spawn(async move {
            neuro_surgeon_core::protection_watchdog::run_protection_watchdog_loop(
                client_pw,
                risk_gate_pw,
                5,
            )
            .await
        });
        info!("ProtectionWatchdog started (interval 5s, independent of emergency_lock)");
    }
    if config.heartbeat_short_interval_sec > 0 || config.heartbeat_audit_interval_sec > 0 {
        let client_rep = client.clone();
        let notif_rep = core_notifications.clone();
        let slippage_rep = slippage_tracker.clone();
        let trade_tracker_rep = trade_tracker.clone();
        let funding_rep = funding_tracker.clone();
        let io_drops_rep = io_total_drops_hb.clone();
        let lee_ready_rep = lee_ready_stats.clone();
        let config_swap_rep = config_swap.clone();
        let short_sec = if config.heartbeat_short_interval_sec > 0 {
            config.heartbeat_short_interval_sec
        } else {
            u64::MAX
        };
        let audit_sec = if config.heartbeat_audit_interval_sec > 0 {
            config.heartbeat_audit_interval_sec
        } else {
            u64::MAX
        };
        tokio::spawn(async move {
            neuro_surgeon_core::stats_manager::run_reporting_loop(
                client_rep,
                Some(notif_rep),
                Some(slippage_rep),
                short_sec,
                audit_sec,
                trade_tracker_rep,
                Some(funding_rep),
                Some(io_drops_rep),
                Some(lee_ready_rep),
                config_swap_rep,
            )
            .await
        });
        info!(
            "Reporting loop started: short heartbeat every {} min, audit every {} min",
            if config.heartbeat_short_interval_sec > 0 {
                config.heartbeat_short_interval_sec / 60
            } else {
                0
            },
            if config.heartbeat_audit_interval_sec > 0 {
                config.heartbeat_audit_interval_sec / 60
            } else {
                0
            }
        );
    }
    info!("Sentinel 3.0 pipeline started (IO + Strategy + Gateway)");

    // Step 10: hot-reload config.json (walk-forward: Python sidecar пишет, бот подхватывает без перезагрузки).
    {
        let config_swap_reload = config_swap.clone();
        let notif_reload = core_notifications.clone();
        let audit_path_reload =
            std::path::PathBuf::from(config.app.sentinel.config_audit_log.clone());
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            let mut last_raw: Option<serde_json::Value> =
                load_runtime_overrides_raw(config_json_path());
            loop {
                interval.tick().await;
                match neuro_surgeon_core::config::reload_merged_config_from_path(config_json_path())
                {
                    Ok(mut next) => {
                        let sym = load_trading_symbols(&next);
                        neuro_surgeon_core::strategy::momentum_v3::resolve_and_apply_momentum_v3_universe(
                            &mut next,
                            &sym,
                            &sym,
                        );
                        config_swap_reload.store(Arc::new(next));
                        tracing::debug!("[CONFIG] reloaded {}", config_json_path());
                    }
                    Err(e) => {
                        tracing::warn!(
                            "[CONFIG] hot-reload skipped ({}): {}",
                            config_json_path(),
                            e
                        );
                    }
                }
                let new_raw = load_runtime_overrides_raw(config_json_path());
                if let (Some(ref old), Some(ref new)) = (last_raw.as_ref(), new_raw.as_ref()) {
                    let changes = diff_overrides(old, new);
                    if !changes.is_empty() {
                        log_config_changes_to_audit(&changes, &audit_path_reload, "hot_reload");
                        let critical = ["emergency_mode", "disable_momentum", "max_open_positions"];
                        if changes.iter().any(|c| critical.contains(&c.key.as_str())) {
                            let summary: Vec<String> = changes
                                .iter()
                                .filter(|c| critical.contains(&c.key.as_str()))
                                .map(|c| format!("{}: {:?} → {}", c.key, c.old, c.new))
                                .collect();
                            let _ = notif_reload
                                .send_warning_dedup(
                                    "config_change_critical",
                                    &format!("⚙️ Config changed:\n{}", summary.join("\n")),
                                    120,
                                )
                                .await;
                        }
                    }
                }
                if new_raw.is_some() {
                    last_raw = new_raw;
                }
            }
        });
        info!(
            "Config hot-reload started ({} every 60s)",
            config_json_path()
        );
    }

    if config.metrics_http_port > 0 {
        let metrics_for_http = trading_metrics.clone();
        let port = config.metrics_http_port;
        tokio::spawn(async move {
            use axum::extract::State;
            use axum::routing::get;
            use axum::Router;
            async fn metrics_handler(
                State(m): State<std::sync::Arc<neuro_surgeon_core::audit::TradingMetrics>>,
            ) -> (
                axum::http::StatusCode,
                [(axum::http::header::HeaderName, &'static str); 1],
                String,
            ) {
                (
                    axum::http::StatusCode::OK,
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; charset=utf-8; version=0.0.4",
                    )],
                    m.snapshot_prometheus(),
                )
            }
            let app = Router::new()
                .route("/metrics", get(metrics_handler))
                .with_state(metrics_for_http);
            let addr = (std::net::IpAddr::from([0, 0, 0, 0]), port);
            let listener = match tokio::net::TcpListener::bind(addr).await {
                Ok(l) => l,
                Err(e) => {
                    tracing::error!("[METRICS] bind {} failed: {}", port, e);
                    return;
                }
            };
            tracing::info!(
                "[METRICS] Prometheus endpoint http://0.0.0.0:{}/metrics",
                port
            );
            let _ = axum::serve(listener, app).await;
        });
    }

    let watchdog_sec = config.watchdog_max_cycle_sec;
    let watchdog_check_interval = config.watchdog_check_interval_sec.max(1).min(60);
    let last_heartbeat = Arc::new(RwLock::new(Instant::now()));
    if watchdog_sec > 0 {
        let last = last_heartbeat.clone();
        let client_wd = client.clone();
        let notif_wd = core_notifications.clone();
        let emergency_close_on_watchdog = config.emergency_close_on_watchdog;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(watchdog_check_interval)).await;
                let t = *last.read().await;
                if t.elapsed().as_secs() >= watchdog_sec {
                    tracing::error!("Watchdog: no heartbeat for {}s — exiting", watchdog_sec);
                    if emergency_close_on_watchdog {
                        emergency_close_all(client_wd.as_ref(), Some(notif_wd.as_ref())).await;
                    }
                    std::process::exit(1);
                }
            }
        });
        info!(
            "Watchdog started: max_cycle_sec={}, check_interval_sec={}, emergency_close={}",
            watchdog_sec, watchdog_check_interval, config.emergency_close_on_watchdog
        );
    }

    let slippage_tracker_loop = slippage_tracker.clone();
    let risk_gate_loop = risk_gate.clone();
    let risk_emergency_loop = risk_emergency.clone();
    let trade_tracker_loop = trade_tracker.clone();
    let funding_tracker_loop = funding_tracker.clone();
    let balance_sync_enabled = config.balance_sync_enabled;
    let balance_sync_max_deviation_pct = config.balance_sync_max_deviation_pct;
    let wallet_ws_stale_emergency_enabled = config.wallet_ws_stale_emergency_enabled;
    let wallet_ws_stale_sec = config.wallet_ws_stale_sec.max(10);
    let wallet_ws_stale_rest_retries = config.wallet_ws_stale_rest_retries.max(1);
    let mut wallet_ws_stale_rest_failures: u32 = 0;
    let mut stats_save_deadline = Instant::now() + Duration::from_secs(300);
    let graceful_shutdown_loop = graceful_shutdown.clone();
    let risk_gate_shutdown = risk_gate.clone();
    loop {
        // While draining, poll exposure frequently so flat → worker join → exit.
        let drain_active = graceful_shutdown_loop.phase()
            != neuro_surgeon_core::graceful_shutdown::ShutdownPhase::Running;
        let sleep_secs = if drain_active { 1 } else { 60 };
        tokio::time::sleep(Duration::from_secs(sleep_secs)).await;
        *last_heartbeat.write().await = Instant::now();

        if drain_active {
            let snap = neuro_surgeon_core::graceful_shutdown::ExposureSnapshot {
                positions: wallet_ws_state.positions_count(),
                open_orders: risk_gate_shutdown.pending_opens(),
                pending_exposure: risk_gate_shutdown.pending_exposure_usdt(),
                active_lifecycle_mutations: 0,
                active_worker_count: 0,
                queued_worker_count: 0,
            };
            if graceful_shutdown_loop.poll_exposure(&snap) {
                // Gateway observes workers_stopping and joins HOL tasks; main completes lifecycle.
                tokio::time::sleep(Duration::from_millis(500)).await;
                graceful_shutdown_loop.mark_workers_joined(&snap);
                // END USDT walletBalance snapshot after flat (accounting drain is separate reconciler).
                if let Err(e) = client.try_log_usdt_wallet_end_snapshot().await {
                    tracing::warn!(target: "accounting", "[USDT_WALLET_END_ERR] {}", e);
                }
                tracing::warn!(
                    target: "strategy",
                    "[SHUTDOWN_MAIN_EXIT] phase={} — process terminating normally",
                    graceful_shutdown_loop.phase().as_str()
                );
                return Ok(());
            }
        }

        if Instant::now() >= stats_save_deadline {
            if let Some(ref t) = trade_tracker_loop {
                let (total_pnl, closed, stops) = t.get_stats();
                let recent = t.recent_results_snapshot();
                let fund_total = funding_tracker_loop.total_usdt();
                let slip = t.slippage_stats_snapshot();
                if let Err(e) = neuro_surgeon_core::audit::save_stats_snapshot(
                    neuro_surgeon_core::audit::STATS_SNAPSHOT_PATH,
                    total_pnl,
                    closed,
                    stops,
                    None,
                    fund_total,
                    &recent,
                    &slip,
                ) {
                    tracing::warn!("save_stats_snapshot: {}", e);
                }
            }
            let dropped = trade_auditor.dropped_count();
            if dropped > 0 {
                tracing::warn!("[AUDIT] trades.jsonl queue overflow: {} records dropped (increase AUDIT_QUEUE or reduce load)", dropped);
            }
            let exit_dropped = exit_auditor.dropped_count();
            if exit_dropped > 0 {
                tracing::warn!(
                    target: "main",
                    "[EXIT_AUDIT_DROPPED_COUNT] dropped_count={} queue_cap=4096 action=investigate_exit_audit_backpressure",
                    exit_dropped
                );
            }
            stats_save_deadline = Instant::now() + Duration::from_secs(300);
        }
        // Metrics Engine: структурированный лог для Grafana (latency_ns, fill_rate).
        tracing::info!(target: "metrics", "{}", trading_metrics.snapshot_structured_log());
        if let Some(ref hist) = latency_histogram_opt {
            match hist.lock() {
                Ok(h) => {
                    let (p99, p99_9) = if h.len() > 0 {
                        (h.value_at_quantile(0.99), h.value_at_quantile(0.999))
                    } else {
                        (0u64, 0u64)
                    };
                    drop(h);
                    tracing::info!("[METRICS] Latency p99={}us p99.9={}us", p99, p99_9);
                    match hist.lock() {
                        Ok(mut h) => {
                            h.reset();
                        }
                        Err(_) => {
                            tracing::warn!(
                                target: "main",
                                "[LATENCY_HISTOGRAM_MUTEX_POISONED] action=skip_latency_reset"
                            );
                        }
                    }
                }
                Err(_) => {
                    tracing::warn!(
                        target: "main",
                        "[LATENCY_HISTOGRAM_MUTEX_POISONED] action=skip_latency_snapshot"
                    );
                }
            }
        }
        let max_ns = max_processing_time_ns.swap(0, std::sync::atomic::Ordering::Relaxed);
        if max_ns > 0 {
            tracing::info!(
                "[METRICS] max_processing_time_ns={} ({:.2}ms)",
                max_ns,
                max_ns as f64 / 1_000_000.0
            );
        }
        slippage_tracker_loop.try_log_summary();
        // Step 7: данные баланса/позиций из WS (REST только при старте).
        // Risk Engine Hot Path: Circuit Breaker проверяется на каждом тике в Strategy (check_critical_risks), не здесь.
        let equity = wallet_ws_state.equity();
        let n_pos = wallet_ws_state.positions_count();
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let wallet_last_update_ms = wallet_ws_state.last_update_ts_ms();
        let wallet_age_ms = now_ms.saturating_sub(wallet_last_update_ms);
        let wallet_stale = wallet_age_ms > wallet_ws_stale_sec.saturating_mul(1000);
        if wallet_ws_stale_emergency_enabled && wallet_stale {
            tracing::warn!(
                "[MONITOR] Wallet WS stale: age_ms={} > {}ms, verifying via REST",
                wallet_age_ms,
                wallet_ws_stale_sec.saturating_mul(1000)
            );
            match client.get_balance().await {
                Ok((_total_eq, _free, usdt_equity_rest, _usdt_for_cb)) => {
                    wallet_ws_state
                        .last_update_ts_ms
                        .store(now_ms, std::sync::atomic::Ordering::Relaxed);
                    wallet_ws_stale_rest_failures = 0;
                    tracing::info!(
                        "[MONITOR] Wallet WS stale but REST OK (usdt_equity={:.2}) — stale timer reset",
                        usdt_equity_rest
                    );
                }
                Err(e) => {
                    wallet_ws_stale_rest_failures = wallet_ws_stale_rest_failures.saturating_add(1);
                    tracing::error!(
                        "[MONITOR] Wallet WS stale + REST check failed ({}/{}): {}",
                        wallet_ws_stale_rest_failures,
                        wallet_ws_stale_rest_retries,
                        e
                    );
                    if wallet_ws_stale_rest_failures >= wallet_ws_stale_rest_retries {
                        tracing::error!(
                            "[EMERGENCY] WS stale and REST failed {} times — EmergencyOnly",
                            wallet_ws_stale_rest_failures
                        );
                        risk_emergency_loop.set_emergency_only(true, "wallet_ws_stale_rest_failed");
                    }
                }
            }
        } else {
            wallet_ws_stale_rest_failures = 0;
        }
        risk_gate_loop.update_current_equity(equity);
        if balance_sync_enabled && equity > 0.0 {
            let (initial, realized) = risk_gate_loop.get_equity_estimate();
            let expected = initial + realized;
            if initial > 0.0 && expected > 0.0 {
                let deviation = (expected - equity) / expected;
                if deviation > balance_sync_max_deviation_pct {
                    tracing::error!(
                        "[BALANCE_SYNC] API equity {:.2} below expected {:.2} (deviation {:.1}% > {}%) — emergency_only",
                        equity, expected, deviation * 100.0, balance_sync_max_deviation_pct * 100.0
                    );
                    risk_emergency_loop.set_emergency_only(true, "balance_sync_deviation");
                    core_notifications
                        .send_warning_dedup(
                            "balance_sync",
                            &format!(
                                "Balance sync: API equity {:.2} below expected {:.2}. New opens blocked. Check account.",
                                equity, expected
                            ),
                            300,
                        )
                        .await;
                }
            }
        }
        let line = format!(
            "[{}] | USDT_equity: {:.2} | Positions: {} | Status: OK\n",
            chrono::Utc::now().to_rfc3339(),
            equity,
            n_pos,
        );
        let _ = std::fs::write("health.check", line);
        if n_pos > 0 {
            let sqs_snap = sqs_at_entry.read().await.clone();
            if let Err(e) = save_full_state_dump(
                FULL_STATE_DUMP_PATH,
                &exit_state,
                &position_state,
                &sqs_snap,
            )
            .await
            {
                tracing::warn!("save_full_state_dump: {}", e);
            }
        }
        // A3: always persist current sentinel map (including empty). Without this
        // an empty runtime map was never written → `sentinel_state.bin` retained
        // ghost positions across restarts.
        let sentinel_snap = sentinel_positions.read().await.clone();
        if let Err(e) = save_sentinel_state(effective_sentinel_state_path(), &sentinel_snap).await {
            tracing::warn!("save_sentinel_state: {}", e);
        }
    }
}
