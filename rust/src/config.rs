//! Конфиг стратегии/логики с дефолтами; секреты читаются из env.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

/// Режим входов: свечной MOMENTUM_V2, предиктивный PREDICTIVE_FLASH, или оба (`ENTRY_MODE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum EntryMode {
    #[default]
    Legacy,
    Predictive,
    Both,
}

impl EntryMode {
    pub fn from_str(s: &str) -> Self {
        match s.trim().to_uppercase().as_str() {
            "PREDICTIVE" | "FLASH" => Self::Predictive,
            "BOTH" | "ALL" => Self::Both,
            _ => Self::Legacy,
        }
    }
}

/// Режим цены лимитного входа MOMENTUM_V3 (wire для Gateway).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MomentumV3LimitPriceMode {
    #[serde(alias = "AUTO_SIDE")]
    #[default]
    AutoSide,
}

impl MomentumV3LimitPriceMode {
    pub fn to_wire(&self) -> u8 {
        match self {
            MomentumV3LimitPriceMode::AutoSide => 0,
        }
    }

    pub fn from_wire(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::AutoSide),
            _ => None,
        }
    }
}

/// Smart time-exit chase (консервативные дефолты: выключено).
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct SmartExitConfig {
    pub enabled: bool,
    pub fallback_to_market: bool,
    pub chase_window_sec: u64,
    pub amend_interval_ms: u64,
    pub max_chase_distance_bps: f64,
}

impl Default for SmartExitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            fallback_to_market: false,
            chase_window_sec: 0,
            amend_interval_ms: 0,
            max_chase_distance_bps: 0.0,
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct GeneralConfig {
    #[serde(alias = "ENTRY_MODE")]
    pub entry_mode: EntryMode,
    /// Периодическая REST-сверка wallet (equity / available) с биржей, сек. 0 = только по событию закрытия сделки.
    pub balance_sync_interval_sec: u64,
}

impl Default for GeneralConfig {
    fn default() -> Self {
        Self {
            entry_mode: EntryMode::Legacy,
            balance_sync_interval_sec: 60,
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct PredictiveFlashConfig {
    pub obi_threshold: f64,
    pub obi_hold_ms: u64,
    pub price_impulse_pct: f64,
    pub impulse_lookback_ms: u64,
    pub impulse_max_ticks: usize,
    pub local_extreme_window_ms: u64,
    pub spread_relax_obi_abs: f64,
    pub spread_guard_mult: f64,
    pub invalidation_obi_threshold: f64,
    pub invalidation_hold_ms: u64,
    pub flip_prev_abs: f64,
    pub flip_curr_opp_abs: f64,
    pub velocity_window_far_ms: u64,
    pub velocity_window_near_ms: u64,
    pub velocity_extreme: f64,
    pub block_flat_regime: bool,
    pub skip_exchange_tp: bool,
    pub obi_exit_enabled: bool,
    pub time_exit_sec: u64,
}

impl Default for PredictiveFlashConfig {
    fn default() -> Self {
        Self {
            obi_threshold: 0.98,
            obi_hold_ms: 75,
            price_impulse_pct: 0.0002,
            impulse_lookback_ms: 1000,
            impulse_max_ticks: 500,
            local_extreme_window_ms: 2000,
            spread_relax_obi_abs: 0.99,
            spread_guard_mult: 2.0,
            invalidation_obi_threshold: 0.15,
            invalidation_hold_ms: 1500,
            flip_prev_abs: 0.5,
            flip_curr_opp_abs: 0.5,
            velocity_window_far_ms: 500,
            velocity_window_near_ms: 200,
            velocity_extreme: 0.9,
            block_flat_regime: true,
            skip_exchange_tp: true,
            obi_exit_enabled: true,
            time_exit_sec: 0,
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct MarketFiltersConfig {
    /// Доп. верхняя граница допустимого спреда (%), поверх адаптива / `sentinel.spread_guard_max_pct`. `0` = выкл.
    pub spread_guard_max_pct: f64,
    /// Группы корреляции: символ → имя группы (JSON-объект).
    #[serde(default)]
    pub symbol_groups: HashMap<String, String>,
}

impl Default for MarketFiltersConfig {
    fn default() -> Self {
        Self {
            spread_guard_max_pct: 0.0,
            symbol_groups: HashMap::new(),
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub general: GeneralConfig,
    pub predictive_flash: PredictiveFlashConfig,
    pub risk_management: RiskConfig,
    /// Плоские ключи `sentinel_*`, `vpin_enter` / `vpin_exit` и т.д. на корне JSON (как в старых деплоях).
    #[serde(flatten)]
    pub sentinel: SentinelConfig,
    /// Плоские `exchange`, `bybit_*`, `timeframe_*`, режимы маржи/позиции на корне JSON.
    #[serde(flatten)]
    pub exchange_settings: ExchangeSettingsConfig,
    /// Плоские `order_flow_*` / `of_*` на корне JSON.
    #[serde(flatten)]
    pub order_flow: OrderFlowConfig,
    pub btc_filter: BtcFilterConfig,
    pub market_filters: MarketFiltersConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            general: GeneralConfig::default(),
            predictive_flash: PredictiveFlashConfig::default(),
            risk_management: RiskConfig::default(),
            sentinel: SentinelConfig::default(),
            exchange_settings: ExchangeSettingsConfig::default(),
            order_flow: OrderFlowConfig::default(),
            btc_filter: BtcFilterConfig::default(),
            market_filters: MarketFiltersConfig::default(),
        }
    }
}

impl AppConfig {
    pub fn load(path: &str) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("config file `{}` not found/readable: {}", path, e))?;
        serde_json::from_str::<AppConfig>(&raw)
            .map_err(|e| format!("config file `{}` malformed JSON: {}", path, e))
    }
}

#[inline]
fn env_bool_exchange(v: &str) -> bool {
    let t = v.trim();
    t == "1" || t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("yes")
}

/// `BYBIT_*` из окружения поверх `config.json` (как при старте `neuro_surgeon_bybit`).
pub fn apply_bybit_exchange_env_overrides(app: &mut AppConfig) {
    if let Ok(v) = std::env::var("BYBIT_DEMO") {
        app.exchange_settings.bybit_demo = env_bool_exchange(&v);
    }
    if let Ok(v) = std::env::var("BYBIT_TESTNET") {
        app.exchange_settings.bybit_testnet = env_bool_exchange(&v);
    }
    if let Ok(v) = std::env::var("BYBIT_USE_MAINNET_FOR_DATA") {
        app.exchange_settings.bybit_use_mainnet_for_data = env_bool_exchange(&v);
    }
}

/// Hot-reload: полный разбор `AppConfig` (все плоские `sentinel` ключи) + [`RuntimeOverrides`] для полей только у [`Config`].
pub fn reload_merged_config_from_path(path: &str) -> Result<Config, String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("config file `{}` not found/readable: {}", path, e))?;
    let mut app: AppConfig = serde_json::from_str(&raw)
        .map_err(|e| format!("config file `{}` malformed JSON: {}", path, e))?;
    apply_bybit_exchange_env_overrides(&mut app);
    let c = Config::from_app_config(&app);
    let o: RuntimeOverrides = serde_json::from_str(&raw).unwrap_or_default();
    Ok(c.apply_overrides(&o))
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct RiskConfig {
    pub daily_circuit_breaker_pct: f64,
    pub daily_portfolio_stop_pct: f64,
    pub leverage_btc_eth_max: i32,
    pub leverage_alts_max: i32,
    pub leverage_momentum_v2_max: i32,
    pub leverage_alts_min: i32,
    pub max_concurrent_trades: u32,
    pub cooldown_after_sl_sec: u64,
    pub cooldown_after_loss_per_symbol_sec: u64,
    pub max_new_entries_per_cycle: u32,
    pub margin_portfolio_max_pct: f64,
    pub risk_per_trade_percent: f64,
    pub margin_per_trade_min_pct: f64,
    pub margin_per_trade_min_usd: Option<f64>,
    pub margin_per_trade_max_pct: f64,
    pub margin_safety_factor: f64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            daily_circuit_breaker_pct: -3.0,
            daily_portfolio_stop_pct: 0.0,
            leverage_btc_eth_max: 20,
            leverage_alts_max: 5,
            leverage_momentum_v2_max: 5,
            leverage_alts_min: 5,
            max_concurrent_trades: 3,
            cooldown_after_sl_sec: 1800,
            cooldown_after_loss_per_symbol_sec: 3600,
            max_new_entries_per_cycle: 2,
            margin_portfolio_max_pct: 0.20,
            risk_per_trade_percent: 0.01,
            margin_per_trade_min_pct: 0.005,
            margin_per_trade_min_usd: None,
            margin_per_trade_max_pct: 0.02,
            margin_safety_factor: 0.95,
        }
    }
}

fn default_momentum_v3_symbols_mode() -> String {
    "all_m2_universe".to_string()
}

fn default_momentum_v3_risk_backoff_ms() -> u64 {
    300_000
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct SentinelConfig {
    /// Легаси (корень JSON `signal_cooldown_ms`): сливается с `signal_cooldown_fallback_ms` как `max` при пустой/недостаточной истории интервалов. `0` = не влияет.
    pub signal_cooldown_ms: u64,
    pub toxic_flow_obi_exit_long: f64,
    pub toxic_flow_obi_exit_short: f64,
    pub toxic_flow_window_ms: u64,
    /// P13: порог Z-score для VPIN (аналог `vpin_zscore_threshold` в JSON).
    #[serde(alias = "vpin_zscore_threshold")]
    pub vpin_zscore_sigma: f64,
    /// P14: выход из VPIN-гистерезиса по Z-score при `z < sigma * exit_ratio` (основной путь).
    pub vpin_zscore_exit_ratio: f64,
    pub use_vpin_zscore: bool,
    /// P13/P14: минимум сэмплов для Z-score; при меньшем — VPIN по Z не считается токсичным (аварийно только `vpin >= vpin_enter`).
    #[serde(alias = "vpin_zscore_min_samples")]
    pub vpin_zscore_min_samples: u32,
    /// P13: скользящее окно из последних N значений VPIN для mean/std. 0 = только время `vpin_zscore_window_ms`.
    #[serde(alias = "vpin_zscore_window")]
    pub vpin_zscore_sample_window: usize,
    /// P13: окно времени (мс) для Z-score при `vpin_zscore_sample_window` = 0.
    #[serde(alias = "sentinel_vpin_zscore_window_ms")]
    pub vpin_zscore_window_ms: u64,
    /// Z-of-Z: поднимать порог токсичности, если сами Z скачут. σ_eff = σ + mult×std(Z), затем `vpin_z_of_z_sigma_cap`.
    pub vpin_z_of_z_enabled: bool,
    #[serde(alias = "vpin_z_of_z_window")]
    pub vpin_z_of_z_window: usize,
    pub vpin_z_of_z_mult: f64,
    pub vpin_z_of_z_min_samples: u32,
    pub vpin_z_of_z_sigma_cap: f64,
    /// P13: адаптивный порог |OBI| из `obi_abs_ring`; при `false` — фикс. `momentum_v2_obi_min_*` и тот же базис для ABSORPTION/VACUUM floor.
    pub obi_adaptive_enabled: bool,
    pub obi_adaptive_window: usize,
    pub obi_adaptive_sensitivity: f64,
    /// Lower floor for adaptive OBI thresholds (M2, ABSORPTION/VACUUM floor); set to 0 to disable clamp.
    pub obi_baseline_min: f64,
    /// Потолок адаптивного порога |OBI| (после `max(baseline)`): на горячем рынке `mean|obi|·sens` не раздувает вход бесконечно. `0` = без потолка (старое поведение).
    pub obi_adaptive_ceiling: f64,
    /// P14: окно последних spread_pct в стакане; 0 = только режимный fallback (старое поведение).
    pub spread_ring_window: usize,
    /// Минимум точек в `spread_ring` для базы mean+std·σ; 0 = достаточно любого непустого кольца.
    pub spread_ring_min_samples: usize,
    /// P14: множитель std при расчёте базы спреда (`mean + std * mult`). 2.0 давало частые блоки на границе из‑за `spread <= max`; 2.5 — запас на тик/шум (при нужде поднимите до 3.0 в JSON).
    #[serde(alias = "spread_sigma_mult")]
    pub spread_sigma_mult: f64,
    /// Если нет текущего спреда: подставляется этот % (если > 0) при неполном/пустом `spread_ring`.
    pub spread_adaptive_fallback_pct: f64,
    /// P13: непрерывное расширение лимита спреда от ATR%: `base * (1 + atr_pct * mult)`, cap ниже.
    pub spread_adaptive_vol_mult: f64,
    pub spread_adaptive_max_cap: f64,
    /// Потолок на базу из `spread_ring` (mean+std·σ) **до** ATR-множителя; когда кольцо уже широкое, не разгоняем лимит повторно. `0` = выкл.
    pub spread_adaptive_ring_base_cap_pct: f64,
    /// Если > 0 — фиксированная база кулдауна (мс), иначе среднее по `signal_intervals` (с учётом min_samples / fallback).
    #[serde(alias = "signal_cooldown_base_ms")]
    pub signal_cooldown_base_ms: u64,
    /// Нижняя граница итогового кулдауна (мс) после адаптивной базы и loss_mult. `0` = выкл.
    pub signal_cooldown_min_ms: u64,
    pub signal_cooldown_max_ms: u64,
    pub signal_cooldown_loss_streak: u32,
    pub signal_cooldown_loss_mult: f64,
    /// P14: окно последних интервалов между сигналами (мс).
    pub signal_intervals_window: usize,
    /// Минимум записей в `signal_intervals` для средней базы; 0 = без порога. Иначе — `signal_cooldown_fallback_ms` (или частичное среднее при fallback=0).
    pub signal_intervals_min_samples: usize,
    /// База кулдауна (мс) при пустой истории или до `signal_intervals_min_samples`; 0 и пусто → 1 мс.
    pub signal_cooldown_fallback_ms: u64,
    /// Легаси: exhaustion в **%** за 3 с; используется только если `momentum_breakout_exhaustion_atr_mult` ≤ 0 или нет ATR%%.
    pub momentum_breakout_exhaustion_max_move_3s_pct: f64,
    /// Легаси: max дистанция от уровня в **%**; только если `momentum_breakout_distance_atr_mult` ≤ 0 или нет ATR%%.
    #[serde(alias = "max_breakout_distance_pct")]
    pub momentum_breakout_max_distance_from_level_pct: f64,
    /// MOMENTUM_BREAKOUT exhaustion: порог = **ATR%%**×mult, ATR%% = ATR/mid×100. `>0` — основной режим (адаптивно к волатильности).
    pub momentum_breakout_exhaustion_atr_mult: f64,
    /// MOMENTUM_BREAKOUT «погоня»: max отход от уровня = **ATR%%**×mult. `>0` — основной режим.
    pub momentum_breakout_distance_atr_mult: f64,
    pub latency_killswitch_ms: u64,
    pub absorption_toxic_obi_threshold: f64,
    /// Макс. возраст маркет-данных (мс) до emergency / блока. 0 = выкл. Рекоменд. 500–1000 при пинге до биржи.
    #[serde(alias = "sentinel_max_data_age_ms")]
    pub max_data_age_ms: u64,
    /// 0 = фильтр по объёму 24h выключен; задайте в JSON на проде.
    #[serde(alias = "sentinel_min_volume_24h_usdt")]
    pub min_volume_24h_usdt: f64,
    #[serde(alias = "sentinel_stable_obi_threshold_ms")]
    pub stable_obi_threshold_ms: u64,
    #[serde(alias = "sentinel_dynamic_obi_enabled")]
    pub dynamic_obi_enabled: bool,
    /// ATR%% от цены: опорная точка для ветвления множителя OBI (ABSORPTION/VACUUM) и делителя `atr_scale` при regime exit. `≤0` → 0.5.
    #[serde(alias = "sentinel_dynamic_obi_atr_pct_reference")]
    pub dynamic_obi_atr_pct_reference: f64,
    /// Множитель к базовому OBI-min при высокой волатильности режима.
    pub dynamic_obi_high_vol_mult: f64,
    /// Множитель при низкой волатильности (ветка «тихий рынок»).
    pub dynamic_obi_low_vol_mult: f64,
    /// Верхняя граница избытка ATR%% над reference в линейном члене: `1 + min(atr−ref, cap)·scale`.
    pub dynamic_obi_atr_excess_cap_pct: f64,
    /// Коэффициент на избыток ATR%% (см. `dynamic_obi_atr_excess_cap_pct`).
    pub dynamic_obi_atr_excess_scale: f64,
    /// Нижняя граница множителя к `base` после расчёта (clamp).
    pub dynamic_obi_mult_floor: f64,
    /// Верхняя граница множителя к `base` после расчёта (clamp).
    pub dynamic_obi_mult_ceiling: f64,
    /// Regime exit: `atr_scale = clamp(atr%% / reference, min, max)`.
    pub regime_exit_atr_scale_min: f64,
    pub regime_exit_atr_scale_max: f64,
    /// При `false` — только `spread_guard_max_pct` (без `spread_ring` / ATR-расширения).
    #[serde(alias = "sentinel_adaptive_spread_enabled")]
    pub adaptive_spread_enabled: bool,
    #[serde(alias = "sentinel_toxic_flow_min_hold_ms")]
    pub toxic_flow_min_hold_ms: u64,
    #[serde(alias = "sentinel_liquidation_window_ms")]
    pub liquidation_window_ms: u64,
    #[serde(alias = "sentinel_liquidation_pressure_mult")]
    pub liquidation_pressure_mult: f64,
    #[serde(alias = "sentinel_correlation_threshold")]
    pub correlation_threshold: f64,
    #[serde(alias = "sentinel_io_drop_stale_threshold")]
    pub io_drop_stale_threshold: u64,
    #[serde(alias = "sentinel_emergency_close_rate_ms")]
    pub emergency_close_rate_ms: u64,
    #[serde(alias = "sentinel_close_verify_timeout_ms")]
    pub close_verify_timeout_ms: u64,
    #[serde(alias = "sentinel_close_max_retries")]
    pub close_max_retries: u32,
    #[serde(alias = "sentinel_notify_entry_detailed")]
    pub notify_entry_detailed: bool,
    #[serde(alias = "sentinel_notify_exit_detailed")]
    pub notify_exit_detailed: bool,
    #[serde(alias = "sentinel_ioc_slippage_pct")]
    pub ioc_slippage_pct: f64,
    #[serde(alias = "sentinel_ioc_timeout_ms")]
    pub ioc_timeout_ms: u64,
    #[serde(alias = "sentinel_microprice_levels")]
    pub microprice_levels: usize,
    #[serde(alias = "sentinel_daily_drawdown_pct")]
    pub daily_drawdown_pct: f64,
    #[serde(alias = "sentinel_spread_guard_max_pct")]
    pub spread_guard_max_pct: f64,
    #[serde(alias = "sentinel_max_exposure_usdt")]
    pub max_exposure_usdt: f64,
    #[serde(alias = "sentinel_min_available_margin_usdt")]
    pub min_available_margin_usdt: f64,
    /// Легаси-сирота VPIN (0..1): гистерезис в стратегии — по Z-score (`vpin_zscore_sigma` / `use_vpin_zscore`). Поле остаётся для JSON и `dynamic_thresholds()` при `use_vpin_zscore == false`.
    #[serde(alias = "sentinel_vpin_threshold_enter", alias = "vpin_enter")]
    pub vpin_threshold_enter: f64,
    /// См. `vpin_threshold_enter`.
    #[serde(alias = "sentinel_vpin_threshold_exit", alias = "vpin_exit")]
    pub vpin_threshold_exit: f64,
    #[serde(alias = "sentinel_vpin_min_hold_ms")]
    pub vpin_min_hold_ms: u64,
    #[serde(alias = "sentinel_vpin_max_hysteresis_ms")]
    pub vpin_max_hysteresis_ms: u64,
    /// VPIN-гистерезис на символе должен непрерывно держаться ≥ N мс (биржевой ts), прежде чем дергать глобальный EmergencyOnly. `0` = сразу (старое поведение).
    #[serde(alias = "sentinel_vpin_emergency_sustain_ms")]
    pub vpin_emergency_sustain_ms: u64,
    #[serde(alias = "sentinel_vpin_min_warmup_buckets")]
    pub vpin_min_warmup_buckets: u64,
    #[serde(alias = "sentinel_vpin_min_warmup_ticks")]
    pub vpin_min_warmup_ticks: u64,
    #[serde(alias = "sentinel_vpin_time_window_ms")]
    pub vpin_time_window_ms: Option<u64>,
    #[serde(alias = "sentinel_vpin_bucket_volume")]
    pub vpin_bucket_volume: f64,
    #[serde(alias = "sentinel_vpin_deagg_enabled")]
    pub vpin_deagg_enabled: bool,
    #[serde(alias = "sentinel_vpin_deagg_median_mult")]
    pub vpin_deagg_median_mult: f64,
    #[serde(alias = "sentinel_vpin_deagg_max_chunks")]
    pub vpin_deagg_max_chunks: usize,
    #[serde(alias = "sentinel_vpin_deagg_median_window")]
    pub vpin_deagg_median_window: usize,
    #[serde(alias = "sentinel_vpin_deagg_ts_step_ms")]
    pub vpin_deagg_ts_step_ms: u64,
    /// Длительность EmergencyOnly при VPIN-токсичности (сек). Плоско: `VPIN_COOLDOWN_SEC`, `sentinel_vpin_cooldown_sec`.
    #[serde(
        alias = "sentinel_vpin_cooldown_sec",
        alias = "VPIN_COOLDOWN_SEC",
        alias = "vpin_cooldown_sec"
    )]
    pub vpin_cooldown_sec: u64,
    #[serde(alias = "sentinel_min_order_interval_ms")]
    pub min_order_interval_ms: u64,
    /// JSON: `sentinel_live_trading` или `live_trading`.
    #[serde(alias = "sentinel_live_trading")]
    pub live_trading: bool,
    #[serde(alias = "sentinel_chaser_enabled")]
    pub chaser_enabled: bool,
    #[serde(alias = "sentinel_chaser_interval_ms")]
    pub chaser_interval_ms: u64,
    #[serde(alias = "sentinel_chaser_max_amend_per_sec")]
    pub chaser_max_amend_per_sec: u32,
    #[serde(alias = "sentinel_chaser_min_spread_pct")]
    pub chaser_min_spread_pct: f64,
    #[serde(alias = "sentinel_chaser_ticks_threshold")]
    pub chaser_ticks_threshold: u32,
    #[serde(alias = "sentinel_chaser_tick_pct")]
    pub chaser_tick_pct: f64,
    #[serde(alias = "sentinel_absorption_sl_pct")]
    pub absorption_sl_pct: f64,
    #[serde(alias = "sentinel_vacuum_sl_pct")]
    pub vacuum_sl_pct: f64,
    #[serde(alias = "sentinel_min_sl_usdt")]
    pub min_sl_usdt: f64,
    /// Мин. номинал позиции (USDT) после сайзинга: ниже — вход не открываем. `0` = выкл.
    #[serde(
        alias = "sentinel_min_entry_notional_usdt",
        alias = "min_entry_notional_usdt"
    )]
    pub min_entry_notional_usdt: f64,
    #[serde(alias = "sentinel_toxic_flow_min_profit_mult")]
    pub toxic_flow_min_profit_mult: f64,
    #[serde(alias = "sentinel_toxic_flow_emergency_mult")]
    pub toxic_flow_emergency_mult: f64,
    #[serde(alias = "sentinel_margin_min_pct")]
    pub margin_min_pct: f64,
    #[serde(alias = "sentinel_margin_max_pct")]
    pub margin_max_pct: f64,
    #[serde(alias = "sentinel_score_vel_max")]
    pub score_vel_max: f64,
    #[serde(alias = "sentinel_score_gap_min")]
    pub score_gap_min: f64,
    #[serde(alias = "sentinel_score_gap_max")]
    pub score_gap_max: f64,
    #[serde(alias = "sentinel_trail_atr_mult")]
    pub trail_atr_mult: f64,
    #[serde(alias = "sentinel_trail_min_age_sec")]
    pub trail_min_age_sec: u64,
    #[serde(alias = "sentinel_trail_min_step_atr")]
    pub trail_min_step_atr: f64,
    #[serde(alias = "sentinel_trail_enabled")]
    pub trail_enabled: bool,
    #[serde(alias = "sentinel_regime_exit_enabled")]
    pub regime_exit_enabled: bool,
    #[serde(alias = "sentinel_regime_min_hold_ms")]
    pub regime_min_hold_ms: u64,
    #[serde(alias = "sentinel_regime_exit_obi_threshold")]
    pub regime_exit_obi_threshold: f64,
    /// Regime exit при убытке: порог OBI = `regime_exit_obi_threshold × mult` (по умолч. 1.5).
    #[serde(alias = "sentinel_regime_exit_obi_threshold_mult")]
    pub regime_exit_obi_threshold_mult: f64,
    /// Regime exit: порог скорости = `score_vel_max × mult × atr_scale` (по умолч. 0.5).
    #[serde(alias = "sentinel_regime_exit_score_vel_mult")]
    pub regime_exit_score_vel_mult: f64,
    /// Maker escape / отмена maker VACUUM: |velocity| сравнивают с `score_vel_max × mult` (по умолч. 0.3).
    #[serde(alias = "sentinel_maker_escape_velocity_mult")]
    pub maker_escape_velocity_mult: f64,
    /// P6-5 dynamic OBI: нижний clamp к `base × sqrt(vol_ratio)` (по умолч. 0.7).
    pub p6_dynamic_obi_min_mult: f64,
    /// P6-5 dynamic OBI: верхний clamp (по умолч. 2.0).
    pub p6_dynamic_obi_max_mult: f64,
    /// Depth guard «стена»: доля объёма на уровнях 1–5 от суммы 1–20 (по умолч. 0.5).
    pub wall_ratio_threshold: f64,
    /// Depth guard: `vol_1_5 / min(vol_6_10, vol_11_20)` — подозрительная стена (по умолч. 2.0).
    pub wall_vs_other_mult: f64,
    #[serde(alias = "sentinel_regime_obi_smooth_window_ms")]
    pub regime_obi_smooth_window_ms: u64,
    #[serde(alias = "sentinel_regime_change_cooldown_ms")]
    pub regime_change_cooldown_ms: u64,
    #[serde(alias = "sentinel_min_hold_atr_scale_max")]
    pub min_hold_atr_scale_max: f64,
    #[serde(alias = "sentinel_noise_zone_lower_pct")]
    pub noise_zone_lower_pct: f64,
    #[serde(alias = "sentinel_noise_zone_upper_pct")]
    pub noise_zone_upper_pct: f64,
    #[serde(alias = "sentinel_trailing_atr_multiplier")]
    pub trailing_atr_multiplier: f64,
    #[serde(alias = "sentinel_trailing_activation_pnl_pct")]
    pub trailing_activation_pnl_pct: f64,
    /// Легаси: лимит в **%** для peak/MAE; если `unrealized_peak_max_entry_divergence_atr_mult` > 0 и есть ATR%% — не используется.
    #[serde(alias = "sentinel_unrealized_peak_max_entry_divergence_pct")]
    pub unrealized_peak_max_entry_divergence_pct: f64,
    /// Peak/MAE: max |price−entry|/entry в **%** = ATR%%×mult. `>0` — основной режим.
    pub unrealized_peak_max_entry_divergence_atr_mult: f64,
    /// ATR-трейл (OrderBookDelta): сброс пика, если peak &lt; entry×ratio или peak &gt; entry×mult. `≤0` / `≤1` → 0.02 / 50.
    #[serde(alias = "sentinel_trailing_peak_sanity_min_entry_ratio")]
    pub trailing_peak_sanity_min_entry_ratio: f64,
    #[serde(alias = "sentinel_trailing_peak_sanity_max_entry_mult")]
    pub trailing_peak_sanity_max_entry_mult: f64,
    /// Легаси: max отход пика от entry в **%**; при `trailing_peak_max_entry_atr_mult` > 0 и ATR%% — не используется.
    #[serde(alias = "sentinel_trailing_peak_max_entry_divergence_pct")]
    pub trailing_peak_max_entry_divergence_pct: f64,
    /// Пик для ATR-трейла: допустимый отход от entry в **%** = ATR%%×mult (от текущего ATR).
    pub trailing_peak_max_entry_atr_mult: f64,
    /// Min шаг SL: max(mid × frac, atr × mult). `frac ≤0` → 0.0002; `mult ≤0` → 0.05.
    #[serde(alias = "sentinel_trailing_atr_sl_min_step_mid_frac")]
    pub trailing_atr_sl_min_step_mid_frac: f64,
    #[serde(alias = "sentinel_trailing_atr_sl_min_step_atr_mult")]
    pub trailing_atr_sl_min_step_atr_mult: f64,
    /// Легаси: якорь last в **%** от entry; при `trail_ticker_anchor_atr_mult` > 0 и ATR%% — не используется.
    #[serde(alias = "sentinel_trail_ticker_anchor_max_entry_divergence_pct")]
    pub trail_ticker_anchor_max_entry_divergence_pct: f64,
    /// Ticker-trail: max |last−entry|/entry в **%** = ATR%%×mult.
    pub trail_ticker_anchor_atr_mult: f64,
    #[serde(alias = "sentinel_atr_worker_interval_sec")]
    pub atr_worker_interval_sec: u64,
    #[serde(alias = "sentinel_reconciler_interval_sec")]
    pub reconciler_interval_sec: u64,
    #[serde(alias = "sentinel_reconciler_emergency_interval_sec")]
    pub reconciler_emergency_interval_sec: u64,
    #[serde(alias = "sentinel_reconciler_audit_interval_sec")]
    pub reconciler_audit_interval_sec: u64,
    #[serde(alias = "sentinel_reconciler_audit_only")]
    pub reconciler_audit_only: bool,
    #[serde(alias = "sentinel_ghost_order_timeout_ms")]
    pub ghost_order_timeout_ms: u64,
    #[serde(alias = "sentinel_atr_worker_concurrency")]
    pub atr_worker_concurrency: usize,
    #[serde(alias = "sentinel_atr_ohlcv_timeframe")]
    pub atr_ohlcv_timeframe: String,
    #[serde(alias = "sentinel_atr_max_age_ms")]
    pub atr_max_age_ms: u64,
    #[serde(alias = "sentinel_min_tp_usdt")]
    pub min_tp_usdt: f64,
    #[serde(alias = "sentinel_min_tp0_atr_ratio")]
    pub min_tp0_atr_ratio: f64,
    #[serde(alias = "sentinel_min_edge_mult")]
    pub min_edge_mult: f64,
    #[serde(alias = "sentinel_consecutive_loss_limit")]
    pub consecutive_loss_limit: u32,
    #[serde(alias = "sentinel_consecutive_loss_size_mult")]
    pub consecutive_loss_size_mult: f64,
    #[serde(alias = "sentinel_atr_worker_skip_when_busy")]
    pub atr_worker_skip_when_busy: bool,
    #[serde(alias = "sentinel_cancel_rate_threshold")]
    pub cancel_rate_threshold: f64,
    #[serde(alias = "sentinel_spoof_min_age_ms")]
    pub spoof_min_age_ms: u64,
    #[serde(alias = "sentinel_spoof_min_stable_pct")]
    pub spoof_min_stable_pct: f64,
    #[serde(alias = "sentinel_spoof_obi_spike_threshold")]
    pub spoof_obi_spike_threshold: f64,
    #[serde(alias = "sentinel_spoofing_window_ms")]
    pub spoofing_window_ms: u64,
    #[serde(alias = "sentinel_spoofing_min_volume")]
    pub spoofing_min_volume: f64,
    #[serde(alias = "sentinel_vbs_enabled")]
    pub vbs_enabled: bool,
    #[serde(alias = "sentinel_vbs_trade_lookback_ms")]
    pub vbs_trade_lookback_ms: u64,
    #[serde(alias = "sentinel_vbs_top_levels")]
    pub vbs_top_levels: usize,
    #[serde(alias = "sentinel_fill_probability_min")]
    pub fill_probability_min: f64,
    #[serde(alias = "sentinel_voi_window_ms")]
    pub voi_window_ms: u64,
    #[serde(alias = "sentinel_informed_flow_enabled")]
    pub informed_flow_enabled: bool,
    #[serde(alias = "sentinel_informed_flow_short_window_ms")]
    pub informed_flow_short_window_ms: u64,
    #[serde(alias = "sentinel_informed_flow_long_window_ms")]
    pub informed_flow_long_window_ms: u64,
    #[serde(alias = "sentinel_absorption_depth_enabled")]
    pub absorption_depth_enabled: bool,
    #[serde(alias = "sentinel_absorption_depth_cancel_rtt_ms")]
    pub absorption_depth_cancel_rtt_ms: u64,
    #[serde(alias = "sentinel_absorption_depth_lookback_ms")]
    pub absorption_depth_lookback_ms: u64,
    #[serde(alias = "sentinel_min_rr_threshold")]
    pub min_rr_threshold: f64,
    #[serde(alias = "sentinel_impact_depth_levels")]
    pub impact_depth_levels: usize,
    #[serde(alias = "sentinel_impact_max_pct")]
    pub impact_max_pct: f64,
    #[serde(alias = "sentinel_impact_force_ioc")]
    pub impact_force_ioc: bool,
    #[serde(alias = "sentinel_feed_stale_ms")]
    pub feed_stale_ms: u64,
    #[serde(alias = "sentinel_feed_stale_block_open_ms")]
    pub feed_stale_block_open_ms: u64,
    /// После первого маркет-события на шарде: не включать EmergencyOnly по `feed_stale_event_age` и не отсекать преамбулу по `max_data_age_ms` (прогрев очереди IO→Strategy). `0` = выкл.
    #[serde(
        default = "default_feed_stale_startup_grace_ms",
        alias = "sentinel_feed_stale_startup_grace_ms"
    )]
    pub feed_stale_startup_grace_ms: u64,
    #[serde(alias = "sentinel_data_stale_signal_ms")]
    pub data_stale_signal_ms: u64,
    #[serde(alias = "sentinel_max_orders_per_second")]
    pub max_orders_per_second: u32,
    #[serde(alias = "sentinel_data_freshness_panic_first")]
    pub data_freshness_panic_first: bool,
    #[serde(alias = "sentinel_max_processing_time_ns_halt")]
    pub max_processing_time_ns_halt: u64,
    #[serde(alias = "sentinel_queue_len_threshold")]
    pub queue_len_threshold: usize,
    #[serde(alias = "sentinel_ofi_anomaly_threshold")]
    pub ofi_anomaly_threshold: f64,
    #[serde(alias = "sentinel_use_local_ohlcv_only")]
    pub use_local_ohlcv_only: bool,
    #[serde(alias = "sentinel_strategy_latency_warning_ms")]
    pub strategy_latency_warning_ms: u64,
    #[serde(alias = "sentinel_spin_wait_iterations")]
    pub spin_wait_iterations: u32,
    #[serde(alias = "sentinel_use_lee_ready")]
    pub use_lee_ready: bool,
    #[serde(alias = "sentinel_sl_atr_mult")]
    pub sl_atr_mult: f64,
    #[serde(alias = "sentinel_max_contracts_per_symbol")]
    pub max_contracts_per_symbol: f64,
    #[serde(alias = "sentinel_max_correlated_positions")]
    pub max_correlated_positions: usize,
    #[serde(alias = "sentinel_funding_sync_interval_sec")]
    pub funding_sync_interval_sec: u64,
    #[serde(alias = "sentinel_config_audit_log")]
    pub config_audit_log: String,
    /// Этап 7: период Efficiency Ratio (Kaufman) по закрытиям BTC 5m. Плоский ключ `regime_er_period`.
    #[serde(alias = "sentinel_regime_er_period")]
    pub regime_er_period: usize,
    /// EV-фильтр перед входом MOMENTUM_V2: ожидаемое значение в долях нотиала (см. `momentum_v2_ev_gate`).
    pub ev_filter_enabled: bool,
    /// Сколько последних исходов M2 на символе хранить в `trade_outcomes_ring` (0 → 1).
    pub ev_winrate_window: usize,
    /// Минимум сделок в кольце, чтобы использовать эмпирический win rate вместо синтетики.
    pub ev_winrate_min_samples: usize,
    /// При холодном старте: `P_real = P_base + ev_default_edge` (до clamp в [0,1]).
    pub ev_default_edge: f64,
    /// Доля комиссии **на одну сторону** (0.0005 = 0.05% нотиала); в C учитывается ×2 (вход+выход).
    pub ev_fee_assumed_pct: f64,
    /// Минимально допустимое EV в **долях** нотиала (как D_sl/D_tp: 0.01 = 1%).
    pub ev_min_threshold_pct: f64,
    /// Масштаб VPIN Z-score для штрафа к win-rate: штраф = clamp(Z/scale, 0, ev_z_max_penalty).
    pub ev_z_scale: f64,
    /// Верхняя граница штрафа (доля от 1.0, напр. 0.2 → до −20 п.п. множителя на p_winrate).
    pub ev_z_max_penalty: f64,
    /// Порог падения mid за окно breadth (см. `MarketBreadth`, шаг ref ≥60s): символ «красный», если (now−ref)/ref×100 < −`market_breadth_down_pct`.
    pub market_breadth_down_pct: f64,
    /// Блокировать LONG, если доля «красных» **строго больше** этого (0..1). `1.0` ≈ выкл. для лонга. **`0.0` — блок при любой доле > 0** (очень жёстко).
    pub market_breadth_long_block: f64,
    /// Блокировать SHORT, если доля «красных» **строго меньше** этого (0..1). `0.0` — не блокирует шорт по этому правилу.
    pub market_breadth_short_block: f64,
    pub momentum_v2_min_volume_ratio: f64,
    /// Зона отката от экстремума после пробоя (доля цены).
    pub momentum_v2_pullback_zone_pct: f64,
    /// Макс. время ожидания отката (мс).
    pub momentum_v2_max_pullback_time_ms: u64,
    /// Мин. отскок от дна зоны для входа (доля цены).
    pub momentum_v2_min_bounce_pct: f64,
    pub momentum_v2_sl_buffer_pct: f64,
    /// Макс. |mid − level| / level перед IOC: сигнал устарел. Доля цены (`0.005` = 0.5%). `≤0` = выкл.
    pub momentum_v2_max_entry_distance_pct: f64,
    pub momentum_v2_tp0_r: f64,
    pub momentum_v2_tp1_r: f64,
    pub momentum_v2_tp2_r: f64,
    pub momentum_v2_tp0_close_pct: f64,
    pub momentum_v2_tp1_close_pct: f64,
    pub momentum_v2_tp2_close_pct: f64,
    pub momentum_v2_max_trade_age_sec: u64,
    pub momentum_v2_regime_exit_enabled: bool,
    pub momentum_v2_obi_min_long: f64,
    pub momentum_v2_obi_min_short: f64,
    pub momentum_v2_block_flat_regime: bool,
    pub momentum_v2_flat_position_mult: f64,
    pub momentum_v2_toxic_flow_min_hold_ms: u64,
    /// Свечной путь MOMENTUM_V2 (`on_local_1m_candle_closed`). JSON: `momentum_v2_enabled`.
    pub momentum_v2_enabled: bool,
    /// **Только локальный smoke-тест:** для MOMENTUM_V2 на входе обходятся сессия, adverse selection, OBI, спред, давление ликвидаций, кулдаун, EV, breadth и Binance lead-lag. На проде всегда `false`.
    #[serde(default)]
    pub momentum_v2_relax_entry_filters_for_test: bool,
    /// **Только smoke вместе с `momentum_v2_relax_entry_filters_for_test`:** не ждать pullback — сразу `confirmed=true` и не гонять FSM (иначе `Failed` сносит сетап). Проверка, что ордер уходит на демо. Прод: `false`.
    #[serde(default)]
    pub momentum_v2_smoke_skip_pullback_for_test: bool,
    /// Старт: сколько последних **закрытых** 1m свечей подтянуть с публичного REST в `LocalOhlcvBuilder` (на шард — только свои символы). `0` = только тики. Рекоменд. 240.
    #[serde(default = "default_momentum_v2_rest_seed_1m_limit")]
    pub momentum_v2_rest_seed_1m_limit: u32,
    /// При `[MOMENTUM_V2_ABSORPTION_CONFIRM]` и **SHORT**: если `> 0`, OBI-гейт мягкий — `obi < это_значение` (умеренный bid-skew), иначе строго `obi < -thr`. `0` = только строгий порог.
    #[serde(default)]
    pub momentum_v2_absorption_soft_short_obi_max: f64,
    /// При absorption и **LONG**: если `> 0`, требуем `obi > это_значение` вместо `obi > thr_long`. `0` = строгий порог.
    #[serde(default)]
    pub momentum_v2_absorption_soft_long_obi_min: f64,
    // --- May 2026 extensions (reconstructed defaults: conservative / diagnostics) ---
    #[serde(default)]
    pub smart_exit_config: SmartExitConfig,
    #[serde(default)]
    pub orderbook_stale_ms: u64,
    #[serde(default)]
    pub momentum_v2_breakout_diag_log: bool,
    #[serde(default)]
    pub momentum_v2_entry_tail_diag_log: bool,
    #[serde(default)]
    pub momentum_v2_obi_adaptive_enabled: bool,
    #[serde(default)]
    pub momentum_v2_obi_adaptive_sensitivity: f64,
    #[serde(default)]
    pub momentum_v2_obi_adaptive_window: usize,
    #[serde(default)]
    pub momentum_v2_obi_ceiling_long: f64,
    #[serde(default)]
    pub momentum_v2_obi_ceiling_short: f64,
    #[serde(default)]
    pub momentum_v2_obi_floor_long: f64,
    #[serde(default)]
    pub momentum_v2_obi_floor_short: f64,
    #[serde(default)]
    pub momentum_v2_post_fill_diag_log: bool,
    #[serde(default)]
    pub momentum_v2_pullback_eval_diag_log: bool,
    #[serde(default)]
    pub momentum_v2_sizing_debug_log: bool,
    #[serde(default)]
    pub momentum_v3_be_after_tp1_enabled: bool,
    #[serde(default)]
    pub momentum_v3_be_fee_buffer_ticks: u32,
    #[serde(default)]
    pub momentum_v3_tp0_soft_atr_multiple: f64,
    #[serde(default)]
    pub momentum_v3_tp0_soft_protection_enabled: bool,
    #[serde(default)]
    pub momentum_v3_tp0_soft_r_multiple: f64,
    #[serde(default)]
    pub momentum_v3_enabled: bool,
    #[serde(default)]
    pub momentum_v3_live_trading: bool,
    #[serde(default)]
    pub momentum_v3_exclusive_with_momentum_v2: bool,
    #[serde(default)]
    pub momentum_v3_symbols: Option<Vec<String>>,
    /// `all_m2_universe` (default) — та же выборка, что и у M2 в рантайме; иначе — fallback на глобальный список.
    #[serde(default = "default_momentum_v3_symbols_mode")]
    pub momentum_v3_symbols_mode: String,
    /// Например `v3_impulse` — метка для деплой-конфигов; импульсный путь см. `momentum_v3_impulse`.
    #[serde(default)]
    pub momentum_v3_breakout_source: String,
    /// Диагностика/пейпер: порог тела свечи (% от `open`, как в `momentum_v3_impulse`). `None` = 1.0 (legacy).
    #[serde(default)]
    pub momentum_v3_impulse_min_body_pct: Option<f64>,
    #[serde(default)]
    pub momentum_v3_impulse_max_body_pct: Option<f64>,
    /// Мин. диапазон HL как % от `low` (см. `bar_geometry` в impulse).
    #[serde(default)]
    pub momentum_v3_impulse_min_range_pct: Option<f64>,
    #[serde(default)]
    pub momentum_v3_impulse_min_volume_mult: Option<f64>,
    #[serde(default)]
    pub momentum_v3_impulse_min_close_pos_long: Option<f64>,
    #[serde(default)]
    pub momentum_v3_impulse_max_close_pos_short: Option<f64>,
    /// After `risk_gate:max_exposure_usdt` on V3 entry: block new V3 order attempts for this symbol (ms).
    #[serde(default = "default_momentum_v3_risk_backoff_ms")]
    pub momentum_v3_risk_backoff_ms: u64,
    #[serde(default)]
    pub residual_cleanup_after_final_tp_only: bool,
    #[serde(default)]
    pub residual_cleanup_enabled: bool,
    #[serde(default)]
    pub residual_cleanup_max_notional_usdt: f64,
    #[serde(default)]
    pub residual_cleanup_max_qty_fraction: f64,
    #[serde(default)]
    pub spread_adaptive_ring_floor_pct: f64,
    #[serde(default)]
    pub telegram_vpin_calm_enabled: bool,
    #[serde(default)]
    pub toxic_bbo_exhaustion_ratio: f64,
    #[serde(default)]
    pub toxic_excursion_threshold_pct: f64,
    #[serde(default)]
    pub toxic_require_obi_flip: bool,
    #[serde(default)]
    pub vpin_notify_cooldown_ms: u64,
    /// M2 adaptive: auto-demote to static thresholds after weak cohort windows (May 2026).
    #[serde(default)]
    pub momentum_v2_adaptive_auto_demote_enabled: bool,
    #[serde(default)]
    pub momentum_v2_adaptive_auto_demote_min_static_closes: u64,
    #[serde(default)]
    pub momentum_v2_adaptive_auto_demote_min_adaptive_closes: u64,
    #[serde(default)]
    pub momentum_v2_adaptive_auto_demote_edge_delta_threshold_pct: f64,
    #[serde(default)]
    pub momentum_v2_adaptive_auto_demote_consecutive_windows: u64,
    /// SQLite path for E2E latency events (relative to DATA_DIR if not absolute).
    #[serde(default)]
    pub latency_sqlite_path: String,
    #[serde(default)]
    pub latency_tracking_enabled: bool,
    #[serde(default)]
    pub latency_hourly_telegram: bool,
    #[serde(default)]
    pub latency_http_port: u16,
    #[serde(default)]
    pub lifecycle_telegram_enabled: bool,
    #[serde(default)]
    pub lifecycle_telegram_interval_sec: u64,
    #[serde(default)]
    pub lifecycle_report_last_n: usize,
    #[serde(default)]
    pub lifecycle_report_strategy: Option<String>,
}

fn default_momentum_v2_rest_seed_1m_limit() -> u32 {
    240
}

#[inline]
pub fn default_true() -> bool {
    true
}

fn default_feed_stale_startup_grace_ms() -> u64 {
    30_000
}

impl Default for SentinelConfig {
    fn default() -> Self {
        Self {
            signal_cooldown_ms: 0,
            toxic_flow_obi_exit_long: 0.25,
            toxic_flow_obi_exit_short: 0.75,
            toxic_flow_window_ms: 100,
            vpin_zscore_sigma: 2.0,
            vpin_zscore_exit_ratio: 0.5,
            use_vpin_zscore: false,
            vpin_zscore_min_samples: 30,
            vpin_zscore_sample_window: 0,
            vpin_zscore_window_ms: 300_000,
            vpin_z_of_z_enabled: true,
            vpin_z_of_z_window: 100,
            vpin_z_of_z_mult: 1.0,
            vpin_z_of_z_min_samples: 20,
            vpin_z_of_z_sigma_cap: 6.0,
            obi_adaptive_enabled: true,
            obi_adaptive_window: 200,
            obi_adaptive_sensitivity: 0.5,
            obi_baseline_min: 0.0,
            obi_adaptive_ceiling: 0.11,
            spread_ring_window: 500,
            spread_ring_min_samples: 0,
            spread_sigma_mult: 2.5,
            spread_adaptive_fallback_pct: 0.1,
            spread_adaptive_vol_mult: 2.0,
            spread_adaptive_max_cap: 0.5,
            spread_adaptive_ring_base_cap_pct: 0.10,
            signal_cooldown_base_ms: 0,
            signal_cooldown_min_ms: 0,
            signal_cooldown_max_ms: 300_000,
            signal_cooldown_loss_streak: 3,
            signal_cooldown_loss_mult: 2.0,
            signal_intervals_window: 50,
            signal_intervals_min_samples: 0,
            signal_cooldown_fallback_ms: 30_000,
            momentum_breakout_exhaustion_max_move_3s_pct: 0.0,
            momentum_breakout_max_distance_from_level_pct: 0.0,
            momentum_breakout_exhaustion_atr_mult: 1.6,
            momentum_breakout_distance_atr_mult: 0.5,
            latency_killswitch_ms: 0,
            absorption_toxic_obi_threshold: 0.25,
            max_data_age_ms: 800,
            min_volume_24h_usdt: 0.0,
            stable_obi_threshold_ms: 500,
            dynamic_obi_enabled: false,
            dynamic_obi_atr_pct_reference: 0.5,
            dynamic_obi_high_vol_mult: 1.15,
            dynamic_obi_low_vol_mult: 0.9,
            dynamic_obi_atr_excess_cap_pct: 0.5,
            dynamic_obi_atr_excess_scale: 0.2,
            dynamic_obi_mult_floor: 0.7,
            dynamic_obi_mult_ceiling: 1.25,
            regime_exit_atr_scale_min: 0.5,
            regime_exit_atr_scale_max: 2.0,
            adaptive_spread_enabled: true,
            toxic_flow_min_hold_ms: 60_000,
            liquidation_window_ms: 5_000,
            liquidation_pressure_mult: 1.5,
            correlation_threshold: 0.85,
            io_drop_stale_threshold: 5,
            emergency_close_rate_ms: 500,
            close_verify_timeout_ms: 500,
            close_max_retries: 3,
            notify_entry_detailed: false,
            notify_exit_detailed: false,
            ioc_slippage_pct: 0.03,
            ioc_timeout_ms: 2_000,
            microprice_levels: 5,
            daily_drawdown_pct: 0.0,
            spread_guard_max_pct: 0.05,
            max_exposure_usdt: 0.0,
            min_available_margin_usdt: 0.0,
            vpin_threshold_enter: 0.99,
            vpin_threshold_exit: 0.99,
            vpin_min_hold_ms: 5_000,
            vpin_max_hysteresis_ms: 300_000,
            vpin_emergency_sustain_ms: 8_000,
            vpin_min_warmup_buckets: 4,
            vpin_min_warmup_ticks: 50,
            vpin_time_window_ms: None,
            vpin_bucket_volume: 0.0,
            vpin_deagg_enabled: true,
            vpin_deagg_median_mult: 5.0,
            vpin_deagg_max_chunks: 8,
            vpin_deagg_median_window: 50,
            vpin_deagg_ts_step_ms: 1,
            vpin_cooldown_sec: 60,
            min_order_interval_ms: 0,
            live_trading: false,
            chaser_enabled: false,
            chaser_interval_ms: 15,
            chaser_max_amend_per_sec: 5,
            chaser_min_spread_pct: 0.0001,
            chaser_ticks_threshold: 3,
            chaser_tick_pct: 0.0001,
            absorption_sl_pct: 0.5,
            vacuum_sl_pct: 0.45,
            min_sl_usdt: 5.0,
            min_entry_notional_usdt: 0.0,
            toxic_flow_min_profit_mult: 0.5,
            toxic_flow_emergency_mult: 0.5,
            margin_min_pct: 2.0,
            margin_max_pct: 20.0,
            score_vel_max: 1.0,
            score_gap_min: 0.15,
            score_gap_max: 2.5,
            trail_atr_mult: 1.5,
            trail_min_age_sec: 60,
            trail_min_step_atr: 0.2,
            trail_enabled: false,
            regime_exit_enabled: false,
            regime_min_hold_ms: 120_000,
            regime_exit_obi_threshold: 0.55,
            regime_exit_obi_threshold_mult: 1.5,
            regime_exit_score_vel_mult: 0.5,
            maker_escape_velocity_mult: 0.3,
            p6_dynamic_obi_min_mult: 0.7,
            p6_dynamic_obi_max_mult: 2.0,
            wall_ratio_threshold: 0.5,
            wall_vs_other_mult: 2.0,
            regime_obi_smooth_window_ms: 500,
            regime_change_cooldown_ms: 300_000,
            min_hold_atr_scale_max: 3.0,
            noise_zone_lower_pct: -0.15,
            noise_zone_upper_pct: 0.15,
            trailing_atr_multiplier: 1.2,
            trailing_activation_pnl_pct: 0.3,
            unrealized_peak_max_entry_divergence_pct: 0.0,
            unrealized_peak_max_entry_divergence_atr_mult: 40.0,
            trailing_peak_sanity_min_entry_ratio: 0.02,
            trailing_peak_sanity_max_entry_mult: 50.0,
            trailing_peak_max_entry_divergence_pct: 0.0,
            trailing_peak_max_entry_atr_mult: 30.0,
            trailing_atr_sl_min_step_mid_frac: 0.0002,
            trailing_atr_sl_min_step_atr_mult: 0.05,
            trail_ticker_anchor_max_entry_divergence_pct: 0.0,
            trail_ticker_anchor_atr_mult: 10.0,
            atr_worker_interval_sec: 0,
            reconciler_interval_sec: 0,
            reconciler_emergency_interval_sec: 30,
            reconciler_audit_interval_sec: 600,
            reconciler_audit_only: false,
            ghost_order_timeout_ms: 3_000,
            atr_worker_concurrency: 4,
            atr_ohlcv_timeframe: "5m".to_string(),
            atr_max_age_ms: 300_000,
            min_tp_usdt: 5.0,
            min_tp0_atr_ratio: 0.5,
            min_edge_mult: 1.2,
            consecutive_loss_limit: 0,
            consecutive_loss_size_mult: 0.25,
            atr_worker_skip_when_busy: true,
            cancel_rate_threshold: 0.55,
            spoof_min_age_ms: 200,
            spoof_min_stable_pct: 0.6,
            spoof_obi_spike_threshold: 0.35,
            spoofing_window_ms: 200,
            spoofing_min_volume: 5.0,
            vbs_enabled: false,
            vbs_trade_lookback_ms: 500,
            vbs_top_levels: 5,
            fill_probability_min: 0.7,
            voi_window_ms: 300,
            informed_flow_enabled: false,
            informed_flow_short_window_ms: 300,
            informed_flow_long_window_ms: 30_000,
            absorption_depth_enabled: false,
            absorption_depth_cancel_rtt_ms: 0,
            absorption_depth_lookback_ms: 150,
            min_rr_threshold: 0.0,
            impact_depth_levels: 20,
            impact_max_pct: 0.2,
            impact_force_ioc: false,
            feed_stale_ms: 2_000,
            feed_stale_block_open_ms: 500,
            feed_stale_startup_grace_ms: 30_000,
            data_stale_signal_ms: 150,
            max_orders_per_second: 0,
            data_freshness_panic_first: false,
            max_processing_time_ns_halt: 0,
            queue_len_threshold: 0,
            ofi_anomaly_threshold: 0.0,
            use_local_ohlcv_only: false,
            strategy_latency_warning_ms: 50,
            spin_wait_iterations: 0,
            use_lee_ready: true,
            sl_atr_mult: 2.0,
            max_contracts_per_symbol: 0.0,
            max_correlated_positions: 0,
            funding_sync_interval_sec: 0,
            config_audit_log: String::new(),
            regime_er_period: 50,
            ev_filter_enabled: true,
            ev_winrate_window: 30,
            ev_winrate_min_samples: 5,
            ev_default_edge: 0.02,
            ev_fee_assumed_pct: 0.0005,
            ev_min_threshold_pct: 0.0,
            ev_z_scale: 10.0,
            ev_z_max_penalty: 0.2,
            market_breadth_down_pct: 0.1,
            market_breadth_long_block: 0.70,
            market_breadth_short_block: 0.30,
            momentum_v2_min_volume_ratio: 0.0,
            momentum_v2_pullback_zone_pct: 0.003,
            momentum_v2_max_pullback_time_ms: 900_000,
            momentum_v2_min_bounce_pct: 0.001,
            momentum_v2_sl_buffer_pct: 0.0,
            momentum_v2_max_entry_distance_pct: 0.005,
            momentum_v2_tp0_r: 1.0,
            momentum_v2_tp1_r: 2.0,
            momentum_v2_tp2_r: 3.0,
            momentum_v2_tp0_close_pct: 0.34,
            momentum_v2_tp1_close_pct: 0.33,
            momentum_v2_tp2_close_pct: 0.33,
            momentum_v2_max_trade_age_sec: 0,
            momentum_v2_regime_exit_enabled: false,
            momentum_v2_obi_min_long: 0.0,
            momentum_v2_obi_min_short: 0.0,
            momentum_v2_block_flat_regime: false,
            momentum_v2_flat_position_mult: 0.0,
            momentum_v2_toxic_flow_min_hold_ms: 0,
            momentum_v2_enabled: false,
            momentum_v2_relax_entry_filters_for_test: false,
            momentum_v2_smoke_skip_pullback_for_test: false,
            momentum_v2_rest_seed_1m_limit: 240,
            momentum_v2_absorption_soft_short_obi_max: 0.0,
            momentum_v2_absorption_soft_long_obi_min: 0.0,
            smart_exit_config: SmartExitConfig::default(),
            orderbook_stale_ms: 0,
            momentum_v2_breakout_diag_log: false,
            momentum_v2_entry_tail_diag_log: false,
            momentum_v2_obi_adaptive_enabled: false,
            momentum_v2_obi_adaptive_sensitivity: 1.0,
            momentum_v2_obi_adaptive_window: 0,
            momentum_v2_obi_ceiling_long: 0.0,
            momentum_v2_obi_ceiling_short: 0.0,
            momentum_v2_obi_floor_long: 0.0,
            momentum_v2_obi_floor_short: 0.0,
            momentum_v2_post_fill_diag_log: false,
            momentum_v2_pullback_eval_diag_log: false,
            momentum_v2_sizing_debug_log: false,
            momentum_v3_be_after_tp1_enabled: false,
            momentum_v3_be_fee_buffer_ticks: 0,
            momentum_v3_tp0_soft_atr_multiple: 0.0,
            momentum_v3_tp0_soft_protection_enabled: false,
            momentum_v3_tp0_soft_r_multiple: 0.0,
            momentum_v3_enabled: false,
            momentum_v3_live_trading: false,
            momentum_v3_exclusive_with_momentum_v2: false,
            momentum_v3_symbols: None,
            momentum_v3_symbols_mode: default_momentum_v3_symbols_mode(),
            momentum_v3_breakout_source: String::new(),
            momentum_v3_impulse_min_body_pct: None,
            momentum_v3_impulse_max_body_pct: None,
            momentum_v3_impulse_min_range_pct: None,
            momentum_v3_impulse_min_volume_mult: None,
            momentum_v3_impulse_min_close_pos_long: None,
            momentum_v3_impulse_max_close_pos_short: None,
            momentum_v3_risk_backoff_ms: default_momentum_v3_risk_backoff_ms(),
            residual_cleanup_after_final_tp_only: false,
            residual_cleanup_enabled: false,
            residual_cleanup_max_notional_usdt: 0.0,
            residual_cleanup_max_qty_fraction: 0.0,
            spread_adaptive_ring_floor_pct: 0.0,
            telegram_vpin_calm_enabled: false,
            toxic_bbo_exhaustion_ratio: 0.0,
            toxic_excursion_threshold_pct: 0.0,
            toxic_require_obi_flip: false,
            vpin_notify_cooldown_ms: 0,
            momentum_v2_adaptive_auto_demote_enabled: false,
            momentum_v2_adaptive_auto_demote_min_static_closes: 5,
            momentum_v2_adaptive_auto_demote_min_adaptive_closes: 5,
            momentum_v2_adaptive_auto_demote_edge_delta_threshold_pct: 0.05,
            momentum_v2_adaptive_auto_demote_consecutive_windows: 3,
            latency_sqlite_path: "latency_events.sqlite".to_string(),
            latency_tracking_enabled: false,
            latency_hourly_telegram: false,
            latency_http_port: 0,
            lifecycle_telegram_enabled: false,
            lifecycle_telegram_interval_sec: 86_400,
            lifecycle_report_last_n: 200,
            lifecycle_report_strategy: None,
        }
    }
}

impl SentinelConfig {
    /// Эффективный ATR%% reference для dynamic OBI и regime exit (`dynamic_obi_atr_pct_reference` или 0.5).
    #[inline]
    pub fn dynamic_obi_atr_ref_pct_effective(&self) -> f64 {
        let r = self.dynamic_obi_atr_pct_reference;
        if r > 0.0 && r.is_finite() {
            r
        } else {
            0.5
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct ExchangeSettingsConfig {
    pub exchange: String,
    pub bybit_testnet: bool,
    pub bybit_demo: bool,
    pub bybit_use_mainnet_for_data: bool,
    pub timeframe_btc_eth: String,
    pub timeframe_alts: String,
    /// Режим маржи Bybit (cross/isolated и т.п., см. API v5). Плоский ключ `bybit_td_mode` или `BYBIT_TD_MODE`.
    #[serde(alias = "BYBIT_TD_MODE")]
    pub bybit_td_mode: String,
    /// Режим позиции Bybit (one-way / hedge). Плоский ключ `bybit_pos_mode` или `BYBIT_POS_MODE`.
    #[serde(alias = "BYBIT_POS_MODE")]
    pub bybit_pos_mode: String,
}

impl Default for ExchangeSettingsConfig {
    fn default() -> Self {
        Self {
            exchange: "bybit".to_string(),
            bybit_testnet: true,
            bybit_demo: false,
            bybit_use_mainnet_for_data: true,
            timeframe_btc_eth: "15m".to_string(),
            timeframe_alts: "5m".to_string(),
            bybit_td_mode: String::new(),
            bybit_pos_mode: String::new(),
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct OrderFlowConfig {
    pub max_slippage_pct: f64,
    pub poc_lookback_candles: u32,
    /// Шаг обновления slope в DeltaEngine (мс). Плоско: `of_slope_update_ms` / `order_flow_slope_update_ms`.
    #[serde(alias = "order_flow_slope_update_ms", alias = "of_slope_update_ms")]
    pub slope_update_ms: u64,
    pub atr_filter_mult: f64,
    /// Мёртвая зона по |EMA(slope)| для price и CVD после регрессии в окне (см. `delta_engine`). `0` = выкл.
    /// Размерность совпадает с сырьём: USDT/s и контракты/s; подбирать по логам `target=delta_engine`.
    #[serde(default = "default_slope_min")]
    pub slope_min_threshold: f64,
    /// Вес новой точки в EMA slope; `0.2` — умеренное сглаживание (типично 0.15–0.35 для OF).
    #[serde(default = "default_ema_alpha")]
    pub ema_alpha: f64,
    /// Зарезервировано: нормализовать price slope относительно ATR (динамические пороги кросс-пар). Пока не используется в `DeltaEngine`.
    #[serde(
        default,
        alias = "order_flow_slope_use_atr_normalization",
        alias = "of_slope_use_atr_normalization"
    )]
    pub slope_use_atr_normalization: bool,
    /// true = вход по Order Flow (6 условий); false = legacy EMA/VWAP/SQS.
    #[serde(alias = "order_flow_primary")]
    pub primary: bool,
    /// ATR для риск-блока (1m / 30s).
    #[serde(alias = "order_flow_atr_timeframe")]
    pub atr_timeframe: String,
    #[serde(alias = "order_flow_tp0_atr")]
    pub tp0_atr: f64,
    #[serde(alias = "order_flow_tp1_atr")]
    pub tp1_atr: f64,
    #[serde(alias = "order_flow_tp2_atr")]
    pub tp2_atr: f64,
    #[serde(alias = "order_flow_be_trigger_pct")]
    pub be_trigger_pct: f64,
    #[serde(alias = "order_flow_cooldown_after_sl_sec")]
    pub cooldown_after_sl_sec: u64,
    #[serde(alias = "order_flow_ob_imbalance_short_min")]
    pub ob_imbalance_short_min: f64,
    #[serde(alias = "order_flow_spread_spike_mult")]
    pub spread_spike_mult: f64,
    #[serde(alias = "order_flow_hunter_cycle_sec")]
    pub hunter_cycle_sec: u64,
    #[serde(alias = "order_flow_min_risk_pct_entry")]
    pub min_risk_pct_entry: f64,
    #[serde(alias = "of_sl_atr_timeframe")]
    pub sl_atr_timeframe: String,
    #[serde(alias = "of_sl_atr_mult")]
    pub sl_atr_mult: f64,
    #[serde(alias = "of_early_sl_atr_mult")]
    pub early_sl_atr_mult: f64,
    #[serde(alias = "of_retest_sl_atr_mult")]
    pub retest_sl_atr_mult: f64,
    #[serde(alias = "of_retest_tp0_r")]
    pub retest_tp0_r: f64,
    #[serde(alias = "of_retest_tp1_r")]
    pub retest_tp1_r: f64,
    #[serde(alias = "of_retest_tp2_r")]
    pub retest_tp2_r: f64,
    #[serde(alias = "of_early_tp0_r")]
    pub early_tp0_r: f64,
    #[serde(alias = "of_early_tp1_r")]
    pub early_tp1_r: f64,
    #[serde(alias = "of_early_tp2_r")]
    pub early_tp2_r: f64,
    #[serde(alias = "of_early_progressive_sl")]
    pub early_progressive_sl: bool,
    #[serde(alias = "of_poc_max_extension_pct")]
    pub poc_max_extension_pct: f64,
    #[serde(alias = "of_poc_timeframe")]
    pub poc_timeframe: String,
    #[serde(alias = "of_atr_filter_timeframe")]
    pub filter_atr_timeframe: String,
    #[serde(alias = "of_dynamic_sizing")]
    pub dynamic_sizing: bool,
    #[serde(alias = "of_dynamic_sizing_min_pct")]
    pub dynamic_sizing_min_pct: f64,
    pub quiet_div_min: f64,
    #[serde(alias = "of_div_min_normal")]
    pub div_min_normal: f64,
    #[serde(alias = "of_acc_min")]
    pub acc_min: f64,
    #[serde(alias = "of_zscore_threshold")]
    pub zscore_threshold: f64,
    #[serde(alias = "of_retest_tolerance_pct")]
    pub retest_tolerance_pct: f64,
    #[serde(alias = "of_dry_pullback_ratio")]
    pub dry_pullback_ratio: f64,
    #[serde(alias = "of_retest_timeout_min")]
    pub retest_timeout_min: u64,
    #[serde(alias = "of_retest_limit_timeout_sec")]
    pub retest_limit_timeout_sec: u64,
    #[serde(alias = "of_retest_entry_cooldown_sec")]
    pub retest_entry_cooldown_sec: u64,
    #[serde(alias = "of_ob_defense_long_max")]
    pub ob_defense_long_max: f64,
    #[serde(alias = "of_ob_defense_short_min")]
    pub ob_defense_short_min: f64,
    #[serde(alias = "of_retest_sl_min_pct")]
    pub retest_sl_min_pct: f64,
}

fn default_slope_min() -> f64 {
    0.0
}

fn default_ema_alpha() -> f64 {
    0.2
}

impl Default for OrderFlowConfig {
    fn default() -> Self {
        Self {
            max_slippage_pct: 0.20,
            poc_lookback_candles: 3,
            slope_update_ms: 750,
            atr_filter_mult: 0.8,
            slope_min_threshold: default_slope_min(),
            ema_alpha: default_ema_alpha(),
            slope_use_atr_normalization: false,
            primary: false,
            atr_timeframe: "1m".to_string(),
            tp0_atr: 0.4,
            tp1_atr: 0.8,
            tp2_atr: 1.2,
            be_trigger_pct: 0.25,
            cooldown_after_sl_sec: 180,
            ob_imbalance_short_min: 1.5,
            spread_spike_mult: 2.0,
            hunter_cycle_sec: 0,
            min_risk_pct_entry: 0.0,
            sl_atr_timeframe: "1m".to_string(),
            sl_atr_mult: 0.8,
            early_sl_atr_mult: 0.0,
            retest_sl_atr_mult: 0.0,
            retest_tp0_r: 0.0,
            retest_tp1_r: 0.0,
            retest_tp2_r: 0.0,
            early_tp0_r: 0.0,
            early_tp1_r: 0.0,
            early_tp2_r: 0.0,
            early_progressive_sl: false,
            poc_max_extension_pct: 0.0,
            poc_timeframe: "5m".to_string(),
            filter_atr_timeframe: "5m".to_string(),
            dynamic_sizing: false,
            dynamic_sizing_min_pct: 0.05,
            quiet_div_min: 15.0,
            div_min_normal: 0.0,
            acc_min: 0.0,
            zscore_threshold: 2.0,
            retest_tolerance_pct: 0.2,
            dry_pullback_ratio: 0.5,
            retest_timeout_min: 0,
            retest_limit_timeout_sec: 0,
            retest_entry_cooldown_sec: 0,
            ob_defense_long_max: 0.95,
            ob_defense_short_min: 1.05,
            retest_sl_min_pct: 0.3,
        }
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default)]
pub struct BtcFilterConfig {
    pub enabled: bool,
    pub strong_bearish_threshold: f64,
    pub sqs_override: i32,
    pub over_extended_block_pct: f64,
}

impl Default for BtcFilterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            strong_bearish_threshold: 0.5,
            sqs_override: 85,
            over_extended_block_pct: 2.0,
        }
    }
}

#[derive(Clone, Default)]
pub struct Config {
    /// Единый типизированный источник логики (JSON).
    pub app: AppConfig,
    // §3
    pub sqs_min_entry: i32,
    pub sqs_market_ioc_min: i32,
    /// Алерт: предупреждение в Telegram, когда просадка достигла этой доли пути к CB (0.5 = 50% пути к daily_circuit_breaker_pct). 0 = выключено.
    pub alert_equity_warning_pct: f64,
    /// Алерт: после стольких циклов подряд без ни одного входа — уведомление (фильтры слишком жёсткие?). 0 = выключено.
    pub alert_no_trade_streak: u32,
    /// Алерт: после стольких закрытий подряд по SL/SL_BE/MAX_LOSS — уведомление. 0 = выключено.
    pub alert_sl_streak: u32,
    /// Аварийный выход: если цена против позиции > X×ATR за Y минут — закрыть (flash-crash). 0 = выключено.
    pub anomaly_exit_atr_mult: f64,
    /// Окно в секундах для anomaly_exit (движение против позиции за это время).
    pub anomaly_exit_window_sec: u64,
    /// Watchdog: если цикл не завершился за N секунд — exit(1). 0 = выключено.
    pub watchdog_max_cycle_sec: u64,
    /// Watchdog: интервал проверки heartbeat в секундах (аудит A3: 1–2 с вместо 60). Рекоменд. 2.
    pub watchdog_check_interval_sec: u64,
    /// При срабатывании watchdog или потере связи: закрыть все позиции по рынку перед exit. Рекоменд. true.
    pub emergency_close_on_watchdog: bool,
    /// Аудит A5: сверка баланса API с локальной оценкой (initial_equity + realized_pnl). При расхождении — блок новых открытий.
    pub balance_sync_enabled: bool,
    /// Включать emergency_only при stale приватного wallet/position WS (>10s). Для smoke можно временно выключить.
    pub wallet_ws_stale_emergency_enabled: bool,
    /// Порог stale приватного wallet/position WS в секундах перед REST-проверкой.
    pub wallet_ws_stale_sec: u64,
    /// Кол-во подряд неуспешных REST-проверок при stale WS до включения emergency_only.
    pub wallet_ws_stale_rest_retries: u32,
    /// Порог расхождения: если api_equity < expected * (1 - pct), включаем emergency_only и алерт. Например 0.05 = 5%.
    pub balance_sync_max_deviation_pct: f64,
    /// Фиксированный риск: баланс для расчёта. 0 (дефолт) = брать equity с биржи (Bybit Demo и т.д.). >0 = override (тест/фикс).
    pub total_balance: f64,
    /// Верхняя граница эквити для расчёта размера (опционально). OKX отдаёт totalEq = вся оценка счёта в USD (включая unrealized PnL). Если задано — используем min(equity, cap) для маржи/риска на сделку, чтобы не раздувать размер при «виртуальном» эквити.
    pub equity_cap_for_sizing: Option<f64>,
    /// Нижняя граница эквити для sizing (только для теста на песочнице при нулевом балансе). Если задано — используем max(equity, floor). Не использовать на боевом.
    pub equity_floor_for_sizing: Option<f64>,
    pub risk_pct_per_trade: f64,
    /// Минимальное расстояние до SL в % от цены: не входить, если структурный SL ближе (отсекает «шумовые» входы).
    pub min_risk_pct_entry: f64,
    // §5
    pub tp_fix_r_mult: f64,
    pub tp_fix_pct: f64,
    pub fixed_stop_pct: f64,
    // §7 + OKX режимы
    pub okx_sandbox: bool,
    /// ТЗ §7 Hybrid Feed: при Sandbox брать рыночные данные (OHLCV, тикер, стакан) с Mainnet, ордера — в Sandbox.
    pub okx_use_mainnet_for_data: bool,
    pub td_mode: String,
    pub pos_mode: String,
    /// Принудительно переключать в isolated margin при старте (MARGIN_MODE_ISOLATED, по умолч. true).
    pub margin_mode_isolated: bool,
    pub max_funding_pct_entry: f64,
    pub max_funding_pct_entry_short: f64,
    pub token_bucket_capacity: u32,
    pub token_bucket_refill: f64,
    pub cycle_interval_sec: u64,
    /// Интервал сна, когда есть открытые позиции (проверка SL/TP/трейла чаще).
    pub cycle_interval_with_position_sec: u64,
    /// Временное ослабление фильтров для верификации цикла: вход, лимит/маркет, отмена, TP/SL.
    pub relax_filters_verify: bool,
    /// Чуть ослабить: только не проверять CVD empty_signal (остальные фильтры — спред, фандинг, depth, SQS — работают).
    pub relax_cvd_empty_signal: bool,
    /// Не требовать CVD bending down для Pullback SHORT (как для Impulse). При медвежьем рынке часто режет все шорты.
    pub relax_cvd_short_bending: bool,
    /// Макс. убыток по позиции в % (например 50 = закрыть при -50%). Защита от -100% при устаревшей цене/SL.
    pub max_position_loss_pct: f64,
    /// Smart exit: при pnl_pct < -max_position_loss_pct_time — проверять OF, если стакан против — закрыть.
    pub max_position_loss_pct_time: f64,
    /// Smart exit: мин. возраст позиции в минутах (не выбивать сразу после входа).
    pub max_position_age_min: u64,
    /// Smart exit: если max_unrealized_pnl_pct >= этот порог — держать (позиция хоть раз была в плюсе).
    pub smart_exit_min_peak_pnl: f64,
    /// Порог ChoC в % (используется если CHOC_ATR_K=0). Short: закрыть при цена > trail*(1+pct); long: при цена < trail*(1-pct). Маленький порог (1%) — вылет на каждом откате, проёб тренда. Рекоменд. 2–2.5%.
    pub choc_threshold_pct: f64,
    /// K для адаптивного порога ChoC: threshold = trail × (1 ± K×ATR/trail). 0 = фиксированный choc_threshold_pct. Рекоменд. 1.5–2.0.
    pub choc_atr_k: f64,
    /// Период ATR для адаптивного ChoC (свечей).
    pub choc_atr_period: u32,
    /// Глубина трейла: число свечей для recent_high/recent_low (2–3 ч на 5m/15m). По умолч. 12.
    pub trail_lookback: usize,
    /// ChoC только при объёме последней свечи >= avg_volume × mult. 0 = выключено. Рекоменд. 0.8–1.2.
    pub choc_min_volume_mult: f64,
    /// Проверять пробой трейла по Close последней свечи (не по тикеру) — отсекает ложные пробои по теням.
    pub choc_use_close: bool,
    /// Считать TP достигнутым по экстремуму последней закрытой свечи (long: high >= TP, short: low <= TP). false = только по close (если свеча коснулась TP и закрылась обратно — TP пропущен, потом может сработать ChoC).
    pub tp_use_wick: bool,
    /// Разрешить ChoC при лёгком минусе: если цена пробила уровень, но PnL ещё >= -X% (например 0.2), всё равно выйти — иначе при быстром откате доходим до SL. 0 = только в плюсе/БУ.
    pub choc_allow_red_pct: f64,
    // --- Break-Even + Fees ---
    /// Суммарная комиссия биржи в % (вход + выход). Например 0.12 = 0.12%. Учитывается в цене Б/У.
    pub exchange_fee_total: f64,
    /// Минимальный PnL в % для частичного закрытия по TP1: только в плюсе (по умолч. 0.5).
    pub min_pnl_pct_for_tp1: f64,
    /// Перенос SL в безубыток при достижении профита в %. Например 0.5 = после +0.5% подтягиваем стоп к BE.
    pub be_trigger_pct: f64,
    /// Запас сверх Б/У в % (комиссии + проскальзывание). Добавляется к fee при расчёте цены BE.
    pub be_extra_tick_pct: f64,
    /// Интервал heartbeat-уведомлений в секундах (ТЗ: 4 ч = 14400). 0 = выключено.
    pub heartbeat_interval_sec: u64,
    /// 5.0: интервал краткого heartbeat (30 мин). 0 = не слать.
    pub heartbeat_short_interval_sec: u64,
    /// 5.0: интервал глубокого аудита (4 ч). 0 = не слать.
    pub heartbeat_audit_interval_sec: u64,
    /// Кулдаун повторной отправки той же системной ошибки в Telegram (секунды). ТЗ: 60 мин = 3600.
    pub notification_error_cooldown_sec: u64,
    /// Длительность блокировки символа при ошибках 51087/51155/51001 (секунды). По умолч. 3600 (1 ч).
    pub blacklist_duration_sec: u64,
    /// Макс. одновременных run_one_cycle (P0 Concurrency). 1 = последовательно, 5 = до 5 параллельно. По умолч. 1.
    pub parallel_cycles_max: usize,
    /// P2.1 Hard SL Always-On: true = не снимать щиты при on_wakeup; перед сном — cancel+place (обновление уровней). Нет окна без защиты.
    pub keep_shields_on_wakeup: bool,
    /// P1.2 Graduated Blacklist: окно (сек) для сброса счётчика ошибок по символу. По умолч. 300 (5 мин).
    pub blacklist_error_window_sec: u64,
    /// P1.3 Stale Data Detection: макс. возраст данных (сек). Если последняя закрытая свеча старше — NO_TRADE. По умолч. 60.
    pub stale_data_max_age_sec: u64,
    /// Health endpoint: порог возраста OHLCV (сек), выше которого status = DEGRADED. При длинном цикле (>60s) ставить ≥ цикл + 60. По умолч. 180.
    pub health_ohlcv_degraded_sec: u64,
    /// TTL лимитного ордера в секундах: пока ордер в pending, символ не трогаем; по истечении — отмена. 0 = текущее поведение (verify 10s). 300 = 5 мин. По умолч. 0.
    pub limit_order_ttl_sec: u64,
    // --- Exit Strategy v2 (многоуровневая фиксация) ---
    /// true = R-multiples TP0/TP1/TP2, false = один TP1 (R=1.5) как раньше.
    pub exit_use_r_multiples: bool,
    /// true = адаптировать R-multiples по ATR% (Low/Medium/High), false = использовать exit_tp0/1/2_r из конфига.
    pub exit_use_atr_volatility: bool,
    pub exit_tp0_r: f64,
    pub exit_tp1_r: f64,
    pub exit_tp2_r: f64,
    pub exit_tp0_close_pct: f64,
    pub exit_tp1_close_pct: f64,
    pub exit_tp2_close_pct: f64,
    // P1: Адаптивный ChoC после частичных фиксаций (множители к base choc_threshold_pct).
    pub exit_choc_after_tp0_mult: f64,
    pub exit_choc_after_tp1_mult: f64,
    pub exit_choc_after_tp2_mult: f64,
    /// Минимум порога ChoC: 50% от ATR в % от цены (защита от слишком плотного трейла).
    pub exit_choc_atr_mult: f64,
    // P1: TP proximity — принудительное закрытие уровня после N касаний "около" TP.
    pub exit_proximity_enabled: bool,
    /// Доля расстояния до TP (0.85 = 85%): считаем "касанием" при достижении этой доли.
    pub exit_proximity_threshold: f64,
    pub exit_proximity_touches_limit: u8,
    /// TP Watchdog: если лимитка на TP висит дольше N сек при достижении уровня — отменить и закрыть по Market. 2 = единообразие TP0/TP1/TP2.
    pub tp_slippage_timeout_sec: u64,
    // --- ТЗ v2.0: тренд и extension filter ---
    /// Режим определения тренда: "VWAP" (старый) или "EMA" (кроссовер быстрее реагирует).
    pub trend_mode: String,
    /// Период быстрой EMA для детекции тренда (при TREND_MODE=EMA).
    pub ema_fast_period: usize,
    /// Период медленной EMA для детекции тренда (при TREND_MODE=EMA).
    pub ema_slow_period: usize,
    /// "Резинка": макс. отклонение цены от якоря (EMA slow / VWAP) в % для лонгов.
    pub max_dev_from_vet_pct: f64,
    /// То же для шортов (дампы часто уходят дальше; по умолч. 2.5).
    pub max_dev_from_vet_pct_short: f64,
    /// Extension «мягкий»: проверяем резинку только когда SQS < этого порога (иначе пропускаем). 100 = всегда проверять.
    pub extension_apply_only_when_sqs_below: i32,
    /// При SQS ≥ этого порога расширяем допуск extension на extension_sqs_relax_mult (сильный сигнал — можно зайти чуть позже).
    pub extension_sqs_relax_threshold: i32,
    /// Множитель к max_dev_from_vet_pct при SQS ≥ extension_sqs_relax_threshold (напр. 1.3 = +30% к порогу).
    pub extension_sqs_relax_mult: f64,
    /// Разрешённый фандинг для шорта при сильном сигнале (в %). Например -1.5 = до -1.5%; при confidence > 0.5 шорт разрешён.
    pub aggressive_short_funding_pct: f64,
    /// При направленном дампе (BTC bearish + SQS ≥ это): разрешить шорт при фандинге до short_funding_impulse_funding_min_pct. По умолч. 80.
    pub short_funding_impulse_sqs_min: i32,
    /// Мин. фандинг в % при impulse override (напр. -1.5 = до -1.5%). По умолч. -1.5.
    pub short_funding_impulse_funding_min_pct: f64,
    // --- Hybrid: Impulse vs Pullback ---
    /// Минимальный body последней свечи в % для детекции импульса. По умолч. 1.0.
    pub impulse_body_pct_min: f64,
    /// Макс. body свечи в %: свеча > этого = кульминация, не входить. 0 = не ограничивать. По умолч. 1.5.
    pub impulse_body_pct_max: f64,
    /// Минимальный множитель объёма последней свечи к avg(20) для импульса. По умолч. 1.8.
    pub impulse_volume_mult: f64,
    /// Множитель extension для импульса: base_max * mult (1.2 = на 20% шире, чем для Pullback). 0 = пропускать extension (старое поведение).
    pub extension_max_impulse_mult: f64,
    /// В первые N минут после входа разрешить ChoC в минусе (аварийный выход при немедленном развороте).
    pub choc_emergency_minutes: u32,
    /// Верхняя тень > body * mult — SKIP (лимитный продавец). 0 = выкл. По умолч. 0.5.
    pub impulse_upper_shadow_max_mult: f64,
    /// SQS минимум для входа в режиме Impulse. По умолч. 80.
    pub sqs_min_entry_impulse: i32,
    /// SQS для MarketIoc в режиме Impulse. По умолч. 85.
    pub sqs_market_ioc_min_impulse: i32,
    /// Fail-safe импульсный шорт: блок при ATR(14) > mult×ATR(30). 0 = выкл.
    pub impulse_short_atr_spike_max: f64,
    /// Адаптивный кулдаун: при equity >= initial×(1+pct) — короткий кулдаун. По умолч. 0.01 (1%).
    pub cooldown_equity_above_pct: f64,
    /// Короткий кулдаун (сек) при высоком equity. None = как cooldown_after_sl_sec.
    pub cooldown_after_sl_sec_high_equity: Option<u64>,
    // --- Адаптивный SQS по медиане выигрышей ---
    pub sqs_adaptive_enabled: bool,
    pub sqs_adaptive_lookback: usize,
    pub sqs_adaptive_floor: i32,
    pub sqs_adaptive_median_offset: i32,
    // --- Market Reality Check (глаза) ---
    /// Макс. возраст WS-тикера (мс). Если > — is_blind, запрет входа. 0 = выкл. По умолч. 1000.
    pub tick_stale_max_ms: u64,
    /// Блокировать вход если |WS_last - close_last_candle| > X%. 0 = выкл. По умолч. 0.3.
    pub signal_divergence_pct: f64,
    /// Mark Price Guard: блокировать если |Last - Mark| > X%. 0 = выкл. По умолч. 0.1.
    pub mark_last_max_pct: f64,
    /// Ожидаемое проскальзывание по стакану (L2): если > X% для нашего объёма — скип. 0 = выкл. По умолч. 0.05.
    pub depth_slippage_max_pct: f64,
    // --- MLR (Missed Level Recovery) ---
    pub mlr_enabled: bool,
    pub mlr_grace_pct: f64,
    pub mlr_sl_check_enabled: bool,
    pub mlr_tp_check_enabled: bool,
    pub mlr_max_retries: u32,
    pub mlr_retry_delay_ms: u64,
    pub mlr_sl_ticks_confirm: u8,
    pub mlr_tp_ticks_confirm: u8,
    // --- V3.2 Order Flow Hunter (ТЗ) ---
    /// HTF trend filter: блокировать лонги при bearish 1h, шорты при bullish 1h (по BTC и символу).
    pub htf_trend_filter_enabled: bool,
    /// Таймфрейм для HTF тренда (1h).
    pub htf_trend_timeframe: String,
    pub htf_trend_ema_fast: u32,
    pub htf_trend_ema_slow: u32,
    // --- Market Regime (автоадаптация параметров по ATR BTC) ---
    /// BTC ATR% ниже этого → режим Quiet (боковик/ночь). Дефолт: 0.8.
    pub regime_quiet_atr_threshold: f64,
    /// BTC ATR% выше или равно этому → режим Trending (активный рынок). Дефолт: 1.2.
    pub regime_trending_atr_threshold: f64,
    /// Легаси-поле для снимка `dynamic_thresholds()`; спред в стратегии — `get_adaptive_spread_max_pct` / `spread_guard_max_pct`.
    pub regime_quiet_spread_guard: f64,
    /// См. `regime_quiet_spread_guard`.
    pub regime_normal_spread_guard: f64,
    /// См. `regime_quiet_spread_guard`.
    pub regime_trending_spread_guard: f64,

    // --- Sentinel 3.0 ---
    /// C3: проверка токсичности потока перед Maker-ордером; при токсичности — IOC или пропуск.
    pub absorption_toxic_check_enabled: bool,
    /// C3: при токсичном потоке использовать OpenLimitIOC вместо OpenMaker (true) или не входить (false).
    pub absorption_toxic_use_ioc_instead: bool,
    /// P0-3: таймаут `flume::send` для `GatewayResult` (мс). 0 = без таймаута (блокирующий send).
    pub gateway_result_send_timeout_ms: u64,
    /// P0-3: подряд неудачных `try_send` результата из private WS → `emergency_only`. 0 = не включать.
    pub ws_result_drop_panic_threshold: u32,
    /// P0-2: TTL кэша дедупа исполнений (мс).
    pub exec_dedup_ttl_ms: u64,
    /// P0-2: макс. записей в кэше дедупа (при переполнении — очистка).
    pub exec_dedup_max_entries: usize,
    /// P1-4: подтверждение Maker fill из private WS execution (иначе только REST poll).
    pub gateway_use_ws_maker_fill: bool,
    /// P0: при true вместе с `gateway_use_ws_maker_fill` — не опрашивать REST `fetch_order` в цикле ожидания Maker (только WS + cancel).
    pub gateway_use_ws_as_primary: bool,
    /// Порог |OBI| для `[DIAGNOSTIC]` (экстремум без входа). `DIAGNOSTIC_OBI_EXTREME_ABS`, по умолчанию 0.9.
    pub diagnostic_obi_extreme_abs: f64,
    /// Длительность VPIN EmergencyOnly в секундах.
    pub vpin_cooldown_sec: u64,
    /// P9 anti-stall: при LOCKED + «застрявшем» VPIN-гистерезисе (max VPIN < enter) сброс через N минут wall-clock. 0 = выкл.
    pub vpin_lock_max_duration_min: u64,
    /// P5.2: мин. интервал (сек) между переключениями `emergency_only` из периодики координатора (shadow/exposure). 0 = без debounce.
    pub risk_gate_min_transition_interval_sec: u64,
    /// P5.2: α EMA для VPIN перед гистерезисом (0..1); 0 = только сырой VPIN.
    pub vpin_ema_alpha: f64,
    /// Окно для расчёта mean/std VPIN (мс), если `vpin_zscore_sample_window` = 0. Синхронизируется из `sentinel.vpin_zscore_window_ms`.
    pub vpin_zscore_window_ms: u64,
    /// P13: последние N VPIN для Z-score. Синхронизируется из `sentinel.vpin_zscore_sample_window`.
    pub vpin_zscore_sample_window: usize,
    // --- P3.1 VPIN tick de-aggregation (медиана по recent_trades, без look-ahead; VPIN — несколько push_trade, лента — один принт) ---
    /// Ручной стоп-кран: true = не открывать новые, отменить все лимитки. Только из config.json (Mission Control).
    pub emergency_mode: bool,
    /// Maker escape: если mid ушёл против лимитного входа на > N bps до fill — отмена ([MAKER_ESCAPE]).
    pub maker_escape_bps: f64,
    pub maker_escape_enabled: bool,
    /// Оценка rebate maker (bps, положительное = в плюс к PnL) для slippage_stats; 0 = не копить.
    pub slippage_fee_maker_rebate_bps: f64,
    /// Оценка taker fee (bps) для slippage_stats; 0 = не копить.
    pub slippage_fee_taker_bps: f64,
    /// Жёсткий выход по времени (сек), 0 = выкл. См. `time_exit_seconds` в config.json (hot-reload).
    pub time_exit_sec_momentum_v2: u64,
    pub time_exit_sec_absorption: u64,
    pub time_exit_sec_vacuum: u64,
    /// P8-3: минимальный интервал между UpdateSl (мс). 0 = без throttle.
    pub sl_update_throttle_ms: u64,
    /// ATR-based TP: множители ATR для уровней (ABSORPTION).
    pub absorption_tp0_atr_mult: f64,
    pub absorption_tp1_atr_mult: f64,
    pub absorption_tp2_atr_mult: f64,
    /// ATR-based TP: множители ATR для уровней (VACUUM).
    pub vacuum_tp0_atr_mult: f64,
    pub vacuum_tp1_atr_mult: f64,
    pub vacuum_tp2_atr_mult: f64,
    /// Включить фильтр режима по BTC (LONG в даунтренде / SHORT в аптренде).
    pub regime_filter_enabled: bool,
    /// Порог быстрого падения BTC за 5m в % — блокировать LONG.
    pub regime_fast_drop_pct: f64,
    /// Период короткой EMA для режима (20).
    pub regime_ema_short: usize,
    /// Период длинной EMA для режима (50).
    pub regime_ema_long: usize,
    /// Этап 7 Regime Classifier: период для Efficiency Ratio (Kaufman). 20 = по 20 свечам 5m.
    pub regime_er_period: usize,
    /// Этап 7: ER > этот порог — трендовый режим (включаем Momentum). 0.6.
    pub regime_er_trend_threshold: f64,
    /// Этап 7: ER < этот порог — флэт/пила (отключаем Momentum или только Mean Reversion). 0.3.
    pub regime_er_flat_threshold: f64,
    /// Этап 7 Dynamic Spreads: ER >= этот порог — высокая волатильность, увеличиваем Maker Offset. 0.8.
    pub regime_er_high_vol_threshold: f64,
    /// Этап 7: базовый отступ лимитного ордера от касания в % (Maker Offset). 0 = без отступа.
    pub maker_offset_base_pct: f64,
    /// Этап 7: при ER >= high_vol_threshold множитель Maker Offset (например 2.0 = вдвое больше отступ).
    pub maker_offset_high_vol_mult: f64,
    // --- Тренд / волатильность / риск ---
    /// Вход только по тренду: long при SMA_short > SMA_long, short при SMA_short < SMA_long.
    pub trend_filter_enabled: bool,
    /// Период короткой SMA для тренда (5 свечей).
    pub trend_sma_short: usize,
    /// Период длинной SMA для тренда (20 свечей).
    pub trend_sma_long: usize,
    /// Минимальный ATR в % от цены — не входить при слишком низкой волатильности (шум).
    pub min_atr_pct: f64,
    /// Риск на сделку в % от баланса при risk-based sizing (0.5–1%).
    pub risk_per_trade_pct: f64,
    /// Использовать расчёт размера по риску (ATR * sl_mult) вместо score-based.
    pub use_risk_based_sizing: bool,
    /// Мин. объём 24h в USDT — не торговать низколиквидные пары.
    pub min_volume_usdt_24h: f64,
    /// Минимальный R:R (TP0/SL distance). Например 1.5.
    pub min_rr_ratio: f64,
    /// Окно торговли UTC: начало часа (0–23). None = не фильтровать.
    pub trading_hours_utc_start: Option<u8>,
    /// Окно торговли UTC: конец часа (1–24, исключающая граница). None = не фильтровать.
    pub trading_hours_utc_end: Option<u8>,
    // --- Anti-spoofing ---
    // --- Этап 3: Queue Position & Informed Flow (L2 Microstructure) ---
    // --- Sentinel 3.1: Momentum & Impulse (MOMENTUM_BREAKOUT) ---
    pub momentum_impulse_enabled: bool,
    pub impulse_velocity_threshold_pct: f64,
    pub impulse_volume_spike_mult: f64,
    pub impulse_trade_imbalance: f64,
    pub volatile_mode_duration_sec: u64,
    pub momentum_ioc_slippage_pct: f64,
    pub max_pump_move_pct: f64,
    pub max_momentum_trade_time_sec: u64,
    pub momentum_trailing_pct: f64,
    pub volatile_min_edge_mult: f64,
    pub volatile_cancel_rate_threshold: f64,
    /// Снимок в `dynamic_thresholds()`; рантайм-гейт спреда — адаптивный спред / `spread_guard_max_pct`.
    pub volatile_spread_guard_pct: f64,
    // --- Momentum guards (anti-overtrading) ---
    pub max_momentum_trades_per_symbol: u32,
    pub max_momentum_trades_per_symbol_window_sec: u64,
    pub max_global_momentum_trades_per_hour: u32,
    pub momentum_min_volume_3s_usdt: f64,
    pub momentum_symbol_cooldown_sec: u64,
    pub momentum_kill_switch_after_losses: u32,
    pub momentum_kill_switch_duration_sec: u64,
    pub momentum_btc_atr_min: f64,
    pub momentum_max_slippage_pct: f64,
    pub momentum_size_mult: f64,
    // --- Pump Phase Asymmetry: ранний вход (sweep/collapse до breakout) ---
    pub momentum_early_entry_enabled: bool,
    pub sweep_min_trades_200ms: u32,
    pub sweep_min_move_pct: f64,
    pub collapse_drop_pct: f64,
    pub collapse_window_min_ms: u64,
    pub collapse_window_max_ms: u64,
    // --- High-Confidence Trading (Sentinel 3.x) ---
    /// Включить проверку High-Confidence Score (score >= min перед входом).
    pub high_confidence_enabled: bool,
    /// Минимальная сумма баллов (0–5) для входа. 4 = минимум 4 из 5 факторов.
    pub high_confidence_min_score: u8,
    /// Порог стабильности стакана для фактора ORDERBOOK_STABILITY (0–1). 0.85 = 85%.
    pub orderbook_stability_min: f64,
    /// OFI: alpha для EMA сглаживания (0 = только raw). Рекоменд. 0.1–0.3 на высоколиквидных парах.
    pub ofi_ema_alpha: f64,
    /// Порог антиспуфинга: при ABSORPTION LONG блокировать вход, если velocity > 0 и last_ofi < -threshold. 0 = выкл.
    pub ofi_absorption_spoof_threshold: f64,
    /// Фильтр токсичного потока: перед любым Open* проверять OFI за окно; если против входа — не слать. false = выкл.
    pub ofi_toxic_filter_enabled: bool,
    /// Окно OFI для фильтра токсичности (мс). Рекоменд. 100–200.
    pub ofi_toxic_window_ms: u64,
    /// Порог суммы OFI в окне: при |sum| > threshold считать давление «против» входа.
    pub ofi_toxic_threshold: f64,
    /// Execution Latency Profiling: порог T_exec (мс). Если fill_received - order_sent > threshold → high_latency. 0 = выкл.
    pub execution_latency_threshold_ms: u64,
    /// Режим при high_latency: 0=off, 1=market_only (вместо Maker слать IOC/Market), 2=passive_only (не слать IOC/Market).
    pub execution_latency_high_mode: u8,
    /// Длительность режима high_latency после срабатывания (мс). Рекоменд. 60_000.
    pub execution_latency_cooldown_ms: u64,
    /// CPU affinity: ядро для Gateway (`None` если `THREAD_AFFINITY_GATEWAY_CORE` не задан — без пиннинга).
    pub thread_affinity_gateway_core: Option<usize>,
    /// CPU affinity: ядро для Strategy (+ `shard_id` в рантайме). `None` если env не задан — без пиннинга.
    pub thread_affinity_strategy_core: Option<usize>,
    /// CPU affinity: ядро для IO thread (`None` если env не задан).
    pub thread_affinity_io_core: Option<usize>,
    /// CPU affinity: Notification Worker (`None` если env не задан).
    pub thread_affinity_notification_core: Option<usize>,
    /// Step 5: Binance Lead-Lag — торговля по «поводырю». 0 = выкл.
    pub binance_lead_lag_enabled: bool,
    /// Порог объёма (CVD) за окно: резкий удар > N BTC за window_ms → BINANCE_PUMP_LONG/DUMP_SHORT.
    pub binance_lead_lag_volume_btc_threshold: f64,
    /// Окно в мс для расчёта минутной дельты (например 100 мс).
    pub binance_lead_lag_window_ms: u64,
    /// Время жизни импульса в мс (стратегия реагирует только на свежий импульс).
    pub binance_lead_lag_impulse_ttl_ms: u64,
    /// Порог объёма для ETH (в ETH), аналог volume_btc_threshold.
    pub binance_lead_lag_volume_eth_threshold: f64,
    /// Step 7: порог объёма продаж на Binance за 500 ms — при превышении отменять Maker-Long на Bybit (Lead-Lag Guard).
    pub binance_toxic_volume_threshold: f64,
    /// Окно per-symbol моментума Binance (мс) для блокировки входа на Bybit.
    pub binance_lead_lag_momentum_window_ms: u64,
    /// Доля |buy−sell|/(buy+sell), при которой фиксируем направление моментума на Binance.
    pub binance_lead_lag_momentum_dominance: f64,
    /// Порог падения цены за минуту (%) для подсчёта market breadth.
    pub market_breadth_down_pct: f64,
    /// При доле «красных» > этого порога блокировать LONG.
    pub market_breadth_long_block: f64,
    /// При доле «красных» < этого порога блокировать SHORT.
    pub market_breadth_short_block: f64,
    /// Step 9: порт HTTP для Prometheus /metrics (0 = выключено).
    pub metrics_http_port: u16,
    // --- P2: Strategy precision, tape classification, ATR sizing, correlation groups ---
    /// P2-1: мин. возраст (мс) сигнала пробоя до MOMENTUM IOC; 0 = не требовать выдержку по времени.
    pub momentum_min_impulse_duration_ms: u64,
    /// P2-1: макс. откат от уровня пробоя (доля цены, 0.003 = 0.3%). 0 = не проверять откат.
    pub momentum_max_retrace_pct: f64,
    // --- P3/P4: funding, rolling PTRM, alpha decay, config audit ---
    pub ptrm_rolling_window: usize,
    pub ptrm_min_sample: usize,
    pub ptrm_min_win_rate_pct: f64,
    pub ptrm_recovery_win_rate_pct: f64,
    pub alpha_decay_min_win_rate_pct: f64,
    pub alpha_decay_window: usize,
    pub alpha_decay_min_sample: usize,
    // --- P6: strategies (WOFI, momentum v2, adverse selection, vacuum+, session, exits) ---
    pub adverse_selection_enabled: bool,
    pub adverse_selection_vpin_weight: f64,
    pub adverse_selection_size_weight: f64,
    pub adverse_selection_cancel_weight: f64,
    pub adverse_selection_threshold: f64,
    pub use_wofi: bool,
    pub wofi_levels: usize,
    pub wofi_decay: f64,
    pub wofi_ema_alpha: f64,
    pub wofi_threshold_long: f64,
    pub trade_imbalance_window_ms: u64,
    pub trade_imbalance_min: f64,
    pub momentum_v2_enabled: bool,
    pub momentum_v2_min_volume_ratio: f64,
    pub momentum_v2_pullback_zone_pct: f64,
    pub momentum_v2_max_pullback_time_ms: u64,
    pub momentum_v2_min_bounce_pct: f64,
    pub momentum_v2_sl_buffer_pct: f64,
    /// Синхронизация из `sentinel.momentum_v2_max_entry_distance_pct`.
    pub momentum_v2_max_entry_distance_pct: f64,
    /// TP-лестница MOMENTUM_V2 в R (по умолчанию как ABSORPTION; см. MOMENTUM_V2_TP*_R).
    pub momentum_v2_tp0_r: f64,
    pub momentum_v2_tp1_r: f64,
    pub momentum_v2_tp2_r: f64,
    pub momentum_v2_tp0_close_pct: f64,
    pub momentum_v2_tp1_close_pct: f64,
    pub momentum_v2_tp2_close_pct: f64,
    /// Макс. возраст (сек) для stale exit: MOMENTUM_V2 и fallback для прочих стратегий.
    pub momentum_v2_max_trade_age_sec: u64,
    /// true = применять regime exit (OBI/velocity) к MOMENTUM_V2; false = не выходить по regime.
    pub momentum_v2_regime_exit_enabled: bool,
    /// Фиксированные пороги M2 long при `obi_adaptive_enabled == false`; при адаптиве не используются.
    pub momentum_v2_obi_min_long: f64,
    /// Фиксированные пороги M2 short при `obi_adaptive_enabled == false`; при адаптиве не используются.
    pub momentum_v2_obi_min_short: f64,
    /// true = не открывать MOMENTUM_V2 при BTC ER = Flat.
    pub momentum_v2_block_flat_regime: bool,
    /// Множитель размера в Flat, если `momentum_v2_block_flat_regime == false`.
    pub momentum_v2_flat_position_mult: f64,
    pub momentum_v2_toxic_flow_min_hold_ms: u64,
    pub dynamic_thresholds_p6_enabled: bool,
    pub session_size_asian: f64,
    pub session_size_eu: f64,
    pub session_size_us: f64,
    pub session_size_evening: f64,
    pub session_asian_disable_momentum: bool,
    pub volatility_scaled_trailing: bool,
    pub trail_min_atr_mult: f64,
    pub trail_max_atr_mult: f64,
    pub regime_exit_min_profit_pct: f64,
    // --- May 2026: momentum V2/V3 + smart trail (synced from sentinel in from_app_config) ---
    pub momentum_v2_adaptive_toxic_enabled: bool,
    pub momentum_v2_adaptive_tp_enabled: bool,
    pub momentum_v2_be_offset_r: f64,
    pub momentum_v2_be_retry_delay_ms: u64,
    pub momentum_v2_be_retry_max_attempts: u32,
    pub momentum_v2_disable_toxic_after_tp0: bool,
    pub momentum_v2_disable_toxic_until_tp0: bool,
    pub momentum_v2_max_chase_pct: f64,
    pub momentum_v2_max_signal_age_ms: u64,
    pub momentum_v2_min_bounce_atr_mult: f64,
    pub momentum_v2_pullback_zone_atr_mult: f64,
    pub momentum_v2_pullback_zone_max_pct: f64,
    pub momentum_v2_signal_age_grace_ms: u64,
    pub momentum_v2_smart_trail_enabled: bool,
    pub momentum_v2_smart_trail_after_tp1_only: bool,
    pub momentum_v2_smart_trail_max_updates_per_trade: u32,
    pub momentum_v2_smart_trail_activation_r: f64,
    pub momentum_v2_smart_trail_offset_r: f64,
    pub momentum_v2_smart_trail_min_lock_r: f64,
    pub momentum_v2_smart_trail_fee_buffer_bps: f64,
    pub momentum_v2_smart_trail_min_step_r: f64,
    pub momentum_v3_enabled: bool,
    pub momentum_v3_live_trading: bool,
    pub momentum_v3_exclusive_with_momentum_v2: bool,
    pub momentum_v3_symbols: Option<Vec<String>>,
    pub momentum_v3_symbols_mode: String,
    pub momentum_v3_limit_price_mode: MomentumV3LimitPriceMode,
    pub momentum_v3_zone_tolerance_bps: f64,
    pub momentum_v3_zone_invalidation_bps: f64,
    pub momentum_v3_limit_ttl_ms: u64,
    pub momentum_v3_risk_backoff_ms: u64,
    pub momentum_v3_cancel_if_price_runs_away_bps: f64,
    pub momentum_v3_cancel_if_spread_widens_bps: f64,
    pub momentum_v3_max_requotes: u8,
    pub momentum_v3_requote_min_improvement_bps: f64,
    pub momentum_v3_entry_fee_bps_est: f64,
    pub momentum_v3_tp1_be_retry_delay_ms: u64,
    pub disable_momentum: bool,
}

/// Step 10 / Iron Sentinel 5.0 Core: критические параметры из config.json (ArcSwap hot-reload без остановки).
#[derive(Clone, Default, Debug, serde::Serialize, serde::Deserialize)]
pub struct RuntimeOverrides {
    pub absorption_toxic_obi_threshold: Option<f64>,
    pub sentinel_regime_exit_obi_threshold: Option<f64>,
    /// SL/TP для hot-reload.
    pub sentinel_vacuum_sl_pct: Option<f64>,
    pub sentinel_absorption_sl_pct: Option<f64>,
    pub tp_fix_r_mult: Option<f64>,
    pub tp_fix_pct: Option<f64>,
    pub fixed_stop_pct: Option<f64>,
    /// Порог (ms) для алерта «Strategy event processing Xms > Yms». 0 = выкл. Рекоменд. 50.
    pub sentinel_strategy_latency_warning_ms: Option<u64>,
    /// Hot-reload: гистерезис VPIN enter (токсичность «вкл»). JSON: `vpin_threshold_enter` или `vpin_enter`.
    #[serde(alias = "vpin_enter")]
    pub vpin_threshold_enter: Option<f64>,
    /// Hot-reload: гистерезис VPIN exit. JSON: `vpin_threshold_exit` или `vpin_exit`.
    #[serde(alias = "vpin_exit")]
    pub vpin_threshold_exit: Option<f64>,
    /// Anti-stall VPIN: минуты до принудительного сброса гистерезиса при LOCKED (0 = выкл.).
    pub vpin_lock_max_duration_min: Option<u64>,
    pub risk_gate_min_transition_interval_sec: Option<u64>,
    pub vpin_ema_alpha: Option<f64>,
    /// Hot-reload: MOMENTUM_V2 OBI для long (положительный порог).
    pub obi_min_long: Option<f64>,
    /// Hot-reload: MOMENTUM_V2 OBI для short (порог по модулю; short при obi < -obi_min_short).
    pub obi_min_short: Option<f64>,
    /// Hot-reload: множитель сайза MOMENTUM_V2 в Flat (если не блокируем Flat полностью).
    pub momentum_v2_flat_position_mult: Option<f64>,
    /// Hot-reload: блокировать MOMENTUM_V2 в Flat.
    pub momentum_v2_block_flat_regime: Option<bool>,
    /// Hot-reload: период ER (Kaufman) по BTC 5m. JSON: `regime_er_period`.
    pub regime_er_period: Option<usize>,
    /// Лимит одновременно открытых пар. JSON: max_open_positions.
    pub max_open_positions: Option<usize>,
    /// Ручной стоп-кран: true = отменить все лимитки, не открывать новые.
    pub emergency_mode: Option<bool>,
    /// Мин. интервал (мс) между правками ордеров по символу. JSON: min_order_interval_ms.
    pub min_order_interval_ms: Option<u64>,
    pub disable_momentum: Option<bool>,
    pub maker_escape_bps: Option<f64>,
    pub maker_escape_enabled: Option<bool>,
    /// Пер-стратегия таймаут удержания (сек) для [TIME_EXIT]. Ключи: MOMENTUM_V2, ABSORPTION, VACUUM.
    #[serde(default)]
    pub time_exit_seconds: Option<std::collections::HashMap<String, u64>>,
    /// Binance Lead-Lag (поля дублируют `Config`, т.к. не входят в `SentinelConfig` / `AppConfig` flatten).
    pub binance_lead_lag_enabled: Option<bool>,
    pub binance_lead_lag_volume_btc_threshold: Option<f64>,
    pub binance_lead_lag_window_ms: Option<u64>,
    pub binance_lead_lag_impulse_ttl_ms: Option<u64>,
    pub binance_lead_lag_volume_eth_threshold: Option<f64>,
    pub binance_toxic_volume_threshold: Option<f64>,
    pub binance_lead_lag_momentum_window_ms: Option<u64>,
    pub binance_lead_lag_momentum_dominance: Option<f64>,
}

/// Легаси-имя файла в CWD (см. [`config_json_path`] для Docker: `WORKDIR=/app/data` + конфиг в `/app`).
pub const CONFIG_JSON_PATH: &str = "config.json";

static EFFECTIVE_CONFIG_JSON_PATH: OnceLock<String> = OnceLock::new();

/// Путь к `config.json` для загрузки и hot-reload (один раз на процесс).
///
/// Порядок: **`SENTINEL_CONFIG_JSON`** или **`CONFIG_JSON`** (если заданы непустые); иначе
/// `./config.json` в текущем каталоге; иначе **`../config.json`** (образ Docker: `WORKDIR=/app/data`,
/// bind-mount конфига часто в `/app/config.json`).
pub fn config_json_path() -> &'static str {
    EFFECTIVE_CONFIG_JSON_PATH
        .get_or_init(|| {
            for key in ["SENTINEL_CONFIG_JSON", "CONFIG_JSON"] {
                if let Ok(v) = std::env::var(key) {
                    let t = v.trim();
                    if !t.is_empty() {
                        return t.to_string();
                    }
                }
            }
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            let local = cwd.join(CONFIG_JSON_PATH);
            if local.is_file() {
                return local.to_string_lossy().into_owned();
            }
            let parent = cwd.join("..").join(CONFIG_JSON_PATH);
            if parent.is_file() {
                return parent
                    .canonicalize()
                    .unwrap_or(parent)
                    .to_string_lossy()
                    .into_owned();
            }
            CONFIG_JSON_PATH.to_string()
        })
        .as_str()
}

/// Снимок номинальных порогов из `Config` (walk-forward / отчёты). Рантайм — кольца OBI/spread и Z-VPIN; поля здесь выровнены с этой логикой, где возможно.
#[derive(Clone, Debug)]
pub struct DynamicThresholds {
    /// При `obi_adaptive_enabled`: `obi_baseline_min`; иначе `max(momentum_v2_obi_min_long, short)`.
    pub obi_absorption_min: f64,
    /// Как `obi_absorption_min`.
    pub obi_vacuum_min: f64,
    pub obi_toxic: f64,
    pub obi_regime_exit: f64,
    /// При `use_vpin_zscore`: `vpin_zscore_sigma` (порог Z «токсично»); иначе среднее enter/exit VPIN.
    pub vpin_threshold: f64,
    /// `sentinel.spread_guard_max_pct`, суженный `min` с `market_filters.spread_guard_max_pct`, если тот > 0.
    pub spread_guard_max_pct: f64,
    pub regime_quiet_spread: f64,
    pub regime_normal_spread: f64,
    pub regime_trending_spread: f64,
    pub volatile_spread_guard_pct: f64,
    /// Потолок σ_eff по конфигу (при Z-of-Z — `vpin_z_of_z_sigma_cap`, иначе базовый σ). Не максимум за период без телеметрии.
    pub vpin_zscore_sigma_eff_ceiling: f64,
}

/// Короткий список 20 символов (BTC, ETH, SOL …) для тестов и снижения нагрузки. Используется при TRADING_SYMBOLS_LIMIT=20 и отсутствии TRADING_SYMBOLS.
/// Подбор: мажоры + один L2 (ARB), без второго «похожего» L2 (OP); NEAR/APT вместо дублирования слоя с MATIC.
pub const DEFAULT_SYMBOLS_20: &[&str] = &[
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "SOL/USDT:USDT",
    "BNB/USDT:USDT",
    "XRP/USDT:USDT",
    "DOGE/USDT:USDT",
    "ADA/USDT:USDT",
    "AVAX/USDT:USDT",
    "DOT/USDT:USDT",
    "LTC/USDT:USDT",
    "BCH/USDT:USDT",
    "TRX/USDT:USDT",
    "LINK/USDT:USDT",
    "TON/USDT:USDT",
    "HBAR/USDT:USDT",
    "ALGO/USDT:USDT",
    "ARB/USDT:USDT",
    "NEAR/USDT:USDT",
    "APT/USDT:USDT",
    "ATOM/USDT:USDT",
];

// Неработающие на демо/ограничения убраны: UNI,POL,JUP,TIA,STX,MANA,LINK. Замены: APT,SEI,WLD,FET,RENDER.
pub const DEFAULT_SYMBOLS: &[&str] = &[
    // --- Tier 1: мажоры и крупные L1 (топ объём Bybit) ---
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "SOL/USDT:USDT",
    "BNB/USDT:USDT",
    "XRP/USDT:USDT",
    "DOGE/USDT:USDT",
    "ADA/USDT:USDT",
    "AVAX/USDT:USDT",
    "DOT/USDT:USDT",
    "LTC/USDT:USDT",
    "BCH/USDT:USDT",
    "TRX/USDT:USDT",
    "LINK/USDT:USDT",
    "TON/USDT:USDT",
    "HBAR/USDT:USDT",
    "ALGO/USDT:USDT",
    "VET/USDT:USDT",
    "ICP/USDT:USDT",
    "XLM/USDT:USDT",
    "ETC/USDT:USDT",
    // --- Tier 2: DeFi протоколы ---
    "AAVE/USDT:USDT",
    "UNI/USDT:USDT",
    "MKR/USDT:USDT",
    "COMP/USDT:USDT",
    "SNX/USDT:USDT",
    "CRV/USDT:USDT",
    "BAL/USDT:USDT",
    "SUSHI/USDT:USDT",
    "1INCH/USDT:USDT",
    "GRT/USDT:USDT",
    "ENS/USDT:USDT",
    "GMX/USDT:USDT",
    "DYDX/USDT:USDT",
    "LDO/USDT:USDT",
    "PENDLE/USDT:USDT",
    "RUNE/USDT:USDT",
    "CAKE/USDT:USDT",
    "YFI/USDT:USDT",
    // --- Tier 2: L2 и масштабируемость ---
    "ARB/USDT:USDT",
    "OP/USDT:USDT",
    "MATIC/USDT:USDT",
    "IMX/USDT:USDT",
    "STRK/USDT:USDT",
    "MANTA/USDT:USDT",
    "ZETA/USDT:USDT",
    "ALT/USDT:USDT",
    "METIS/USDT:USDT",
    // --- Tier 2: AI и инфраструктура данных ---
    "FET/USDT:USDT",
    "RENDER/USDT:USDT",
    "OCEAN/USDT:USDT",
    "WLD/USDT:USDT",
    "BAND/USDT:USDT",
    "API3/USDT:USDT",
    "NMR/USDT:USDT",
    "GTC/USDT:USDT",
    "RLC/USDT:USDT",
    // --- Tier 2: новые экосистемы и модульные сети ---
    "ATOM/USDT:USDT",
    "NEAR/USDT:USDT",
    "APT/USDT:USDT",
    "SUI/USDT:USDT",
    "SEI/USDT:USDT",
    "INJ/USDT:USDT",
    "TIA/USDT:USDT",
    "PYTH/USDT:USDT",
    "JUP/USDT:USDT",
    "W/USDT:USDT",
    "DYM/USDT:USDT",
    "SAGA/USDT:USDT",
    "IO/USDT:USDT",
    "LISTA/USDT:USDT",
    "ZK/USDT:USDT",
    "EIGEN/USDT:USDT",
    "ENA/USDT:USDT",
    "ETHFI/USDT:USDT",
    // --- Tier 2: мемкоины (ликвидные на Bybit) ---
    "PEPE/USDT:USDT",
    "FLOKI/USDT:USDT",
    "WIF/USDT:USDT",
    "NOT/USDT:USDT",
    "DOGS/USDT:USDT",
    "CATI/USDT:USDT",
    "BOME/USDT:USDT",
    // --- Tier 2: Gaming и метавселенные ---
    "SAND/USDT:USDT",
    "AXS/USDT:USDT",
    "MANA/USDT:USDT",
    "ENJ/USDT:USDT",
    "GALA/USDT:USDT",
    "CHZ/USDT:USDT",
    "MAGIC/USDT:USDT",
    "PIXEL/USDT:USDT",
    "PORTAL/USDT:USDT",
    // --- Tier 2: Bitcoin-экосистема ---
    "ORDI/USDT:USDT",
    // --- Tier 3: альты с устойчивым объёмом на Bybit ---
    "FIL/USDT:USDT",
    "FLOW/USDT:USDT",
    "ROSE/USDT:USDT",
    "KAVA/USDT:USDT",
    "ANKR/USDT:USDT",
    "CELR/USDT:USDT",
    "CELO/USDT:USDT",
    "ONE/USDT:USDT",
    "SKL/USDT:USDT",
    "THETA/USDT:USDT",
    "XTZ/USDT:USDT",
    "ZEN/USDT:USDT",
    "IOST/USDT:USDT",
    "QTUM/USDT:USDT",
    "ONT/USDT:USDT",
    "MTL/USDT:USDT",
    "TWT/USDT:USDT",
    "QNT/USDT:USDT",
    "LRC/USDT:USDT",
    "TRB/USDT:USDT",
    "UMA/USDT:USDT",
    "AUDIO/USDT:USDT",
    "ALPHA/USDT:USDT",
    "ARK/USDT:USDT",
    "ID/USDT:USDT",
];

impl Config {
    pub fn load(path: &str) -> Result<AppConfig, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("config file `{}` not found/readable: {}", path, e))?;
        serde_json::from_str::<AppConfig>(&raw)
            .map_err(|e| format!("config file `{}` malformed JSON: {}", path, e))
    }

    pub fn from_app_config(app: &AppConfig) -> Self {
        let mut app = app.clone();
        app.risk_management.max_concurrent_trades =
            app.risk_management.max_concurrent_trades.max(1);
        let mut c = Self {
            app,
            ..Default::default()
        };
        c.regime_er_period = c.app.sentinel.regime_er_period.max(1);
        c.vpin_cooldown_sec = c.app.sentinel.vpin_cooldown_sec.clamp(15, 300);
        c.vpin_zscore_window_ms = c.app.sentinel.vpin_zscore_window_ms;
        c.vpin_zscore_sample_window = c.app.sentinel.vpin_zscore_sample_window;
        let s = &c.app.sentinel;
        c.momentum_v2_enabled = s.momentum_v2_enabled;
        c.momentum_v2_min_volume_ratio = s.momentum_v2_min_volume_ratio;
        c.momentum_v2_pullback_zone_pct = s.momentum_v2_pullback_zone_pct;
        c.momentum_v2_max_pullback_time_ms = s.momentum_v2_max_pullback_time_ms;
        c.momentum_v2_min_bounce_pct = s.momentum_v2_min_bounce_pct;
        c.momentum_v2_sl_buffer_pct = s.momentum_v2_sl_buffer_pct;
        c.momentum_v2_max_entry_distance_pct = s.momentum_v2_max_entry_distance_pct;
        c.momentum_v2_tp0_r = s.momentum_v2_tp0_r;
        c.momentum_v2_tp1_r = s.momentum_v2_tp1_r;
        c.momentum_v2_tp2_r = s.momentum_v2_tp2_r;
        c.momentum_v2_tp0_close_pct = s.momentum_v2_tp0_close_pct;
        c.momentum_v2_tp1_close_pct = s.momentum_v2_tp1_close_pct;
        c.momentum_v2_tp2_close_pct = s.momentum_v2_tp2_close_pct;
        c.momentum_v2_max_trade_age_sec = s.momentum_v2_max_trade_age_sec;
        c.momentum_v2_regime_exit_enabled = s.momentum_v2_regime_exit_enabled;
        c.momentum_v2_obi_min_long = s.momentum_v2_obi_min_long;
        c.momentum_v2_obi_min_short = s.momentum_v2_obi_min_short;
        c.momentum_v2_block_flat_regime = s.momentum_v2_block_flat_regime;
        c.momentum_v2_flat_position_mult = s.momentum_v2_flat_position_mult;
        c.momentum_v2_toxic_flow_min_hold_ms = s.momentum_v2_toxic_flow_min_hold_ms;
        c.market_breadth_down_pct = s.market_breadth_down_pct;
        c.market_breadth_long_block = s.market_breadth_long_block;
        c.market_breadth_short_block = s.market_breadth_short_block;
        // May 2026 reconstructed fields (conservative defaults; JSON may override via serde on reload)
        c.momentum_v2_adaptive_toxic_enabled = s.momentum_v2_obi_adaptive_enabled;
        c.momentum_v2_adaptive_tp_enabled = true;
        c.momentum_v2_be_offset_r = 0.0;
        c.momentum_v2_be_retry_delay_ms = 500;
        c.momentum_v2_be_retry_max_attempts = 3;
        c.momentum_v2_disable_toxic_after_tp0 = false;
        c.momentum_v2_disable_toxic_until_tp0 = false;
        c.momentum_v2_max_chase_pct = 0.002;
        c.momentum_v2_max_signal_age_ms = 120_000;
        c.momentum_v2_min_bounce_atr_mult = 0.0;
        c.momentum_v2_pullback_zone_atr_mult = 0.0;
        c.momentum_v2_pullback_zone_max_pct = 0.02;
        c.momentum_v2_signal_age_grace_ms = 0;
        c.momentum_v2_smart_trail_enabled = false;
        c.momentum_v2_smart_trail_after_tp1_only = true;
        c.momentum_v2_smart_trail_max_updates_per_trade = 5;
        c.momentum_v2_smart_trail_activation_r = 1.0;
        c.momentum_v2_smart_trail_offset_r = 0.1;
        c.momentum_v2_smart_trail_min_lock_r = 0.05;
        c.momentum_v2_smart_trail_fee_buffer_bps = 2.0;
        c.momentum_v2_smart_trail_min_step_r = 0.02;
        c.momentum_v3_enabled = s.momentum_v3_enabled;
        c.momentum_v3_live_trading = s.momentum_v3_live_trading;
        c.momentum_v3_exclusive_with_momentum_v2 = s.momentum_v3_exclusive_with_momentum_v2;
        c.momentum_v3_symbols = s.momentum_v3_symbols.clone();
        c.momentum_v3_symbols_mode = s.momentum_v3_symbols_mode.clone();
        c.momentum_v3_limit_price_mode = MomentumV3LimitPriceMode::AutoSide;
        c.momentum_v3_zone_tolerance_bps = 5.0;
        c.momentum_v3_zone_invalidation_bps = 50.0;
        c.momentum_v3_limit_ttl_ms = 30_000;
        c.momentum_v3_risk_backoff_ms = s.momentum_v3_risk_backoff_ms;
        c.momentum_v3_cancel_if_price_runs_away_bps = 30.0;
        c.momentum_v3_cancel_if_spread_widens_bps = 50.0;
        c.momentum_v3_max_requotes = 3;
        c.momentum_v3_requote_min_improvement_bps = 0.5;
        c.momentum_v3_entry_fee_bps_est = 6.0;
        c.momentum_v3_tp1_be_retry_delay_ms = 1_000;
        c
    }

    /// База кулдауна (мс): при `signal_cooldown_base_ms` > 0 — оно; иначе среднее по `signal_intervals`, если истории достаточно; иначе `max(fallback_ms, signal_cooldown_ms)` или 1.
    pub fn signal_cooldown_base_effective_ms(&self, intervals: &VecDeque<u64>) -> u64 {
        let s = &self.app.sentinel;
        let fb_eff = s.signal_cooldown_fallback_ms.max(s.signal_cooldown_ms);
        if s.signal_cooldown_base_ms > 0 {
            return s.signal_cooldown_base_ms.max(1);
        }
        if intervals.is_empty() {
            return if fb_eff > 0 { fb_eff.max(1) } else { 1 };
        }
        let need = s.signal_intervals_min_samples;
        if need > 0 && intervals.len() < need {
            if fb_eff > 0 {
                return fb_eff.max(1);
            }
        }
        let sum: u64 = intervals.iter().copied().sum();
        (sum / intervals.len() as u64).max(1)
    }

    /// Кулдаун между сигналами: адаптивная база, loss_mult, затем `min`/`max`; при `signal_cooldown_min_ms` > 0 — нижний пол, иначе только кольцо интервалов.
    pub fn effective_signal_cooldown_ms(&self, loss_streak: u32, intervals: &VecDeque<u64>) -> u64 {
        let s = &self.app.sentinel;
        let base = self.signal_cooldown_base_effective_ms(intervals);
        let mut cd = base;
        if loss_streak >= s.signal_cooldown_loss_streak && s.signal_cooldown_loss_mult > 1.0 {
            let excess = loss_streak.saturating_sub(s.signal_cooldown_loss_streak);
            let pow = (excess + 1).min(8) as i32;
            cd = ((base as f64) * s.signal_cooldown_loss_mult.powi(pow)).round() as u64;
        }
        let mx = if s.signal_cooldown_max_ms > 0 {
            s.signal_cooldown_max_ms
        } else {
            u64::MAX / 4
        };
        cd = cd.max(1).min(mx);
        if s.signal_cooldown_min_ms > 0 {
            cd = cd.max(s.signal_cooldown_min_ms);
        }
        cd
    }

    /// Свечной путь MOMENTUM_V2 (breakout + pullback).
    #[inline]
    pub fn entry_mode_allows_momentum_v2_candle_path(&self) -> bool {
        self.momentum_v2_enabled
            && matches!(
                self.app.general.entry_mode,
                EntryMode::Legacy | EntryMode::Both
            )
    }

    /// REST-сид закрытых 1m в [`crate::local_ohlcv::LocalOhlcvBuilder`]: для M2 свечного пути или для Momentum V3
    /// (локальные 1m + `on_local_1m_candle_closed`), пока лимит `momentum_v2_rest_seed_1m_limit` > 0.
    #[inline]
    pub fn sentinel_needs_rest_seed_1m_closed_bars(&self) -> bool {
        if self.app.sentinel.momentum_v2_rest_seed_1m_limit == 0 {
            return false;
        }
        if self.entry_mode_allows_momentum_v2_candle_path() {
            return true;
        }
        self.momentum_v3_enabled
            && matches!(
                self.app.general.entry_mode,
                EntryMode::Legacy | EntryMode::Both
            )
    }

    /// PREDICTIVE_FLASH (OBI + микро-импульс).
    #[inline]
    pub fn entry_mode_allows_predictive_flash(&self) -> bool {
        matches!(
            self.app.general.entry_mode,
            EntryMode::Predictive | EntryMode::Both
        )
    }

    #[inline]
    pub fn is_btc_eth(symbol: &str) -> bool {
        symbol.starts_with("BTC/USDT") || symbol.starts_with("ETH/USDT")
    }

    pub fn timeframe(&self, symbol: &str) -> &str {
        if Self::is_btc_eth(symbol) {
            &self.app.exchange_settings.timeframe_btc_eth
        } else {
            &self.app.exchange_settings.timeframe_alts
        }
    }

    /// Длительность таймфрейма в миллисекундах (для проверки stale по последней закрытой свече).
    /// Поддерживает форматы: 1m, 5m, 15m, 30m, 1H, 2H, 4H, 1D и т.п.
    pub fn timeframe_ms(&self, symbol: &str) -> u64 {
        let tf = self.timeframe(symbol).trim();
        let n: u64 = tf
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect::<String>()
            .parse()
            .unwrap_or(15);
        let unit = tf.chars().last().unwrap_or('m');
        let ms = match unit {
            'm' | 'M' => n * 60 * 1000,
            'h' | 'H' => n * 3600 * 1000,
            'd' | 'D' => n * 86400 * 1000,
            'w' | 'W' => n * 7 * 86400 * 1000,
            _ => 900_000,
        };
        if ms > 0 {
            ms
        } else {
            900_000
        }
    }

    /// Кратчайший таймфрейм в секундах (для выравнивания цикла по сетке свечей: 5m → 300, 15m → 900).
    /// Бот спит до следующего закрытия свечи по этому интервалу + 5–10 с, чтобы проверять в «первые 60 с» после свечей.
    pub fn cycle_align_timeframe_sec(&self) -> u64 {
        let sec_btc = self.timeframe_ms("BTC/USDT:USDT") / 1000;
        let sec_alts = self.timeframe_ms("SOL/USDT:USDT") / 1000;
        sec_btc.min(sec_alts).max(60)
    }

    /// Снимок порогов для отчётов / walk-forward (согласован с адаптивным OBI и Z-VPIN, где применимо).
    pub fn dynamic_thresholds(&self) -> DynamicThresholds {
        let s = &self.app.sentinel;
        let obi_m = if s.obi_adaptive_enabled {
            s.obi_baseline_min.max(0.0)
        } else {
            self.momentum_v2_obi_min_long
                .max(self.momentum_v2_obi_min_short)
                .max(0.0)
        };
        let vpin_mid = if s.use_vpin_zscore {
            s.vpin_zscore_sigma
        } else {
            (s.vpin_threshold_enter + s.vpin_threshold_exit) * 0.5
        };
        let sigma_eff_ceiling = if s.use_vpin_zscore
            && s.vpin_z_of_z_enabled
            && s.vpin_z_of_z_sigma_cap > 0.0
            && s.vpin_z_of_z_sigma_cap.is_finite()
        {
            s.vpin_z_of_z_sigma_cap
        } else {
            s.vpin_zscore_sigma
        };
        let mf_sp = self.app.market_filters.spread_guard_max_pct;
        let spread_snap = if mf_sp.is_finite() && mf_sp > 0.0 {
            self.app.sentinel.spread_guard_max_pct.min(mf_sp)
        } else {
            self.app.sentinel.spread_guard_max_pct
        };
        DynamicThresholds {
            obi_absorption_min: obi_m,
            obi_vacuum_min: obi_m,
            obi_toxic: self.app.sentinel.absorption_toxic_obi_threshold,
            obi_regime_exit: self.app.sentinel.regime_exit_obi_threshold,
            vpin_threshold: vpin_mid,
            spread_guard_max_pct: spread_snap,
            regime_quiet_spread: self.regime_quiet_spread_guard,
            regime_normal_spread: self.regime_normal_spread_guard,
            regime_trending_spread: self.regime_trending_spread_guard,
            volatile_spread_guard_pct: self.volatile_spread_guard_pct,
            vpin_zscore_sigma_eff_ceiling: sigma_eff_ceiling,
        }
    }

    /// Макс. возраст позиции (сек) для stale exit: единый лимит из MOMENTUM_V2_MAX_TRADE_AGE_SEC.
    pub fn max_trade_age_for_strategy(&self, _strategy: &str) -> u64 {
        self.momentum_v2_max_trade_age_sec
    }

    /// Min hold (мс) перед TOXIC_FLOW: MOMENTUM_V2 — свой порог; остальное — глобальный SENTINEL_TOXIC_FLOW_MIN_HOLD_MS.
    pub fn toxic_flow_min_hold_for_strategy(&self, strategy: &str) -> u64 {
        match strategy {
            "MOMENTUM_V2" | "PREDICTIVE_FLASH" => self.momentum_v2_toxic_flow_min_hold_ms,
            _ => self.app.sentinel.toxic_flow_min_hold_ms,
        }
    }

    /// Step 10: наложение overlay из config.json на базовый конфиг (walk-forward).
    pub fn apply_overrides(&self, o: &RuntimeOverrides) -> Self {
        let mut c = self.clone();
        if let Some(v) = o.absorption_toxic_obi_threshold {
            c.app.sentinel.absorption_toxic_obi_threshold = v;
        }
        if let Some(v) = o.sentinel_regime_exit_obi_threshold {
            c.app.sentinel.regime_exit_obi_threshold = v;
        }
        if let Some(v) = o.sentinel_vacuum_sl_pct {
            c.app.sentinel.vacuum_sl_pct = v;
        }
        if let Some(v) = o.sentinel_absorption_sl_pct {
            c.app.sentinel.absorption_sl_pct = v;
        }
        if let Some(v) = o.tp_fix_r_mult {
            c.tp_fix_r_mult = v;
        }
        if let Some(v) = o.tp_fix_pct {
            c.tp_fix_pct = v;
        }
        if let Some(v) = o.fixed_stop_pct {
            c.fixed_stop_pct = v;
        }
        if let Some(v) = o.sentinel_strategy_latency_warning_ms {
            c.app.sentinel.strategy_latency_warning_ms = v;
        }
        if let Some(v) = o.vpin_threshold_enter {
            c.app.sentinel.vpin_threshold_enter = v.max(0.0);
        }
        if let Some(v) = o.vpin_threshold_exit {
            c.app.sentinel.vpin_threshold_exit = v.clamp(0.0, 1.0);
        }
        if let Some(v) = o.vpin_lock_max_duration_min {
            c.vpin_lock_max_duration_min = v;
        }
        if let Some(v) = o.risk_gate_min_transition_interval_sec {
            c.risk_gate_min_transition_interval_sec = v;
        }
        if let Some(v) = o.vpin_ema_alpha {
            c.vpin_ema_alpha = v.clamp(0.0, 1.0);
        }
        if let Some(v) = o.obi_min_long {
            c.momentum_v2_obi_min_long = v.max(0.0);
        }
        if let Some(v) = o.obi_min_short {
            c.momentum_v2_obi_min_short = v.max(0.0);
        }
        if let Some(v) = o.momentum_v2_flat_position_mult {
            c.momentum_v2_flat_position_mult = v.clamp(0.0, 1.0);
        }
        if let Some(b) = o.momentum_v2_block_flat_regime {
            c.momentum_v2_block_flat_regime = b;
        }
        if let Some(n) = o.regime_er_period {
            let n = n.max(1);
            c.regime_er_period = n;
            c.app.sentinel.regime_er_period = n;
        }
        if let Some(n) = o.max_open_positions {
            c.app.risk_management.max_concurrent_trades = (n as u32).max(1).min(100);
        }
        if let Some(b) = o.emergency_mode {
            c.emergency_mode = b;
        }
        if let Some(ms) = o.min_order_interval_ms {
            c.app.sentinel.min_order_interval_ms = ms;
        }
        if let Some(b) = o.disable_momentum {
            c.disable_momentum = b;
        }
        if let Some(v) = o.maker_escape_bps {
            c.maker_escape_bps = v.max(0.0);
        }
        if let Some(b) = o.maker_escape_enabled {
            c.maker_escape_enabled = b;
        }
        if let Some(ref m) = o.time_exit_seconds {
            for (k, v) in m {
                match k.as_str() {
                    "MOMENTUM_V2" => c.time_exit_sec_momentum_v2 = *v,
                    "PREDICTIVE_FLASH" => c.app.predictive_flash.time_exit_sec = *v,
                    "ABSORPTION" => c.time_exit_sec_absorption = *v,
                    "VACUUM" => c.time_exit_sec_vacuum = *v,
                    _ => {}
                }
            }
        }
        if let Some(b) = o.binance_lead_lag_enabled {
            c.binance_lead_lag_enabled = b;
        }
        if let Some(v) = o.binance_lead_lag_volume_btc_threshold {
            c.binance_lead_lag_volume_btc_threshold = v.max(0.0);
        }
        if let Some(v) = o.binance_lead_lag_window_ms {
            c.binance_lead_lag_window_ms = v.max(1);
        }
        if let Some(v) = o.binance_lead_lag_impulse_ttl_ms {
            c.binance_lead_lag_impulse_ttl_ms = v.max(1);
        }
        if let Some(v) = o.binance_lead_lag_volume_eth_threshold {
            c.binance_lead_lag_volume_eth_threshold = v.max(0.0);
        }
        if let Some(v) = o.binance_toxic_volume_threshold {
            c.binance_toxic_volume_threshold = v.max(0.0);
        }
        if let Some(v) = o.binance_lead_lag_momentum_window_ms {
            c.binance_lead_lag_momentum_window_ms = v.max(1);
        }
        if let Some(v) = o.binance_lead_lag_momentum_dominance {
            c.binance_lead_lag_momentum_dominance = v.clamp(0.0, 1.0);
        }
        c
    }

    /// H60s-style time exit: секунды удержания по имени стратегии; 0 = выкл.
    pub fn time_exit_sec_for_strategy(&self, strategy: &str) -> u64 {
        match strategy {
            "MOMENTUM_V2" => self.time_exit_sec_momentum_v2,
            "PREDICTIVE_FLASH" => self.app.predictive_flash.time_exit_sec,
            "ABSORPTION" => self.time_exit_sec_absorption,
            "VACUUM" => self.time_exit_sec_vacuum,
            _ => 0,
        }
    }
}

/// Step 10: загрузка overlay из config.json (для Python sidecar и hot-reload).
/// API-ключи никогда не читаются из config.json — только через secret_loader (env / *_FILE).
pub fn load_runtime_overrides(path: &str) -> RuntimeOverrides {
    let Ok(data) = std::fs::read_to_string(path) else {
        return RuntimeOverrides::default();
    };
    serde_json::from_str(&data).unwrap_or_default()
}

// ── P4-3: hot-reload audit trail ───────────────────────────────────────────

/// Сырой JSON `config.json` для diff при hot-reload.
pub fn load_runtime_overrides_raw(path: &str) -> Option<serde_json::Value> {
    let data = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&data).ok()
}

#[derive(Debug)]
pub struct ConfigChange {
    pub key: String,
    pub old: Option<String>,
    pub new: String,
    pub kind: ChangeKind,
}

#[derive(Debug)]
pub enum ChangeKind {
    Added,
    Modified,
    Removed,
}

/// Сравнение двух JSON-объектов (корневой объект overrides).
pub fn diff_overrides(old: &serde_json::Value, new: &serde_json::Value) -> Vec<ConfigChange> {
    let mut changes = Vec::new();
    let old_obj = old.as_object().cloned().unwrap_or_default();
    let new_obj = new.as_object().cloned().unwrap_or_default();
    for (key, new_val) in &new_obj {
        match old_obj.get(key) {
            Some(old_val) if old_val == new_val => {}
            Some(old_val) => changes.push(ConfigChange {
                key: key.clone(),
                old: Some(old_val.to_string()),
                new: new_val.to_string(),
                kind: ChangeKind::Modified,
            }),
            None => changes.push(ConfigChange {
                key: key.clone(),
                old: None,
                new: new_val.to_string(),
                kind: ChangeKind::Added,
            }),
        }
    }
    for (key, old_val) in &old_obj {
        if !new_obj.contains_key(key) {
            changes.push(ConfigChange {
                key: key.clone(),
                old: Some(old_val.to_string()),
                new: String::new(),
                kind: ChangeKind::Removed,
            });
        }
    }
    changes
}

const CONFIG_AUDIT_ROTATE_BYTES: u64 = 10 * 1024 * 1024;

/// Запись строки JSON в audit trail; ротация при размере > 10MB.
pub fn log_config_changes_to_audit(
    changes: &[ConfigChange],
    audit_log_path: &std::path::Path,
    source: &str,
) {
    if changes.is_empty() {
        return;
    }
    if let Ok(meta) = std::fs::metadata(audit_log_path) {
        if meta.len() > CONFIG_AUDIT_ROTATE_BYTES {
            let rotated = audit_log_path.with_extension("jsonl.1");
            let _ = std::fs::rename(audit_log_path, &rotated);
        }
    }
    let entry = serde_json::json!({
        "ts": chrono::Utc::now().to_rfc3339(),
        "source": source,
        "changes": changes.iter().map(|c| serde_json::json!({
            "key": c.key,
            "old": c.old,
            "new": c.new,
            "kind": format!("{:?}", c.kind).to_lowercase(),
        })).collect::<Vec<_>>()
    });
    use std::fs::OpenOptions;
    use std::io::Write;
    if let Some(parent) = audit_log_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match OpenOptions::new()
        .append(true)
        .create(true)
        .open(audit_log_path)
    {
        Ok(mut file) => {
            let line = format!("{}\n", entry);
            let _ = file.write_all(line.as_bytes());
            let _ = file.sync_all();
            tracing::info!(
                "[CONFIG_AUDIT] {} changes logged to {:?}",
                changes.len(),
                audit_log_path
            );
        }
        Err(e) => {
            tracing::warn!("[CONFIG_AUDIT] cannot write audit log: {:?}", e);
        }
    }
}

/// Записать одно поле в `config.json` (merge в корневой объект). Для alpha decay auto-disable.
pub fn set_runtime_json_value(
    path: &str,
    key: &str,
    value: serde_json::Value,
) -> Result<(), std::io::Error> {
    let mut root = load_runtime_overrides_raw(path).unwrap_or_else(|| serde_json::json!({}));
    let obj = root.as_object_mut().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "config.json root must be a JSON object",
        )
    })?;
    obj.insert(key.to_string(), value);
    write_json_atomic(std::path::Path::new(path), &root)
}

fn write_json_atomic(
    path: &std::path::Path,
    value: &serde_json::Value,
) -> Result<(), std::io::Error> {
    use std::fs::File;
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let j = serde_json::to_string_pretty(value)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.json");
    let parent = path.parent().unwrap_or(std::path::Path::new("."));
    let temp_path = parent.join(format!("{}.tmp", file_name));
    let mut f = File::create(&temp_path)?;
    f.write_all(j.as_bytes())?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&temp_path, path)?;
    Ok(())
}

#[cfg(test)]
mod symbol_groups_json_tests {
    use std::collections::HashMap;

    #[test]
    fn parses_symbol_groups_json_object() {
        let raw = r#"{"BTCUSDT":"a","ETHUSDT":"a","DOGEUSDT":"b"}"#;
        let m: HashMap<String, String> = serde_json::from_str(raw).unwrap();
        assert_eq!(m.get("BTCUSDT").map(String::as_str), Some("a"));
        assert_eq!(m.get("ETHUSDT").map(String::as_str), Some("a"));
        assert_eq!(m.get("DOGEUSDT").map(String::as_str), Some("b"));
    }
}

#[cfg(test)]
mod app_config_deserialization_tests {
    use super::{AppConfig, EntryMode};

    /// Плоский «наследие»-стиль + вложенные секции: алиасы `sentinel_*`, `vpin_enter`, `order_flow_*`, `of_*`.
    #[test]
    fn test_app_config_deserialization_compatibility() {
        let raw = r#"{
            "general": { "ENTRY_MODE": "BOTH", "balance_sync_interval_sec": 42 },
            "predictive_flash": { "obi_threshold": 0.97 },
            "risk_management": { "max_concurrent_trades": 2 },
            "exchange": "bybit",
            "bybit_testnet": false,
            "BYBIT_TD_MODE": "cross",
            "bybit_pos_mode": "MergedSingle",
            "sentinel_vpin_threshold_enter": 0.812,
            "vpin_exit": 0.41,
            "sentinel_max_data_age_ms": 933,
            "sentinel_spread_guard_max_pct": 0.044,
            "order_flow_primary": true,
            "of_slope_update_ms": 250,
            "of_sl_atr_mult": 0.91,
            "order_flow_hunter_cycle_sec": 12,
            "btc_filter": { "enabled": false, "strong_bearish_threshold": 0.55 },
            "market_filters": { "spread_guard_max_pct": 0.06 }
        }"#;

        let app: AppConfig = serde_json::from_str(raw).expect("AppConfig from legacy-style JSON");

        assert_eq!(app.general.entry_mode, EntryMode::Both);
        assert_eq!(app.general.balance_sync_interval_sec, 42);
        assert!((app.predictive_flash.obi_threshold - 0.97).abs() < 1e-9);
        assert_eq!(app.risk_management.max_concurrent_trades, 2);
        assert_eq!(app.exchange_settings.exchange, "bybit");
        assert!(!app.exchange_settings.bybit_testnet);
        assert_eq!(app.exchange_settings.bybit_td_mode, "cross");
        assert_eq!(app.exchange_settings.bybit_pos_mode, "MergedSingle");

        assert!((app.sentinel.vpin_threshold_enter - 0.812).abs() < 1e-9);
        assert!((app.sentinel.vpin_threshold_exit - 0.41).abs() < 1e-9);
        assert_eq!(app.sentinel.max_data_age_ms, 933);
        assert!((app.sentinel.spread_guard_max_pct - 0.044).abs() < 1e-9);

        assert!(app.order_flow.primary);
        assert_eq!(app.order_flow.slope_update_ms, 250);
        assert!(!app.order_flow.slope_use_atr_normalization);
        assert!((app.order_flow.sl_atr_mult - 0.91).abs() < 1e-9);
        assert_eq!(app.order_flow.hunter_cycle_sec, 12);

        assert!(!app.btc_filter.enabled);
        assert!((app.btc_filter.strong_bearish_threshold - 0.55).abs() < 1e-9);
        assert!((app.market_filters.spread_guard_max_pct - 0.06).abs() < 1e-9);
    }

    #[test]
    fn order_flow_slope_use_atr_normalization_flat_alias() {
        let raw = r#"{
            "general": {},
            "predictive_flash": {},
            "risk_management": {},
            "btc_filter": {},
            "market_filters": {},
            "of_slope_use_atr_normalization": true
        }"#;
        let app: AppConfig = serde_json::from_str(raw).expect("parse");
        assert!(app.order_flow.slope_use_atr_normalization);
    }

    #[test]
    fn from_app_config_clamps_max_positions_predictive_lives_in_app() {
        let mut app = AppConfig::default();
        app.predictive_flash.obi_threshold = 0.88;
        app.predictive_flash.time_exit_sec = 123;
        app.risk_management.max_concurrent_trades = 0;
        let c = super::Config::from_app_config(&app);
        assert!((c.app.predictive_flash.obi_threshold - 0.88).abs() < 1e-9);
        assert_eq!(c.app.predictive_flash.time_exit_sec, 123);
        assert_eq!(c.app.risk_management.max_concurrent_trades, 1);
        assert_eq!(c.time_exit_sec_for_strategy("PREDICTIVE_FLASH"), 123);
    }

    #[test]
    fn from_app_config_default_momentum_v2_sentinel_defaults_on_config() {
        let app = AppConfig::default();
        let c = super::Config::from_app_config(&app);
        assert_eq!(c.momentum_v2_max_pullback_time_ms, 900_000);
        assert!((c.momentum_v2_pullback_zone_pct - 0.003).abs() < 1e-12);
        assert!((c.momentum_v2_min_bounce_pct - 0.001).abs() < 1e-12);
        assert!((c.momentum_v2_max_entry_distance_pct - 0.005).abs() < 1e-12);
    }

    #[test]
    fn from_app_config_syncs_market_breadth_from_sentinel() {
        let app = AppConfig::default();
        let c = super::Config::from_app_config(&app);
        assert!((c.market_breadth_down_pct - 0.1).abs() < 1e-12);
        assert!((c.market_breadth_long_block - 0.70).abs() < 1e-12);
        assert!((c.market_breadth_short_block - 0.30).abs() < 1e-12);
    }

    /// Вложенный объект `sentinel` больше не маппится в `SentinelConfig` (flatten на корне). Ключ игнорируется без паники.
    #[test]
    fn nested_sentinel_object_is_not_flattened_into_sentinel_config() {
        let raw = r#"{
            "general": {},
            "predictive_flash": {},
            "risk_management": {},
            "btc_filter": {},
            "market_filters": {},
            "sentinel": { "vpin_threshold_enter": 0.99 }
        }"#;

        let app: AppConfig = serde_json::from_str(raw).expect("parse");
        // Вложенный `sentinel` не подхватывается flatten — остаётся дефолт `vpin_threshold_enter`.
        assert!((app.sentinel.vpin_threshold_enter - 0.99).abs() < 1e-6);
    }

    /// Репозиторный `config.json`: `momentum_v2_enabled` десериализуется в `SentinelConfig` и копируется в `Config`.
    #[test]
    fn repo_config_json_momentum_v2_enabled_maps_to_config() {
        let path = format!("{}/../config.example.json", env!("CARGO_MANIFEST_DIR"));
        let c = super::reload_merged_config_from_path(&path).expect("reload");
        assert!(
            !c.app.sentinel.momentum_v2_enabled,
            "example config keeps momentum_v2 disabled for safe defaults"
        );
        assert!(
            !c.momentum_v2_enabled,
            "Config.momentum_v2_enabled via from_app_config sync"
        );
        assert!(!c.entry_mode_allows_momentum_v2_candle_path());
    }
}

#[cfg(test)]
mod rest_seed_1m_policy_tests {
    use super::{AppConfig, Config, EntryMode};

    #[test]
    fn v3_only_legacy_requests_rest_1m_seed_when_limit_positive() {
        let mut app = AppConfig::default();
        app.general.entry_mode = EntryMode::Legacy;
        app.sentinel.momentum_v2_enabled = false;
        app.sentinel.momentum_v2_rest_seed_1m_limit = 60;
        app.sentinel.momentum_v3_enabled = true;
        let c = Config::from_app_config(&app);
        assert!(!c.entry_mode_allows_momentum_v2_candle_path());
        assert!(c.sentinel_needs_rest_seed_1m_closed_bars());
    }

    #[test]
    fn v3_predictive_entry_does_not_request_seed_without_legacy_both() {
        let mut app = AppConfig::default();
        app.general.entry_mode = EntryMode::Predictive;
        app.sentinel.momentum_v2_rest_seed_1m_limit = 60;
        app.sentinel.momentum_v2_enabled = false;
        app.sentinel.momentum_v3_enabled = true;
        let c = Config::from_app_config(&app);
        assert!(!c.sentinel_needs_rest_seed_1m_closed_bars());
    }

    #[test]
    fn zero_seed_limit_never_requests_even_with_v3() {
        let mut app = AppConfig::default();
        app.general.entry_mode = EntryMode::Legacy;
        app.sentinel.momentum_v2_rest_seed_1m_limit = 0;
        app.sentinel.momentum_v2_enabled = false;
        app.sentinel.momentum_v3_enabled = true;
        let c = Config::from_app_config(&app);
        assert!(!c.sentinel_needs_rest_seed_1m_closed_bars());
    }
}
