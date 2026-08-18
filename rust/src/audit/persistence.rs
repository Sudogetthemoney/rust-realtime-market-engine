//! HFT-grade: атомарная запись stats_snapshot (temp + fsync + rename), загрузка при старте.

use std::fs::File;
use std::io::Write;
use std::path::Path;

/// Путь к файлу снимка статистики.
pub const STATS_SNAPSHOT_PATH: &str = "stats_snapshot.json";

/// Агрегаты по входному проскальзыванию и оценке комиссий (для сравнения rebate vs adverse selection).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SlippageStatsSnapshot {
    pub avg_bps: f64,
    pub max_bps: f64,
    pub maker_rebate_total: f64,
    pub taker_fee_total: f64,
    pub net_fee_pnl: f64,
    /// Число закрытий с учётом slippage (восстановление rolling avg).
    #[serde(default)]
    pub slippage_samples: u64,
    #[serde(default)]
    pub sum_abs_bps: f64,
}

/// Снимок для сохранения/загрузки: общий профит, количество стопов, винрейт (из closed_count и stop_count).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct StatsSnapshot {
    pub total_pnl_usd: f64,
    pub closed_count: u64,
    pub stop_count: u64,
    /// Устарело: не загружается в ShadowLedger. Оставлено в JSON для совместимости со старыми файлами.
    #[serde(default)]
    pub available_margin_usdt: Option<f64>,
    /// Суммарный funding (положительный = получили, отрицательный = заплатили), USDT.
    #[serde(default)]
    pub total_funding_paid_usdt: f64,
    /// Последние результаты сделок (true = win) для восстановления PTRM rolling window.
    #[serde(default)]
    pub recent_trade_results: Vec<bool>,
    #[serde(default)]
    pub slippage_stats: SlippageStatsSnapshot,
    pub ts_utc: String,
}

impl StatsSnapshot {
    pub fn win_count(&self) -> u64 {
        self.closed_count.saturating_sub(self.stop_count)
    }

    pub fn win_rate_pct(&self) -> f64 {
        if self.closed_count == 0 {
            return 0.0;
        }
        (self.win_count() as f64 / self.closed_count as f64) * 100.0
    }
}

/// Атомарное сохранение: пишем во временный файл, fsync, rename. При сбое — целевой файл не повреждается.
pub fn save_stats_snapshot(
    path: impl AsRef<Path>,
    total_pnl_usd: f64,
    closed_count: u64,
    stop_count: u64,
    available_margin_usdt: Option<f64>,
    total_funding_paid_usdt: f64,
    recent_trade_results: &[bool],
    slippage_stats: &SlippageStatsSnapshot,
) -> Result<(), std::io::Error> {
    let path = path.as_ref();
    let snapshot = StatsSnapshot {
        total_pnl_usd,
        closed_count,
        stop_count,
        available_margin_usdt,
        total_funding_paid_usdt,
        recent_trade_results: recent_trade_results.to_vec(),
        slippage_stats: slippage_stats.clone(),
        ts_utc: chrono::Utc::now().to_rfc3339(),
    };
    let j = serde_json::to_string(&snapshot)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let parent = path.parent().unwrap_or(Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("stats_snapshot.json");
    let temp_path = parent.join(format!("{}.tmp", file_name));
    let mut f = File::create(&temp_path)?;
    f.write_all(j.as_bytes())?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&temp_path, path)?;
    Ok(())
}

/// Загрузка при старте. None если файла нет или ошибка парсинга.
///
/// **Контракт:** только десериализация JSON. Никакого `ShadowLedger::set_available` — поле
/// `available_margin_usdt` в снимке игнорируется при инициализации маржи; `available` задаётся
/// из REST `get_balance()` в `main.rs` и далее wallet WS.
pub fn load_stats_snapshot(path: impl AsRef<Path>) -> Option<StatsSnapshot> {
    let data = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&data).ok()
}
