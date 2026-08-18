//! State Persistence v2.0 — полный дамп exit_state + position_state + sqs_at_entry.
//! Bincode + Atomic Write: запись в .tmp, fsync, затем rename — при падении питания/сервера файл не коррумпируется.
//! Восстановление: сначала .bin (bincode), при отсутствии — fallback на .json (миграция).
//! Этап 5: GlobalStatus (DeadManSwitch) — Operational/Degraded/FatalHalt в sentinel_global_status.bin.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::sync::OnceLock;
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;
use tracing::info;

/// Состояние выхода по позиции (для дампа/восстановления).
#[derive(Clone)]
pub struct PositionExitState {
    pub symbol: String,
    pub side: String,
    pub contracts: f64,
    pub entry_px: f64,
    pub mgn_mode: String,
    pub trail: f64,
    pub choc_threshold: f64,
    pub choc_allow_red_pct: f64,
    pub sl_eff: f64,
    pub be_long: f64,
    pub be_short: f64,
    pub tp1: f64,
    pub state: Arc<std::sync::atomic::AtomicU8>,
    pub initial_contracts: f64,
    pub tp_levels: Vec<TpLevel>,
    pub partials_taken: u8,
    pub tp_proximity_touches: Vec<u8>,
    pub max_unrealized_pnl_pct: f64,
    pub entry_ts_ms: Option<i64>,
    pub is_order_flow_entry: bool,
    pub is_early_entry: bool,
    pub be_sl_sent_to_exchange: bool,
    pub tp_limits_placed_ts_ms: Option<i64>,
}

/// Уровень TP (price, r_multiple, close_pct) для сериализации в дамп.
#[derive(Clone, Serialize, Deserialize)]
pub struct TpLevel {
    pub price: f64,
    pub r_multiple: f64,
    pub close_pct: f64,
}

/// Константы состояния выхода (для совместимости дампа).
pub const EXIT_IDLE: u8 = 0;
pub const EXIT_CLOSING: u8 = 1;

/// Путь к полному дампу стейта (bincode, атомарная запись).
pub const FULL_STATE_DUMP_PATH: &str = "state.dump.bin";

/// Путь к дампу позиций Sentinel (bincode, атомарная запись).
pub const SENTINEL_STATE_PATH: &str = "sentinel_state.bin";

static EFFECTIVE_SENTINEL_STATE_PATH: OnceLock<String> = OnceLock::new();

/// Уникальное имя для атомарной записи: параллельные `save_sentinel_state` (write-through + 60s loop)
/// иначе делят один и тот же `path.tmp` → гонка `rename`, второй вызов ловит ENOENT.
static SENTINEL_ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn sentinel_state_atomic_temp_path(dest: &str) -> String {
    let n = SENTINEL_ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{}.tmp.{:x}.{}", dest, std::process::id(), n)
}

/// Канонический путь к `sentinel_state.bin` для этого процесса.
///
/// Приоритет env:
/// 1. **`SENTINEL_STATE_PATH`** — полный путь к файлу (непустой после trim).
/// 2. **`SENTINEL_STATE_DIR`** — каталог; файл = `{dir}/sentinel_state.bin`.
/// 3. Иначе [`SENTINEL_STATE_PATH`] константа (`sentinel_state.bin` в текущем cwd).
pub fn effective_sentinel_state_path() -> &'static str {
    EFFECTIVE_SENTINEL_STATE_PATH
        .get_or_init(|| {
            if let Ok(p) = std::env::var("SENTINEL_STATE_PATH") {
                let t = p.trim();
                if !t.is_empty() {
                    return t.to_string();
                }
            }
            if let Ok(d) = std::env::var("SENTINEL_STATE_DIR") {
                let t = d.trim().trim_end_matches('/').trim_end_matches('\\');
                if !t.is_empty() {
                    return format!("{}/sentinel_state.bin", t);
                }
            }
            SENTINEL_STATE_PATH.to_string()
        })
        .as_str()
}

/// Этап 5 DeadManSwitch: путь к файлу глобального статуса (один байт: 0=Operational, 1=Degraded, 2=FatalHalt).
pub const SENTINEL_GLOBAL_STATUS_PATH: &str = "sentinel_global_status.bin";

/// Глобальный статус процесса. При FatalHalt бот не стартует до ручного сброса файла.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GlobalStatus {
    Operational = 0,
    Degraded = 1,
    FatalHalt = 2,
}

impl GlobalStatus {
    pub fn from_byte(b: u8) -> Self {
        match b {
            1 => GlobalStatus::Degraded,
            2 => GlobalStatus::FatalHalt,
            _ => GlobalStatus::Operational,
        }
    }
    pub fn as_byte(self) -> u8 {
        self as u8
    }
}

/// Синхронная загрузка глобального статуса при старте. Отсутствие файла или пустой = Operational.
pub fn load_global_status_sync(path: &str) -> Option<u8> {
    let bytes = std::fs::read(path).ok()?;
    bytes.first().copied()
}

/// Атомарная запись глобального статуса: .tmp -> fsync -> rename (защита от коррупции при падении).
pub fn save_global_status_atomic_sync(path: &str, status: u8) -> Result<(), String> {
    let temp = format!("{}.tmp", path);
    let mut file = std::fs::File::create(&temp).map_err(|e| e.to_string())?;
    use std::io::Write;
    file.write_all(&[status]).map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    drop(file);
    std::fs::rename(&temp, path).map_err(|e| e.to_string())?;
    Ok(())
}

/// Асинхронная атомарная запись (для вызова из tokio при Circuit Breaker).
pub async fn save_global_status_atomic(path: &str, status: u8) -> Result<(), String> {
    let temp = format!("{}.tmp", path);
    let mut file = tokio::fs::File::create(&temp)
        .await
        .map_err(|e| e.to_string())?;
    file.write_all(&[status]).await.map_err(|e| e.to_string())?;
    file.sync_all().await.map_err(|e| e.to_string())?;
    drop(file);
    tokio::fs::rename(&temp, path)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Снимок одной позиции Sentinel для сохранения/восстановления.
#[derive(Clone, Serialize, Deserialize)]
pub struct SentinelSnapshot {
    pub symbol: String,
    pub direction_long: bool,
    pub entry_price: f64,
    pub contracts: f64,
    pub sl_price: f64,
    pub tp_levels: Vec<SentinelTpLevel>,
    pub tp_done: Vec<bool>,
    pub be_sl_sent: bool,
    /// `true` только после подтверждённого `set_trading_stop` на BE (см. `strategy_thread`); старые дампы без поля → false.
    #[serde(default)]
    pub be_sl_exchange_confirmed: bool,
    #[serde(default)]
    pub max_unrealized_pnl_pct: f64,
    #[serde(default)]
    pub max_adverse_pnl_pct: f64,
    pub entry_ts_ms: u64,
    pub strategy: String,
    #[serde(default)]
    pub entry_context_obi: f64,
    #[serde(default)]
    pub entry_context_vpin: f64,
    #[serde(default)]
    pub confidence_score: u8,
    #[serde(default)]
    pub sl_update_count: u8,
    #[serde(default)]
    pub order_link_id: String,
    /// P6-6: режим на входе (`Trend` / `Flat` / `Neutral`).
    #[serde(default)]
    pub regime_at_open: String,
    /// Плановая цена входа для [SLIPPAGE_LOG]; 0 при старых дампах → подставляется entry_price.
    #[serde(default)]
    pub planned_entry_price: f64,
    #[serde(default)]
    pub entry_was_maker: bool,
    /// P11: биржа подтвердила TP/SL (`set_trading_stop` ok). Старые дампы без поля → **false**:
    /// иначе после рестарта `feed_stale` не закроет позицию без реальной защиты на бирже.
    #[serde(default = "default_tp_sl_confirmed_snapshot")]
    pub tp_sl_confirmed: bool,
    /// TOXIC_FLOW v2: mid на сигнале; 0 в старых дампах → fallback `entry_price`.
    #[serde(default)]
    pub entry_mid_price: f64,
    #[serde(default)]
    pub entry_microprice: f64,
    #[serde(default)]
    pub contracts_opened_max: f64,
    #[serde(default)]
    pub close_market_wall_ms: u64,
    /// Начальный SL при открытии (V3 staged protection). `0` в старых дампах → fallback на `sl_price`.
    #[serde(default)]
    pub initial_sl_price: f64,
    /// V3: этап TP0 soft завершён. Старые дампы → `false`.
    #[serde(default)]
    pub v3_post_tp0_sl_stage_done: bool,
    /// V3: TP1 profit-lock завершён или пропущен без отправки.
    #[serde(default)]
    pub v3_tp1_profit_lock_done: bool,
}

fn default_tp_sl_confirmed_snapshot() -> bool {
    false
}

#[derive(Clone, Serialize, Deserialize)]
pub struct SentinelTpLevel {
    pub price: f64,
    pub close_pct: f64,
}

/// Максимальный возраст дампа для восстановления (секунды).
const MAX_DUMP_AGE_SEC: i64 = 300;

#[derive(Serialize, Deserialize)]
pub struct StateDump {
    pub version: String,
    pub timestamp: i64,
    pub positions: HashMap<String, PositionSnapshot>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub symbol: String,
    pub side: String,
    pub entry_px: f64,
    pub contracts: f64,
    pub sl_eff: f64,
    pub trail: f64,
    pub tp1: f64,
    pub tp1_taken: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub be_long: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub be_short: Option<f64>,
    pub choc_threshold: f64,
    #[serde(default)]
    pub choc_allow_red_pct: f64,
    pub sqs_at_entry: f64,
    pub last_updated: i64,
    /// Exit Strategy v2: начальный размер при открытии.
    #[serde(default)]
    pub initial_contracts: f64,
    /// Exit Strategy v2: уровни TP (price, r_multiple, close_pct, hit).
    #[serde(default)]
    pub tp_levels: Vec<TpLevel>,
    #[serde(default)]
    pub partials_taken: u8,
    #[serde(default)]
    pub tp_proximity_touches: Vec<u8>,
    #[serde(default)]
    pub max_unrealized_pnl_pct: f64,
    #[serde(default)]
    pub is_order_flow_entry: bool,
    #[serde(default)]
    pub is_early_entry: bool,
    #[serde(default)]
    pub be_sl_sent_to_exchange: bool,
}

/// Тип позиции с биржи: (sym, side, contracts, entry, imr, mgn_mode, upl_ratio, mark_px, liq_price, created_time_ms).
pub type PositionFromOkx = (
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
);

/// Сохранить полный стейт: атомарная запись (temp + rename).
pub async fn save_full_state_dump(
    path: &str,
    exit_state: &RwLock<HashMap<String, PositionExitState>>,
    position_state: &HashMap<String, (bool, f64)>,
    sqs_at_entry: &HashMap<String, u8>,
) -> Result<(), String> {
    let guard = exit_state.read().await;
    if guard.is_empty() {
        return Ok(());
    }
    let mut positions = HashMap::new();
    let now = chrono::Utc::now().timestamp();
    for (symbol, state) in guard.iter() {
        let (tp1_taken, trail) = position_state
            .get(symbol)
            .copied()
            .unwrap_or((false, state.trail));
        positions.insert(
            symbol.clone(),
            PositionSnapshot {
                symbol: symbol.clone(),
                side: state.side.clone(),
                entry_px: state.entry_px,
                contracts: state.contracts,
                sl_eff: state.sl_eff,
                trail,
                tp1: state.tp1,
                tp1_taken,
                be_long: Some(state.be_long),
                be_short: Some(state.be_short),
                choc_threshold: state.choc_threshold,
                choc_allow_red_pct: state.choc_allow_red_pct,
                sqs_at_entry: sqs_at_entry.get(symbol).copied().unwrap_or(0) as f64,
                last_updated: now,
                initial_contracts: state.initial_contracts,
                tp_levels: state.tp_levels.clone(),
                partials_taken: state.partials_taken,
                tp_proximity_touches: state.tp_proximity_touches.clone(),
                max_unrealized_pnl_pct: state.max_unrealized_pnl_pct,
                is_order_flow_entry: state.is_order_flow_entry,
                is_early_entry: state.is_early_entry,
                be_sl_sent_to_exchange: state.be_sl_sent_to_exchange,
            },
        );
    }
    drop(guard);

    let dump = StateDump {
        version: "2.0".to_string(),
        timestamp: now,
        positions,
    };
    let bytes = bincode::serialize(&dump).map_err(|e| e.to_string())?;
    let temp = format!("{}.tmp", path);
    let mut file = tokio::fs::File::create(&temp)
        .await
        .map_err(|e| e.to_string())?;
    file.write_all(&bytes).await.map_err(|e| e.to_string())?;
    file.sync_all().await.map_err(|e| e.to_string())?;
    drop(file);
    tokio::fs::rename(&temp, path)
        .await
        .map_err(|e| e.to_string())?;
    info!(
        "State dump saved to {} ({} positions, bincode)",
        path,
        dump.positions.len()
    );
    Ok(())
}

/// Восстановить стейт только для символов с открытыми позициями на бирже. Дамп старше 5 мин — холодный старт.
/// Сначала пробует path (bincode .bin), при отсутствии — path с заменой .bin на .json (миграция).
pub async fn restore_state(
    path: &str,
    exit_state: &RwLock<HashMap<String, PositionExitState>>,
    position_state: &mut HashMap<String, (bool, f64)>,
    sqs_at_entry: &RwLock<HashMap<String, u8>>,
    positions_from_okx: &[PositionFromOkx],
) -> Result<(), String> {
    let dump = if std::path::Path::new(path).exists() {
        let bytes = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
        bincode::deserialize::<StateDump>(&bytes).map_err(|e| e.to_string())?
    } else {
        let json_path = path.replace(".bin", ".json");
        if !std::path::Path::new(&json_path).exists() {
            return Ok(());
        }
        let content = tokio::fs::read_to_string(&json_path)
            .await
            .map_err(|e| e.to_string())?;
        serde_json::from_str::<StateDump>(&content).map_err(|e| e.to_string())?
    };

    let age_sec = chrono::Utc::now().timestamp() - dump.timestamp;
    if age_sec > MAX_DUMP_AGE_SEC {
        tracing::warn!("State dump too old ({}s), cold start", age_sec);
        return Ok(());
    }

    let okx_symbols: HashSet<String> = positions_from_okx.iter().map(|p| p.0.clone()).collect();
    let mut restored = 0usize;

    for (symbol, snapshot) in dump.positions {
        if !okx_symbols.contains(&symbol) {
            continue;
        }
        let mgn_mode = positions_from_okx
            .iter()
            .find(|p| p.0 == symbol)
            .map(|p| p.5.clone())
            .unwrap_or_else(|| "cross".to_string()); // index 5 = mgn_mode

        exit_state.write().await.insert(
            symbol.clone(),
            PositionExitState {
                symbol: symbol.clone(),
                side: snapshot.side,
                contracts: snapshot.contracts,
                entry_px: snapshot.entry_px,
                mgn_mode,
                trail: snapshot.trail,
                choc_threshold: snapshot.choc_threshold,
                choc_allow_red_pct: snapshot.choc_allow_red_pct,
                sl_eff: snapshot.sl_eff,
                be_long: snapshot.be_long.unwrap_or(0.0),
                be_short: snapshot.be_short.unwrap_or(0.0),
                tp1: snapshot.tp1,
                state: Arc::new(AtomicU8::new(EXIT_IDLE)),
                initial_contracts: snapshot.initial_contracts,
                tp_levels: snapshot.tp_levels.clone(),
                partials_taken: snapshot.partials_taken,
                tp_proximity_touches: snapshot.tp_proximity_touches.clone(),
                max_unrealized_pnl_pct: snapshot.max_unrealized_pnl_pct,
                entry_ts_ms: None, // при восстановлении из дампа journal пуст
                is_order_flow_entry: snapshot.is_order_flow_entry,
                is_early_entry: snapshot.is_early_entry,
                be_sl_sent_to_exchange: snapshot.be_sl_sent_to_exchange,
                tp_limits_placed_ts_ms: None, // после рестарта неизвестно — Watchdog не применяем к старым лимиткам
            },
        );
        position_state.insert(symbol.clone(), (snapshot.tp1_taken, snapshot.trail));
        sqs_at_entry
            .write()
            .await
            .insert(symbol.clone(), snapshot.sqs_at_entry as u8);
        restored += 1;
    }

    if restored > 0 {
        info!("Restored state for {} positions from dump", restored);
    }
    Ok(())
}

/// Сохранить позиции Sentinel в bincode. Atomic write: temp + fsync + rename.
///
/// Важно: пустой map **всё равно** записывается (как пустой `bincode`-map),
/// чтобы удалить ghost-позиции из `sentinel_state.bin` после synthetic-close /
/// стартового purge. До фикса пустой map молча пропускался, и файл хранил
/// стейл-позицию бесконечно — она «оживала» на каждом рестарте и снова
/// приводила к TG спаму CLOSE по несуществующим позициям.
pub async fn save_sentinel_state(
    path: &str,
    positions: &std::collections::HashMap<String, SentinelSnapshot>,
) -> Result<(), String> {
    let path_ref = Path::new(path);
    if let Some(parent) = path_ref.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| e.to_string())?;
        }
    }
    let bytes = bincode::serialize(positions).map_err(|e| e.to_string())?;
    let temp = sentinel_state_atomic_temp_path(path);
    let mut file = tokio::fs::File::create(&temp)
        .await
        .map_err(|e| e.to_string())?;
    file.write_all(&bytes).await.map_err(|e| e.to_string())?;
    file.sync_all().await.map_err(|e| e.to_string())?;
    drop(file);
    tokio::fs::rename(&temp, path)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Синхронный вариант — для startup-purge до запуска tokio-runtime и для
/// write-through сразу после synthetic-close (без await в горячем пути).
pub fn save_sentinel_state_sync(
    path: &str,
    positions: &std::collections::HashMap<String, SentinelSnapshot>,
) -> Result<(), String> {
    use std::io::Write;
    let path_ref = Path::new(path);
    if let Some(parent) = path_ref.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
    }
    let bytes = bincode::serialize(positions).map_err(|e| e.to_string())?;
    let temp = sentinel_state_atomic_temp_path(path);
    let mut file = std::fs::File::create(&temp).map_err(|e| e.to_string())?;
    file.write_all(&bytes).map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    drop(file);
    std::fs::rename(&temp, path).map_err(|e| e.to_string())?;
    Ok(())
}

/// Восстановить позиции Sentinel. Сначала .bin (bincode), при отсутствии — .json (миграция). Пустой файл/отсутствие — пустой HashMap.
pub async fn restore_sentinel_state(
    path: &str,
) -> Result<std::collections::HashMap<String, SentinelSnapshot>, String> {
    let map: std::collections::HashMap<String, SentinelSnapshot> =
        if std::path::Path::new(path).exists() {
            let bytes = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
            bincode::deserialize(&bytes).map_err(|e| e.to_string())?
        } else {
            let json_path = path.replace(".bin", ".json");
            if !std::path::Path::new(&json_path).exists() {
                return Ok(std::collections::HashMap::new());
            }
            let content = tokio::fs::read_to_string(&json_path)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::from_str(&content).map_err(|e| e.to_string())?
        };
    if !map.is_empty() {
        info!("Restored {} Sentinel positions from {}", map.len(), path);
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn ghost_snap(sym: &str) -> SentinelSnapshot {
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
            entry_ts_ms: 0,
            strategy: "RECOVERED".to_string(),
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
    fn save_empty_truncates_ghost_file_sync() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sentinel_state.bin");
        let p = path.to_str().unwrap().to_string();

        let mut with_ghost: HashMap<String, SentinelSnapshot> = HashMap::new();
        with_ghost.insert("BCH/USDT:USDT".to_string(), ghost_snap("BCH/USDT:USDT"));
        save_sentinel_state_sync(&p, &with_ghost).unwrap();
        assert!(std::path::Path::new(&p).exists());

        let empty: HashMap<String, SentinelSnapshot> = HashMap::new();
        save_sentinel_state_sync(&p, &empty).unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let reloaded = rt.block_on(restore_sentinel_state(&p)).unwrap();
        assert!(
            reloaded.is_empty(),
            "empty save_sentinel_state must truncate ghosts from disk (before fix: they survived)"
        );
    }

    #[test]
    fn save_empty_truncates_ghost_file_async() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("sentinel_state.bin");
        let p = path.to_str().unwrap().to_string();

        let mut with_ghost: HashMap<String, SentinelSnapshot> = HashMap::new();
        with_ghost.insert("XRP/USDT:USDT".to_string(), ghost_snap("XRP/USDT:USDT"));

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(save_sentinel_state(&p, &with_ghost)).unwrap();

        let empty: HashMap<String, SentinelSnapshot> = HashMap::new();
        rt.block_on(save_sentinel_state(&p, &empty)).unwrap();

        let reloaded = rt.block_on(restore_sentinel_state(&p)).unwrap();
        assert!(reloaded.is_empty());
    }
}
