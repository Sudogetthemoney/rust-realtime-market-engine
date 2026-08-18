//! HFT-grade: запись каждой сделки в бинарный лог (bincode, length-prefixed) без блокировки горячего пути.
//! Step 7: bincode вместо jsonl — в 5–10 раз быстрее и меньше нагрузка на диск.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Путь к файлу лога сделок (append, binary).
pub const TRADES_JSONL_PATH: &str = "trades.bin";

/// Размер очереди: достаточный для пиковых нагрузок, без задержек на hot path.
const AUDIT_QUEUE_CAPACITY: usize = 8192;

/// Одна запись о закрытой сделке. Сериализуется bincode в writer (length-prefixed).
/// Поля v2 с `#[serde(default)]` — совместимость при чтении старых дампов (если десериализуют через serde JSON).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct TradeRecord {
    pub ts_utc_ms: u64,
    pub symbol: String,
    pub side: String,
    pub pnl_usd: Option<f64>,
    pub exit_reason: String,
    pub close_fill_price: f64,
    pub close_fill_size: f64,
    #[serde(default)]
    pub strategy: String,
    #[serde(default)]
    pub entry_price: f64,
    #[serde(default)]
    pub exit_price: f64,
    #[serde(default)]
    pub direction_long: bool,
    #[serde(default)]
    pub hold_time_ms: u64,
    /// Направленное ценовое движение вход→выход в bps (long: (exit-entry)/entry×1e4).
    #[serde(default)]
    pub slippage_bps: f64,
}

enum TradeAuditMsg {
    Record(TradeRecord),
    /// P1-2: принудительный сброс буфера на диск перед аварийным выходом.
    Flush,
}

/// Неблокирующий аудитор: strategy только отправляет в канал, запись — в отдельном потоке.
pub struct TradeAuditor {
    tx: flume::Sender<TradeAuditMsg>,
    /// Счётчик отброшенных записей при переполнении очереди (для мониторинга).
    dropped_count: AtomicU64,
}

fn writer_loop(rx: flume::Receiver<TradeAuditMsg>, path: std::path::PathBuf) {
    let mut file = match OpenOptions::new().create(true).append(true).open(&path) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!("[AUDIT] trades.bin open failed: {}", e);
            return;
        }
    };
    let mut write_count: u64 = 0;
    while let Ok(msg) = rx.recv() {
        match msg {
            TradeAuditMsg::Flush => {
                let _ = file.flush();
                let _ = file.sync_all();
                tracing::info!("[AUDIT] flush completed (emergency signal)");
            }
            TradeAuditMsg::Record(record) => {
                match bincode::serialize(&record) {
                    Ok(bytes) => {
                        let len = bytes.len() as u32;
                        if file.write_all(&len.to_le_bytes()).is_err()
                            || file.write_all(&bytes).is_err()
                        {
                            tracing::warn!("[AUDIT] trades.bin write error");
                        }
                    }
                    Err(_) => continue,
                }
                write_count = write_count.wrapping_add(1);
                if write_count % 50 == 0 {
                    let _ = file.sync_all();
                } else {
                    let _ = file.flush();
                }
            }
        }
    }
    let _ = file.flush();
    let _ = file.sync_all();
}

impl TradeAuditor {
    /// Создаёт аудитор и запускает фоновый поток записи. Hot path только try_send.
    pub fn new(path: impl AsRef<Path>) -> Self {
        let path_buf = path.as_ref().to_path_buf();
        let (tx, rx) = flume::bounded(AUDIT_QUEUE_CAPACITY);
        match std::thread::Builder::new()
            .name("trade_audit_writer".into())
            .spawn(move || writer_loop(rx, path_buf))
        {
            Ok(_) => {}
            Err(e) => {
                tracing::error!(
                    target: "audit",
                    "[TRADE_AUDIT_WORKER_START_FAILED] action=disable_trade_audit_writer error={}",
                    e
                );
                // Receiver `rx` lives in the dropped closure; dropping it disconnects `tx` safely.
            }
        }
        Self {
            tx,
            dropped_count: AtomicU64::new(0),
        }
    }

    /// P1-2: сигнал writer thread сбросить буфер (перед `exit(1)`).
    pub fn signal_flush(&self) {
        match self.tx.try_send(TradeAuditMsg::Flush) {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    target: "audit",
                    "[TRADE_AUDIT_TRYSEND_FAILED] channel=trade_auditor event=flush action=drop_flush_event err={}",
                    e
                );
            }
        }
    }

    /// Неблокирующая отправка записи в очередь. Никогда не блокирует вызывающий поток.
    #[inline(always)]
    pub fn append_trade(&self, record: &TradeRecord) -> Result<(), ()> {
        match self.tx.try_send(TradeAuditMsg::Record(record.clone())) {
            Ok(()) => Ok(()),
            Err(flume::TrySendError::Full(_)) => {
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
                Err(())
            }
            Err(flume::TrySendError::Disconnected(_)) => Err(()),
        }
    }

    /// Количество записей, отброшенных из-за переполнения очереди (для алертов/метрик).
    pub fn dropped_count(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }
}
