//! P5-3: Signal Logger — JSONL + follow-up строки.

use std::collections::VecDeque;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use dashmap::DashMap;
use serde_json::json;

use crate::audit::signal_record::SignalRecord;

const QUEUE_CAP: usize = 8192;
const PENDING_CAP: usize = 10_000;

pub struct PendingSignal {
    pub signal_id: u64,
    pub symbol: String,
    pub direction_long: bool,
    pub entry_price: f64,
    pub ts_ms: u64,
    pub sent_1m: bool,
    pub sent_5m: bool,
    pub sent_15m: bool,
}

enum SignalMessage {
    New(SignalRecord),
    FollowUp {
        signal_id: u64,
        price_1m: Option<f64>,
        price_5m: Option<f64>,
        price_15m: Option<f64>,
        hypo_1m: Option<f64>,
        hypo_5m: Option<f64>,
        hypo_15m: Option<f64>,
    },
}

fn writer_loop(rx: flume::Receiver<SignalMessage>, path: std::path::PathBuf) {
    let mut file = match std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(&path)
    {
        Ok(f) => f,
        Err(e) => {
            tracing::error!("[SIGNAL_LOG] open {} failed: {}", path.display(), e);
            return;
        }
    };
    let mut count: u64 = 0;
    while let Ok(msg) = rx.recv() {
        let line = match msg {
            SignalMessage::New(record) => serde_json::to_string(&record).unwrap_or_default(),
            SignalMessage::FollowUp {
                signal_id,
                price_1m,
                price_5m,
                price_15m,
                hypo_1m,
                hypo_5m,
                hypo_15m,
            } => serde_json::to_string(&json!({
                "record_type": "followup",
                "signal_id": signal_id,
                "price_1m": price_1m,
                "price_5m": price_5m,
                "price_15m": price_15m,
                "hypothetical_pnl_1m_pct": hypo_1m,
                "hypothetical_pnl_5m_pct": hypo_5m,
                "hypothetical_pnl_15m_pct": hypo_15m,
            }))
            .unwrap_or_default(),
        };
        let _ = writeln!(file, "{}", line);
        count = count.wrapping_add(1);
        if count % 20 == 0 {
            let _ = file.sync_all();
        }
    }
}

/// `throttle_ms`: 0 = без throttling; иначе не чаще одной записи на (symbol, strategy, direction) за окно.
/// `None` — логирование сигналов выключено (`SENTINEL_SIGNAL_LOG_ENABLED=false`).
pub fn new_signal_logger(path: &str, throttle_ms: u64) -> Option<Arc<SignalLogger>> {
    let (tx, rx) = flume::bounded::<SignalMessage>(QUEUE_CAP);
    let counter = Arc::new(AtomicU64::new(0));
    let pending = Arc::new(Mutex::new(VecDeque::<PendingSignal>::new()));
    let path = path.to_string();
    if let Err(e) = std::thread::Builder::new()
        .name("signal_log_writer".into())
        .spawn(move || writer_loop(rx, path.into()))
    {
        tracing::error!(
            target: "audit",
            "[SIGNAL_LOGGER_WORKER_START_FAILED] reason=thread_spawn_failed err={}",
            e
        );
        return None;
    }
    Some(Arc::new(SignalLogger {
        tx,
        signal_id_counter: counter,
        pending,
        last_logged: Arc::new(DashMap::new()),
        throttle_ms,
    }))
}

pub struct SignalLogger {
    tx: flume::Sender<SignalMessage>,
    pub signal_id_counter: Arc<AtomicU64>,
    pub pending: Arc<Mutex<VecDeque<PendingSignal>>>,
    last_logged: Arc<DashMap<(String, String, String), u64>>,
    throttle_ms: u64,
}

impl SignalLogger {
    /// `Some((signal_id, published_wall_ms))` after JSONL queue accepted; `None` if throttled or queue full.
    pub fn log_signal(&self, mut record: SignalRecord) -> Option<(u64, u64)> {
        if self.throttle_ms > 0 {
            let key = (
                record.symbol.clone(),
                record.strategy.clone(),
                record.direction.clone(),
            );
            let now = record.ts_ms;
            if let Some(last) = self.last_logged.get(&key) {
                if now.saturating_sub(*last) < self.throttle_ms {
                    return None;
                }
            }
            self.last_logged.insert(key, now);
        }
        let id = self.signal_id_counter.fetch_add(1, Ordering::Relaxed);
        record.signal_id = id;
        {
            let mut pending = match self.pending.lock() {
                Ok(g) => g,
                Err(_) => {
                    tracing::warn!(
                        target: "audit",
                        "[SIGNAL_LOGGER_MUTEX_POISONED] component=pending action=skip_append reason=mutex_poisoned function=log_signal"
                    );
                    return None;
                }
            };
            let direction_long = record.direction.eq_ignore_ascii_case("LONG");
            pending.push_back(PendingSignal {
                signal_id: id,
                symbol: record.symbol.clone(),
                direction_long,
                entry_price: record.price,
                ts_ms: record.ts_ms,
                sent_1m: false,
                sent_5m: false,
                sent_15m: false,
            });
            while pending.len() > PENDING_CAP {
                pending.pop_front();
            }
        }
        let published_wall_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        match self.tx.try_send(SignalMessage::New(record)) {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    target: "audit",
                    "[SIGNAL_LOGGER_TRYSEND_FAILED] channel=signal_logger event=new action=drop_audit_event err={}",
                    e
                );
                return None;
            }
        }
        Some((id, published_wall_ms))
    }

    pub fn send_followup(
        &self,
        signal_id: u64,
        entry_price: f64,
        direction_long: bool,
        price_1m: Option<f64>,
        price_5m: Option<f64>,
        price_15m: Option<f64>,
    ) {
        let calc_hypo = |exit_price: Option<f64>| -> Option<f64> {
            exit_price.map(|p| {
                let e = entry_price.max(1e-12);
                if direction_long {
                    (p - e) / e * 100.0
                } else {
                    (e - p) / e * 100.0
                }
            })
        };
        match self.tx.try_send(SignalMessage::FollowUp {
            signal_id,
            price_1m,
            price_5m,
            price_15m,
            hypo_1m: calc_hypo(price_1m),
            hypo_5m: calc_hypo(price_5m),
            hypo_15m: calc_hypo(price_15m),
        }) {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    target: "audit",
                    "[SIGNAL_LOGGER_TRYSEND_FAILED] channel=signal_logger event=follow_up action=drop_audit_event err={}",
                    e
                );
            }
        }
    }
}
