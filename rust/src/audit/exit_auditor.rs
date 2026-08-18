//! P5-2: неблокирующая запись `TradeExitRecord` в JSONL.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};

use flume::TrySendError;

use crate::audit::trade_exit_record::TradeExitRecord;

const QUEUE_CAP: usize = 4096;

pub struct ExitAuditor {
    tx: flume::Sender<TradeExitRecord>,
    dropped_count: AtomicU64,
}

fn writer_loop(rx: flume::Receiver<TradeExitRecord>, path: std::path::PathBuf) {
    let mut file = match OpenOptions::new().append(true).create(true).open(&path) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!("[EXIT_AUDIT] open {} failed: {}", path.display(), e);
            return;
        }
    };
    let mut count: u64 = 0;
    while let Ok(record) = rx.recv() {
        if let Ok(line) = serde_json::to_string(&record) {
            let _ = writeln!(file, "{}", line);
            count = count.wrapping_add(1);
            if count % 10 == 0 {
                let _ = file.sync_all();
            }
        }
    }
}

impl ExitAuditor {
    pub fn new(path: impl AsRef<std::path::Path>) -> Self {
        let path_buf = path.as_ref().to_path_buf();
        let (tx, rx) = flume::bounded::<TradeExitRecord>(QUEUE_CAP);
        match std::thread::Builder::new()
            .name("exit_audit_writer".into())
            .spawn(move || writer_loop(rx, path_buf))
        {
            Ok(_) => {}
            Err(e) => {
                tracing::error!(
                    target: "audit",
                    "[EXIT_AUDIT_WORKER_START_FAILED] action=disable_exit_audit_writer error={}",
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

    #[inline]
    pub fn append(&self, record: TradeExitRecord) {
        match self.tx.try_send(record) {
            Ok(()) => {}
            Err(TrySendError::Full(record)) => {
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "audit",
                    "[EXIT_AUDIT_RECORD_DROPPED] reason=queue_full symbol={} strategy={} direction={} exit_reason={} close_reason_resolved={} action=record_dropped",
                    record.symbol,
                    record.strategy,
                    record.direction,
                    record.exit_reason,
                    record.close_reason_resolved,
                );
            }
            Err(TrySendError::Disconnected(record)) => {
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    target: "audit",
                    "[EXIT_AUDIT_RECORD_DROPPED] reason=writer_disconnected symbol={} strategy={} direction={} exit_reason={} close_reason_resolved={} action=record_dropped",
                    record.symbol,
                    record.strategy,
                    record.direction,
                    record.exit_reason,
                    record.close_reason_resolved,
                );
            }
        }
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }
}
