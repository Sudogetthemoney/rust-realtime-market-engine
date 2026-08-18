//! P5-1: неблокирующая запись `TradeEntryRecord` в JSONL.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};

use flume::TrySendError;

use crate::audit::trade_entry_record::TradeEntryRecord;

const QUEUE_CAP: usize = 4096;

pub struct EntryAuditor {
    tx: flume::Sender<TradeEntryRecord>,
    dropped_count: AtomicU64,
}

fn writer_loop(rx: flume::Receiver<TradeEntryRecord>, path: std::path::PathBuf) {
    let mut file = match OpenOptions::new().append(true).create(true).open(&path) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!("[ENTRY_AUDIT] open {} failed: {}", path.display(), e);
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

impl EntryAuditor {
    pub fn new(path: impl AsRef<std::path::Path>) -> Self {
        let path_buf = path.as_ref().to_path_buf();
        let (tx, rx) = flume::bounded::<TradeEntryRecord>(QUEUE_CAP);
        match std::thread::Builder::new()
            .name("entry_audit_writer".into())
            .spawn(move || writer_loop(rx, path_buf))
        {
            Ok(_) => {}
            Err(e) => {
                tracing::error!(
                    target: "audit",
                    "[ENTRY_AUDIT_WORKER_START_FAILED] action=disable_entry_audit_writer error={}",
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
    pub fn append(&self, record: TradeEntryRecord) {
        match self.tx.try_send(record) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "audit", "[ENTRY_AUDIT_RECORD_DROPPED] reason=queue_full action=record_dropped");
            }
            Err(TrySendError::Disconnected(_)) => {
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    target: "audit",
                    "[ENTRY_AUDIT_RECORD_DROPPED] reason=writer_disconnected action=record_dropped"
                );
            }
        }
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }
}
