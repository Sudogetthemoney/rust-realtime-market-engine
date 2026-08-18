//! Durable accounting / Telegram CLOSED outbox (restart-safe).
//!
//! Pending rows survive process restart. CLOSED is emitted exactly once per LifecycleId.

use crate::lifecycle_finalize::{
    closed_telegram_idempotency_key, ledger_ready_for_finalize, LifecycleFinalizeState,
};
use crate::sentinel_types::NotifyExitRequest;
use crate::trade_accounting::ClosedPnlRow;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountingOutboxRecord {
    pub lifecycle_id: String,
    pub symbol: String,
    pub entry_price: f64,
    pub entry_qty: f64,
    pub direction_long: bool,
    pub state: String,
    pub created_ms: u64,
    pub updated_ms: u64,
    /// Serialized NotifyExitRequest fields needed to emit CLOSED later.
    pub notify_json: String,
}

#[derive(Debug, Default)]
pub struct AccountingOutbox {
    path: PathBuf,
    emitted_path: PathBuf,
    pending: Mutex<Vec<AccountingOutboxRecord>>,
    emitted: Mutex<HashSet<String>>,
}

impl AccountingOutbox {
    pub fn open(state_dir: &Path) -> Self {
        let _ = std::fs::create_dir_all(state_dir);
        let path = state_dir.join("accounting_outbox.jsonl");
        let emitted_path = state_dir.join("closed_telegram_emitted.jsonl");
        let mut pending = Vec::new();
        if path.exists() {
            if let Ok(f) = File::open(&path) {
                for line in BufReader::new(f).lines().flatten() {
                    if let Ok(rec) = serde_json::from_str::<AccountingOutboxRecord>(&line) {
                        if rec.state != "TELEGRAM_NOTIFIED" && rec.state != "DONE" {
                            pending.push(rec);
                        }
                    }
                }
            }
        }
        let mut emitted = HashSet::new();
        if emitted_path.exists() {
            if let Ok(f) = File::open(&emitted_path) {
                for line in BufReader::new(f).lines().flatten() {
                    let key = line.trim();
                    if !key.is_empty() {
                        emitted.insert(key.to_string());
                    }
                }
            }
        }
        Self {
            path,
            emitted_path,
            pending: Mutex::new(pending),
            emitted: Mutex::new(emitted),
        }
    }

    pub fn pending_count(&self) -> usize {
        self.pending.lock().map(|g| g.len()).unwrap_or(0)
    }

    pub fn is_closed_emitted(&self, lifecycle_id: &str) -> bool {
        let key = closed_telegram_idempotency_key(lifecycle_id);
        self.emitted
            .lock()
            .map(|g| g.contains(&key))
            .unwrap_or(true)
    }

    pub fn mark_closed_emitted(&self, lifecycle_id: &str) -> bool {
        let key = closed_telegram_idempotency_key(lifecycle_id);
        let mut g = match self.emitted.lock() {
            Ok(m) => m,
            Err(_) => return false,
        };
        if !g.insert(key.clone()) {
            return false;
        }
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.emitted_path)
        {
            let _ = writeln!(f, "{}", key);
        }
        true
    }

    pub fn enqueue_flat_pending(&self, req: &NotifyExitRequest, now_ms: u64) {
        let lifecycle_id = req.open_order_id.as_str().trim().to_string();
        if lifecycle_id.is_empty() {
            tracing::warn!(
                target: "strategy",
                "[ACCOUNTING_OUTBOX_SKIP] empty lifecycle_id symbol={}",
                req.symbol.as_str()
            );
            return;
        }
        if self.is_closed_emitted(&lifecycle_id) {
            return;
        }
        let notify_json = match serde_json::to_string(&NotifyExitWire::from(req)) {
            Ok(s) => s,
            Err(_) => return,
        };
        let rec = AccountingOutboxRecord {
            lifecycle_id: lifecycle_id.clone(),
            symbol: req.symbol.as_str().to_string(),
            entry_price: req.entry_price,
            entry_qty: req.contracts_opened_max.max(req.fill_sz),
            direction_long: req.direction_long,
            state: format!("{:?}", LifecycleFinalizeState::FlatPendingAccounting),
            created_ms: now_ms,
            updated_ms: now_ms,
            notify_json,
        };
        {
            let mut g = match self.pending.lock() {
                Ok(m) => m,
                Err(_) => return,
            };
            if g.iter().any(|r| r.lifecycle_id == lifecycle_id) {
                return;
            }
            g.push(rec.clone());
        }
        self.append_line(&rec);
        tracing::info!(
            target: "strategy",
            "[ACCOUNTING_OUTBOX_ENQUEUE] lifecycle_id={} symbol={} state=FLAT_PENDING_ACCOUNTING",
            lifecycle_id,
            req.symbol.as_str()
        );
    }

    fn append_line(&self, rec: &AccountingOutboxRecord) {
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            if let Ok(line) = serde_json::to_string(rec) {
                let _ = writeln!(f, "{}", line);
            }
        }
    }

    pub fn snapshot_pending(&self) -> Vec<AccountingOutboxRecord> {
        self.pending.lock().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn mark_done(&self, lifecycle_id: &str, now_ms: u64) {
        if let Ok(mut g) = self.pending.lock() {
            g.retain(|r| r.lifecycle_id != lifecycle_id);
        }
        let rec = AccountingOutboxRecord {
            lifecycle_id: lifecycle_id.to_string(),
            symbol: String::new(),
            entry_price: 0.0,
            entry_qty: 0.0,
            direction_long: true,
            state: "TELEGRAM_NOTIFIED".into(),
            created_ms: now_ms,
            updated_ms: now_ms,
            notify_json: String::new(),
        };
        self.append_line(&rec);
    }

    /// Attempt to finalize one pending record from ledger rows.
    pub fn try_finalize_from_rows(
        &self,
        rec: &AccountingOutboxRecord,
        rows: &[ClosedPnlRow],
    ) -> Option<(f64, f64, f64, NotifyExitWire)> {
        if self.is_closed_emitted(&rec.lifecycle_id) {
            return None;
        }
        let (net, vwap, qty) = ledger_ready_for_finalize(rows, rec.entry_price, rec.entry_qty)?;
        let wire: NotifyExitWire = serde_json::from_str(&rec.notify_json).ok()?;
        Some((net, vwap, qty, wire))
    }
}

/// Wire format for durable NotifyExitRequest (subset / serde-friendly).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotifyExitWire {
    pub symbol: String,
    pub order_id: String,
    pub open_order_id: String,
    pub direction_long: bool,
    pub entry_price: f64,
    pub fill_px: f64,
    pub fill_sz: f64,
    pub reason: String,
    pub hold_duration_ms: u64,
    pub tp0_hit: bool,
    pub tp1_hit: bool,
    pub tp2_hit: bool,
    pub be_triggered: bool,
    pub strategy: String,
    pub contracts_opened_max: f64,
    pub initial_risk_px: f64,
    pub initial_sl_price: f64,
    pub tick_size: f64,
    pub record_session_stats: bool,
    pub synthetic_recovery: bool,
    pub max_unrealized_pct: f64,
    pub max_adverse_pct: f64,
    pub sl_updates_count: u8,
    pub confidence_score: u8,
    pub entry_obi: f64,
    pub entry_vpin: f64,
    pub sl_price_final: f64,
    pub close_latency_ms: u64,
    pub smart_trail_confirmed: bool,
    pub smart_trail_update_count: u32,
    pub smart_trail_last_confirmed_sl: f64,
}

impl From<&NotifyExitRequest> for NotifyExitWire {
    fn from(r: &NotifyExitRequest) -> Self {
        Self {
            symbol: r.symbol.as_str().to_string(),
            order_id: r.order_id.as_str().to_string(),
            open_order_id: r.open_order_id.as_str().to_string(),
            direction_long: r.direction_long,
            entry_price: r.entry_price,
            fill_px: r.fill_px,
            fill_sz: r.fill_sz,
            reason: r.reason.as_str().to_string(),
            hold_duration_ms: r.hold_duration_ms,
            tp0_hit: r.tp0_hit,
            tp1_hit: r.tp1_hit,
            tp2_hit: r.tp2_hit,
            be_triggered: r.be_triggered,
            strategy: r.strategy.as_str().to_string(),
            contracts_opened_max: r.contracts_opened_max,
            initial_risk_px: r.initial_risk_px,
            initial_sl_price: r.initial_sl_price,
            tick_size: r.tick_size,
            record_session_stats: r.record_session_stats,
            synthetic_recovery: r.synthetic_recovery,
            max_unrealized_pct: r.max_unrealized_pct,
            max_adverse_pct: r.max_adverse_pct,
            sl_updates_count: r.sl_updates_count,
            confidence_score: r.confidence_score,
            entry_obi: r.entry_obi,
            entry_vpin: r.entry_vpin,
            sl_price_final: r.sl_price_final,
            close_latency_ms: r.close_latency_ms,
            smart_trail_confirmed: r.smart_trail_confirmed,
            smart_trail_update_count: r.smart_trail_update_count,
            smart_trail_last_confirmed_sl: r.smart_trail_last_confirmed_sl,
        }
    }
}

impl NotifyExitWire {
    pub fn to_request(&self) -> NotifyExitRequest {
        use crate::sentinel_types::{
            close_reason_buf, order_id_buf, strategy_name_buf, symbol_buf, NotifyTpFlags,
        };
        NotifyExitRequest {
            symbol: symbol_buf(&self.symbol),
            order_id: order_id_buf(&self.order_id),
            direction_long: self.direction_long,
            entry_price: self.entry_price,
            fill_px: self.fill_px,
            exit_fill_estimated: false,
            synthetic_recovery: self.synthetic_recovery,
            fill_sz: self.fill_sz,
            reason: close_reason_buf(&self.reason),
            hold_duration_ms: self.hold_duration_ms,
            tp0_hit: self.tp0_hit,
            tp1_hit: self.tp1_hit,
            tp2_hit: self.tp2_hit,
            tp_flags: NotifyTpFlags {
                t0: self.tp0_hit,
                t1: self.tp1_hit,
                t2: self.tp2_hit,
            },
            max_unrealized_pct: self.max_unrealized_pct,
            max_adverse_pct: self.max_adverse_pct,
            sl_updates_count: self.sl_updates_count,
            be_triggered: self.be_triggered,
            be_sl_pending_exchange_ack: false,
            be_sl_requested_not_confirmed: false,
            be_sl_exchange_reject_events: 0,
            strategy: strategy_name_buf(&self.strategy),
            confidence_score: self.confidence_score,
            entry_obi: self.entry_obi,
            entry_vpin: self.entry_vpin,
            contracts_opened_max: self.contracts_opened_max,
            close_latency_ms: self.close_latency_ms,
            sl_price_final: self.sl_price_final,
            smart_trail_confirmed: self.smart_trail_confirmed,
            smart_trail_update_count: self.smart_trail_update_count,
            smart_trail_last_confirmed_sl: self.smart_trail_last_confirmed_sl,
            initial_risk_px: self.initial_risk_px,
            initial_sl_price: self.initial_sl_price,
            open_order_id: order_id_buf(&self.open_order_id),
            tick_size: self.tick_size,
            record_session_stats: self.record_session_stats,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trade_accounting::ClosedPnlRow;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir() -> PathBuf {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p = std::env::temp_dir().join(format!("ns_outbox_{ms}"));
        let _ = std::fs::create_dir_all(&p);
        p
    }

    #[test]
    fn restart_recovers_pending_and_emits_once() {
        let dir = tmp_dir();
        let box1 = AccountingOutbox::open(&dir);
        let wire = NotifyExitWire {
            symbol: "ADA/USDT:USDT".into(),
            order_id: "sl".into(),
            open_order_id: "life-ada".into(),
            direction_long: true,
            entry_price: 0.1999,
            fill_px: 0.2,
            fill_sz: 24937.0,
            reason: "SL".into(),
            hold_duration_ms: 1000,
            tp0_hit: true,
            tp1_hit: true,
            tp2_hit: false,
            be_triggered: true,
            strategy: "MOMENTUM_V3_LIMIT_PULLBACK".into(),
            contracts_opened_max: 24937.0,
            initial_risk_px: 0.0004,
            initial_sl_price: 0.1995,
            tick_size: 0.0001,
            record_session_stats: true,
            synthetic_recovery: false,
            max_unrealized_pct: 0.0,
            max_adverse_pct: 0.0,
            sl_updates_count: 1,
            confidence_score: 1,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            sl_price_final: 0.2,
            close_latency_ms: 0,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: 0.0,
        };
        let req = wire.to_request();
        box1.enqueue_flat_pending(&req, 1);
        assert_eq!(box1.pending_count(), 1);

        // Restart
        let box2 = AccountingOutbox::open(&dir);
        assert_eq!(box2.pending_count(), 1);
        let rows = vec![
            ClosedPnlRow {
                order_id: "sl".into(),
                closed_qty: 8230.0,
                avg_entry_price: 0.1999,
                avg_exit_price: 0.2,
                closed_pnl: -0.4113354,
                create_type: "CreateByStopLoss".into(),
                stop_order_type: "StopLoss".into(),
                order_type: "Market".into(),
            },
            ClosedPnlRow {
                order_id: "tp1".into(),
                closed_qty: 8229.0,
                avg_entry_price: 0.1999,
                avg_exit_price: 0.2004,
                closed_pnl: 3.45568626,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
            ClosedPnlRow {
                order_id: "tp0".into(),
                closed_qty: 8478.0,
                avg_entry_price: 0.1999,
                avg_exit_price: 0.2002,
                closed_pnl: 1.86499044,
                create_type: "CreateByUser".into(),
                stop_order_type: "".into(),
                order_type: "Limit".into(),
            },
        ];
        let rec = box2.snapshot_pending().into_iter().next().unwrap();
        let (net, _, _, _) = box2.try_finalize_from_rows(&rec, &rows).expect("ready");
        assert!((net - 4.9093413).abs() < 1e-6);
        assert!(box2.mark_closed_emitted("life-ada"));
        assert!(!box2.mark_closed_emitted("life-ada")); // exactly once
        box2.mark_done("life-ada", 2);

        let box3 = AccountingOutbox::open(&dir);
        assert!(box3.is_closed_emitted("life-ada"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn ws_rest_duplicate_one_closed() {
        let dir = tmp_dir();
        let box1 = AccountingOutbox::open(&dir);
        assert!(box1.mark_closed_emitted("life-eth"));
        assert!(!box1.mark_closed_emitted("life-eth"));
        let box2 = AccountingOutbox::open(&dir);
        assert!(box2.is_closed_emitted("life-eth"));
        assert!(!box2.mark_closed_emitted("life-eth"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
