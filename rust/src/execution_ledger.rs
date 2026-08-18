//! Exchange-truth execution ledger (V3.1).
//!
//! Never infer maker from Limit intent — persist WS/REST execution fields.

use serde::Serialize;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

/// One exchange execution row.
#[derive(Clone, Debug, Serialize)]
pub struct ExecutionLedgerRow {
    pub strategy: String,
    pub setup_id: String,
    pub symbol: String,
    pub side: String,
    pub order_id: String,
    pub exec_id: String,
    pub exec_time_ms: u64,
    pub leg: String,
    pub price: f64,
    pub qty: f64,
    pub is_maker: Option<bool>,
    pub exec_fee: Option<f64>,
    pub order_type: String,
    pub time_in_force: String,
    pub fee_bps: Option<f64>,
    pub liquidity: String,
}

/// Append-only JSONL ledger under `logs/execution_ledger.jsonl` (cwd-relative).
pub struct ExecutionLedger {
    path: PathBuf,
    lock: Mutex<()>,
}

impl ExecutionLedger {
    pub fn default_path() -> PathBuf {
        PathBuf::from("logs/execution_ledger.jsonl")
    }

    pub fn new(path: PathBuf) -> Self {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        Self {
            path,
            lock: Mutex::new(()),
        }
    }

    pub fn append(&self, row: &ExecutionLedgerRow) -> std::io::Result<()> {
        let _g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        serde_json::to_writer(&mut f, row).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
        })?;
        f.write_all(b"\n")?;
        Ok(())
    }
}

/// Build fee_bps from fee + px*qty when possible.
pub fn row_fee_bps(price: f64, qty: f64, exec_fee: Option<f64>) -> Option<f64> {
    let fee = exec_fee?;
    crate::fee_bps::fee_usdt_to_bps(fee, price * qty)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn persists_exec_fee_exec_id_is_maker() {
        let dir = tempfile_dir();
        let path = dir.join("execution_ledger.jsonl");
        let led = ExecutionLedger::new(path.clone());
        let row = ExecutionLedgerRow {
            strategy: "MOMENTUM_V3_LIMIT_PULLBACK".into(),
            setup_id: "s1".into(),
            symbol: "BCH/USDT:USDT".into(),
            side: "Buy".into(),
            order_id: "oid".into(),
            exec_id: "eid".into(),
            exec_time_ms: 1,
            leg: "ENTRY".into(),
            price: 216.0,
            qty: 23.08,
            is_maker: Some(false),
            exec_fee: Some(2.741904),
            order_type: "Limit".into(),
            time_in_force: "GTC".into(),
            fee_bps: row_fee_bps(216.0, 23.08, Some(2.741904)),
            liquidity: "taker".into(),
        };
        led.append(&row).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("\"exec_id\":\"eid\""));
        assert!(text.contains("\"is_maker\":false"));
        assert!(text.contains("\"exec_fee\":2.741904"));
        assert!(text.contains("\"liquidity\":\"taker\""));
        let _ = fs::remove_dir_all(&dir);
    }

    fn tempfile_dir() -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "ns_exec_ledger_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }
}
