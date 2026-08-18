//! Модуль журнала: запись trade_history.csv + trades_history.jsonl (ТЗ логирование).
//! Гарантированная запись: flush после каждой строки (CSV и JSONL).

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use chrono::Utc;

pub struct TradeJournal {
    file_path: String,
    /// JSONL путь (тот же каталог, trades_history.jsonl) для полной детализации событий.
    jsonl_path: String,
}

impl TradeJournal {
    pub fn new(file_path: &str) -> Self {
        if let Some(parent) = Path::new(file_path).parent() {
            let _ = fs::create_dir_all(parent);
        }
        let jsonl_path = Path::new(file_path)
            .parent()
            .unwrap_or(Path::new("."))
            .join("trades_history.jsonl")
            .to_string_lossy()
            .to_string();
        let journal = Self {
            file_path: file_path.to_string(),
            jsonl_path,
        };
        journal.init_header();
        journal
    }

    fn init_header(&self) {
        let path = Path::new(&self.file_path);
        let exists = path.exists();
        let is_empty = path.metadata().map(|m| m.len() == 0).unwrap_or(true);

        if !exists || is_empty {
            if let Ok(mut file) = OpenOptions::new()
                .create(true)
                .write(true)
                .append(true)
                .open(&self.file_path)
            {
                let _ = writeln!(
                    file,
                    "Timestamp,Symbol,Side,Action,Price,Size,Leverage,SQS_Score,Exit_Reason,PnL_USD,PnL_Pct,Latency_ms,Partials_Taken,Max_Unrealized_Pnl_Pct,Tp_Proximity_Triggers,R_Multiple_Achieved"
                );
                let _ = file.flush();
            } else {
                tracing::warn!(
                    "Failed to open trade journal for header: {}",
                    self.file_path
                );
            }
        }
    }

    /// Записать OPEN в CSV и JSONL, сразу flush.
    pub fn log_open(
        &self,
        symbol: &str,
        side: &str,
        entry_price: f64,
        size: f64,
        leverage: f64,
        sqs: i32,
        entry_reason: &str,
        sl_price: f64,
        tp_prices: &[f64],
        latency_ms: Option<u64>,
    ) {
        let timestamp = Utc::now().to_rfc3339();
        let lat_str = latency_ms
            .map(|v| v.to_string())
            .unwrap_or_else(|| "N/A".into());
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.file_path)
        {
            let record = format!(
                "{},{},{},OPEN,{:.6},{:.6},{:.1},{},N/A,0.0,0.0,{},,,,",
                timestamp, symbol, side, entry_price, size, leverage, sqs, lat_str
            );
            if writeln!(file, "{}", record).is_ok() {
                let _ = file.flush();
            }
        } else {
            tracing::warn!("[JOURNAL] Could not open CSV for OPEN: {}", self.file_path);
        }
        let json_event = serde_json::json!({
            "event": "Open",
            "timestamp": Utc::now().timestamp(),
            "symbol": symbol,
            "side": side,
            "entry_price": entry_price,
            "size": size,
            "leverage": leverage,
            "sqs": sqs,
            "entry_reason": entry_reason,
            "sl_price": sl_price,
            "tp_prices": tp_prices,
            "latency_ms": latency_ms
        });
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.jsonl_path)
        {
            if writeln!(f, "{}", json_event).is_ok() {
                let _ = f.flush();
            }
        }
    }

    /// Пишет одну строку в CSV и сбрасывает буфер на диск.
    /// Exit Strategy v2: опциональные колонки partials_taken, max_unrealized_pnl_pct, tp_proximity_triggers, r_multiple_achieved.
    pub fn log_trade(
        &self,
        symbol: &str,
        side: &str,
        action: &str,
        price: f64,
        size: f64,
        leverage: f64,
        sqs_score: Option<f64>,
        reason: &str,
        pnl_usd: Option<f64>,
        pnl_pct: Option<f64>,
        latency_ms: Option<u64>,
    ) {
        self.log_trade_extended(
            symbol, side, action, price, size, leverage, sqs_score, reason, pnl_usd, pnl_pct,
            latency_ms, None, None, None, None,
        );
    }

    /// То же, что log_trade, с полями Exit Strategy v2 (для PARTIAL_TP и CLOSE).
    pub fn log_trade_extended(
        &self,
        symbol: &str,
        side: &str,
        action: &str,
        price: f64,
        size: f64,
        leverage: f64,
        sqs_score: Option<f64>,
        reason: &str,
        pnl_usd: Option<f64>,
        pnl_pct: Option<f64>,
        latency_ms: Option<u64>,
        partials_taken: Option<u8>,
        max_unrealized_pnl_pct: Option<f64>,
        tp_proximity_triggers: Option<u8>,
        r_multiple_achieved: Option<f64>,
    ) {
        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.file_path)
        {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!("[JOURNAL] Could not open file: {}", e);
                return;
            }
        };

        let timestamp = Utc::now().to_rfc3339();
        let sqs_str = sqs_score.map_or("N/A".to_string(), |v| format!("{:.1}", v));
        let pnl_str = pnl_usd.map_or("0.0".to_string(), |v| format!("{:.2}", v));
        let pnl_pct_str = pnl_pct.map_or("0.0".to_string(), |v| format!("{:.2}", v));
        let lat_str = latency_ms.map_or("N/A".to_string(), |v| v.to_string());
        let part_str = partials_taken.map_or("".to_string(), |v| v.to_string());
        let max_unreal_str = max_unrealized_pnl_pct.map_or("".to_string(), |v| format!("{:.2}", v));
        let prox_str = tp_proximity_triggers.map_or("".to_string(), |v| v.to_string());
        let r_ach_str = r_multiple_achieved.map_or("".to_string(), |v| format!("{:.2}", v));

        let record = format!(
            "{},{},{},{},{:.4},{:.4},{:.1},{},{},{},{},{},{},{},{},{}",
            timestamp,
            symbol,
            side,
            action,
            price,
            size,
            leverage,
            sqs_str,
            reason,
            pnl_str,
            pnl_pct_str,
            lat_str,
            part_str,
            max_unreal_str,
            prox_str,
            r_ach_str
        );

        if let Err(e) = writeln!(file, "{}", record) {
            tracing::warn!("[JOURNAL] Could not write record: {}", e);
        } else {
            let _ = file.flush();
        }
        let json_event = serde_json::json!({
            "event": if action == "PARTIAL_TP" { "PartialClose" } else { "FullClose" },
            "timestamp": Utc::now().timestamp(),
            "symbol": symbol,
            "side": side,
            "action": action,
            "price": price,
            "size": size,
            "leverage": leverage,
            "reason": reason,
            "pnl_usd": pnl_usd,
            "pnl_pct": pnl_pct,
            "latency_ms": latency_ms,
            "partials_taken": partials_taken,
            "max_unrealized_pnl_pct": max_unrealized_pnl_pct,
            "tp_proximity_triggers": tp_proximity_triggers,
            "r_multiple_achieved": r_multiple_achieved
        });
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.jsonl_path)
        {
            if writeln!(f, "{}", json_event).is_ok() {
                let _ = f.flush();
            }
        }
    }

    /// TradeEvent::Update — только JSONL, раз в минуту (ТЗ «Логирование и уведомления» 1.1). Не в CSV, не в Telegram.
    pub fn log_position_update(
        &self,
        symbol: &str,
        current_price: f64,
        unrealized_pnl_pct: f64,
        sl_price: f64,
        trail_price: f64,
        next_tp: &str,
        initial_size: f64,
        current_size: f64,
        partials_taken: u8,
    ) {
        let json_event = serde_json::json!({
            "event": "Update",
            "timestamp": Utc::now().timestamp(),
            "symbol": symbol,
            "current_price": current_price,
            "unrealized_pnl_pct": unrealized_pnl_pct,
            "sl_price": sl_price,
            "trail_price": trail_price,
            "next_tp": next_tp,
            "initial_size": initial_size,
            "current_size": current_size,
            "partials_taken": partials_taken
        });
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.jsonl_path)
        {
            if writeln!(f, "{}", json_event).is_ok() {
                let _ = f.flush();
            }
        }
    }
}
