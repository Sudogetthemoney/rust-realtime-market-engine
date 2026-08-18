//! Trade journal: append-only JSONL (trades_history.json) + ТЗ V7.2 CSV (data/trade_history.csv).
//! SessionStats — агрегация за сессию для мониторинга (avg_latency, win_rate и т.д.).

use chrono::Utc;
use serde::Serialize;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;

/// Агрегация за сессию: обновляется при record_close, логируется раз в час.
#[derive(Clone, Debug, Default)]
pub struct SessionStats {
    pub total_slippage: f64,
    pub total_latency_ms: i64,
    pub latency_count: u32,
    pub trades_count: u32,
    pub wins: u32,
}

/// Per-symbol stats for session_stats.log (win-rate, avg PnL per symbol).
#[derive(Clone, Debug, Default)]
pub struct SymbolSessionStats {
    pub trades_count: u32,
    pub wins: u32,
    pub total_pnl_pct: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConfidenceMetrics {
    pub score: f64,
    pub margin_pct: f64,
    pub leverage_used: i32,
}

#[derive(Clone, Debug)]
pub struct OpenTradeEntry {
    pub symbol: String,
    pub side: String,
    pub entry_reason: String,
    pub confidence: ConfidenceMetrics,
    pub ts_order_sent_ms: i64,
    pub ts_order_filled_ms: i64,
    pub entry_px: f64,
    pub contracts: f64,
    /// SQS при входе (для CSV и отчётов).
    pub sqs: i32,
}

#[derive(Serialize)]
struct ClosedTradeRecord {
    symbol: String,
    side: String,
    entry_reason: String,
    confidence_metrics: ConfidenceMetrics,
    ts_order_sent: i64,
    ts_order_filled: i64,
    entry_px: f64,
    contracts: f64,
    exit_reason: String,
    ts_tick_detected: Option<i64>,
    ts_exit_order_sent: Option<i64>,
    slippage_pct: f64,
    execution_latency_ms: Option<i64>,
    pnl_pct: f64,
}

/// ТЗ V7.2: заголовок trade_history.csv (Server Black Box).
const CSV_HEADER: &str = "Timestamp,Symbol,Side,Action,Price,Size_Contracts,Leverage,SQS_Score,Exit_Reason,Realized_PnL_USD,Realized_PnL_Pct,Latency_ms,Fee_Paid";

fn csv_escape(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

pub struct TradeJournal {
    #[allow(dead_code)]
    path: String,
    open_trades: HashMap<String, OpenTradeEntry>,
    file: std::fs::File,
    /// ТЗ V7.2: CSV в data/trade_history.csv, append + flush после каждой строки.
    csv_file: Option<std::fs::File>,
    session: SessionStats,
    session_by_symbol: HashMap<String, SymbolSessionStats>,
}

/// Max size (bytes) before rotating: rename to *_OLD.json and start fresh.
const ROTATE_IF_LARGER_BYTES: u64 = 50 * 1024 * 1024; // 50 MiB

impl TradeJournal {
    pub fn new(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let path_str = path.to_string_lossy().to_string();
        if path.exists() {
            if let Ok(meta) = std::fs::metadata(&path) {
                if meta.len() > ROTATE_IF_LARGER_BYTES {
                    let stem = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("trades_history");
                    let parent = path.parent().unwrap_or(Path::new("."));
                    let old_path = parent.join(format!("{}_OLD.json", stem));
                    let _ = std::fs::rename(&path, &old_path);
                    tracing::info!(
                        "journal rotated: {} -> {} (size was {} bytes)",
                        path_str,
                        old_path.display(),
                        meta.len()
                    );
                }
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .write(true)
            .open(&path)?;

        let csv_path = path
            .parent()
            .unwrap_or(Path::new("."))
            .join("data")
            .join("trade_history.csv");
        let csv_file = if let Some(parent) = csv_path.parent() {
            let _ = std::fs::create_dir_all(parent);
            let created = !csv_path.exists();
            match OpenOptions::new()
                .create(true)
                .append(true)
                .write(true)
                .open(&csv_path)
            {
                Ok(mut f) => {
                    if created {
                        let _ = writeln!(f, "{}", CSV_HEADER);
                        let _ = f.flush();
                    }
                    Some(f)
                }
                Err(e) => {
                    tracing::warn!("journal CSV open failed: {} (continuing without CSV)", e);
                    None
                }
            }
        } else {
            None
        };

        Ok(Self {
            path: path_str,
            open_trades: HashMap::new(),
            file,
            csv_file,
            session: SessionStats::default(),
            session_by_symbol: HashMap::new(),
        })
    }

    /// ТЗ V7.2: ts_filled для расчёта duration при выходе.
    pub fn get_open_ts_filled(&self, symbol: &str) -> Option<i64> {
        self.open_trades.get(symbol).map(|o| o.ts_order_filled_ms)
    }

    /// Возвращает (entry_px, contracts, side) для символа без удаления из open_trades.
    /// Используется в tick_exit: зафиксировать цены до record_close и отправить уведомление с корректными данными.
    pub fn get_open_for_exit(&self, symbol: &str) -> Option<(f64, f64, String)> {
        self.open_trades
            .get(symbol)
            .map(|o| (o.entry_px, o.contracts, o.side.clone()))
    }

    pub fn session_stats(&self) -> SessionStats {
        self.session.clone()
    }

    pub fn session_stats_by_symbol(&self) -> HashMap<String, SymbolSessionStats> {
        self.session_by_symbol.clone()
    }

    /// One-line summary table for session_stats.log (hourly).
    pub fn session_stats_log_line(&self) -> String {
        let mut lines = vec![format!(
            "[{}] SessionStats total trades={} wins={} win_rate_pct={:.1}",
            Utc::now().to_rfc3339(),
            self.session.trades_count,
            self.session.wins,
            if self.session.trades_count > 0 {
                self.session.wins as f64 / self.session.trades_count as f64 * 100.0
            } else {
                0.0
            }
        )];
        let mut syms: Vec<_> = self.session_by_symbol.keys().collect();
        syms.sort();
        for sym in syms {
            if let Some(s) = self.session_by_symbol.get(sym) {
                let wr = if s.trades_count > 0 {
                    s.wins as f64 / s.trades_count as f64 * 100.0
                } else {
                    0.0
                };
                let avg_pnl = if s.trades_count > 0 {
                    s.total_pnl_pct / s.trades_count as f64
                } else {
                    0.0
                };
                lines.push(format!(
                    "  {} trades={} win_rate_pct={:.1} avg_pnl_pct={:.2}",
                    sym, s.trades_count, wr, avg_pnl
                ));
            }
        }
        lines.join("\n")
    }

    pub fn record_open(&mut self, entry: OpenTradeEntry) {
        let latency_ms = Some(entry.ts_order_filled_ms - entry.ts_order_sent_ms);
        self.write_csv_open(
            &entry.symbol,
            &entry.side,
            entry.entry_px,
            entry.contracts,
            entry.confidence.leverage_used,
            entry.sqs,
            latency_ms,
        );
        self.open_trades.insert(entry.symbol.clone(), entry);
    }

    /// ТЗ V7.2: строка OPEN в trade_history.csv.
    fn write_csv_open(
        &mut self,
        symbol: &str,
        side: &str,
        price: f64,
        size: f64,
        leverage: i32,
        sqs: i32,
        latency_ms: Option<i64>,
    ) {
        if let Some(ref mut f) = self.csv_file {
            let ts = Utc::now().to_rfc3339();
            let lat = latency_ms
                .map(|v| v.to_string())
                .unwrap_or_else(|| "".into());
            if writeln!(
                f,
                "{},{},{},OPEN,{:.6},{:.6},{},{},N/A,0.0,0.0,{},",
                csv_escape(&ts),
                csv_escape(symbol),
                csv_escape(side),
                price,
                size,
                leverage,
                sqs,
                lat
            )
            .is_ok()
            {
                let _ = f.flush();
            }
        }
    }

    /// ТЗ V7.2: PARTIAL_TP — запись при закрытии по TP1 (только CSV; open_trades не удаляем).
    pub fn record_partial_tp(
        &mut self,
        symbol: &str,
        side: &str,
        exit_price: f64,
        size_closed: f64,
        pnl_usd: f64,
        pnl_pct: f64,
        latency_ms: Option<i64>,
        fee_paid: f64,
    ) {
        if let Some(ref mut f) = self.csv_file {
            let ts = Utc::now().to_rfc3339();
            let lat = latency_ms
                .map(|v| v.to_string())
                .unwrap_or_else(|| "".into());
            if writeln!(
                f,
                "{},{},{},PARTIAL_TP,{:.6},{:.6},,N/A,TP1_Hit,{:.2},{:.4},{},{:.4}",
                csv_escape(&ts),
                csv_escape(symbol),
                csv_escape(side),
                exit_price,
                size_closed,
                pnl_usd,
                pnl_pct,
                lat,
                fee_paid
            )
            .is_ok()
            {
                let _ = f.flush();
            }
        }
    }

    /// ТЗ V7.2: строка CLOSE в trade_history.csv.
    fn write_csv_close(
        &mut self,
        symbol: &str,
        side: &str,
        price: f64,
        size: f64,
        exit_reason: &str,
        pnl_usd: f64,
        pnl_pct: f64,
        latency_ms: Option<i64>,
        fee_paid: f64,
    ) {
        if let Some(ref mut f) = self.csv_file {
            let ts = Utc::now().to_rfc3339();
            let lat = latency_ms
                .map(|v| v.to_string())
                .unwrap_or_else(|| "".into());
            if writeln!(
                f,
                "{},{},{},CLOSE,{:.6},{:.6},,N/A,{},{:.2},{:.4},{},{:.4}",
                csv_escape(&ts),
                csv_escape(symbol),
                csv_escape(side),
                price,
                size,
                csv_escape(exit_reason),
                pnl_usd,
                pnl_pct,
                lat,
                fee_paid
            )
            .is_ok()
            {
                let _ = f.flush();
            }
        }
    }

    /// pnl_pct: from lifecycle; or None and pass fill_px to compute. pnl_usd: optional (caller can pass from ct_val). Returns pnl_pct for notification.
    pub fn record_close(
        &mut self,
        symbol: &str,
        exit_reason: &str,
        ts_tick_detected_ms: Option<i64>,
        ts_exit_order_sent_ms: Option<i64>,
        slippage_pct: f64,
        execution_latency_ms: Option<i64>,
        pnl_pct: Option<f64>,
        fill_px: Option<f64>,
        pnl_usd: Option<f64>,
    ) -> Option<f64> {
        let Some(open) = self.open_trades.remove(symbol) else {
            return None;
        };
        let fill = fill_px.unwrap_or(open.entry_px);
        let pnl_pct = pnl_pct.unwrap_or_else(|| {
            if open.side == "long" {
                (fill - open.entry_px) / open.entry_px * 100.0
            } else {
                (open.entry_px - fill) / open.entry_px * 100.0
            }
        });
        let pnl_usd_val = pnl_usd.unwrap_or_else(|| {
            let ct_val = 1.0;
            if open.side == "long" {
                (fill - open.entry_px) * open.contracts * ct_val
            } else {
                (open.entry_px - fill) * open.contracts * ct_val
            }
        });
        self.write_csv_close(
            &open.symbol,
            &open.side,
            fill,
            open.contracts,
            exit_reason,
            pnl_usd_val,
            pnl_pct,
            execution_latency_ms,
            0.0,
        );
        let record = ClosedTradeRecord {
            symbol: open.symbol.clone(),
            side: open.side.clone(),
            entry_reason: open.entry_reason.clone(),
            confidence_metrics: open.confidence.clone(),
            ts_order_sent: open.ts_order_sent_ms,
            ts_order_filled: open.ts_order_filled_ms,
            entry_px: open.entry_px,
            contracts: open.contracts,
            exit_reason: exit_reason.to_string(),
            ts_tick_detected: ts_tick_detected_ms,
            ts_exit_order_sent: ts_exit_order_sent_ms,
            slippage_pct,
            execution_latency_ms,
            pnl_pct,
        };
        if let Ok(line) = serde_json::to_string(&record) {
            let _ = writeln!(self.file, "{}", line);
            let _ = self.file.flush();
        }
        self.session.trades_count = self.session.trades_count.saturating_add(1);
        self.session.total_slippage += slippage_pct;
        if pnl_pct > 0.0 {
            self.session.wins = self.session.wins.saturating_add(1);
        }
        if let Some(lat) = execution_latency_ms {
            self.session.total_latency_ms += lat;
            self.session.latency_count = self.session.latency_count.saturating_add(1);
        }
        let sym_stats = self
            .session_by_symbol
            .entry(symbol.to_string())
            .or_default();
        sym_stats.trades_count = sym_stats.trades_count.saturating_add(1);
        if pnl_pct > 0.0 {
            sym_stats.wins = sym_stats.wins.saturating_add(1);
        }
        sym_stats.total_pnl_pct += pnl_pct;
        Some(pnl_pct)
    }
}

pub type SharedJournal = Mutex<TradeJournal>;
