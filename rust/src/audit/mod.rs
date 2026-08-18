//! Step 6: Persistence & Audit — trades.jsonl (append), stats_snapshot.json (каждые 5 мин), загрузка при старте.
//! Step 9: Prometheus-метрики (latency, fill rate, slippage) для Grafana.

mod metrics;
mod persistence;
mod trade_auditor;

pub mod emergency_truncation;
pub mod entry_auditor;
pub mod exit_auditor;
pub mod funding_sync;
pub mod funding_tracker;
pub mod latency_events;
pub mod lifecycle_digest_gate;
pub mod p5_metrics;
pub mod reconciliation_pnl;
pub mod signal_followup_worker;
pub mod signal_logger;
pub mod signal_record;
pub mod trade_entry_record;
pub mod trade_exit_record;
pub mod trade_fee_model;
pub mod trade_lifecycle;

pub use emergency_truncation::EmergencyTruncationAuditor;
pub use entry_auditor::EntryAuditor;
pub use exit_auditor::ExitAuditor;
pub use metrics::TradingMetrics;
pub use persistence::{
    load_stats_snapshot, save_stats_snapshot, SlippageStatsSnapshot, StatsSnapshot,
    STATS_SNAPSHOT_PATH,
};
pub use trade_auditor::{TradeAuditor, TradeRecord, TRADES_JSONL_PATH};
