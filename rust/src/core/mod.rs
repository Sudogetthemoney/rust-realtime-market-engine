//! Core модули отчётности: журнал сделок (CSV Black Box) и уведомления (Telegram).

pub mod journal;
pub mod notifications;

pub use journal::TradeJournal as CsvTradeJournal;
pub use notifications::{estimated_gross_closed_pnl_usd, NotificationManager};
