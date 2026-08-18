//! Периодическая синхронизация funding через Bybit transaction-log (SETTLEMENT).

use std::sync::Arc;
use std::time::Duration;

use crate::audit::funding_tracker::FundingTracker;
use crate::exchange::ExchangeClient;

/// Запускается как отдельная tokio-задача в main.rs.
pub async fn run_funding_sync_loop(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    tracker: Arc<FundingTracker>,
    interval_sec: u64,
) {
    if interval_sec == 0 {
        tracing::info!("[FUNDING_SYNC] disabled (interval=0)");
        return;
    }

    tokio::time::sleep(Duration::from_secs(30)).await;

    loop {
        sync_once(client.as_ref(), &tracker).await;
        tokio::time::sleep(Duration::from_secs(interval_sec)).await;
    }
}

async fn sync_once(client: &dyn ExchangeClient, tracker: &FundingTracker) {
    let last_sync = tracker.last_sync_ts_ms();
    let start_time = if last_sync > 0 {
        Some(last_sync + 1)
    } else {
        let now_ms = chrono::Utc::now().timestamp_millis();
        Some(now_ms - 86_400_000)
    };

    match client.fetch_settlement_cashflows_since(start_time).await {
        Ok(entries) => {
            if entries.is_empty() {
                return;
            }
            let mut total_new = 0.0f64;
            let mut max_ts = last_sync;
            for (cash_flow, ts_ms) in &entries {
                let ts = *ts_ms as i64;
                if ts <= last_sync {
                    continue;
                }
                total_new += cash_flow;
                max_ts = max_ts.max(ts);
            }
            if max_ts <= last_sync || total_new.abs() < 1e-18 && max_ts == last_sync {
                return;
            }
            tracker.record(total_new);
            tracker.set_last_sync(max_ts);
            tracing::info!(
                "[FUNDING_SYNC] synced {} entries, period_funding={:.4} USDT, total={:.4} USDT",
                entries.len(),
                total_new,
                tracker.total_usdt()
            );
        }
        Err(e) => {
            tracing::warn!("[FUNDING_SYNC] failed: {:?}", e);
        }
    }
}
