//! P5-3: tokio-задача — раз в минуту дописывает follow-up цены для pending сигналов.

use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;

use crate::audit::signal_logger::SignalLogger;

/// `last_prices` обновляется Strategy на каждом тикере (symbol → last).
pub async fn run_signal_followup_worker(
    signal_logger: Arc<SignalLogger>,
    last_prices: Arc<DashMap<String, f64>>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(60));
    loop {
        interval.tick().await;
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;

        let mut to_remove_ids: Vec<u64> = Vec::new();
        {
            let mut pending = match signal_logger.pending.lock() {
                Ok(g) => g,
                Err(e) => e.into_inner(),
            };
            for p in pending.iter_mut() {
                let age_ms = now_ms.saturating_sub(p.ts_ms);
                let px = last_prices
                    .get(&p.symbol)
                    .map(|e| *e.value())
                    .filter(|x| *x > 0.0);
                if age_ms >= 60_000 && !p.sent_1m {
                    signal_logger.send_followup(
                        p.signal_id,
                        p.entry_price,
                        p.direction_long,
                        px,
                        None,
                        None,
                    );
                    p.sent_1m = true;
                    tracing::debug!(
                        target: "signals",
                        "[SIGNAL_FOLLOWUP] signal_id={} horizon=1m",
                        p.signal_id
                    );
                }
                if age_ms >= 300_000 && !p.sent_5m {
                    signal_logger.send_followup(
                        p.signal_id,
                        p.entry_price,
                        p.direction_long,
                        None,
                        px,
                        None,
                    );
                    p.sent_5m = true;
                    tracing::debug!(
                        target: "signals",
                        "[SIGNAL_FOLLOWUP] signal_id={} horizon=5m",
                        p.signal_id
                    );
                }
                if age_ms >= 900_000 && !p.sent_15m {
                    signal_logger.send_followup(
                        p.signal_id,
                        p.entry_price,
                        p.direction_long,
                        None,
                        None,
                        px,
                    );
                    p.sent_15m = true;
                    tracing::debug!(
                        target: "signals",
                        "[SIGNAL_FOLLOWUP] signal_id={} horizon=15m",
                        p.signal_id
                    );
                }
                if p.sent_1m && p.sent_5m && p.sent_15m {
                    to_remove_ids.push(p.signal_id);
                }
            }
            if !to_remove_ids.is_empty() {
                let ids: std::collections::HashSet<u64> = to_remove_ids.iter().copied().collect();
                pending.retain(|p| !ids.contains(&p.signal_id));
            }
        }
    }
}
