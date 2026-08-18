//! P1-2: последовательное закрытие позиций при emergency (rate limit Bybit).

use std::path::Path;

use serde::Serialize;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

use crate::exchange::ExchangeClient;

#[derive(Debug, Default)]
pub struct EmergencyCloseReport {
    pub closed: Vec<String>,
    pub failed: Vec<(String, String)>,
}

#[derive(Serialize)]
struct EmergencyStateFile<'a> {
    ts: String,
    unclosed_symbols: Vec<&'a str>,
    status: &'a str,
}

/// Закрывает все открытые линейные позиции с паузой между REST-вызовами.
pub async fn close_all_throttled_from_exchange(
    client: &(dyn ExchangeClient + Send + Sync),
    rate_ms: u64,
    log_path: &Path,
    state_path: &Path,
) -> EmergencyCloseReport {
    let mut report = EmergencyCloseReport::default();
    let positions = match client.get_positions().await {
        Ok(p) => p,
        Err(e) => {
            tracing::error!("[EMERGENCY_CLOSE] get_positions failed: {}", e);
            return report;
        }
    };
    if positions.is_empty() {
        tracing::info!("[EMERGENCY_CLOSE] no open positions");
        return report;
    }

    let mut file = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .await
    {
        Ok(f) => f,
        Err(e) => {
            tracing::error!(
                "[EMERGENCY_CLOSE] cannot open log {}: {}",
                log_path.display(),
                e
            );
            return report;
        }
    };

    let header = format!(
        "=== EMERGENCY CLOSE {} positions at {} ===\n",
        positions.len(),
        chrono::Utc::now().to_rfc3339()
    );
    let _ = file.write_all(header.as_bytes()).await;

    for (symbol, side, contracts, _entry, _imr, mgn_mode, _upl, _mark, _liq, _created) in positions
    {
        let ts = chrono::Utc::now().to_rfc3339();
        match client
            .close_position_order(&symbol, &side, contracts, Some(mgn_mode.as_str()), None)
            .await
        {
            Ok(Some(oid)) => {
                let line = format!("OK {ts} {symbol} contracts={contracts} order_id={oid}\n");
                let _ = file.write_all(line.as_bytes()).await;
                let _ = file.flush().await;
                report.closed.push(symbol.clone());
                tracing::info!("[EMERGENCY_CLOSE] OK {symbol} contracts={contracts}");
            }
            Ok(None) => {
                let err_str = "close returned no order_id".to_string();
                let line = format!("FAIL {ts} {symbol} contracts={contracts} err={err_str}\n");
                let _ = file.write_all(line.as_bytes()).await;
                let _ = file.flush().await;
                report.failed.push((symbol.clone(), err_str.clone()));
                tracing::error!("[EMERGENCY_CLOSE_FAIL] {symbol} err={err_str}");
            }
            Err(e) => {
                let err_str = format!("{e:?}");
                let line = format!("FAIL {ts} {symbol} contracts={contracts} err={err_str}\n");
                let _ = file.write_all(line.as_bytes()).await;
                let _ = file.flush().await;
                report.failed.push((symbol.clone(), err_str.clone()));
                tracing::error!("[EMERGENCY_CLOSE_FAIL] {symbol} err={err_str}");
            }
        }
        if rate_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(rate_ms)).await;
        }
    }

    let summary = format!(
        "=== DONE closed={} failed={} ===\n",
        report.closed.len(),
        report.failed.len()
    );
    let _ = file.write_all(summary.as_bytes()).await;
    let _ = file.sync_all().await;

    if !report.failed.is_empty() {
        let failed_symbols: Vec<&str> = report.failed.iter().map(|(s, _)| s.as_str()).collect();
        let state = EmergencyStateFile {
            ts: chrono::Utc::now().to_rfc3339(),
            unclosed_symbols: failed_symbols,
            status: "PARTIAL_EMERGENCY_CLOSE",
        };
        if let Ok(json) = serde_json::to_string_pretty(&state) {
            if let Ok(mut f) = tokio::fs::File::create(state_path).await {
                let _ = f.write_all(json.as_bytes()).await;
                let _ = f.sync_all().await;
            }
        }
    }

    report
}
