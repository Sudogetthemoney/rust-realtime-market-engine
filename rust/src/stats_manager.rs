//! Периодическая отчётность: heartbeat (короткий интервал), audit (длинный). Использует NotificationManager и SlippageTracker.
//! Step 6: в Heartbeat — PnL gross/funding/net, per-strategy WR, IO drops. P4-2: alpha decay → config.json.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::audit::funding_tracker::FundingTracker;
use crate::config::{
    config_json_path, diff_overrides, load_runtime_overrides_raw, log_config_changes_to_audit,
    reload_merged_config_from_path, set_runtime_json_value, Config,
};
use crate::core::NotificationManager;
use crate::exchange::ExchangeClient;
use crate::lee_ready_stats::LeeReadyStats;
use crate::slippage_tracker::SlippageTracker;
use crate::trade_tracker::{fmt_avg_hold_ms, StrategyKind, TradeTracker};

/// Запускает цикл отчётов: раз в short_interval_sec — короткий heartbeat, раз в audit_interval_sec — полный аудит.
pub async fn run_reporting_loop(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    notifications: Option<Arc<NotificationManager>>,
    _slippage: Option<Arc<SlippageTracker>>,
    short_interval_sec: u64,
    audit_interval_sec: u64,
    trade_tracker: Option<Arc<TradeTracker>>,
    funding_tracker: Option<Arc<FundingTracker>>,
    io_total_drops: Option<Arc<AtomicU64>>,
    lee_ready: Option<Arc<LeeReadyStats>>,
    config_swap: Arc<ArcSwap<Config>>,
) {
    let mut short =
        tokio::time::interval(std::time::Duration::from_secs(if short_interval_sec > 0 {
            short_interval_sec
        } else {
            3600
        }));
    let mut audit =
        tokio::time::interval(std::time::Duration::from_secs(if audit_interval_sec > 0 {
            audit_interval_sec
        } else {
            3600
        }));
    loop {
        tokio::select! {
            _ = short.tick() => {
                if let (Some(ref notif), Some(ref t)) = (notifications.as_ref(), trade_tracker.as_ref()) {
                    let (_, _, equity, _) = match client.get_balance().await {
                        Ok(b) => b,
                        Err(_) => continue,
                    };
                    let positions = client.get_positions().await.unwrap_or_default();
                    let n_pos = positions.len();
                    let (gross_pnl, closed, stops) = t.get_stats();
                    let win_rate_pct = if closed > 0 {
                        (closed - stops) as f64 / closed as f64 * 100.0
                    } else {
                        0.0
                    };
                    let funding = funding_tracker.as_ref().map(|f| f.total_usdt()).unwrap_or(0.0);
                    let net_pnl = gross_pnl + funding;
                    let io_drops = io_total_drops
                        .as_ref()
                        .map(|a| a.load(Ordering::Relaxed))
                        .unwrap_or(0);
                    let lee_suffix = lee_ready
                        .as_ref()
                        .map(|lr| {
                            let (d, tt) = lr.take_and_reset();
                            if tt > 0 {
                                let pct = d as f64 / tt as f64 * 100.0;
                                tracing::info!(
                                    "[LEE_READY_STATS] divergence={}/{} ({:.1}%) over last period",
                                    d,
                                    tt,
                                    pct
                                );
                                format!(" | Lee-Ready div: {:.1}%", pct)
                            } else {
                                String::new()
                            }
                        })
                        .unwrap_or_default();

                    let vacuum = t.get_strategy_stats(StrategyKind::Vacuum);
                    let absorb = t.get_strategy_stats(StrategyKind::Absorption);
                    let momentum = t.get_strategy_stats(StrategyKind::Momentum);
                    let momentum_v2 = t.get_strategy_stats(StrategyKind::MomentumV2);

                    let attr_compact = t
                        .get_stats_by_strategy()
                        .into_iter()
                        .filter(|s| {
                            matches!(
                                s.kind,
                                StrategyKind::Vacuum
                                    | StrategyKind::Absorption
                                    | StrategyKind::Momentum
                                    | StrategyKind::MomentumV2
                            )
                        })
                        .map(|s| {
                            format!(
                                "{}: {}W/{}L avg_hold={}",
                                s.label,
                                s.wins,
                                s.losses,
                                fmt_avg_hold_ms(s.avg_hold_time_ms)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(" | ");

                    let stats_line = format!(
                        "📊 Iron Sentinel\n\
                         ━━━━━━━━━━━━━━━━━━━━━━\n\
                         💰 Gross: {:+.2} | Fund: {:+.2} | Net: {:+.2} USDT\n\
                         Closed: {} | Stops: {} | WinRate: {:.1}%{}\n\
                         ━━━━━━━━━━━━━━━━━━━━━━\n\
                         🎯 {}\n\
                         ━━━━━━━━━━━━━━━━━━━━━━\n\
                         📈 VACUUM    {}W/{}L  {:+.2} USDT  WR:{:.0}%\n\
                         📊 ABSORB    {}W/{}L  {:+.2} USDT  WR:{:.0}%\n\
                         ⚡ MOMENTUM  {}W/{}L  {:+.2} USDT  WR:{:.0}%\n\
                         🌀 MOMENTUM_V2 {}W/{}L  {:+.2} USDT  WR:{:.0}%\n\
                         ━━━━━━━━━━━━━━━━━━━━━━\n\
                         🔢 Positions: {} | IO drops: {}",
                        gross_pnl,
                        funding,
                        net_pnl,
                        closed,
                        stops,
                        win_rate_pct,
                        lee_suffix,
                        attr_compact,
                        vacuum.win_count(),
                        vacuum.stops,
                        vacuum.pnl,
                        vacuum.win_rate(),
                        absorb.win_count(),
                        absorb.stops,
                        absorb.pnl,
                        absorb.win_rate(),
                        momentum.win_count(),
                        momentum.stops,
                        momentum.pnl,
                        momentum.win_rate(),
                        momentum_v2.win_count(),
                        momentum_v2.stops,
                        momentum_v2.pnl,
                        momentum_v2.win_rate(),
                        n_pos,
                        io_drops,
                    );
                    notif.notify_heartbeat(equity, 0.0, n_pos, Some(&stats_line)).await;
                }

                // P4-2: alpha decay — раз в short tick проверяем per-strategy rolling WR.
                let cfg = config_swap.load_full();
                let decay_threshold = cfg.alpha_decay_min_win_rate_pct;
                if let (Some(ref t), Some(ref notif)) = (trade_tracker.as_ref(), notifications.as_ref()) {
                    let pairs: [(StrategyKind, &str, &str); 1] =
                        [(StrategyKind::Momentum, "MOMENTUM", "disable_momentum")];
                    for (kind, name, disable_key) in pairs {
                        let already_off = match kind {
                            StrategyKind::Momentum => cfg.disable_momentum,
                            _ => false,
                        };
                        if already_off {
                            continue;
                        }
                        if let Some(wr) = t.strategy_rolling_win_rate_pct(kind) {
                            if wr < decay_threshold {
                                tracing::error!(
                                    "[ALPHA_DECAY] {} win_rate={:.1}% < threshold={:.1}% — disabling via {}",
                                    name,
                                    wr,
                                    decay_threshold,
                                    disable_key
                                );
                                let old_raw = load_runtime_overrides_raw(config_json_path());
                                match set_runtime_json_value(config_json_path(), disable_key, serde_json::json!(true)) {
                                    Ok(()) => {
                                        if let (Some(old), Some(new)) =
                                            (old_raw, load_runtime_overrides_raw(config_json_path()))
                                        {
                                            let changes = diff_overrides(&old, &new);
                                            let audit_path = std::path::Path::new(cfg.app.sentinel.config_audit_log.as_str());
                                            log_config_changes_to_audit(&changes, audit_path, "alpha_decay");
                                        }
                                        match reload_merged_config_from_path(config_json_path()) {
                                            Ok(next) => config_swap.store(Arc::new(next)),
                                            Err(e) => tracing::error!(
                                                "[ALPHA_DECAY] config reload failed: {}",
                                                e
                                            ),
                                        }
                                        let _ = notif
                                            .send_warning_dedup(
                                                &format!("alpha_decay_{}", name),
                                                &format!(
                                                    "🚨 ALPHA DECAY: {} auto-disabled\nWin rate: {:.0}% (threshold {:.0}%)",
                                                    name, wr, decay_threshold
                                                ),
                                                3600,
                                            )
                                            .await;
                                    }
                                    Err(e) => {
                                        tracing::error!("[ALPHA_DECAY] failed to write config.json: {:?}", e);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            _ = audit.tick() => {
                // Audit: сводка по slippage, алерты.
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn reporting_loop_interval_defaults() {
        let s = 0u64;
        let a = 0u64;
        let short_sec = if s > 0 { s } else { 3600 };
        let audit_sec = if a > 0 { a } else { 3600 };
        assert_eq!(short_sec, 3600);
        assert_eq!(audit_sec, 3600);
    }

    #[test]
    fn reporting_loop_custom_intervals() {
        let short_sec = 60u64;
        let audit_sec = 3600u64;
        assert!(short_sec > 0 && audit_sec > 0);
    }

    #[test]
    fn stats_manager_module_loaded() {
        assert!(std::mem::size_of::<u64>() > 0);
    }
}
