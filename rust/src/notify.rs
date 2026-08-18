//! ТЗ V7.2-Log: Smart Notifications — тишина в эфире, дедуплка ошибок 60 мин, форматы ENTRY/EXIT, расчёт PnL в боте.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

use once_cell::sync::Lazy;

fn error_cooldown_sec() -> u64 {
    std::env::var("NOTIFICATION_ERROR_COOLDOWN_SEC")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(3600)
}

static LAST_ERROR_SENT: Lazy<RwLock<HashMap<String, Instant>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

async fn send_telegram(msg: &str) {
    tracing::info!("tg: {}", msg);
    let (token, chat_id) = match (
        std::env::var("TELEGRAM_BOT_TOKEN"),
        std::env::var("TELEGRAM_CHAT_ID"),
    ) {
        (Ok(t), Ok(c)) if !t.is_empty() && !c.is_empty() => (t, c),
        _ => return,
    };
    let url = format!(
        "https://api.telegram.org/bot{}/sendMessage?chat_id={}&text={}",
        token,
        chat_id,
        urlencoding::encode(msg)
    );
    let client = reqwest::Client::new();
    if let Ok(resp) = client.get(&url).send().await {
        if !resp.status().is_success() {
            tracing::warn!("Telegram send failed: {}", resp.status());
        }
    }
}

/// ТЗ: PnL в боте по формуле (ExitPrice - EntryPrice) * Size; ROE = pnl_usd / margin * 100.
pub fn calculate_pnl(
    entry_price: f64,
    exit_price: f64,
    size_contracts: f64,
    ct_val: f64,
    side_long: bool,
    leverage: i32,
) -> (f64, f64) {
    let lev = leverage.max(1) as f64;
    let pnl_usd = if side_long {
        (exit_price - entry_price) * size_contracts * ct_val
    } else {
        (entry_price - exit_price) * size_contracts * ct_val
    };
    let margin = (entry_price * size_contracts * ct_val) / lev;
    let roe_pct = if margin > 0.0 {
        pnl_usd / margin * 100.0
    } else {
        0.0
    };
    (pnl_usd, roe_pct)
}

/// ТЗ: одна и та же ошибка — не чаще 1 раза в 60 минут. Формат: ⚠️ SYSTEM WARNING | [Текст] | [Время первого возникновения].
pub async fn notify_system_warning(key: &str, message: &str) {
    let cooldown = std::time::Duration::from_secs(error_cooldown_sec());
    let now = Instant::now();
    let should_send = match LAST_ERROR_SENT.write() {
        Ok(mut guard) => {
            let last = guard.get(key).copied();
            if let Some(last) = last {
                if now.duration_since(last) < cooldown {
                    false
                } else {
                    guard.insert(key.to_string(), now);
                    true
                }
            } else {
                guard.insert(key.to_string(), now);
                true
            }
        }
        Err(_) => {
            tracing::warn!(
                target: "notify",
                "[NOTIFY_DEDUP_RWLOCK_POISONED] component=LAST_ERROR_SENT action=skip_notification reason=rwlock_poisoned function=notify_system_warning"
            );
            return;
        }
    };
    if !should_send {
        return;
    }
    let time_str = chrono::Utc::now()
        .format("%Y-%m-%d %H:%M:%S UTC")
        .to_string();
    let msg = format!("⚠️ SYSTEM WARNING | {} | {}", message, time_str);
    tracing::warn!("{}", msg);
    send_telegram(&msg).await;
}

/// ТЗ: ENTRY — сразу после успешного размещения ордера.
pub async fn notify_entry(
    symbol: &str,
    direction: &str,
    _mode: &str,
    entry_px: f64,
    contracts: f64,
    margin_pct: f64,
    sqs: i32,
) {
    notify_entry_tz(
        symbol,
        direction.eq_ignore_ascii_case("long"),
        entry_px,
        contracts,
        (margin_pct * 100.0).round() as i32,
        &format!("SQS {}", sqs),
        sqs,
        None,
        None,
        None,
    )
    .await;
}

/// ТЗ V7.2: ENTRY с Logic, SL, TP1, Latency.
pub async fn notify_entry_tz(
    symbol: &str,
    side_long: bool,
    price: f64,
    size_contracts: f64,
    leverage: i32,
    logic: &str,
    sqs: i32,
    sl: Option<f64>,
    tp1: Option<f64>,
    latency_ms: Option<i64>,
) {
    let dir = if side_long { "OPEN LONG" } else { "OPEN SHORT" };
    let sym_short = symbol.replace("/USDT:USDT", "");
    let sl_str = sl
        .map(|s| {
            let pct = if side_long {
                (price - s) / price * 100.0
            } else {
                (s - price) / price * 100.0
            };
            format!("{:.2} ({:+.1}%)", s, -pct)
        })
        .unwrap_or_else(|| "—".into());
    let tp1_str = tp1
        .map(|t| {
            let pct = if side_long {
                (t - price) / price * 100.0
            } else {
                (price - t) / price * 100.0
            };
            format!("{:.2} ({:+.1}%)", t, pct)
        })
        .unwrap_or_else(|| "—".into());
    let lat_str = latency_ms
        .map(|v| format!("{}ms", v))
        .unwrap_or_else(|| "—".into());
    let msg = format!(
        "🟢 {} | {}\n💵 Price: {:.2} 📏 Size: {:.4} (Lev: {}x) 🧠 Logic: {} (Score: {}) 🛡️ SL: {} 🎯 TP1: {} ⏱️ Latency: {}",
        dir, sym_short, price, size_contracts, leverage, logic, sqs, sl_str, tp1_str, lat_str
    );
    tracing::info!("{}", msg);
    send_telegram(&msg).await;
}

/// DEPRECATED: EXIT шлёт только core NotificationManager (lifecycle/tick_exit с зафиксированными ценами).
/// Этот вызов больше НЕ отправляет в Telegram — только лог, чтобы не дублировать и не слать 0.00%.
pub async fn notify_exit(
    symbol: &str,
    reason: &str,
    _latency_ms: Option<i64>,
    _slippage_pct: f64,
    pnl_pct: f64,
) {
    tracing::debug!(
        "notify_exit (deprecated, no TG): {} reason={} pnl_pct={:.2}",
        symbol,
        reason,
        pnl_pct
    );
    // notify_exit_inner больше не вызываем — EXIT только из core/notifications.rs с реальными entry/exit.
}

/// DEPRECATED: EXIT только из core. Не шлём в Telegram — избегаем дублей и 0.00%.
pub async fn notify_exit_with_pnl(
    symbol: &str,
    reason: &str,
    _latency_ms: Option<i64>,
    _pnl_pct_roe: f64,
    pnl_usd: f64,
    exit_price: f64,
    _duration_sec: Option<u64>,
) {
    tracing::debug!(
        "notify_exit_with_pnl (deprecated, no TG): {} reason={} pnl_usd={:.2} exit={:.4}",
        symbol,
        reason,
        pnl_usd,
        exit_price
    );
}

/// DEPRECATED: EXIT в Telegram шлёт только core/notifications.rs. Сюда не отправляем — иначе 0.00% и дубли.
#[allow(dead_code)]
async fn notify_exit_inner(
    symbol: &str,
    reason: &str,
    _latency_ms: Option<i64>,
    pnl_pct_roe: f64,
    pnl_usd: Option<f64>,
    exit_price: Option<f64>,
    _duration_sec: Option<u64>,
) {
    let _ = (symbol, reason, pnl_pct_roe, pnl_usd, exit_price);
    tracing::debug!(
        "notify_exit_inner (deprecated, no TG): {} reason={}",
        symbol,
        reason
    );
    // НЕ вызываем send_telegram — EXIT только из core с зафиксированными ценами.
}

/// ТЗ: Heartbeat — 1 раз в N часов. Состав: Equity, IMR %, активные позиции.
pub async fn notify_heartbeat(equity: f64, positions_count: usize, daily_pnl_pct: f64) {
    notify_heartbeat_tz(equity, None, positions_count, daily_pnl_pct).await;
}

/// ТЗ V7.2: Heartbeat с загрузкой маржи (IMR %).
pub async fn notify_heartbeat_tz(
    equity: f64,
    imr_pct: Option<f64>,
    positions_count: usize,
    daily_pnl_pct: f64,
) {
    let imr_str = imr_pct
        .map(|p| format!("IMR: {:.1}%", p))
        .unwrap_or_else(|| "IMR: —".into());
    let msg = format!(
        "💓 Heartbeat | Equity: {:.2} | {} | Positions: {} | Daily PnL: {:.2}%",
        equity, imr_str, positions_count, daily_pnl_pct
    );
    tracing::info!("{}", msg);
    send_telegram(&msg).await;
}

/// OHLCV dead: через общую дедупку (1 раз в 60 мин).
pub async fn notify_ohlcv_stale_long() {
    notify_system_warning(
        "ohlcv_stale",
        "OHLCV stream dead 5+ mins; trading on Ticker only. Consider restart.",
    )
    .await;
}

/// Закрытие не подтверждено — без дедупки.
pub async fn notify_close_not_confirmed(symbol: &str, remaining_contracts: Option<f64>) {
    let remainder_line = remaining_contracts
        .map(|r| format!("\nRemaining: {:.6}", r))
        .unwrap_or_default();
    let msg = "⚠️ Закрытие не подтверждено\n\nSymbol: ".to_string()
        + symbol
        + &remainder_line
        + "\n\nОрдер(а) на закрытие отправлены, но позиция в API всё ещё открыта.";
    tracing::warn!("{}", msg);
    send_telegram(&msg).await;
}

/// Критическая несогласованность — без дедупки.
pub async fn notify_critical(symbol: &str, detail: &str) {
    let msg = format!("CRITICAL_INCONSISTENCY | {} | {}", symbol, detail);
    tracing::error!("{}", msg);
    send_telegram(&msg).await;
}

/// Circuit Breaker — дедупка 60 мин (спам при параллельных циклах и рестартах).
pub async fn notify_circuit_breaker() {
    let cooldown = std::time::Duration::from_secs(error_cooldown_sec());
    let now = Instant::now();
    let should_send = match LAST_ERROR_SENT.write() {
        Ok(mut guard) => {
            let last = guard.get("circuit_breaker").copied();
            if let Some(last) = last {
                if now.duration_since(last) < cooldown {
                    false
                } else {
                    guard.insert("circuit_breaker".to_string(), now);
                    true
                }
            } else {
                guard.insert("circuit_breaker".to_string(), now);
                true
            }
        }
        Err(_) => {
            tracing::warn!(
                target: "notify",
                "[NOTIFY_DEDUP_RWLOCK_POISONED] component=LAST_ERROR_SENT action=skip_notification reason=rwlock_poisoned function=notify_circuit_breaker"
            );
            return;
        }
    };
    if !should_send {
        return;
    }
    let msg = "🚨 CIRCUIT BREAKER TRIGGERED! Closing all positions and stopping...\n[CRITICAL] Daily Loss Limit Reached.";
    tracing::error!("{}", msg);
    send_telegram(msg).await;
}

/// Equity приближается к порогу CB (просадка достигла доли пути к daily_circuit_breaker_pct). Дедупка 60 мин.
pub async fn notify_equity_warning(equity: f64, initial: f64, drawdown_pct: f64, cb_pct: f64) {
    let msg = format!(
        "⚠️ Equity warning: {:.2} (initial {:.2}), drawdown {:.1}% — approaching circuit breaker ({:.1}%)",
        equity, initial, drawdown_pct, cb_pct
    );
    notify_system_warning("equity_warning", &msg).await;
}

/// Слишком много циклов подряд без входа — возможно, фильтры слишком жёсткие. Дедупка 60 мин.
pub async fn notify_no_trade_streak(count: u32) {
    let msg = format!(
        "No entry for {} cycles in a row. Consider relaxing filters (SQS/extension) or check market.",
        count
    );
    notify_system_warning("no_trade_streak", &msg).await;
}

/// Слишком много закрытий подряд по SL/SL_BE/MAX_LOSS — возможно, рынок изменился. Дедупка 60 мин.
pub async fn notify_sl_streak(count: u32) {
    let msg = format!(
        "{} consecutive exits by SL/SL_BE/MAX_LOSS. Market regime may have changed.",
        count
    );
    notify_system_warning("sl_streak", &msg).await;
}
