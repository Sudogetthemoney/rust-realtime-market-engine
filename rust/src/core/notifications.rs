//! Модуль уведомлений: дедупликация ошибок, шаблоны ENTRY/EXIT, Heartbeat. Telegram с HTML.
//! Строки от пользователя/логов экранируются под parse_mode=HTML (& < >), чтобы не ломать разметку.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::config::Config;
use crate::sentinel_types::{EntryContextCmd, NotifyExitRequest, NotifyTpFlags};
use crate::trade_tracker::StrategyStats;

/// Экранирует символы для Telegram HTML (parse_mode=HTML). Надёжнее Markdown с эмодзи и тикерами.
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Режет отчёт по строкам, чтобы каждая часть (до экранирования) не превышала `max_chunk`.
fn chunk_plain_report_for_telegram(text: &str, max_chunk: usize) -> Vec<String> {
    let max_chunk = max_chunk.max(512);
    let mut out: Vec<String> = Vec::new();
    let mut buf = String::new();

    let push_oversized_line = |out: &mut Vec<String>, mut s: &str| {
        while !s.is_empty() {
            let mut end = max_chunk.min(s.len());
            while end > 0 && !s.is_char_boundary(end) {
                end -= 1;
            }
            if end == 0 {
                end = s.len().min(1);
            }
            out.push(s[..end].to_string());
            s = &s[end..];
        }
    };

    for line in text.lines() {
        if line.len() > max_chunk {
            if !buf.is_empty() {
                out.push(std::mem::take(&mut buf));
            }
            push_oversized_line(&mut out, line);
            continue;
        }
        let extra = if buf.is_empty() {
            line.len()
        } else {
            line.len() + 1
        };
        if !buf.is_empty() && buf.len() + extra > max_chunk {
            out.push(std::mem::take(&mut buf));
            buf.push_str(line);
        } else if buf.is_empty() {
            buf.push_str(line);
        } else {
            buf.push('\n');
            buf.push_str(line);
        }
    }
    if !buf.is_empty() {
        out.push(buf);
    }
    if out.is_empty() && !text.is_empty() {
        push_oversized_line(&mut out, text);
    }
    if out.is_empty() {
        out.push("(empty)".to_string());
    }
    out
}

/// Gross PnL в USDT по ценам входа/выхода и контрактам (без комиссий), для fallback пока `closedPnl` на Bybit ещё не готов.
pub fn estimated_gross_closed_pnl_usd(req: &NotifyExitRequest, ct_val: f64) -> Option<f64> {
    let ct = ct_val.max(1e-12);
    let entry = req.entry_price;
    let exit_px = req.fill_px;
    if entry <= 0.0 || exit_px <= 0.0 || !entry.is_finite() || !exit_px.is_finite() {
        return None;
    }
    let sz = req.fill_sz;
    if sz <= 0.0 || !sz.is_finite() {
        return None;
    }
    let gross = if req.direction_long {
        (exit_px - entry) * sz * ct
    } else {
        (entry - exit_px) * sz * ct
    };
    gross.is_finite().then_some(gross)
}

/// Заголовок «STOPPED» только для реального стопа; `TIME_EXIT` / `TOXIC_FLOW` и т.п. — «CLOSED» + Reason в теле.
#[inline]
fn exit_reason_use_stopped_header(reason: &str) -> bool {
    matches!(
        reason,
        "SL" | "STOP" | "SL_BE" | "MAX_LOSS" | "LIQUIDATION" | "BRAKE_GLASS" | "INITIAL_SL"
            | "BE_STOP" | "ATR_TRAIL_STOP"
    )
}

/// Строка BE для TG: «Yes» только после подтверждения биржей.
#[inline]
pub fn exit_notify_be_display(req: &NotifyExitRequest) -> &'static str {
    if req.be_triggered {
        "Yes"
    } else if req.be_sl_pending_exchange_ack {
        "Requested (pending)"
    } else if req.tp0_hit && req.be_sl_exchange_reject_events > 0 && !req.be_triggered {
        "Rejected / Not confirmed"
    } else if req.be_sl_requested_not_confirmed {
        "Requested / Not confirmed"
    } else {
        "No"
    }
}

/// Нормализация причины выхода для CLOSE-алерта: TakeProfit 0/1/2, StopLoss, EmergencyExit, ManualClose.
/// P5: расширенное EXIT-сообщение (HTML). Публично для unit-тестов.
/// `exchange_pnl_usd` — NET из Bybit `closedPnl`. Если `None`, показываем `estimated_pnl_usd` (gross по ценам, без комиссий) или «pending».
/// `usdt_recon` — optional Gross/Fees/Funding/NET + USDT balance reconciliation PASS/FAIL block.
pub fn format_exit_message_html(
    req: &NotifyExitRequest,
    exchange_pnl_usd: Option<f64>,
    estimated_pnl_usd: Option<f64>,
    ct_val: f64,
    session_pnl: f64,
    closed: u64,
    stops: u64,
    strategy_stats: &StrategyStats,
) -> String {
    format_exit_message_html_with_usdt_recon(
        req,
        exchange_pnl_usd,
        estimated_pnl_usd,
        ct_val,
        session_pnl,
        closed,
        stops,
        strategy_stats,
        None,
    )
}

pub fn format_exit_message_html_with_usdt_recon(
    req: &NotifyExitRequest,
    exchange_pnl_usd: Option<f64>,
    estimated_pnl_usd: Option<f64>,
    ct_val: f64,
    session_pnl: f64,
    closed: u64,
    stops: u64,
    strategy_stats: &StrategyStats,
    usdt_recon: Option<&crate::usdt_balance_truth::UsdtReconReport>,
) -> String {
    let ct = ct_val.max(1e-12);
    let entry_qty = req.contracts_opened_max.max(req.fill_sz).max(0.0);
    let notional = req.entry_price * entry_qty * ct;
    let estimated_clean = estimated_pnl_usd.filter(|p| p.is_finite());
    let pnl_pending = exchange_pnl_usd.is_none() && estimated_clean.is_none();
    let pnl_estimated = exchange_pnl_usd.is_none() && estimated_clean.is_some();
    let (pnl_usd, pnl_pct_str) = match exchange_pnl_usd {
        Some(p) => {
            let pct_s = match crate::trade_accounting::net_return_pct(p, req.entry_price, entry_qty)
            {
                Some(pct) => format!("{:+.4}% vs notional", pct),
                None => {
                    tracing::warn!(
                        target: "notifications",
                        "[RETURN_PCT_INVALID] symbol={} net={:.6} entry={} qty={} — display N/A",
                        req.symbol.as_str(),
                        p,
                        req.entry_price,
                        entry_qty
                    );
                    "N/A".to_string()
                }
            };
            (p, pct_s)
        }
        None => {
            if let Some(e) = estimated_clean {
                let pct_s =
                    match crate::trade_accounting::net_return_pct(e, req.entry_price, entry_qty) {
                        Some(pct) => format!("{:+.4}% vs notional", pct),
                        None => "N/A".to_string(),
                    };
                (e, pct_s)
            } else {
                (0.0, "pending".to_string())
            }
        }
    };
    // TZ: WIN only if exchange NET > 0; LOSS if NET < 0; FLAT within API eps.
    let (is_win, is_flat) = match usdt_recon.map(|r| r.trade_verdict) {
        Some(crate::usdt_balance_truth::TradeNetVerdict::Win) => (true, false),
        Some(crate::usdt_balance_truth::TradeNetVerdict::Loss) => (false, false),
        Some(crate::usdt_balance_truth::TradeNetVerdict::Flat) => (false, true),
        None => (!pnl_pending && pnl_usd > 0.0, false),
    };
    let reason_s = req.reason.as_str();
    let stopped_style =
        !pnl_pending && !is_win && !is_flat && exit_reason_use_stopped_header(reason_s);
    let emoji = if pnl_pending {
        "📋"
    } else if is_win {
        "✅"
    } else if is_flat {
        "⚪"
    } else if stopped_style {
        "🔴"
    } else {
        "🟠"
    };
    let result_word = if pnl_pending {
        "CLOSED"
    } else if is_win {
        "CLOSED"
    } else if stopped_style {
        "STOPPED"
    } else {
        "CLOSED"
    };
    let hold_sec = req.hold_duration_ms / 1000;
    let hold_str = if hold_sec >= 60 {
        format!("{}m {}s", hold_sec / 60, hold_sec % 60)
    } else {
        format!("{}s", hold_sec)
    };
    let dir = if req.direction_long { "LONG" } else { "SHORT" };
    let wins = strategy_stats.win_count();
    let pnl_head = if pnl_pending {
        "<i>PnL: pending</i>".to_string()
    } else if pnl_estimated {
        format!("{:+.2} USDT <i>(estimated, fees excl.)</i>", pnl_usd)
    } else {
        format!("{:+.2} USDT", pnl_usd)
    };
    let exit_est_suffix = if req.exit_fill_estimated {
        " <i>(estimated exit)</i>"
    } else {
        ""
    };
    let fmt_px = |px: f64| -> String {
        if req.tick_size > 0.0 && req.tick_size.is_finite() {
            crate::trade_accounting::format_price_tick_aware(px, req.tick_size)
        } else {
            format!("{:.4}", px)
        }
    };
    let price_r_line = if req.initial_risk_px > 1e-12 {
        match crate::trade_accounting::price_r_multiple(
            req.direction_long,
            req.fill_px,
            req.entry_price,
            req.initial_risk_px,
        ) {
            Some(r) => format!(" | Price R: {:+.2}R", r),
            None => String::new(),
        }
    } else {
        String::new()
    };
    let entry_exit_line = if pnl_pending {
        format!(
            "Entry: {} → Exit: {}{}  <i>(awaiting Bybit NET closedPnl)</i>",
            fmt_px(req.entry_price),
            fmt_px(req.fill_px),
            exit_est_suffix
        )
    } else if pnl_estimated {
        format!(
            "Entry: {} → Exit: {}{}  ({}) <i>(gross from prices)</i>",
            fmt_px(req.entry_price),
            fmt_px(req.fill_px),
            exit_est_suffix,
            pnl_pct_str
        )
    } else {
        format!(
            "Entry: {} → Exit: {}{}  ({})",
            fmt_px(req.entry_price),
            fmt_px(req.fill_px),
            exit_est_suffix,
            pnl_pct_str
        )
    };
    let maker_notional_line = if reason_s == "MAKER_EXIT" {
        format!(
            "💵 <b>Notional:</b> <code>${:.2}</code>  |  ⚡ <b>Friction:</b> Maker <i>(post-only / limit)</i>\n",
            notional.max(0.0)
        )
    } else {
        String::new()
    };
    let sl_last_line = if req.sl_price_final > 1e-12 {
        format!(
            "🛡️ <b>SL (last):</b> <code>{}</code>\n",
            fmt_px(req.sl_price_final)
        )
    } else {
        String::new()
    };
    let smart_trail_line = if req.strategy.as_str() == "MOMENTUM_V2"
        && (req.smart_trail_confirmed || req.smart_trail_update_count > 0)
    {
        let last = if req.smart_trail_last_confirmed_sl > 1e-12 {
            format!(" last_SL={}", fmt_px(req.smart_trail_last_confirmed_sl))
        } else {
            String::new()
        };
        format!(
            " | SmartTrail: {}{} (n={})",
            if req.smart_trail_confirmed {
                "ok"
            } else {
                "pending"
            },
            last,
            req.smart_trail_update_count
        )
    } else {
        String::new()
    };
    let _ = notional; // used in maker line; keep for future
    let usdt_block = usdt_recon
        .map(|r| {
            format!(
                "\n━━━━━━━━━━━━━━━━━━━━━━\n{}",
                crate::usdt_balance_truth::format_closed_usdt_recon_lines(r)
            )
        })
        .unwrap_or_default();
    format!(
        "{} {} {} {} [{}]  {}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         {}{}\n\
         {}{}\
         Hold: {} | Reason: {}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         TP: TP0{} TP1{} TP2{} | Peak: {:+.2}% | MAE: {:+.2}% | SL moves: {} | BE: {}{}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         Session: {:+.2} USDT | {}: {}W/{}L ({:+.2} USDT) | Stats: {} closed / {} stops{}",
        emoji,
        result_word,
        dir,
        html_escape(req.symbol.as_str()),
        html_escape(req.strategy.as_str()),
        pnl_head,
        entry_exit_line,
        price_r_line,
        sl_last_line,
        maker_notional_line,
        hold_str,
        html_escape(&exit_reason_display(reason_s)),
        if req.tp0_hit { "✅" } else { "❌" },
        if req.tp1_hit { "✅" } else { "❌" },
        if req.tp2_hit { "✅" } else { "❌" },
        req.max_unrealized_pct,
        req.max_adverse_pct,
        req.sl_updates_count,
        exit_notify_be_display(req),
        smart_trail_line,
        session_pnl,
        html_escape(req.strategy.as_str()),
        wins,
        strategy_stats.stops,
        strategy_stats.pnl,
        closed,
        stops,
        usdt_block,
    )
}

/// P5: расширенное ENTRY (plain text для тестов / при желании — в TG). Публично для unit-тестов.
pub fn format_entry_message_detailed(
    symbol: &str,
    strategy: &str,
    direction_long: bool,
    entry_price: f64,
    fill_price: f64,
    sl_price: f64,
    sl_pct: f64,
    tp1_price: f64,
    contracts: f64,
    notional: f64,
    leverage: f64,
    rr_ratio: f64,
    obi: f64,
    vpin: f64,
    score: u8,
    spread_pct: f64,
    atr_pct: f64,
    regime: &str,
    fill_latency_ms: u64,
    execution_mode: &str,
    equity: f64,
    positions_count: u8,
    rolling_wr: f64,
) -> String {
    let direction_emoji = if direction_long { "📈" } else { "📉" };
    let slip = (fill_price - entry_price) / entry_price.max(1e-12)
        * 100.0
        * if direction_long { 1.0 } else { -1.0 };
    let tp1_pct = (tp1_price - entry_price).abs() / entry_price.max(1e-12) * 100.0;
    format!(
        "{} {} {} [{}]\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         Entry:  ${:.4} (fill: ${:.4} slip: {:+.3}%)\n\
         SL:     ${:.4} ({:.2}%) | TP1: ${:.4} (+{:.2}%)\n\
         Size:   {:.4} contracts | ${:.0} notional | {:.0}x\n\
         R:R:    1:{:.2}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         OBI: {:+.3} | VPIN: {:.3} | Score: {}/5\n\
         Spread: {:.3}% | ATR: {:.2}% | Regime: {}\n\
         Signal→fill: {}ms | Method: {}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         Equity: ${:.0} | Positions: {}/5 | WR: {:.0}%",
        direction_emoji,
        if direction_long { "LONG" } else { "SHORT" },
        symbol,
        strategy,
        entry_price,
        fill_price,
        slip,
        sl_price,
        sl_pct.abs(),
        tp1_price,
        tp1_pct,
        contracts,
        notional,
        leverage,
        rr_ratio,
        obi,
        vpin,
        score,
        spread_pct,
        atr_pct,
        regime,
        fill_latency_ms,
        execution_mode,
        equity,
        positions_count,
        rolling_wr,
    )
}

/// P7: как `format_entry_message_detailed`, но с HTML-экранированием текстовых полей для Telegram.
pub fn format_entry_message_detailed_html(
    symbol: &str,
    strategy: &str,
    direction_long: bool,
    entry_price: f64,
    fill_price: f64,
    sl_price: f64,
    sl_pct: f64,
    tp1_price: f64,
    contracts: f64,
    notional: f64,
    leverage: f64,
    rr_ratio: f64,
    ctx: &EntryContextCmd,
    execution_mode: &str,
) -> String {
    let direction_emoji = if direction_long { "📈" } else { "📉" };
    let slip = (fill_price - entry_price) / entry_price.max(1e-12)
        * 100.0
        * if direction_long { 1.0 } else { -1.0 };
    let tp1_pct = (tp1_price - entry_price).abs() / entry_price.max(1e-12) * 100.0;
    let regime = ctx.regime.as_str();
    let sizing = ctx.sizing_method.as_str();
    let equity = ctx.equity_at_open;
    let positions_count = ctx.open_positions_count;
    let rolling_wr = ctx.rolling_win_rate_pct;
    let ev_line = if strategy == "MOMENTUM_V2" && ctx.m2_ev_snapshot_valid {
        format!(
            "🎯 EV Gate: {:+.3}% notional≈price | p_real {:.0}% · p_base {:.0}% · VPIN pen {:.0}%\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n",
            ctx.m2_ev_pct,
            ctx.m2_p_real * 100.0,
            ctx.m2_p_base * 100.0,
            ctx.m2_z_penalty * 100.0,
        )
    } else {
        String::new()
    };
    format!(
        "{} {} {} [{}]\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         {}\
         Entry:  ${:.4} (fill: ${:.4} slip: {:+.3}%)\n\
         SL:     ${:.4} ({:.2}%) | TP1: ${:.4} (+{:.2}%)\n\
         Size:   {:.4} contracts | ${:.0} notional | {:.0}x\n\
         R:R:    1:{:.2}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         OBI: {:+.3} | VPIN: {:.3} | Score: {}/5\n\
         Spread: {:.3}% | ATR: {:.2}% | Regime: {}\n\
         Signal→fill: {}ms | Exec: {} | Sizing: {}\n\
         ━━━━━━━━━━━━━━━━━━━━━━\n\
         Equity: ${:.0} | Positions: {}/5 | WR: {:.0}%",
        direction_emoji,
        if direction_long { "LONG" } else { "SHORT" },
        html_escape(symbol),
        html_escape(strategy),
        ev_line,
        entry_price,
        fill_price,
        slip,
        sl_price,
        sl_pct.abs(),
        tp1_price,
        tp1_pct,
        contracts,
        notional,
        leverage,
        rr_ratio,
        ctx.obi,
        ctx.vpin,
        ctx.confidence_score,
        ctx.spread_pct,
        ctx.atr_pct,
        html_escape(regime),
        ctx.fill_latency_ms.max(0),
        html_escape(execution_mode),
        html_escape(sizing),
        equity,
        positions_count.min(5),
        rolling_wr,
    )
}

/// Счётчик и тайминг эскалации для VPIN toxic (anti-spam: 5m → 60m).
#[derive(Debug, Default)]
struct VpinToxicEscalationState {
    send_count: u32,
    last_sent: Option<Instant>,
}

/// Короткая метка причины для production CLOSE (TG).
fn production_close_reason_label(reason: &str) -> String {
    match reason {
        "TP0" | "TP0_filled" => "TP0".into(),
        "TP1" => "TP1".into(),
        "TP2" => "TP2".into(),
        "SL" | "sl" | "STOP" | "STOP_LOSS" | "SL_HIT" | "MAX_LOSS" | "LIQUIDATION" => "SL".into(),
        "SL_BE" => "BE".into(),
        "TOXIC_FLOW" => "TOXIC".into(),
        "TIME_EXIT" => "TIME".into(),
        "STALE_EXIT" => "STALE".into(),
        "REGIME_CHANGE" => "REGIME".into(),
        "MOMENTUM_TIME_STOP" | "MOMENTUM_FAILURE" => "TIME".into(),
        "SMART_EXIT" | "MAKER_EXIT" => "SMART".into(),
        "PREDICTIVE_OBI_FLIP" | "PREDICTIVE_OBI_INVALID" => "SMART".into(),
        "DUST" | "BRAKE_GLASS" => "TIME".into(),
        "EmergencyExit" | "emergency" | "closed_externally" => "EMERGENCY".into(),
        x if x.len() <= 24 => x.to_string(),
        x => x.chars().take(24).collect(),
    }
}

/// Финальное закрытие по лесенке TP — суффикс «after TPn» не добавляем.
#[inline]
fn is_full_tp_close_reason(reason: &str) -> bool {
    matches!(reason, "TP0" | "TP1" | "TP2" | "TP0_filled")
}

/// Для hard exit после частичных TP: самый высокий сработавший уровень.
#[inline]
fn close_reason_partial_tp_suffix(reason: &str, flags: &NotifyTpFlags) -> Option<&'static str> {
    if is_full_tp_close_reason(reason) {
        return None;
    }
    if !crate::sentinel_types::is_hard_exit_reason(reason) {
        return None;
    }
    if flags.t2 {
        return Some("after TP2");
    }
    if flags.t1 {
        return Some("after TP1");
    }
    if flags.t0 {
        return Some("after TP0");
    }
    None
}

/// Единый роутер типов событий для дедупа и маршрутизации (OPEN / TP / CLOSE / SYSTEM / STATE_CHANGE).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotifyEventKind {
    Open,
    Tp,
    Close,
    System,
    StateChange,
}

fn notify_event_kind_tag(kind: NotifyEventKind) -> &'static str {
    match kind {
        NotifyEventKind::Open => "OPEN",
        NotifyEventKind::Tp => "TP",
        NotifyEventKind::Close => "CLOSE",
        NotifyEventKind::System => "SYSTEM",
        NotifyEventKind::StateChange => "STATE",
    }
}

fn exit_reason_display(reason: &str) -> String {
    match reason {
        "TP0" | "TP0_filled" => "TakeProfit 0".to_string(),
        "TP1" => "TakeProfit 1".to_string(),
        "TP2" => "TakeProfit 2".to_string(),
        "TP_LADDER_FULL" => "TP ladder (full)".to_string(),
        "SL" | "sl" | "SL_BE" | "MAX_LOSS" | "INITIAL_SL" => "StopLoss".to_string(),
        "BE_STOP" => "BE stop".to_string(),
        "ATR_TRAIL_STOP" => "ATR trail stop".to_string(),
        "EMERGENCY_EXIT" | "EmergencyExit" | "emergency" | "closed_externally" => {
            "EmergencyExit".to_string()
        }
        "MANUAL_CLOSE" => "ManualClose".to_string(),
        "DUST_CLOSE" | "DUST" | "after_final_tp_dust" => "DustClose".to_string(),
        "EXTERNAL_RECONCILED" => "ExternalReconciled".to_string(),
        "SlippageGuard" | "slippage" => "SlippageGuard".to_string(),
        "STALE_EXIT" => "Stale exit (max trade age)".to_string(),
        "REGIME_CHANGE" => "Regime change".to_string(),
        "MAKER_EXIT" => "Smart limit exit (maker)".to_string(),
        "TIME_EXIT" => "Time exit".to_string(),
        "TOXIC_FLOW" => "Toxic flow (emergency)".to_string(),
        _ => format!("ManualClose ({})", reason),
    }
}

pub struct NotificationManager {
    bot_token: String,
    chat_id: String,
    /// ТЗ: отдельный канал для сделок (OPEN/PARTIAL/CLOSE). Если задан — туда идут трейды без rate limit.
    trade_channel_id: Option<String>,
    error_cooldowns: Arc<Mutex<HashMap<String, Instant>>>,
    vpin_toxic_escalation: Arc<Mutex<VpinToxicEscalationState>>,
    /// Дедуп TG: symbol + kind + sub + минутный bucket, окно 60 с.
    notify_dedup: Arc<Mutex<HashMap<String, Instant>>>,
    bot_started_once: Arc<AtomicBool>,
    /// Повтор того же текста VPIN toxic — не слать чаще 5 мин (состояние не изменилось).
    last_vpin_toxic_message: Arc<Mutex<Option<(String, Instant)>>>,
    vpin_notify_cooldown_ms: u64,
    /// false = не слать «MARKET CALM» в TG (только toxic/warnings по необходимости).
    telegram_vpin_calm_enabled: bool,
    /// Расширенный EXIT в Telegram (`format_exit_message_html`). Дублируется env `SENTINEL_NOTIFY_EXIT_DETAILED`.
    notify_exit_detailed: bool,
    client: reqwest::Client,
}

impl NotificationManager {
    /// Создаёт менеджер из env (TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, опционально TELEGRAM_TRADE_CHANNEL).
    pub fn from_env() -> Self {
        let bot_token = std::env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default();
        let chat_id = std::env::var("TELEGRAM_CHAT_ID").unwrap_or_default();
        let trade_channel_id = std::env::var("TELEGRAM_TRADE_CHANNEL")
            .ok()
            .filter(|s| !s.is_empty());
        Self {
            bot_token,
            chat_id: chat_id.clone(),
            trade_channel_id,
            error_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            vpin_toxic_escalation: Arc::new(Mutex::new(VpinToxicEscalationState::default())),
            notify_dedup: Arc::new(Mutex::new(HashMap::new())),
            bot_started_once: Arc::new(AtomicBool::new(false)),
            last_vpin_toxic_message: Arc::new(Mutex::new(None)),
            vpin_notify_cooldown_ms: 1_800_000,
            telegram_vpin_calm_enabled: false,
            notify_exit_detailed: false,
            client: reqwest::Client::new(),
        }
    }

    /// Создаёт менеджер из конфига (телеграм читается из env).
    pub fn new(config: &Config) -> Self {
        let mut s = Self::from_env();
        s.notify_exit_detailed = config.app.sentinel.notify_exit_detailed;
        s.vpin_notify_cooldown_ms = config.app.sentinel.vpin_notify_cooldown_ms;
        s.telegram_vpin_calm_enabled = config.app.sentinel.telegram_vpin_calm_enabled;
        if s.can_send() {
            tracing::info!(
                "Telegram notifications: enabled (chat_id={})",
                if s.trade_channel_id.is_some() {
                    "trade_channel"
                } else {
                    &s.chat_id
                }
            );
        } else {
            tracing::warn!("Telegram notifications: DISABLED (TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID empty — no ENTRY/EXIT alerts)");
        }
        s
    }

    /// Проверка токена через getMe. Логирует ошибку, если токен невалидный (401).
    pub async fn check_token(&self) {
        if self.bot_token.is_empty() {
            return;
        }
        let url = format!("https://api.telegram.org/bot{}/getMe", self.bot_token);
        match self.client.get(&url).send().await {
            Ok(res) => {
                let status = res.status();
                if status.as_u16() == 401 {
                    tracing::error!(
                        "Telegram token INVALID (401 Unauthorized). Get NEW token: @BotFather → /mybots → your bot → API Token. Update TELEGRAM_BOT_TOKEN in .env and redeploy."
                    );
                } else if !status.is_success() {
                    tracing::warn!("Telegram getMe: status={} (check token)", status);
                } else {
                    tracing::info!("Telegram token OK (getMe success)");
                }
            }
            Err(e) => {
                tracing::warn!("Telegram getMe request failed: {} (network?)", e);
            }
        }
    }

    fn can_send(&self) -> bool {
        !self.bot_token.is_empty() && (!self.chat_id.is_empty() || self.trade_channel_id.is_some())
    }

    /// Чат для трейдов: trade_channel_id если задан, иначе chat_id.
    fn trade_chat_id(&self) -> &str {
        self.trade_channel_id.as_deref().unwrap_or(&self.chat_id)
    }

    fn notify_dedup_allow(&self, symbol: &str, kind: NotifyEventKind, sub: &str) -> bool {
        let bucket = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() / 60)
            .unwrap_or(0);
        let key = format!(
            "{}|{}|{}|{}",
            symbol,
            notify_event_kind_tag(kind),
            sub,
            bucket
        );
        let mut map = match self.notify_dedup.lock() {
            Ok(m) => m,
            Err(_) => {
                tracing::warn!(
                    target: "notifications",
                    "[NOTIFICATIONS_MUTEX_POISONED] component=notify_dedup function=notify_dedup_allow action=deny_dedup reason=mutex_poisoned"
                );
                return false;
            }
        };
        const WIN: Duration = Duration::from_secs(60);
        map.retain(|_, t| t.elapsed() < WIN * 2);
        if let Some(t) = map.get(&key) {
            if t.elapsed() < WIN {
                return false;
            }
        }
        map.insert(key, Instant::now());
        true
    }

    /// Роутер трейд-событий: дедуп 60 с по (symbol, kind, sub, минутный bucket).
    pub async fn notify_trade_event(
        &self,
        kind: NotifyEventKind,
        symbol: &str,
        dedup_sub: &str,
        html: &str,
    ) {
        if !self.can_send() || self.trade_chat_id().is_empty() {
            return;
        }
        if !self.notify_dedup_allow(symbol, kind, dedup_sub) {
            tracing::debug!(
                "TG dedup skip {} {} {}",
                symbol,
                notify_event_kind_tag(kind),
                dedup_sub
            );
            return;
        }
        self.send_telegram_message_to(self.trade_chat_id(), html)
            .await;
    }

    /// Production CLOSE: единый формат алерта закрытия.
    pub async fn send_close_notification(
        &self,
        req: &NotifyExitRequest,
        ct_val: f64,
        actual_pnl_from_exchange: Option<f64>,
        estimated_gross_pnl_usd: Option<f64>,
    ) {
        if !self.can_send() || self.trade_chat_id().is_empty() {
            return;
        }
        let reason_s = req.reason.as_str();
        if !self.notify_dedup_allow(req.symbol.as_str(), NotifyEventKind::Close, reason_s) {
            return;
        }
        let ct = ct_val.max(1e-12);
        let notional = (req.entry_price * req.fill_sz * ct).max(1e-12);
        let estimated = estimated_gross_pnl_usd.filter(|p| p.is_finite());
        let (pnl_usd, pnl_pct) = match actual_pnl_from_exchange {
            Some(p) if p.is_finite() => {
                let pct = if notional > 0.0 {
                    p / notional * 100.0
                } else {
                    0.0
                };
                (p, pct)
            }
            Some(_) => {
                if let Some(e) = estimated {
                    let pct = if notional > 0.0 {
                        e / notional * 100.0
                    } else {
                        0.0
                    };
                    (e, pct)
                } else {
                    (0.0, 0.0)
                }
            }
            None => {
                if let Some(e) = estimated {
                    let pct = if notional > 0.0 {
                        e / notional * 100.0
                    } else {
                        0.0
                    };
                    (e, pct)
                } else {
                    (0.0, 0.0)
                }
            }
        };
        let pnl_pending = actual_pnl_from_exchange.is_none() && estimated.is_none();
        let lbl = production_close_reason_label(reason_s);
        let reason_line = match close_reason_partial_tp_suffix(reason_s, &req.tp_flags) {
            Some(sfx) => format!("{} ({})", lbl, sfx),
            None => lbl,
        };
        let comax = req.contracts_opened_max.max(1e-12);
        let partial = req.fill_sz + 1e-9 < comax;
        let size_note = if partial { "partial" } else { "full" };
        let hold_sec = req.hold_duration_ms / 1000;
        let lat_line = if req.close_latency_ms > 0 {
            format!("⚡ <b>Close latency:</b> {}ms", req.close_latency_ms)
        } else {
            "⚡ <b>Close latency:</b> —".to_string()
        };
        let sl_line = if req.sl_price_final > 1e-12 {
            format!(
                "🛡️ <b>SL (last):</b> <code>{:.4}</code>\n",
                req.sl_price_final
            )
        } else {
            String::new()
        };
        let pnl_line = if pnl_pending {
            "<b>PnL:</b> <i>pending</i>".to_string()
        } else {
            let est_note = if actual_pnl_from_exchange.is_none() && estimated.is_some() {
                " <i>(est.)</i>"
            } else {
                ""
            };
            let sign_usd = if pnl_usd >= 0.0 { "+" } else { "" };
            let sign_pct = if pnl_pct >= 0.0 { "+" } else { "" };
            format!(
                "<b>PnL:</b> {}{:.2}% ({}{:.1} USDT){}",
                sign_pct, pnl_pct, sign_usd, pnl_usd, est_note
            )
        };
        let exit_note = if req.exit_fill_estimated {
            " <i>(est. exit)</i>"
        } else {
            ""
        };
        let msg = format!(
            "🔴 <b>CLOSE {}</b>\n\n\
<b>Reason:</b> {}\n\
<b>Entry:</b> <code>{:.4}</code>\n\
<b>Exit:</b> <code>{:.4}</code>{}\n\
{}\
{}\n\n\
<b>Size:</b> {:.4} / {:.4} ({})\n\n\
⏱️ <b>Hold:</b> {}s\n\
{}\n\n\
<b>TP:</b> TP0{} TP1{} TP2{} | <b>BE:</b> {}\n\n\
<b>Type:</b> {}",
            html_escape(req.symbol.as_str()),
            html_escape(&reason_line),
            req.entry_price,
            req.fill_px,
            exit_note,
            sl_line,
            pnl_line,
            req.fill_sz,
            comax,
            size_note,
            hold_sec,
            lat_line,
            if req.tp0_hit { "✅" } else { "❌" },
            if req.tp1_hit { "✅" } else { "❌" },
            if req.tp2_hit { "✅" } else { "❌" },
            exit_notify_be_display(req),
            html_escape(req.strategy.as_str())
        );
        self.send_telegram_message_to(self.trade_chat_id(), &msg)
            .await;
    }

    /// Частичный TP: TP0 / TP1 / TP2.
    pub async fn notify_tp_leg_hit(
        &self,
        symbol: &str,
        leg: u8,
        fill_price: f64,
        pnl_r: f64,
        latency_ms: u64,
        strategy: &str,
    ) {
        let sub = format!("leg{}", leg);
        let msg = format!(
            "🟡 <b>TP{} HIT {}</b>\n\n\
<b>Price:</b> <code>{:.4}</code>\n\
<b>Price R:</b> {:+.2}R\n\
⏱️ <b>Hold:</b> {}ms (since entry)\n\
<b>Type:</b> {}",
            leg,
            html_escape(symbol),
            fill_price,
            pnl_r,
            latency_ms,
            html_escape(strategy)
        );
        self.notify_trade_event(NotifyEventKind::Tp, symbol, &sub, &msg)
            .await;
    }

    /// Одна и та же ошибка (key) — не чаще раза в cooldown_sec. Формат: SYSTEM WARNING + время.
    pub async fn send_warning_dedup(&self, key: &str, message: &str, cooldown_sec: u64) {
        let should_send = {
            let mut map = match self.error_cooldowns.lock() {
                Ok(m) => m,
                Err(_) => {
                    tracing::warn!(
                        target: "notifications",
                        "[NOTIFICATIONS_MUTEX_POISONED] component=error_cooldowns function=send_warning_dedup action=skip_notification reason=mutex_poisoned key={}",
                        key
                    );
                    return;
                }
            };
            match map.get(key) {
                Some(last_time) => {
                    if last_time.elapsed() >= Duration::from_secs(cooldown_sec) {
                        map.insert(key.to_string(), Instant::now());
                        true
                    } else {
                        false
                    }
                }
                None => {
                    map.insert(key.to_string(), Instant::now());
                    true
                }
            }
        };

        if should_send {
            let formatted_msg = format!(
                "⚠️ <b>SYSTEM WARNING</b>\n\n{}\n\n<i>Next alert for this error in {}m</i>",
                html_escape(message),
                cooldown_sec / 60
            );
            self.send_telegram_message(&formatted_msg).await;
        } else {
            tracing::debug!("Suppressed duplicate warning [{}]: {}", key, message);
        }
    }

    /// VPIN toxic: первые 3 отправки — не чаще чем раз в **5 мин**, далее — раз в **60 мин**.
    /// Счётчик **не** сбрасывается при кратком «MARKET CALM» (иначе при мигании EmergencyOnly — спам).
    pub async fn send_vpin_toxic_escalated(&self, message: &str) {
        const TIER1_COOLDOWN_SEC: u64 = 300;
        const TIER2_COOLDOWN_SEC: u64 = 3600;
        const TIER1_MAX_SENDS: u32 = 3;

        if !self.can_send() {
            return;
        }
        {
            let last = match self.last_vpin_toxic_message.lock() {
                Ok(g) => g,
                Err(_) => {
                    tracing::warn!(
                        target: "notifications",
                        "[NOTIFICATIONS_MUTEX_POISONED] component=last_vpin_toxic_message function=send_vpin_toxic_escalated action=skip_notification reason=mutex_poisoned phase=dedup_check"
                    );
                    return;
                }
            };
            if let Some((m, t)) = &*last {
                if m == message && t.elapsed() < Duration::from_secs(TIER1_COOLDOWN_SEC) {
                    tracing::debug!("Suppressed VPIN toxic TG (same message within 5m)");
                    return;
                }
            }
        }

        // Phase A — decision only (no escalation mutation); guard dropped before last_vpin / await.
        let maybe_send = match self.vpin_toxic_escalation.lock() {
            Ok(st) => {
                let cooldown_sec = if st.send_count < TIER1_MAX_SENDS {
                    TIER1_COOLDOWN_SEC
                } else {
                    TIER2_COOLDOWN_SEC
                };
                let allow = match st.last_sent {
                    None => true,
                    Some(t) => t.elapsed() >= Duration::from_secs(cooldown_sec),
                };
                if !allow {
                    tracing::debug!(
                        "Suppressed VPIN toxic TG (cooldown {}s, count {})",
                        cooldown_sec,
                        st.send_count
                    );
                    None
                } else {
                    let next_sec = if st.send_count + 1 < TIER1_MAX_SENDS {
                        TIER1_COOLDOWN_SEC
                    } else {
                        TIER2_COOLDOWN_SEC
                    };
                    let now = Instant::now();
                    let next_send_count = st.send_count.saturating_add(1);
                    let msg = format!(
                        "⚠️ <b>SYSTEM WARNING</b>\n\n{}\n\n<i>Next VPIN alert earliest in {}m</i>",
                        html_escape(message),
                        next_sec / 60
                    );
                    Some((msg, next_send_count, now))
                }
            }
            Err(_) => {
                tracing::warn!(
                    target: "notifications",
                    "[NOTIFICATIONS_MUTEX_POISONED] component=vpin_toxic_escalation function=send_vpin_toxic_escalated action=skip_vpin_escalation reason=mutex_poisoned"
                );
                None
            }
        };

        if let Some((msg, next_send_count, now)) = maybe_send {
            // Phase B — last_vpin bookkeeping before escalation commit (no escalation mutate on poison).
            match self.last_vpin_toxic_message.lock() {
                Ok(mut last) => {
                    *last = Some((message.to_string(), now));
                }
                Err(_) => {
                    tracing::warn!(
                        target: "notifications",
                        "[NOTIFICATIONS_MUTEX_POISONED] component=last_vpin_toxic_message function=send_vpin_toxic_escalated action=skip_notification_after_escalation_decision reason=mutex_poisoned"
                    );
                    return;
                }
            }

            // Phase C — commit escalation; skip send if commit lock fails (fail-closed).
            match self.vpin_toxic_escalation.lock() {
                Ok(mut st) => {
                    st.last_sent = Some(now);
                    st.send_count = next_send_count;
                }
                Err(_) => {
                    tracing::warn!(
                        target: "notifications",
                        "[NOTIFICATIONS_MUTEX_POISONED] component=vpin_toxic_escalation function=send_vpin_toxic_escalated action=skip_notification_after_dedup_update reason=mutex_poisoned phase=commit"
                    );
                    return;
                }
            }

            self.send_telegram_message(&msg).await;
        }
    }

    /// Risk gate снова OPEN: «MARKET CALM» с кулдауном `vpin_notify_cooldown_ms` (и edge в стратегии).
    /// Состояние `send_vpin_toxic_escalated` **не** сбрасываем.
    pub async fn on_vpin_risk_gate_opened(&self) {
        if !self.telegram_vpin_calm_enabled {
            tracing::debug!("MARKET CALM TG skipped (telegram_vpin_calm_enabled=false)");
            return;
        }
        if !self.can_send() {
            return;
        }
        // 0 из сломанного/старого конфига — не чаще 30 мин; иначе минимум 60 с.
        let calm_ms = match self.vpin_notify_cooldown_ms {
            0 => 1_800_000,
            m => m.max(60_000),
        };
        let calm = Duration::from_millis(calm_ms);
        let dedup_ok = {
            let mut map = match self.error_cooldowns.lock() {
                Ok(m) => m,
                Err(_) => {
                    tracing::warn!(
                        target: "notifications",
                        "[NOTIFICATIONS_MUTEX_POISONED] component=error_cooldowns function=on_vpin_risk_gate_opened action=skip_calm_notification reason=mutex_poisoned"
                    );
                    return;
                }
            };
            match map.get("vpin_risk_gate_calm") {
                Some(t) if t.elapsed() < calm => false,
                _ => {
                    map.insert("vpin_risk_gate_calm".to_string(), Instant::now());
                    true
                }
            }
        };
        if !dedup_ok {
            return;
        }
        let msg = "✅ <b>MARKET CALM</b>: VPIN risk gate OPEN";
        self.send_telegram_message(msg).await;
    }

    /// ENTRY: открытие позиции — Price, Size, Leverage, Logic, SL, TP1, signal→fill ms. Отправляется в trade_chat (без rate limit).
    pub async fn notify_entry(
        &self,
        symbol: &str,
        side: &str,
        price: f64,
        size: f64,
        leverage: f64,
        logic: &str,
        sl_price: f64,
        tp_price: f64,
        latency: u64,
    ) {
        if self.bot_token.is_empty() || self.trade_chat_id().is_empty() {
            tracing::warn!("Telegram ENTRY skipped: bot_token or chat_id empty (TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID or TELEGRAM_TRADE_CHANNEL)");
            return;
        }
        let sl_pct = ((sl_price - price).abs() / price)
            * 100.0
            * if side.eq_ignore_ascii_case("long") {
                -1.0
            } else {
                1.0
            };
        let tp_pct = ((tp_price - price).abs() / price) * 100.0;

        let icon = if side.eq_ignore_ascii_case("long") {
            "🟢"
        } else {
            "🔴"
        };

        let msg = format!(
            "{} <b>OPEN {} | {}</b>\n\n\
💵 <b>Price:</b> <code>{:.4}</code>\n\
📏 <b>Size:</b> <code>{:.4}</code> (Lev: {:.0}x)\n\
🧠 <b>Logic:</b> {}\n\
🛡️ <b>SL:</b> <code>{:.4}</code> ({:.2}%)\n\
🎯 <b>TP1:</b> <code>{:.4}</code> ({:.2}%)\n\
⏱️ <b>Signal→fill:</b> {}ms",
            icon,
            html_escape(&side.to_uppercase()),
            html_escape(symbol),
            price,
            size,
            leverage,
            html_escape(logic),
            sl_price,
            sl_pct,
            tp_price,
            tp_pct,
            latency
        );

        tracing::info!("tg entry: {} {}", symbol, side);
        self.send_telegram_message_to(self.trade_chat_id(), &msg)
            .await;
    }

    /// OPEN: Direction, Entry, Size, SL (%), TP0/TP1/TP2 (R=, [%]), Type (RETEST/EARLY/ALL_SIX). Без type=, vol_mult=, mode=.
    /// tp_levels: (price, r_multiple, close_pct) для каждого уровня.
    pub async fn notify_entry_extended(
        &self,
        symbol: &str,
        side: &str,
        entry_price: f64,
        size: f64,
        leverage: f64,
        _entry_reason: &str,
        sl_price: f64,
        tp_levels: &[(f64, f64, f64)],
        latency: u64,
        entry_type: &str,
    ) {
        if self.bot_token.is_empty() || self.trade_chat_id().is_empty() {
            tracing::warn!("Telegram ENTRY (extended) skipped: bot_token or chat_id empty");
            return;
        }
        let sl_pct = ((sl_price - entry_price).abs() / entry_price) * 100.0;
        let icon = if side.eq_ignore_ascii_case("long") {
            "🟢"
        } else {
            "🔴"
        };
        let dir = if side.eq_ignore_ascii_case("long") {
            "LONG"
        } else {
            "SHORT"
        };

        let mut tp_lines = String::new();
        for (i, &(price, r_mult, close_pct)) in tp_levels.iter().enumerate() {
            tp_lines.push_str(&format!(
                "TP{}: <code>{:.6}</code> (R={:.1}) [{}%]\n",
                i,
                price,
                r_mult,
                (close_pct * 100.0).round() as u32
            ));
        }
        if tp_lines.is_empty() {
            tp_lines = "—\n".into();
        }

        let msg = format!(
            "{} <b>OPEN {}</b>\n\n\
<b>Direction:</b> {}\n\
<b>Entry:</b> <code>{:.4}</code>\n\
<b>Size:</b> <code>{:.4}</code> (Lev: {:.0}x)\n\
<b>SL:</b> <code>{:.4}</code> ({:.2}%)\n\
{}\
<b>Type:</b> {}\n\
⏱️ <b>Signal→fill:</b> {}ms",
            icon,
            html_escape(symbol),
            dir,
            entry_price,
            size,
            leverage,
            sl_price,
            sl_pct,
            tp_lines,
            html_escape(entry_type),
            latency
        );

        tracing::info!("tg entry (extended): {} {}", symbol, side);
        self.send_telegram_message_to(self.trade_chat_id(), &msg)
            .await;
    }

    /// P7: после фактического fill — расширенный текст (OBI/VPIN/Score) или прежний extended HTML.
    /// `latency_ms` — от `OrderCommand.sent_at_ms` до момента fill (signal→fill), не задержка в очереди gateway.
    pub async fn notify_open_filled_p7(
        &self,
        entry_detailed: bool,
        symbol: &str,
        side: &str,
        direction_long: bool,
        planned_entry_price: f64,
        fill_price: f64,
        fill_sz: f64,
        ct_val: f64,
        leverage: f64,
        strategy: &str,
        sl_price: f64,
        tp_levels: &[(f64, f64, f64)],
        latency_ms: u64,
        ctx: &EntryContextCmd,
        execution_mode: &str,
    ) {
        if self.bot_token.is_empty() || self.trade_chat_id().is_empty() {
            tracing::warn!("Telegram ENTRY (P7) skipped: bot_token or chat_id empty");
            return;
        }
        if !entry_detailed {
            self.notify_entry_extended(
                symbol, side, fill_price, fill_sz, leverage, strategy, sl_price, tp_levels,
                latency_ms, strategy,
            )
            .await;
            return;
        }
        let ct = ct_val.max(1e-12);
        let notional = fill_sz * fill_price * ct;
        let sl_pct = ((sl_price - fill_price).abs() / fill_price.max(1e-12))
            * 100.0
            * if direction_long { -1.0 } else { 1.0 };
        let tp1 = tp_levels.first().map(|(p, _, _)| *p).unwrap_or(0.0);
        let risk_pct = ((fill_price - sl_price).abs() / fill_price.max(1e-12)) * 100.0;
        let reward_pct = (tp1 - fill_price).abs() / fill_price.max(1e-12) * 100.0;
        let rr_ratio = if risk_pct > 1e-9 {
            reward_pct / risk_pct
        } else {
            0.0
        };
        let mut ctx_lat = *ctx;
        ctx_lat.fill_latency_ms = latency_ms;
        let body = format_entry_message_detailed_html(
            symbol,
            strategy,
            direction_long,
            planned_entry_price,
            fill_price,
            sl_price,
            sl_pct,
            tp1,
            fill_sz,
            notional,
            leverage,
            rr_ratio,
            &ctx_lat,
            execution_mode,
        );
        let msg = format!("<pre>{}</pre>", html_escape(&body));
        tracing::info!("tg entry (detailed P7): {} {}", symbol, side);
        self.send_telegram_message_to(self.trade_chat_id(), &msg)
            .await;
    }

    /// EXIT: для отображения PnL **только** `actual_pnl_from_exchange` (Bybit `closedPnl`, NET после комиссий).
    /// Без факта с биржи — «PnL: pending» или gross по ценам с пометкой <i>(estimated, fees excl.)</i>.
    pub async fn notify_exit(
        &self,
        symbol: &str,
        exit_type: &str,
        _side: &str,
        entry_price: f64,
        exit_price: f64,
        size: f64,
        ct_val: f64,
        reason: &str,
        actual_pnl_from_exchange: Option<f64>,
        estimated_gross_pnl_usd: Option<f64>,
    ) -> (f64, f64) {
        let ct = ct_val.max(1e-12);
        let estimated = estimated_gross_pnl_usd.filter(|p| p.is_finite());
        let (pnl_usd, price_delta_pct) = if let Some(actual_pnl) = actual_pnl_from_exchange {
            let notional = (entry_price * size * ct).max(1e-12);
            let pct = if notional > 0.0 {
                actual_pnl / notional * 100.0
            } else {
                0.0
            };
            (actual_pnl, pct)
        } else if let Some(g) = estimated {
            let notional = (entry_price * size * ct).max(1e-12);
            let pct = if notional > 0.0 {
                g / notional * 100.0
            } else {
                0.0
            };
            (g, pct)
        } else {
            (0.0, 0.0)
        };

        if self.bot_token.is_empty() || self.trade_chat_id().is_empty() {
            tracing::warn!("Telegram EXIT skipped: bot_token or chat_id empty");
            return (pnl_usd, price_delta_pct);
        }

        let exit_reason_display = exit_reason_display(reason);
        let (header, pnl_icon) = match exit_type {
            "TP0" | "TP1" | "TP2" | "TP" => ("🚀 <b>TAKE PROFIT</b>", "💰"),
            "SL" | "STOP" | "SL_BE" | "MAX_LOSS" => ("🩸 <b>STOP LOSS</b>", "💸"),
            "ChoC" => ("🛡️ <b>EXIT (ChoC)</b>", "😐"),
            "EMERGENCY" => ("⚠️ <b>EMERGENCY EXIT</b>", "📊"),
            "MAKER_EXIT" => ("✅ <b>MAKER EXIT</b>", "💰"),
            _ => ("🚪 <b>EXIT</b>", "📊"),
        };
        let maker_footer = if exit_type == "MAKER_EXIT" {
            let n = (entry_price * size * ct).max(0.0);
            format!(
                "\n\n💵 <b>Notional:</b> <code>${:.2}</code> | ⚡ <b>Friction:</b> Maker",
                n
            )
        } else {
            String::new()
        };

        let msg = if let Some(actual_pnl) = actual_pnl_from_exchange {
            let pnl_sign = if actual_pnl >= 0.0 { "+" } else { "" };
            let pct_sign = if price_delta_pct >= 0.0 { "+" } else { "" };
            format!(
                "{} | <b>{}</b>\n\n\
{} <b>PnL (Bybit NET):</b> <code>{}{:.2}</code> USD (<code>{}{:.2}%</code> vs notional)\n\
🚪 <b>Exit:</b> <code>{:.4}</code>\n\
📉 <b>Reason:</b> {}",
                header,
                html_escape(symbol),
                pnl_icon,
                pnl_sign,
                actual_pnl,
                pct_sign,
                price_delta_pct,
                exit_price,
                html_escape(&exit_reason_display)
            )
        } else if let Some(est) = estimated {
            let pnl_sign = if est >= 0.0 { "+" } else { "" };
            let pct_sign = if price_delta_pct >= 0.0 { "+" } else { "" };
            format!(
                "{} | <b>{}</b>\n\n\
📋 <b>PnL:</b> <code>{}{:.2}</code> USD (<code>{}{:.2}%</code> vs notional) <i>(estimated, fees excl.)</i>\n\
🚪 <b>Exit:</b> <code>{:.4}</code>\n\
📉 <b>Reason:</b> {}",
                header,
                html_escape(symbol),
                pnl_sign,
                est,
                pct_sign,
                price_delta_pct,
                exit_price,
                html_escape(&exit_reason_display)
            )
        } else {
            format!(
                "{} | <b>{}</b>\n\n\
📋 <b>PnL:</b> <i>pending</i> (Bybit <code>closedPnl</code> not available yet)\n\
🚪 <b>Exit:</b> <code>{:.4}</code>\n\
📉 <b>Reason:</b> {}",
                header,
                html_escape(symbol),
                exit_price,
                html_escape(&exit_reason_display)
            )
        };
        let msg = format!("{}{}", msg, maker_footer);

        tracing::info!("tg exit: {} {} {:?}", symbol, exit_type, reason);
        self.send_telegram_message_to(self.trade_chat_id(), &msg)
            .await;

        (pnl_usd, price_delta_pct)
    }

    /// P5/P7: EXIT из полного `NotifyExitRequest` (расширенный формат при `SENTINEL_NOTIFY_EXIT_DETAILED`, иначе как `SENTINEL_NOTIFY_ENTRY_DETAILED` для совместимости).
    pub async fn notify_exit_from_request(
        &self,
        req: &NotifyExitRequest,
        ct_val: f64,
        actual_pnl_from_exchange: Option<f64>,
        estimated_gross_pnl_usd: Option<f64>,
        session_pnl: f64,
        closed: u64,
        stops: u64,
        strategy_stats: &StrategyStats,
    ) -> (f64, f64) {
        self.notify_exit_from_request_with_usdt_recon(
            req,
            ct_val,
            actual_pnl_from_exchange,
            estimated_gross_pnl_usd,
            session_pnl,
            closed,
            stops,
            strategy_stats,
            None,
        )
        .await
    }

    pub async fn notify_exit_from_request_with_usdt_recon(
        &self,
        req: &NotifyExitRequest,
        ct_val: f64,
        actual_pnl_from_exchange: Option<f64>,
        estimated_gross_pnl_usd: Option<f64>,
        session_pnl: f64,
        closed: u64,
        stops: u64,
        strategy_stats: &StrategyStats,
        usdt_recon: Option<&crate::usdt_balance_truth::UsdtReconReport>,
    ) -> (f64, f64) {
        let env_detailed = match std::env::var("SENTINEL_NOTIFY_EXIT_DETAILED") {
            Ok(s) => {
                let t = s.trim().to_lowercase();
                t != "0" && t != "false" && t != "off"
            }
            Err(_) => false,
        };
        let detailed = self.notify_exit_detailed || env_detailed;
        if !detailed {
            let ct = ct_val.max(1e-12);
            let estimated = estimated_gross_pnl_usd.filter(|p| p.is_finite());
            let (pnl_usd, price_delta_pct) = if let Some(actual_pnl) = actual_pnl_from_exchange {
                let notional = (req.entry_price * req.fill_sz * ct).max(1e-12);
                let pct = if notional > 0.0 {
                    actual_pnl / notional * 100.0
                } else {
                    0.0
                };
                (actual_pnl, pct)
            } else if let Some(g) = estimated {
                let notional = (req.entry_price * req.fill_sz * ct).max(1e-12);
                let pct = if notional > 0.0 {
                    g / notional * 100.0
                } else {
                    0.0
                };
                (g, pct)
            } else {
                (0.0, 0.0)
            };
            self.send_close_notification(
                req,
                ct_val,
                actual_pnl_from_exchange,
                estimated_gross_pnl_usd,
            )
            .await;
            return (pnl_usd, price_delta_pct);
        }
        let ct = ct_val.max(1e-12);
        let estimated = estimated_gross_pnl_usd.filter(|p| p.is_finite());
        let (pnl_usd, price_delta_pct) = if let Some(actual_pnl) = actual_pnl_from_exchange {
            let notional = (req.entry_price * req.fill_sz * ct).max(1e-12);
            let pct = if notional > 0.0 {
                actual_pnl / notional * 100.0
            } else {
                0.0
            };
            (actual_pnl, pct)
        } else if let Some(g) = estimated {
            let notional = (req.entry_price * req.fill_sz * ct).max(1e-12);
            let pct = if notional > 0.0 {
                g / notional * 100.0
            } else {
                0.0
            };
            (g, pct)
        } else {
            (0.0, 0.0)
        };
        if !self.can_send() {
            tracing::warn!("Telegram EXIT (detailed) skipped: bot_token or chat_id empty");
            return (pnl_usd, price_delta_pct);
        }
        let msg = format_exit_message_html_with_usdt_recon(
            req,
            actual_pnl_from_exchange,
            estimated,
            ct_val,
            session_pnl,
            closed,
            stops,
            strategy_stats,
            usdt_recon,
        );
        tracing::info!("tg exit (detailed): {}", req.symbol.as_str());
        self.send_telegram_message_to(self.trade_chat_id(), &msg)
            .await;
        (pnl_usd, price_delta_pct)
    }

    /// Уведомление при старте бота: биржа, equity, что Telegram работает.
    pub async fn notify_started(&self, exchange: &str, equity: f64, symbols_count: usize) {
        if !self.can_send() {
            return;
        }
        if self
            .bot_started_once
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            tracing::debug!("BOT STARTED suppressed (already sent in this process)");
            return;
        }
        let short_sec = std::env::var("HEARTBEAT_SHORT_INTERVAL_SEC")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(1800);
        let audit_sec = std::env::var("HEARTBEAT_AUDIT_INTERVAL_SEC")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(14400);
        let next_line = if short_sec == 0 && audit_sec == 0 {
            "<i>Periodic reports off. Alerts on entry/exit only.</i>".to_string()
        } else {
            format!(
                "<i>Heartbeat every {} min, audit every {} min</i>",
                if short_sec > 0 { short_sec / 60 } else { 0 },
                if audit_sec > 0 { audit_sec / 60 } else { 0 }
            )
        };
        let msg = format!(
            "🟢 <b>BOT STARTED</b>\n\n\
            Exchange: <code>{}</code>\n\
            Equity: <code>${:.2}</code>\n\
            Symbols: <code>{}</code>\n\n\
            {}",
            html_escape(exchange),
            equity,
            symbols_count,
            next_line
        );
        self.send_telegram_message(&msg).await;
    }

    /// Heartbeat: Equity, IMR %, активные позиции. slippage_line: опциональная строка (Slippage last 4h | IOC skips).
    pub async fn notify_heartbeat(
        &self,
        equity: f64,
        imr_pct: f64,
        positions: usize,
        slippage_line: Option<&str>,
    ) {
        if !self.can_send() {
            return;
        }
        let mut msg = format!(
            "💓 <b>SYSTEM HEARTBEAT</b>\n\n\
💰 <b>Equity:</b> <code>${:.2}</code>\n\
🔋 <b>Margin Load:</b> <code>{:.2}%</code>\n\
📊 <b>Active Positions:</b> <code>{}</code>",
            equity, imr_pct, positions
        );
        if let Some(line) = slippage_line {
            msg.push_str("\n");
            msg.push_str(line);
        }
        self.send_telegram_message(&msg).await;
    }

    /// Краткий heartbeat каждые 30 мин: Equity, Margin Load %. 5.0 отчётность.
    pub async fn notify_heartbeat_short(&self, equity: f64, margin_load_pct: f64) {
        if !self.can_send() {
            return;
        }
        let msg = format!(
            "💓 <b>HEARTBEAT</b> (30 min)\n\n\
💰 <b>Equity:</b> <code>${:.2}</code>\n\
🔋 <b>Margin Load:</b> <code>{:.2}%</code>",
            equity, margin_load_pct
        );
        self.send_telegram_message(&msg).await;
    }

    /// Глубокий аудит каждые 4 ч: позиции, Slippage (avg/max 4h), IOC Skips. 5.0 отчётность.
    /// positions_fetch_ok: false = не удалось загрузить позиции с биржи (в отчёте будет пометка).
    pub async fn notify_audit_4h(
        &self,
        positions: &[(String, String, f64)],
        positions_fetch_ok: bool,
        slippage_avg_pct: f64,
        slippage_max_pct: f64,
        ioc_skips: usize,
        total_attempts: usize,
    ) {
        if !self.can_send() {
            return;
        }
        let pos_line = if !positions_fetch_ok {
            "— (error loading)".to_string()
        } else if positions.is_empty() {
            "No open positions".to_string()
        } else {
            positions
                .iter()
                .map(|(sym, side, contracts)| format!("{} {} {:.2}", sym, side, contracts))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let slippage_line = if total_attempts == 0 {
            "no IOC orders in last 4h".to_string()
        } else {
            format!("avg={:.4}% max={:.4}%", slippage_avg_pct, slippage_max_pct)
        };
        let skips_line = if total_attempts == 0 {
            "0/0 (no IOC orders in last 4h)".to_string()
        } else {
            format!("{}/{}", ioc_skips, total_attempts)
        };
        let msg = format!(
            "📊 <b>AUDIT</b> (4h)\n\n\
📊 <b>Active Positions:</b>\n<code>{}</code>\n\n\
📉 <b>Slippage</b> (last 4h): <code>{}</code>\n\
🚫 <b>IOC Skips:</b> <code>{}</code>",
            html_escape(&pos_line),
            html_escape(&slippage_line),
            html_escape(&skips_line)
        );
        self.send_telegram_message(&msg).await;
    }

    async fn send_telegram_message(&self, text: &str) {
        self.send_telegram_message_to(&self.chat_id, text).await;
    }

    /// Plain ops message to main `chat_id` (HTML), e.g. hourly latency digest.
    pub async fn send_latency_digest(&self, html_body: &str) {
        if !self.can_send() {
            return;
        }
        let msg = format!("<b>LATENCY</b>\n\n{}", html_escape(html_body));
        self.send_telegram_message(&msg).await;
    }

    /// Отчёт A–H + `=== RECOMMENDATIONS ===` (plain text) в Telegram; режет на несколько сообщений по лимиту API.
    pub async fn send_trade_lifecycle_report_digest(&self, report_plain: &str) {
        if !self.can_send() {
            return;
        }
        const MAX_INNER: usize = 3800;
        let parts = chunk_plain_report_for_telegram(report_plain, MAX_INNER);
        let total = parts.len().max(1);
        for (i, chunk) in parts.iter().enumerate() {
            let esc = html_escape(chunk);
            let msg = format!(
                "<b>📈 TRADE LIFECYCLE</b> ({}/{}) <code>trades_exit.jsonl</code>\n<pre>{}</pre>",
                i + 1,
                total,
                esc
            );
            self.send_telegram_message(&msg).await;
            if i + 1 < parts.len() {
                tokio::time::sleep(Duration::from_millis(450)).await;
            }
        }
    }

    /// Отправка в указанный chat_id (для трейдов — trade_channel без rate limit).
    async fn send_telegram_message_to(&self, chat_id: &str, text: &str) {
        if chat_id.is_empty() {
            return;
        }
        let url = format!("https://api.telegram.org/bot{}/sendMessage", self.bot_token);
        let params = [("chat_id", chat_id), ("text", text), ("parse_mode", "HTML")];

        match self.client.post(&url).form(&params).send().await {
            Ok(res) => {
                let status = res.status();
                if !status.is_success() {
                    let body = res
                        .text()
                        .await
                        .unwrap_or_else(|_| String::from("(no body)"));
                    tracing::warn!(
                        "Telegram API error: status={} body={} (check bot token and chat_id)",
                        status,
                        body
                    );
                }
            }
            Err(e) => {
                tracing::warn!("Telegram send error: {} (network or TLS?)", e);
            }
        }
    }
}

#[cfg(test)]
mod p5_format_tests {
    use super::*;
    use crate::sentinel_types::{
        close_reason_buf, order_id_buf, strategy_name_buf, symbol_buf, NotifyExitRequest,
        NotifyTpFlags,
    };

    fn sample_exit_req() -> NotifyExitRequest {
        NotifyExitRequest {
            symbol: symbol_buf("SOL/USDT:USDT"),
            order_id: order_id_buf("oid1"),
            direction_long: true,
            entry_price: 142.35,
            fill_px: 143.72,
            exit_fill_estimated: false,
            synthetic_recovery: false,
            fill_sz: 14.0,
            reason: close_reason_buf("TP1"),
            hold_duration_ms: 262_000,
            tp0_hit: true,
            tp1_hit: true,
            tp2_hit: false,
            tp_flags: NotifyTpFlags {
                t0: true,
                t1: true,
                t2: false,
            },
            max_unrealized_pct: 1.4,
            max_adverse_pct: -0.5,
            sl_updates_count: 2,
            be_triggered: true,
            be_sl_pending_exchange_ack: false,
            be_sl_requested_not_confirmed: false,
            be_sl_exchange_reject_events: 0,
            strategy: strategy_name_buf("ABSORPTION"),
            confidence_score: 4,
            entry_obi: 0.42,
            entry_vpin: 0.31,
            contracts_opened_max: 14.0,
            close_latency_ms: 12,
            sl_price_final: 139.0,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: 0.0,
            initial_risk_px: 0.0,
            initial_sl_price: 0.0,
            open_order_id: order_id_buf(""),
            tick_size: 0.0,
            record_session_stats: false,
        }
    }

    #[test]
    fn format_exit_message_has_reason_and_tp() {
        let req = sample_exit_req();
        let st = StrategyStats {
            closed: 4,
            stops: 1,
            pnl: 44.8,
        };
        let msg = format_exit_message_html(&req, Some(18.4), None, 1.0, 31.2, 10, 3, &st);
        assert!(msg.contains("TP1") || msg.contains("TP0"));
        assert!(msg.contains("ABSORPTION"));
        assert!(msg.contains("18.4"));
    }

    #[test]
    fn format_exit_time_exit_loss_says_closed_not_stopped() {
        let mut req = sample_exit_req();
        req.reason = close_reason_buf("TIME_EXIT");
        req.fill_px = req.entry_price * 0.998;
        let st = StrategyStats {
            closed: 0,
            stops: 0,
            pnl: 0.0,
        };
        let msg = format_exit_message_html(&req, Some(-1.5), None, 1.0, 0.0, 0, 0, &st);
        assert!(
            msg.contains("CLOSED"),
            "expected CLOSED in header, got: {}",
            msg.lines().next().unwrap_or("")
        );
        assert!(!msg.starts_with("🔴 STOPPED"));
    }

    #[test]
    fn format_exit_sl_loss_keeps_stopped() {
        let mut req = sample_exit_req();
        req.reason = close_reason_buf("SL");
        req.fill_px = req.entry_price * 0.99;
        let st = StrategyStats {
            closed: 0,
            stops: 0,
            pnl: 0.0,
        };
        let msg = format_exit_message_html(&req, Some(-50.0), None, 1.0, 0.0, 0, 0, &st);
        assert!(msg.contains("STOPPED"));
    }

    #[test]
    fn format_exit_maker_exit_shows_notional_and_maker_friction() {
        let mut req = sample_exit_req();
        req.symbol = symbol_buf("ETH/USDT:USDT");
        req.reason = close_reason_buf("MAKER_EXIT");
        req.entry_price = 3000.0;
        req.fill_px = 3010.0;
        req.fill_sz = 0.17;
        req.contracts_opened_max = 0.17;
        let st = StrategyStats {
            closed: 1,
            stops: 0,
            pnl: 2.5,
        };
        // ct_val 1.0 → notional 3000 * 0.17 = 510
        let msg = format_exit_message_html(&req, Some(2.5), None, 1.0, 2.5, 1, 0, &st);
        assert!(
            msg.contains("Notional") && msg.contains("510.00") || msg.contains("510"),
            "expected notional line, got: {}",
            msg
        );
        assert!(msg.contains("Maker"), "expected Maker friction: {}", msg);
        assert!(
            msg.contains("Smart limit exit") || msg.contains("maker"),
            "expected human reason, got: {}",
            msg
        );
    }

    #[test]
    fn format_entry_message_has_obi_vpin() {
        let m = format_entry_message_detailed(
            "SOLUSDT",
            "ABSORPTION",
            true,
            142.35,
            142.38,
            140.10,
            1.58,
            146.20,
            14.0,
            1987.0,
            5.0,
            1.72,
            0.42,
            0.31,
            4,
            0.012,
            1.8,
            "Trend",
            87,
            "IOC",
            21450.0,
            2,
            58.0,
        );
        assert!(m.contains("OBI"));
        assert!(m.contains("142.35"));
    }

    #[test]
    fn exit_notify_be_display_matches_exchange_confirmation_policy() {
        let mut r = sample_exit_req();
        r.be_triggered = true;
        r.be_sl_pending_exchange_ack = false;
        r.be_sl_requested_not_confirmed = false;
        assert_eq!(exit_notify_be_display(&r), "Yes");
        r.be_triggered = false;
        r.be_sl_pending_exchange_ack = true;
        assert_eq!(exit_notify_be_display(&r), "Requested (pending)");
        r.be_sl_pending_exchange_ack = false;
        r.be_sl_requested_not_confirmed = true;
        assert_eq!(exit_notify_be_display(&r), "Requested / Not confirmed");
        r.be_sl_requested_not_confirmed = false;
        assert_eq!(exit_notify_be_display(&r), "No");
    }

    #[test]
    fn v3_exit_notification_be_state_tp0_reject_not_plain_no() {
        let mut r = sample_exit_req();
        r.tp0_hit = true;
        r.tp1_hit = true;
        r.be_triggered = false;
        r.be_sl_pending_exchange_ack = false;
        r.be_sl_requested_not_confirmed = false;
        r.be_sl_exchange_reject_events = 2;
        assert_eq!(exit_notify_be_display(&r), "Rejected / Not confirmed");
    }

    #[test]
    fn v3_exit_notification_be_state_tp0_requested_shows_not_confirmed() {
        let mut r = sample_exit_req();
        r.tp0_hit = true;
        r.be_triggered = false;
        r.be_sl_requested_not_confirmed = true;
        r.be_sl_exchange_reject_events = 0;
        assert_eq!(exit_notify_be_display(&r), "Requested / Not confirmed");
    }
}
