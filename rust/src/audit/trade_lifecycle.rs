//! Post-trade lifecycle label для `trades_exit.jsonl` (MOMENTUM_V2 и др.).

use std::collections::HashMap;
use std::io::{BufRead, Write};

use crate::audit::reconciliation_pnl::is_reconciliation_trade;
use crate::audit::trade_exit_record::TradeExitRecord;
use crate::sentinel_types::is_hard_exit_reason;

/// Короткий токен причины выхода в цепочке `OPEN->…->TOKEN`.
pub fn lifecycle_exit_token(reason: &str) -> &'static str {
    match reason {
        "TP0" | "TP0_filled" => "TP0",
        "TP1" => "TP1",
        "TP2" => "TP2",
        "STOP_LOSS" | "SL" | "sl" | "SL_HIT" | "MAX_LOSS" | "LIQUIDATION" => "SL",
        "SL_BE" => "BE",
        "TOXIC_FLOW" => "TOXIC",
        "TIME_EXIT"
        | "STALE_EXIT"
        | "MOMENTUM_TIME_STOP"
        | "MOMENTUM_FAILURE"
        | "DUST"
        | "BRAKE_GLASS"
        | "feed_stale_unprotected" => "TIME",
        "REGIME_CHANGE" => "REGIME",
        "MAKER_EXIT" | "SMART_EXIT" | "PREDICTIVE_OBI_FLIP" | "PREDICTIVE_OBI_INVALID" => "SMART",
        "MOMENTUM_TRAIL" => "TRAIL",
        "EmergencyExit" | "emergency" | "closed_externally" => "EMERGENCY",
        "SlippageGuard" | "slippage" => "SLIP",
        "ChoC" => "CHOC",
        "STOP" => "SL",
        "BE_VIOLATION_EXIT" => "BE_VIO",
        _ => "OTHER",
    }
}

/// Цепочка жизни сделки: `OPEN->TP0->…->причина` или полное TP без хвоста.
pub fn build_trade_lifecycle_label(
    tp0_hit: bool,
    tp1_hit: bool,
    tp2_hit: bool,
    close_reason_resolved: &str,
) -> String {
    match close_reason_resolved {
        "TP2" => return "OPEN->TP0->TP1->TP2".to_string(),
        "TP1" => return "OPEN->TP0->TP1".to_string(),
        "TP0" | "TP0_filled" => return "OPEN->TP0".to_string(),
        _ => {}
    }
    let tail = lifecycle_exit_token(close_reason_resolved);
    if tp2_hit {
        format!("OPEN->TP0->TP1->TP2->{tail}")
    } else if tp1_hit {
        format!("OPEN->TP0->TP1->{tail}")
    } else if tp0_hit {
        format!("OPEN->TP0->{tail}")
    } else {
        format!("OPEN->{tail}")
    }
}

#[inline]
fn is_sl_like(reason: &str) -> bool {
    matches!(
        reason,
        "STOP_LOSS" | "SL" | "sl" | "SL_HIT" | "MAX_LOSS" | "LIQUIDATION" | "STOP" | "SL_BE"
    )
}

#[inline]
pub fn effective_lifecycle_label(r: &TradeExitRecord) -> String {
    if !r.lifecycle_label.is_empty() {
        r.lifecycle_label.clone()
    } else {
        build_trade_lifecycle_label(
            r.tp0_hit,
            r.tp1_hit,
            r.tp2_hit,
            r.resolved_reason_for_report(),
        )
    }
}

fn median_f64(mut xs: Vec<f64>) -> Option<f64> {
    if xs.is_empty() {
        return None;
    }
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = xs.len();
    Some(if n % 2 == 1 {
        xs[n / 2]
    } else {
        (xs[n / 2 - 1] + xs[n / 2]) / 2.0
    })
}

fn avg_f64(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        return f64::NAN;
    }
    xs.iter().sum::<f64>() / xs.len() as f64
}

fn fmt_avg_pnl(xs: &[f64]) -> String {
    if xs.is_empty() {
        "n/a".to_string()
    } else {
        format!("{:.4}", avg_f64(xs))
    }
}

fn fmt_avg_hold(xs: &[f64]) -> String {
    if xs.is_empty() {
        "n/a".to_string()
    } else {
        format!("{:.0}", avg_f64(xs))
    }
}

/// Разбор JSONL (по одному `TradeExitRecord` на строку). Битые строки пропускаются.
pub fn parse_trades_exit_jsonl(reader: impl BufRead) -> Vec<TradeExitRecord> {
    let mut out = Vec::new();
    for line in reader.lines().map_while(Result::ok) {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        if let Ok(rec) = serde_json::from_str::<TradeExitRecord>(t) {
            out.push(rec);
        }
    }
    out
}

/// JSONL with raw `Value` per line (optional aggregate fees, future fields).
pub fn parse_trades_exit_jsonl_with_value(
    reader: impl BufRead,
) -> Vec<(TradeExitRecord, serde_json::Value)> {
    let mut out = Vec::new();
    for line in reader.lines().map_while(Result::ok) {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(t) {
            if let Ok(rec) = serde_json::from_value::<TradeExitRecord>(v.clone()) {
                out.push((rec, v));
            }
        }
    }
    out
}

/// Текстовый отчёт A–H и блок `=== RECOMMENDATIONS ===` (stdout-friendly).
pub fn write_trade_lifecycle_report(
    mut records: Vec<TradeExitRecord>,
    strategy_filter: Option<&str>,
    last_n: Option<usize>,
    mut w: impl Write,
) -> std::io::Result<()> {
    if let Some(f) = strategy_filter {
        records.retain(|r| r.strategy == f);
    }
    if let Some(n) = last_n {
        if records.len() > n {
            let skip = records.len() - n;
            records.drain(..skip);
        }
    }
    writeln!(w, "=== TRADE LIFECYCLE REPORT (n={}) ===", records.len())?;
    if records.is_empty() {
        writeln!(w, "(no rows)")?;
        return Ok(());
    }

    let is_recon = |r: &TradeExitRecord| {
        is_reconciliation_trade(r.close_reason_resolved.as_str(), r.exit_reason.as_str())
    };
    let recon_n = records.iter().filter(|r| is_recon(r)).count();

    // --- SECTION A ---
    let main: Vec<&TradeExitRecord> = records.iter().filter(|r| !is_recon(r)).collect();
    let wins = main.iter().filter(|r| r.is_win).count();
    let losses = main
        .iter()
        .filter(|r| !r.is_win && r.pnl_usdt < -1e-12)
        .count();
    let flats = main.len().saturating_sub(wins + losses);
    writeln!(w, "\n--- A: counts (excludes reconciliation rows) ---")?;
    writeln!(w, "total_trades: {}", records.len())?;
    writeln!(w, "wins: {}", wins)?;
    writeln!(w, "losses: {}", losses)?;
    writeln!(w, "flats (~0 pnl): {}", flats)?;
    if recon_n > 0 {
        let rp: Vec<f64> = records
            .iter()
            .filter(|r| is_recon(r))
            .map(|r| r.pnl_usdt)
            .collect();
        writeln!(
            w,
            "\n--- A2: reconciliation exits (synthetic / estimated pnl) ---"
        )?;
        writeln!(w, "reconciliation_count: {}", recon_n)?;
        writeln!(w, "reconciliation_avg_pnl_usdt: {}", fmt_avg_pnl(&rp))?;
    }

    // --- SECTION B ---
    let mut by_life: HashMap<String, Vec<&TradeExitRecord>> = HashMap::new();
    for r in records.iter().filter(|r| !is_recon(r)) {
        let key = effective_lifecycle_label(r);
        by_life.entry(key).or_default().push(r);
    }
    let mut life_keys: Vec<_> = by_life.keys().cloned().collect();
    life_keys.sort();
    writeln!(w, "\n--- B: lifecycle_label (excludes reconciliation) ---")?;
    writeln!(
        w,
        "{:<40} {:>6} {:>14} {:>18} {:>8}",
        "lifecycle_label", "count", "avg_pnl_usdt", "avg_hold_ms", "winrate%"
    )?;
    for k in &life_keys {
        let v = &by_life[k];
        let c = v.len() as f64;
        let sum_pnl: f64 = v.iter().map(|r| r.pnl_usdt).sum();
        let sum_h: f64 = v.iter().map(|r| r.hold_duration_ms as f64).sum();
        let wn = v.iter().filter(|r| r.is_win).count() as f64;
        let disp: String = k.chars().take(39).collect();
        writeln!(
            w,
            "{:<40} {:>6} {:>14.4} {:>18.0} {:>8.1}",
            disp,
            v.len(),
            sum_pnl / c.max(1.0),
            sum_h / c.max(1.0),
            wn / c * 100.0
        )?;
    }

    if recon_n > 0 {
        let mut by_recon: HashMap<String, Vec<&TradeExitRecord>> = HashMap::new();
        for r in records.iter().filter(|r| is_recon(r)) {
            let key = effective_lifecycle_label(r);
            by_recon.entry(key).or_default().push(r);
        }
        let mut rk: Vec<_> = by_recon.keys().cloned().collect();
        rk.sort();
        writeln!(w, "\n--- B2: lifecycle_label (reconciliation only) ---")?;
        writeln!(
            w,
            "{:<40} {:>6} {:>14} {:>18} {:>8}",
            "lifecycle_label", "count", "avg_pnl_usdt", "avg_hold_ms", "winrate%"
        )?;
        for k in &rk {
            let v = &by_recon[k];
            let c = v.len() as f64;
            let sum_pnl: f64 = v.iter().map(|r| r.pnl_usdt).sum();
            let sum_h: f64 = v.iter().map(|r| r.hold_duration_ms as f64).sum();
            let wn = v.iter().filter(|r| r.is_win).count() as f64;
            let disp: String = k.chars().take(39).collect();
            writeln!(
                w,
                "{:<40} {:>6} {:>14.4} {:>18.0} {:>8.1}",
                disp,
                v.len(),
                sum_pnl / c.max(1.0),
                sum_h / c.max(1.0),
                wn / c * 100.0
            )?;
        }
    }

    // --- SECTION C ---
    let mut by_reason: HashMap<String, usize> = HashMap::new();
    for r in &records {
        *by_reason
            .entry(r.resolved_reason_for_report().to_string())
            .or_insert(0) += 1;
    }
    let mut reasons: Vec<_> = by_reason.iter().collect();
    reasons.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    writeln!(w, "\n--- C: close_reason (resolved) ---")?;
    for (reason, c) in reasons {
        writeln!(w, "  {:<32} {}", reason, c)?;
    }

    // --- SECTION D ---
    let n0 = main.iter().filter(|r| r.tp0_hit).count() as f64;
    let n1 = main.iter().filter(|r| r.tp1_hit).count() as f64;
    let n2 = main.iter().filter(|r| r.tp2_hit).count() as f64;
    let tp0_then_sl = main
        .iter()
        .filter(|r| r.tp0_hit && !r.tp1_hit && is_sl_like(r.resolved_reason_for_report()))
        .count() as f64;
    let tp1_then_sl = main
        .iter()
        .filter(|r| r.tp1_hit && !r.tp2_hit && is_sl_like(r.resolved_reason_for_report()))
        .count() as f64;
    let hard_after_tp0 = main
        .iter()
        .filter(|r| r.tp0_hit && !r.tp1_hit && is_hard_exit_reason(r.resolved_reason_for_report()))
        .count() as f64;
    let hard_after_tp1 = main
        .iter()
        .filter(|r| r.tp1_hit && !r.tp2_hit && is_hard_exit_reason(r.resolved_reason_for_report()))
        .count() as f64;
    writeln!(w, "\n--- D: key ratios (excludes reconciliation) ---")?;
    let n_main = main.len() as f64;
    writeln!(
        w,
        "% reaching TP0: {:.1}",
        if n_main > 0.0 {
            n0 / n_main * 100.0
        } else {
            0.0
        }
    )?;
    writeln!(
        w,
        "% reaching TP1: {:.1}",
        if n_main > 0.0 {
            n1 / n_main * 100.0
        } else {
            0.0
        }
    )?;
    writeln!(
        w,
        "% reaching TP2: {:.1}",
        if n_main > 0.0 {
            n2 / n_main * 100.0
        } else {
            0.0
        }
    )?;
    writeln!(
        w,
        "% of TP0-only (no TP1) later SL-like: {:.1}",
        if n0 > 0.0 {
            tp0_then_sl / n0 * 100.0
        } else {
            0.0
        }
    )?;
    writeln!(
        w,
        "% of TP1-not-TP2 later SL-like: {:.1}",
        if n1 > 0.0 {
            tp1_then_sl / n1 * 100.0
        } else {
            0.0
        }
    )?;
    writeln!(
        w,
        "% hard exit after TP0 (no TP1): {:.1}",
        if n0 > 0.0 {
            hard_after_tp0 / n0 * 100.0
        } else {
            0.0
        }
    )?;
    writeln!(
        w,
        "% hard exit after TP1 (no TP2): {:.1}",
        if n1 > 0.0 {
            hard_after_tp1 / n1 * 100.0
        } else {
            0.0
        }
    )?;

    // --- SECTION E — MONEY LEAK ANALYSIS ---
    let with_tp0: Vec<_> = main.iter().copied().filter(|r| r.tp0_hit).collect();
    let tp0_no_tp1: Vec<_> = main
        .iter()
        .copied()
        .filter(|r| r.tp0_hit && !r.tp1_hit)
        .collect();
    let with_tp1: Vec<_> = main.iter().copied().filter(|r| r.tp1_hit).collect();
    let tp1_no_tp2: Vec<_> = main
        .iter()
        .copied()
        .filter(|r| r.tp1_hit && !r.tp2_hit)
        .collect();
    let n_tp0 = with_tp0.len() as f64;
    let n_tp1 = with_tp1.len() as f64;
    let pnls_tp0_no_tp1: Vec<f64> = tp0_no_tp1.iter().map(|r| r.pnl_usdt).collect();
    let pnls_tp1_no_tp2: Vec<f64> = tp1_no_tp2.iter().map(|r| r.pnl_usdt).collect();

    let open_sl = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->SL")
        .count() as f64;
    let open_toxic = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TOXIC")
        .count() as f64;

    writeln!(
        w,
        "\n--- E: money leak analysis (excludes reconciliation) ---"
    )?;
    writeln!(
        w,
        "TP0 leakage: {:.1}% of TP0 trades never reached TP1 ({} / {})",
        if n_tp0 > 0.0 {
            tp0_no_tp1.len() as f64 / n_tp0 * 100.0
        } else {
            0.0
        },
        tp0_no_tp1.len(),
        with_tp0.len()
    )?;
    writeln!(
        w,
        "  avg pnl (TP0 but not TP1): {} USDT",
        fmt_avg_pnl(&pnls_tp0_no_tp1)
    )?;
    writeln!(
        w,
        "TP1 leakage: {:.1}% of TP1 trades never reached TP2 ({} / {})",
        if n_tp1 > 0.0 {
            tp1_no_tp2.len() as f64 / n_tp1 * 100.0
        } else {
            0.0
        },
        tp1_no_tp2.len(),
        with_tp1.len()
    )?;
    writeln!(
        w,
        "  avg pnl (TP1 but not TP2): {} USDT",
        fmt_avg_pnl(&pnls_tp1_no_tp2)
    )?;
    writeln!(
        w,
        "Early death: {:.1}% OPEN->SL ({} / {})",
        if n_main > 0.0 {
            open_sl / n_main * 100.0
        } else {
            0.0
        },
        open_sl as usize,
        main.len()
    )?;
    writeln!(
        w,
        "Early death: {:.1}% OPEN->TOXIC ({} / {})",
        if n_main > 0.0 {
            open_toxic / n_main * 100.0
        } else {
            0.0
        },
        open_toxic as usize,
        main.len()
    )?;

    // --- SECTION F — WINNER QUALITY ---
    let v_tp2: Vec<f64> = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->TP1->TP2")
        .map(|r| r.pnl_usdt)
        .collect();
    let v_tp1_sl: Vec<f64> = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->TP1->SL")
        .map(|r| r.pnl_usdt)
        .collect();
    let v_tp0_sl_f: Vec<f64> = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->SL")
        .map(|r| r.pnl_usdt)
        .collect();
    let win_pnls: Vec<f64> = main
        .iter()
        .filter(|r| r.is_win)
        .map(|r| r.pnl_usdt)
        .collect();
    let lose_pnls: Vec<f64> = main
        .iter()
        .filter(|r| !r.is_win)
        .map(|r| r.pnl_usdt)
        .collect();
    let avg_w = avg_f64(&win_pnls);
    let avg_l = avg_f64(&lose_pnls);

    writeln!(w, "\n--- F: winner quality (excludes reconciliation) ---")?;
    writeln!(
        w,
        "Avg pnl OPEN->TP0->TP1->TP2: {} USDT (n={})",
        fmt_avg_pnl(&v_tp2),
        v_tp2.len()
    )?;
    writeln!(
        w,
        "Avg pnl OPEN->TP0->TP1->SL: {} USDT (n={})",
        fmt_avg_pnl(&v_tp1_sl),
        v_tp1_sl.len()
    )?;
    writeln!(
        w,
        "Avg pnl OPEN->TP0->SL: {} USDT (n={})",
        fmt_avg_pnl(&v_tp0_sl_f),
        v_tp0_sl_f.len()
    )?;
    let ratio_line = if lose_pnls.is_empty() {
        "n/a (no losers)".to_string()
    } else if avg_l.abs() < 1e-12 {
        "n/a (avg loser ~ 0)".to_string()
    } else if !avg_w.is_finite() {
        "n/a".to_string()
    } else {
        format!("{:.4}", avg_w / avg_l.abs())
    };
    writeln!(
        w,
        "Ratio avg winner / |avg loser|: {} (winners n={}, losers n={})",
        ratio_line,
        win_pnls.len(),
        lose_pnls.len()
    )?;

    // --- SECTION G — EXIT DAMAGE (hard exits after TP) ---
    let g_buckets = [
        "OPEN->TP0->SL",
        "OPEN->TP0->TOXIC",
        "OPEN->TP0->TP1->SL",
        "OPEN->TP0->TP1->TOXIC",
    ];
    writeln!(
        w,
        "\n--- G: exit damage (after partial TP, excludes reconciliation) ---"
    )?;
    writeln!(
        w,
        "{:<28} {:>6} {:>14} {:>14}",
        "pattern", "count", "avg_pnl_usdt", "median_pnl"
    )?;
    for pat in g_buckets {
        let grp: Vec<&TradeExitRecord> = main
            .iter()
            .copied()
            .filter(|r| effective_lifecycle_label(r) == pat)
            .collect();
        let pnls: Vec<f64> = grp.iter().map(|r| r.pnl_usdt).collect();
        let cnt = grp.len();
        let avg_s = fmt_avg_pnl(&pnls);
        let med_s = median_f64(pnls)
            .map(|m| format!("{:.4}", m))
            .unwrap_or_else(|| "n/a".to_string());
        writeln!(w, "{:<28} {:>6} {:>14} {:>14}", pat, cnt, avg_s, med_s)?;
    }

    // --- SECTION H — HOLD TIME ---
    let tp2_full: Vec<&TradeExitRecord> = main
        .iter()
        .copied()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->TP1->TP2")
        .collect();
    let holds_tp2: Vec<f64> = tp2_full.iter().map(|r| r.hold_duration_ms as f64).collect();
    let losers: Vec<&TradeExitRecord> = main.iter().copied().filter(|r| !r.is_win).collect();
    let holds_losers: Vec<f64> = losers.iter().map(|r| r.hold_duration_ms as f64).collect();
    let tp0_sl: Vec<&TradeExitRecord> = main
        .iter()
        .copied()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->SL")
        .collect();
    let holds_tp0_sl: Vec<f64> = tp0_sl.iter().map(|r| r.hold_duration_ms as f64).collect();

    writeln!(w, "\n--- H: hold time (ms, excludes reconciliation) ---")?;
    writeln!(
        w,
        "Avg hold full TP2 (OPEN->TP0->TP1->TP2): {} (n={})",
        fmt_avg_hold(&holds_tp2),
        tp2_full.len()
    )?;
    writeln!(
        w,
        "Avg hold losers (!is_win): {} (n={})",
        fmt_avg_hold(&holds_losers),
        losers.len()
    )?;
    writeln!(
        w,
        "Avg hold OPEN->TP0->SL: {} (n={})",
        fmt_avg_hold(&holds_tp0_sl),
        tp0_sl.len()
    )?;

    // --- RECOMMENDATIONS (thresholds for data-driven tuning) ---
    const TP_LEAK_PCT: f64 = 60.0;
    const TOXIC_AFTER_TP_PCT: f64 = 20.0;
    const OPEN_SL_PCT: f64 = 40.0;
    const WIN_LOSS_RATIO_MIN: f64 = 1.5;
    const TP2_RATE_MIN_PCT: f64 = 10.0;
    const HOLD_REL_SIMILAR: f64 = 0.20;

    writeln!(w, "\n=== RECOMMENDATIONS ===\n")?;
    if records.len() < 8 {
        writeln!(
            w,
            "* Low sample (n={}) — treat thresholds cautiously",
            records.len()
        )?;
    }

    let tp0_leak_pct = if n_tp0 > 0.0 {
        tp0_no_tp1.len() as f64 / n_tp0 * 100.0
    } else {
        f64::NAN
    };
    let tp1_leak_pct = if n_tp1 > 0.0 {
        tp1_no_tp2.len() as f64 / n_tp1 * 100.0
    } else {
        f64::NAN
    };

    let cnt_tp0_toxic = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->TOXIC")
        .count() as f64;
    let cnt_tp1_toxic = main
        .iter()
        .filter(|r| effective_lifecycle_label(r) == "OPEN->TP0->TP1->TOXIC")
        .count() as f64;
    let pct_tp0_toxic_all = if n_main > 0.0 {
        cnt_tp0_toxic / n_main * 100.0
    } else {
        0.0
    };
    let pct_tp1_toxic_all = if n_main > 0.0 {
        cnt_tp1_toxic / n_main * 100.0
    } else {
        0.0
    };

    let open_sl_pct = if n_main > 0.0 {
        open_sl / n_main * 100.0
    } else {
        0.0
    };

    let tp2_rate_pct = if n_main > 0.0 {
        n2 / n_main * 100.0
    } else {
        0.0
    };

    let ratio_num = if !lose_pnls.is_empty() && avg_l.abs() >= 1e-12 && avg_w.is_finite() {
        Some(avg_w / avg_l.abs())
    } else {
        None
    };

    let h_tp2 = avg_f64(&holds_tp2);
    let h_loss = avg_f64(&holds_losers);
    let hold_similar = holds_tp2.len() >= 2
        && holds_losers.len() >= 2
        && h_tp2.is_finite()
        && h_loss.is_finite()
        && {
            let denom = h_tp2.abs().max(h_loss.abs()).max(1.0);
            (h_tp2 - h_loss).abs() / denom <= HOLD_REL_SIMILAR
        };

    let entry_bad = open_sl_pct > OPEN_SL_PCT;
    if !entry_bad {
        if tp0_leak_pct.is_finite() && tp0_leak_pct > TP_LEAK_PCT {
            writeln!(
                w,
                "* Increase BE offset (TP0 leakage = {:.1}%) — try momentum_v2_be_offset_r 0.15→0.20",
                tp0_leak_pct
            )?;
        }
        if tp1_leak_pct.is_finite() && tp1_leak_pct > TP_LEAK_PCT {
            writeln!(
                w,
                "* TP1 leakage = {:.1}% — widen TP2 (R) and/or reduce TP1 size (e.g. 33%→25%)",
                tp1_leak_pct
            )?;
        }
        if pct_tp0_toxic_all > TOXIC_AFTER_TP_PCT || pct_tp1_toxic_all > TOXIC_AFTER_TP_PCT {
            writeln!(
                w,
                "* Reduce TOXIC after partial TP — TP0->TOXIC {:.1}% of trades, TP1->TOXIC {:.1}% (raise min_hold after TP0 / disable TOXIC after TP1)",
                pct_tp0_toxic_all, pct_tp1_toxic_all
            )?;
        }
        if let Some(ratio) = ratio_num {
            if ratio < WIN_LOSS_RATIO_MIN {
                writeln!(
                    w,
                    "* avg_winner/|avg_loser| = {:.2} (<{:.1}) — widen TP ladder, review SL width, raise TP2 R",
                    ratio, WIN_LOSS_RATIO_MIN
                )?;
            }
        }
        if tp2_rate_pct < TP2_RATE_MIN_PCT {
            writeln!(
                w,
                "* TP2 too rare ({:.1}%) — check early exit vs TP2 distance",
                tp2_rate_pct
            )?;
        }
        if hold_similar {
            writeln!(
                w,
                "* Hold time: full TP2 ≈ losers — let winners run longer; cut losers faster"
            )?;
        }
    } else {
        writeln!(
            w,
            "* Entry quality issue ({:.1}% OPEN->SL) — focus OBI, entry timing, signal_age/chase; do not tune exits/management first",
            open_sl_pct
        )?;
        writeln!(
            w,
            "* (Exit-management hints skipped while OPEN->SL > {:.0}%)",
            OPEN_SL_PCT
        )?;
    }

    if !entry_bad {
        writeln!(w, "* Entry quality OK ({:.1}% OPEN->SL)", open_sl_pct)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_rec() -> TradeExitRecord {
        TradeExitRecord {
            ts_ms: 0,
            ts_utc: "".into(),
            symbol: "T".into(),
            strategy: "MOMENTUM_V2".into(),
            direction: "LONG".into(),
            order_link_id: "x".into(),
            entry_price: 100.0,
            exit_price: 100.0,
            contracts: 1.0,
            contracts_opened_max: 1.0,
            notional_usdt: 100.0,
            hold_duration_ms: 60_000,
            pnl_usdt: 0.0,
            pnl_pct: 0.0,
            is_win: true,
            exit_reason: "TP2".into(),
            close_reason_resolved: "TP2".into(),
            lifecycle_label: String::new(),
            realized_r: None,
            tp0_hit: true,
            tp1_hit: true,
            tp2_hit: true,
            max_unrealized_pct: 0.0,
            max_adverse_pct: 0.0,
            obi_at_exit: 0.0,
            vpin_at_exit: 0.0,
            atr_at_exit: 0.0,
            spread_pct_at_exit: 0.0,
            regime_at_exit: "".into(),
            sl_price_final: 0.0,
            sl_updates_count: 0,
            be_triggered: false,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            entry_confidence_score: 0,
            entry_ts_ms: 0,
            tp0_fill_ts_ms: None,
            tp_ceilings_at_open_pct: None,
            highest_tp_hit: None,
            momentum_v2_param_source: None,
            momentum_v2_open_mode: None,
            momentum_v2_used_adaptive_toxic: None,
            momentum_v2_used_adaptive_tp: None,
            momentum_v2_open_toxic_threshold_pct: None,
            momentum_v2_open_tp0_pct: None,
            momentum_v2_open_tp1_pct: None,
            momentum_v2_open_tp2_pct: None,
            pnl_estimated: None,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: None,
            smart_trail_activation_r_observed: None,
            entry_order_type: None,
            entry_liquidity: None,
            entry_fee_mode: None,
            entry_fee_bps_est: None,
            entry_spread_savings_bps: None,
            limit_queue_wait_ms: None,
            limit_fill_ratio: None,
            signal_to_fill_ms: None,
            momentum_v3_requotes_used: None,
            momentum_v3_intended_limit_price: None,
            momentum_v3_signal_mid_price: None,
            entry_improvement_bps_vs_signal_mid: None,
            entry_improvement_bps_vs_ioc_ref: None,
        }
    }

    fn render_report(records: Vec<TradeExitRecord>) -> String {
        let mut buf = Vec::new();
        write_trade_lifecycle_report(records, None, None, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    /// Только блок после заголовка RECOMMENDATIONS (для assert по ключевым строкам).
    fn recommendations_only(report: &str) -> &str {
        report
            .split("=== RECOMMENDATIONS ===")
            .nth(1)
            .map(|s| s.trim_start_matches(['\n', '\r']))
            .unwrap_or("")
    }

    /// Плохой вход: OPEN->SL > 40% — только предупреждение про entry, без exit-hints.
    #[test]
    fn recommendations_bad_entry_suppresses_management() {
        let mut rows = Vec::new();
        for _ in 0..5 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->SL".into();
            r.tp0_hit = false;
            r.tp1_hit = false;
            r.tp2_hit = false;
            r.close_reason_resolved = "STOP_LOSS".into();
            r.exit_reason = "STOP_LOSS".into();
            r.is_win = false;
            r.pnl_usdt = -1.0;
            rows.push(r);
        }
        for _ in 0..5 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->TP0->TP1->TP2".into();
            r.close_reason_resolved = "TP2".into();
            r.exit_reason = "TP2".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = true;
            r.is_win = true;
            r.pnl_usdt = 2.0;
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(
            r.contains("Entry quality issue"),
            "expected entry warning, got:\n{r}"
        );
        assert!(
            r.contains("Exit-management hints skipped"),
            "expected suppress line, got:\n{r}"
        );
        assert!(
            !r.contains("Increase BE offset"),
            "must not suggest BE when entry is bad:\n{r}"
        );
        assert!(
            !r.contains("Reduce TOXIC after partial TP"),
            "must not suggest TOXIC when entry is bad:\n{r}"
        );
        assert!(
            !r.contains("TP2 too rare"),
            "must not suggest TP2 rate when entry is bad:\n{r}"
        );
        assert!(
            !r.contains("Entry quality OK"),
            "must not print OK when entry is bad:\n{r}"
        );
    }

    /// Хороший вход + TP0 leakage > 60%.
    #[test]
    fn recommendations_high_tp0_leakage_suggests_be_offset() {
        let mut rows = Vec::new();
        for _ in 0..3 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->SL".into();
            r.tp0_hit = false;
            r.tp1_hit = false;
            r.tp2_hit = false;
            r.close_reason_resolved = "STOP_LOSS".into();
            r.exit_reason = "STOP_LOSS".into();
            r.is_win = false;
            r.pnl_usdt = -1.0;
            rows.push(r);
        }
        for _ in 0..7 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->TP0->SL".into();
            r.tp0_hit = true;
            r.tp1_hit = false;
            r.tp2_hit = false;
            r.close_reason_resolved = "STOP_LOSS".into();
            r.exit_reason = "STOP_LOSS".into();
            r.is_win = false;
            r.pnl_usdt = -0.5;
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(r.contains("Increase BE offset"), "got:\n{r}");
        assert!(r.contains("Entry quality OK"), "got:\n{r}");
    }

    /// Доля OPEN->TP0->TOXIC от всех сделок > 20%.
    #[test]
    fn recommendations_high_partial_toxic() {
        let mut rows = Vec::new();
        for _ in 0..3 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->TP0->TOXIC".into();
            r.tp0_hit = true;
            r.tp1_hit = false;
            r.tp2_hit = false;
            r.close_reason_resolved = "TOXIC_FLOW".into();
            r.exit_reason = "TOXIC_FLOW".into();
            r.is_win = false;
            r.pnl_usdt = -0.3;
            rows.push(r);
        }
        for _ in 0..7 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->TP0->TP1->TP2".into();
            r.close_reason_resolved = "TP2".into();
            r.exit_reason = "TP2".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = true;
            r.is_win = true;
            r.pnl_usdt = 3.0;
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(r.contains("Reduce TOXIC after partial TP"), "got:\n{r}");
        assert!(r.contains("TP0->TOXIC"), "got:\n{r}");
    }

    /// Триггер по ветке OPEN->TP0->TP1->TOXIC (без TP0->TOXIC).
    #[test]
    fn recommendations_high_tp1_toxic_only() {
        let mut rows = Vec::new();
        for _ in 0..3 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->TP0->TP1->TOXIC".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = false;
            r.close_reason_resolved = "TOXIC_FLOW".into();
            r.exit_reason = "TOXIC_FLOW".into();
            r.is_win = false;
            r.pnl_usdt = -0.2;
            rows.push(r);
        }
        for _ in 0..7 {
            let mut r = base_rec();
            r.lifecycle_label = "OPEN->TP0->TP1->TP2".into();
            r.close_reason_resolved = "TP2".into();
            r.exit_reason = "TP2".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = true;
            r.is_win = true;
            r.pnl_usdt = 2.0;
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(r.contains("Reduce TOXIC after partial TP"), "got:\n{r}");
        assert!(r.contains("TP1->TOXIC"), "got:\n{r}");
    }

    #[test]
    fn recommendations_low_sample_warning() {
        let mut rows = Vec::new();
        for i in 0..5 {
            let mut r = base_rec();
            r.order_link_id = format!("l{i}");
            r.lifecycle_label = "OPEN->TP0->TP1->TP2".into();
            r.close_reason_resolved = "TP2".into();
            r.exit_reason = "TP2".into();
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(
            r.contains("Low sample (n=5)"),
            "expected low sample, got:\n{r}"
        );
        assert!(r.contains("treat thresholds cautiously"), "got:\n{r}");
    }

    #[test]
    fn recommendations_weak_win_loss_ratio() {
        let mut rows = Vec::new();
        for i in 0..5 {
            let mut r = base_rec();
            r.order_link_id = format!("w{i}");
            r.lifecycle_label = "OPEN->TP0->TP1->TP2".into();
            r.close_reason_resolved = "TP2".into();
            r.exit_reason = "TP2".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = true;
            r.is_win = true;
            r.pnl_usdt = 1.0;
            r.hold_duration_ms = 200_000;
            rows.push(r);
        }
        for i in 0..5 {
            let mut r = base_rec();
            r.order_link_id = format!("l{i}");
            r.lifecycle_label = "OPEN->TP0->TP1->SL".into();
            r.close_reason_resolved = "STOP_LOSS".into();
            r.exit_reason = "STOP_LOSS".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = false;
            r.is_win = false;
            r.pnl_usdt = -2.0;
            r.hold_duration_ms = 30_000;
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(
            r.contains("avg_winner/|avg_loser|"),
            "expected ratio line, got:\n{r}"
        );
        assert!(
            r.contains("widen TP ladder"),
            "expected ladder hint, got:\n{r}"
        );
    }

    #[test]
    fn recommendations_tp2_too_rare() {
        let mut rows = Vec::new();
        for i in 0..10 {
            let mut r = base_rec();
            r.order_link_id = format!("t{i}");
            r.lifecycle_label = "OPEN->TP0->TP1->SL".into();
            r.close_reason_resolved = "STOP_LOSS".into();
            r.exit_reason = "STOP_LOSS".into();
            r.tp0_hit = true;
            r.tp1_hit = true;
            r.tp2_hit = false;
            r.is_win = false;
            r.pnl_usdt = -1.0;
            rows.push(r);
        }
        let rep = render_report(rows);
        let r = recommendations_only(&rep);
        assert!(r.contains("TP2 too rare"), "got:\n{r}");
        assert!(r.contains("check early exit vs TP2 distance"), "got:\n{r}");
    }

    #[test]
    fn no_tp_stop_loss() {
        assert_eq!(
            build_trade_lifecycle_label(false, false, false, "STOP_LOSS"),
            "OPEN->SL"
        );
    }

    #[test]
    fn tp0_sl() {
        assert_eq!(
            build_trade_lifecycle_label(true, false, false, "STOP_LOSS"),
            "OPEN->TP0->SL"
        );
    }

    #[test]
    fn tp1_toxic() {
        assert_eq!(
            build_trade_lifecycle_label(true, true, false, "TOXIC_FLOW"),
            "OPEN->TP0->TP1->TOXIC"
        );
    }

    #[test]
    fn tp2_full() {
        assert_eq!(
            build_trade_lifecycle_label(true, true, true, "TP2"),
            "OPEN->TP0->TP1->TP2"
        );
    }

    #[test]
    fn median_f64_odd_even() {
        assert_eq!(super::median_f64(vec![3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(super::median_f64(vec![1.0, 2.0, 3.0, 4.0]), Some(2.5));
        assert_eq!(super::median_f64(vec![]), None);
    }
}
