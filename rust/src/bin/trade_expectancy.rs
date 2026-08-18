//! Trade-level expectancy из `trades_exit.jsonl`: средний PnL на строку (USDT) и по подмножествам.
//!
//! ```text
//! cargo run --release --bin trade_expectancy -- --file logs/trades_exit.jsonl [--last N] [--strategy MOMENTUM_V2] [--fee-bps-per-side 5.5]
//! ```
//!
//! **main** — строки без reconciliation (`is_reconciliation_trade`); это ближе к «реальным» закрытиям
//! для оценки expectancy. **recon** — синтетические reconcile/dust. **all** — всё разобранное.

use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;

use neuro_surgeon_core::audit::reconciliation_pnl::is_reconciliation_trade;
use neuro_surgeon_core::audit::trade_exit_record::TradeExitRecord;
use neuro_surgeon_core::audit::trade_fee_model::{profit_factor, row_fee_usdt};
use neuro_surgeon_core::audit::trade_lifecycle::parse_trades_exit_jsonl_with_value;

#[derive(Clone, Copy)]
struct PnlStats {
    n: usize,
    sum_pnl: f64,
    mean_pnl: f64,
    std_sample: f64,
    stderr_mean: f64,
}

fn pnl_stats(pnls: &[f64]) -> PnlStats {
    let n = pnls.len();
    if n == 0 {
        return PnlStats {
            n: 0,
            sum_pnl: 0.0,
            mean_pnl: 0.0,
            std_sample: 0.0,
            stderr_mean: 0.0,
        };
    }
    let sum_pnl: f64 = pnls.iter().sum();
    let mean_pnl = sum_pnl / n as f64;
    let var = if n > 1 {
        pnls.iter().map(|x| (x - mean_pnl).powi(2)).sum::<f64>() / (n as f64 - 1.0)
    } else {
        0.0
    };
    let std_sample = var.sqrt();
    let stderr_mean = std_sample / (n as f64).sqrt();
    PnlStats {
        n,
        sum_pnl,
        mean_pnl,
        std_sample,
        stderr_mean,
    }
}

fn rows_stats(rows: &[TradeExitRecord]) -> PnlStats {
    let pnls: Vec<f64> = rows
        .iter()
        .map(|r| r.pnl_usdt)
        .filter(|x| x.is_finite())
        .collect();
    pnl_stats(&pnls)
}

fn fee_totals(
    pairs: &[(TradeExitRecord, serde_json::Value)],
    fee_bps: f64,
    tp0f: f64,
    tp1f: f64,
    tp2f: f64,
) -> Vec<f64> {
    pairs
        .iter()
        .map(|(r, v)| {
            row_fee_usdt(r, Some(v), fee_bps, tp0f, tp1f, tp2f, true)
                .0
                .total
        })
        .collect()
}

fn net_rows_stats_zipped(records: &[TradeExitRecord], fees: &[f64]) -> PnlStats {
    let pnls: Vec<f64> = records
        .iter()
        .zip(fees.iter())
        .map(|(r, fee)| r.pnl_usdt - fee)
        .filter(|x| x.is_finite())
        .collect();
    pnl_stats(&pnls)
}

fn print_win_loss_net_zipped(records: &[TradeExitRecord], fees: &[f64]) {
    let wins: Vec<f64> = records
        .iter()
        .zip(fees.iter())
        .filter(|(r, _)| r.is_win && r.pnl_usdt.is_finite())
        .map(|(r, fee)| r.pnl_usdt - fee)
        .collect();
    let losses: Vec<f64> = records
        .iter()
        .zip(fees.iter())
        .filter(|(r, _)| !r.is_win && r.pnl_usdt.is_finite())
        .map(|(r, fee)| r.pnl_usdt - fee)
        .collect();
    let nw = wins.len();
    let nl = losses.len();
    let sw: f64 = wins.iter().sum();
    let sl: f64 = losses.iter().sum();
    let aw = if nw > 0 { sw / nw as f64 } else { 0.0 };
    let al = if nl > 0 { sl / nl as f64 } else { 0.0 };
    let n = nw + nl;
    let win_rate = if n > 0 {
        100.0 * nw as f64 / n as f64
    } else {
        0.0
    };
    println!(
        "net is_win partition: wins={} losses={} win_rate_pct={:.2} avg_win_usdt={:.6} avg_loss_usdt={:.6}",
        nw, nl, win_rate, aw, al
    );
}

fn subset_indices(
    records: &[TradeExitRecord],
    pred: impl Fn(&TradeExitRecord) -> bool,
) -> Vec<usize> {
    records
        .iter()
        .enumerate()
        .filter(|(_, r)| pred(r))
        .map(|(i, _)| i)
        .collect()
}

fn stats_by_indices(records: &[TradeExitRecord], fees: &[f64], idx: &[usize]) -> PnlStats {
    let pnls: Vec<f64> = idx
        .iter()
        .filter_map(|&i| {
            let r = records.get(i)?;
            let fee = fees.get(i)?;
            let n = r.pnl_usdt - fee;
            n.is_finite().then_some(n)
        })
        .collect();
    pnl_stats(&pnls)
}

fn print_win_loss_net_by_indices(records: &[TradeExitRecord], fees: &[f64], idx: &[usize]) {
    let mut wins = Vec::new();
    let mut losses = Vec::new();
    for &i in idx {
        let Some(r) = records.get(i) else { continue };
        let Some(fee) = fees.get(i) else { continue };
        if !r.pnl_usdt.is_finite() {
            continue;
        }
        let n = r.pnl_usdt - fee;
        if r.is_win {
            wins.push(n);
        } else {
            losses.push(n);
        }
    }
    let nw = wins.len();
    let nl = losses.len();
    let sw: f64 = wins.iter().sum();
    let sl: f64 = losses.iter().sum();
    let aw = if nw > 0 { sw / nw as f64 } else { 0.0 };
    let al = if nl > 0 { sl / nl as f64 } else { 0.0 };
    let n = nw + nl;
    let win_rate = if n > 0 {
        100.0 * nw as f64 / n as f64
    } else {
        0.0
    };
    println!(
        "net is_win partition: wins={} losses={} win_rate_pct={:.2} avg_win_usdt={:.6} avg_loss_usdt={:.6}",
        nw, nl, win_rate, aw, al
    );
}

fn r_stats(rows: &[TradeExitRecord]) -> Option<PnlStats> {
    let rs: Vec<f64> = rows
        .iter()
        .filter_map(|r| r.realized_r)
        .filter(|x| x.is_finite())
        .collect();
    if rs.is_empty() {
        None
    } else {
        Some(pnl_stats(&rs))
    }
}

fn print_block(title: &str, s: PnlStats) {
    println!("--- {} ---", title);
    if s.n == 0 {
        println!("n=0");
        return;
    }
    println!("n={}", s.n);
    println!("sum_pnl_usdt={:.6}", s.sum_pnl);
    println!("expectancy_pnl_usdt_per_trade={:.6}", s.mean_pnl);
    println!("stdev_pnl_usdt_sample={:.6}", s.std_sample);
    println!("stderr_mean_pnl_usdt={:.6}", s.stderr_mean);
}

fn print_r_block(title: &str, s: PnlStats) {
    println!("--- {} ---", title);
    if s.n == 0 {
        println!("n=0");
        return;
    }
    println!("n={}", s.n);
    println!("sum_realized_r={:.6}", s.sum_pnl);
    println!("expectancy_r_per_trade={:.6}", s.mean_pnl);
    println!("stdev_r_sample={:.6}", s.std_sample);
    println!("stderr_mean_r={:.6}", s.stderr_mean);
}

fn print_win_loss(rows: &[TradeExitRecord]) {
    let wins: Vec<f64> = rows
        .iter()
        .filter(|r| r.is_win && r.pnl_usdt.is_finite())
        .map(|r| r.pnl_usdt)
        .collect();
    let losses: Vec<f64> = rows
        .iter()
        .filter(|r| !r.is_win && r.pnl_usdt.is_finite())
        .map(|r| r.pnl_usdt)
        .collect();
    let nw = wins.len();
    let nl = losses.len();
    let sw: f64 = wins.iter().sum();
    let sl: f64 = losses.iter().sum();
    let aw = if nw > 0 { sw / nw as f64 } else { 0.0 };
    let al = if nl > 0 { sl / nl as f64 } else { 0.0 };
    let n = nw + nl;
    let win_rate = if n > 0 {
        100.0 * nw as f64 / n as f64
    } else {
        0.0
    };
    println!(
        "is_win partition: wins={} losses={} win_rate_pct={:.2} avg_win_usdt={:.6} avg_loss_usdt={:.6}",
        nw, nl, win_rate, aw, al
    );
}

fn main() {
    let mut file: Option<PathBuf> = None;
    let mut last: Option<usize> = None;
    let mut strategy: Option<String> = None;
    let mut fee_bps: Option<f64> = None;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--file" => file = args.next().map(PathBuf::from),
            "--last" => {
                last = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .filter(|n: &usize| *n > 0)
            }
            "--strategy" => strategy = args.next(),
            "--fee-bps-per-side" => {
                fee_bps = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .filter(|x: &f64| x.is_finite());
            }
            "-h" | "--help" => {
                eprintln!(
                    "Usage: trade_expectancy --file PATH [--last N] [--strategy NAME] [--fee-bps-per-side 5.5]\n\
                     Trade-level expectancy = mean(pnl_usdt) per JSONL row.\n\
                     Blocks: all | main (excl. reconciliation) | recon | pnl_estimated true/false/unknown.\n\
                     With --fee-bps-per-side: duplicate blocks on net-of-fees PnL (same ladder 34/33/33 model as trade_cost_audit)."
                );
                std::process::exit(0);
            }
            _ => {
                eprintln!("unknown arg: {} (try --help)", a);
                std::process::exit(2);
            }
        }
    }
    let Some(path) = file else {
        eprintln!("required: --file PATH");
        std::process::exit(2);
    };
    let f = File::open(&path).unwrap_or_else(|e| {
        eprintln!("open {}: {}", path.display(), e);
        std::process::exit(1);
    });
    let reader = BufReader::new(f);
    let mut pairs = parse_trades_exit_jsonl_with_value(reader);
    if let Some(filt) = strategy.as_deref() {
        pairs.retain(|(r, _)| r.strategy == filt);
    }
    if let Some(n) = last {
        if pairs.len() > n {
            let skip = pairs.len() - n;
            pairs.drain(..skip);
        }
    }
    let records: Vec<TradeExitRecord> = pairs.iter().map(|(r, _)| r.clone()).collect();

    let is_recon = |r: &TradeExitRecord| {
        is_reconciliation_trade(r.close_reason_resolved.as_str(), r.exit_reason.as_str())
    };
    let main: Vec<TradeExitRecord> = records.iter().filter(|r| !is_recon(r)).cloned().collect();
    let recon: Vec<TradeExitRecord> = records.iter().filter(|r| is_recon(r)).cloned().collect();
    let est_true: Vec<TradeExitRecord> = records
        .iter()
        .filter(|r| r.pnl_estimated == Some(true))
        .cloned()
        .collect();
    let est_false: Vec<TradeExitRecord> = records
        .iter()
        .filter(|r| r.pnl_estimated == Some(false))
        .cloned()
        .collect();
    let est_none: Vec<TradeExitRecord> = records
        .iter()
        .filter(|r| r.pnl_estimated.is_none())
        .cloned()
        .collect();

    println!("file={}", path.display());
    if let Some(s) = strategy.as_deref() {
        println!("strategy_filter={}", s);
    }
    if let Some(n) = last {
        println!("last_n={}", n);
    }
    println!("parsed_rows={}", records.len());

    print_block("all_rows_pnl_usdt", rows_stats(&records));
    print_win_loss(&records);
    if let Some(rs) = r_stats(&records) {
        print_r_block("all_rows_realized_r (R-multiples, where present)", rs);
    }

    println!();
    print_block(
        "main_excl_reconciliation_pnl_usdt (true trade closes for expectancy)",
        rows_stats(&main),
    );
    print_win_loss(&main);
    if let Some(rs) = r_stats(&main) {
        print_r_block("main_realized_r", rs);
    }

    println!();
    print_block("reconciliation_rows_pnl_usdt", rows_stats(&recon));

    println!();
    print_block("pnl_estimated_Some(true)", rows_stats(&est_true));
    print_block("pnl_estimated_Some(false)", rows_stats(&est_false));
    print_block(
        "pnl_estimated_None (exchange-style rows in older JSONL)",
        rows_stats(&est_none),
    );

    if let Some(fbps) = fee_bps {
        let tp0f = 0.34_f64;
        let tp1f = 0.33_f64;
        let tp2f = 0.33_f64;
        let fees = fee_totals(&pairs, fbps, tp0f, tp1f, tp2f);
        let idx_main = subset_indices(&records, |r| !is_recon(r));
        let idx_recon = subset_indices(&records, |r| is_recon(r));
        let idx_et = subset_indices(&records, |r| r.pnl_estimated == Some(true));
        let idx_ef = subset_indices(&records, |r| r.pnl_estimated == Some(false));
        let idx_en = subset_indices(&records, |r| r.pnl_estimated.is_none());

        println!();
        println!(
            "=== fee_adjusted (fee_bps_per_side={} tp_fracs=0.34/0.33/0.33) ===",
            fbps
        );
        let gross_pf = profit_factor(
            &records
                .iter()
                .map(|r| r.pnl_usdt)
                .filter(|x| x.is_finite())
                .collect::<Vec<_>>(),
        );
        let net_pnls: Vec<f64> = records
            .iter()
            .zip(fees.iter())
            .map(|(r, fe)| r.pnl_usdt - fe)
            .filter(|x| x.is_finite())
            .collect();
        let net_pf = profit_factor(&net_pnls);
        println!(
            "gross_profit_factor={:.6} net_profit_factor={:.6}",
            gross_pf, net_pf
        );

        print_block(
            "fee_adj_all_rows_net_pnl_usdt",
            net_rows_stats_zipped(&records, &fees),
        );
        print_win_loss_net_zipped(&records, &fees);

        println!();
        print_block(
            "fee_adj_main_excl_reconciliation_net_pnl_usdt",
            stats_by_indices(&records, &fees, &idx_main),
        );
        print_win_loss_net_by_indices(&records, &fees, &idx_main);

        println!();
        print_block(
            "fee_adj_reconciliation_net_pnl_usdt",
            stats_by_indices(&records, &fees, &idx_recon),
        );

        println!();
        print_block(
            "fee_adj_pnl_estimated_Some(true)",
            stats_by_indices(&records, &fees, &idx_et),
        );
        print_block(
            "fee_adj_pnl_estimated_Some(false)",
            stats_by_indices(&records, &fees, &idx_ef),
        );
        print_block(
            "fee_adj_pnl_estimated_None",
            stats_by_indices(&records, &fees, &idx_en),
        );
    }
}
