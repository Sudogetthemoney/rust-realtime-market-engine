//! Gross vs net-of-fees audit from `trades_exit.jsonl`.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;

use neuro_surgeon_core::audit::reconciliation_pnl::is_reconciliation_trade;
use neuro_surgeon_core::audit::trade_exit_record::TradeExitRecord;
use neuro_surgeon_core::audit::trade_fee_model::{profit_factor, row_fee_usdt};
use neuro_surgeon_core::audit::trade_lifecycle::{
    effective_lifecycle_label, parse_trades_exit_jsonl_with_value,
};

fn load_rows(path: &PathBuf) -> Vec<(TradeExitRecord, serde_json::Value)> {
    let f = File::open(path).unwrap_or_else(|e| {
        eprintln!("open {}: {}", path.display(), e);
        std::process::exit(1);
    });
    parse_trades_exit_jsonl_with_value(BufReader::new(f))
}

fn is_recon(r: &TradeExitRecord) -> bool {
    is_reconciliation_trade(r.close_reason_resolved.as_str(), r.exit_reason.as_str())
}

fn agg_push(m: &mut BTreeMap<String, (f64, f64, usize)>, key: String, gross: f64, fee: f64) {
    let e = m.entry(key).or_insert((0.0, 0.0, 0));
    e.0 += gross;
    e.1 += fee;
    e.2 += 1;
}

fn main() {
    let mut file: Option<PathBuf> = None;
    let mut last: Option<usize> = None;
    let mut strategy: Option<String> = None;
    let mut fee_bps: f64 = 5.5;
    let mut assume_partial = true;
    let mut tp0f = 0.34_f64;
    let mut tp1f = 0.33_f64;
    let mut tp2f = 0.33_f64;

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
                if let Some(s) = args.next() {
                    if let Ok(x) = s.parse::<f64>() {
                        fee_bps = x;
                    }
                }
            }
            "--assume-partial-fills" => assume_partial = true,
            "--no-assume-partial-fills" => assume_partial = false,
            "--tp0-close-frac" => {
                if let Some(s) = args.next() {
                    if let Ok(x) = s.parse() {
                        tp0f = x;
                    }
                }
            }
            "--tp1-close-frac" => {
                if let Some(s) = args.next() {
                    if let Ok(x) = s.parse() {
                        tp1f = x;
                    }
                }
            }
            "--tp2-close-frac" => {
                if let Some(s) = args.next() {
                    if let Ok(x) = s.parse() {
                        tp2f = x;
                    }
                }
            }
            "-h" | "--help" => {
                eprintln!(
                    "Usage: trade_cost_audit --file PATH [--strategy MOMENTUM_V2] [--last N] \\\n\
                     [--fee-bps-per-side 5.5] [--assume-partial-fills|--no-assume-partial-fills] \\\n\
                     [--tp0-close-frac 0.34 --tp1-close-frac 0.33 --tp2-close-frac 0.33]\n\
                     Uses JSON aggregate fee keys if present (exec_fees_usdt, ...), else taker model per leg."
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

    let mut rows = load_rows(&path);
    if let Some(filt) = strategy.as_deref() {
        rows.retain(|(r, _)| r.strategy == filt);
    }
    if let Some(n) = last {
        if rows.len() > n {
            let skip = rows.len() - n;
            rows.drain(..skip);
        }
    }

    let mut gross_sum = 0.0_f64;
    let mut fee_sum = 0.0_f64;
    let mut ledger_rows = 0_usize;
    let mut gross_pnls: Vec<f64> = Vec::new();
    let mut net_pnls: Vec<f64> = Vec::new();
    let mut by_symbol: BTreeMap<String, (f64, f64, usize)> = BTreeMap::new();
    let mut by_reason: BTreeMap<String, (f64, f64, usize)> = BTreeMap::new();
    let mut by_path: BTreeMap<String, (f64, f64, usize)> = BTreeMap::new();

    for (r, vopt) in &rows {
        let g = r.pnl_usdt;
        if !g.is_finite() {
            continue;
        }
        let vref = Some(vopt);
        let (fees, used_led) = row_fee_usdt(r, vref, fee_bps, tp0f, tp1f, tp2f, assume_partial);
        let f = fees.total;
        if !f.is_finite() {
            continue;
        }
        if used_led {
            ledger_rows += 1;
        }
        let net = g - f;
        gross_sum += g;
        fee_sum += f;
        gross_pnls.push(g);
        net_pnls.push(net);

        agg_push(&mut by_symbol, r.symbol.clone(), g, f);
        let reason = if !r.close_reason_resolved.is_empty() {
            r.close_reason_resolved.clone()
        } else {
            r.exit_reason.clone()
        };
        agg_push(&mut by_reason, reason, g, f);
        let path = effective_lifecycle_label(r);
        agg_push(&mut by_path, path, g, f);
    }

    let n = gross_pnls.len();
    let gross_expectancy = if n > 0 { gross_sum / n as f64 } else { 0.0 };
    let net_expectancy = if n > 0 {
        (gross_sum - fee_sum) / n as f64
    } else {
        0.0
    };
    let fee_drag = if n > 0 { fee_sum / n as f64 } else { 0.0 };
    let gross_pf = profit_factor(&gross_pnls);
    let net_pf = profit_factor(&net_pnls);

    let main: Vec<_> = rows.iter().filter(|(r, _)| !is_recon(r)).collect();
    let mut mg = 0.0;
    let mut mf = 0.0;
    let mut mgp = Vec::new();
    let mut mnp = Vec::new();
    for (r, vopt) in main {
        let g = r.pnl_usdt;
        if !g.is_finite() {
            continue;
        }
        let (fees, _) = row_fee_usdt(r, Some(vopt), fee_bps, tp0f, tp1f, tp2f, assume_partial);
        let f = fees.total;
        if !f.is_finite() {
            continue;
        }
        mg += g;
        mf += f;
        mgp.push(g);
        mnp.push(g - f);
    }
    let mn = mgp.len();
    let main_gross_exp = if mn > 0 { mg / mn as f64 } else { 0.0 };
    let main_net_exp = if mn > 0 { (mg - mf) / mn as f64 } else { 0.0 };
    let main_gpf = profit_factor(&mgp);
    let main_npf = profit_factor(&mnp);

    println!("file={}", path.display());
    if let Some(s) = strategy.as_deref() {
        println!("strategy_filter={}", s);
    }
    if let Some(n) = last {
        println!("last_n={}", n);
    }
    println!("rows_used={}", n);
    println!("fee_bps_per_side={}", fee_bps);
    println!("assume_partial_fills={}", assume_partial);
    println!("tp_close_fracs={:.4}/{:.4}/{:.4}", tp0f, tp1f, tp2f);
    println!("ledger_fee_rows={}", ledger_rows);

    println!("\n=== aggregate (all parsed rows after filters) ===");
    println!("gross_pnl_sum={:.6}", gross_sum);
    println!("estimated_fees_sum={:.6}", fee_sum);
    println!("net_pnl_after_fees_sum={:.6}", gross_sum - fee_sum);
    println!("gross_expectancy_per_trade={:.6}", gross_expectancy);
    println!("net_expectancy_per_trade={:.6}", net_expectancy);
    println!("fee_drag_per_trade={:.6}", fee_drag);
    println!("gross_profit_factor={:.6}", gross_pf);
    println!("net_profit_factor={:.6}", net_pf);

    println!("\n=== main_excl_reconciliation ===");
    println!("n={}", mn);
    println!("gross_pnl_sum={:.6}", mg);
    println!("estimated_fees_sum={:.6}", mf);
    println!("net_pnl_after_fees_sum={:.6}", mg - mf);
    println!("gross_expectancy_per_trade={:.6}", main_gross_exp);
    println!("net_expectancy_per_trade={:.6}", main_net_exp);
    println!("gross_profit_factor={:.6}", main_gpf);
    println!("net_profit_factor={:.6}", main_npf);

    println!("\n=== per_symbol (gross_sum fee_sum n net_sum) ===");
    for (k, (g, f, c)) in &by_symbol {
        println!(
            "{} gross={:.6} fees={:.6} n={} net={:.6}",
            k,
            g,
            f,
            c,
            g - f
        );
    }

    println!("\n=== per_close_reason_resolved (fallback exit_reason) ===");
    for (k, (g, f, c)) in &by_reason {
        println!(
            "{} gross={:.6} fees={:.6} n={} net={:.6}",
            k,
            g,
            f,
            c,
            g - f
        );
    }

    println!("\n=== per_tp_path (lifecycle_label) ===");
    for (k, (g, f, c)) in &by_path {
        println!(
            "{} gross={:.6} fees={:.6} n={} net={:.6}",
            k,
            g,
            f,
            c,
            g - f
        );
    }
}
