//! Сводка по `trades_exit.jsonl`: lifecycle, причины выхода, ключевые доли (MOMENTUM_V2 и др.).
//!
//! ```text
//! cargo run --bin trade_lifecycle_report -- --file /app/data/logs/trades_exit.jsonl --last 200
//! ```

use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;

fn main() {
    let mut file: Option<PathBuf> = None;
    let mut last: Option<usize> = None;
    let mut strategy: Option<String> = None;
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
            "-h" | "--help" => {
                eprintln!(
                    "Usage: trade_lifecycle_report --file PATH [--last N] [--strategy NAME]\n\
                     Report: A–H + RECOMMENDATIONS (data-driven tuning hints from lifecycle KPI)."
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
    let records = neuro_surgeon_core::audit::trade_lifecycle::parse_trades_exit_jsonl(reader);
    neuro_surgeon_core::audit::trade_lifecycle::write_trade_lifecycle_report(
        records,
        strategy.as_deref(),
        last,
        std::io::stdout(),
    )
    .unwrap_or_else(|e| {
        eprintln!("report: {}", e);
        std::process::exit(1);
    });
}
