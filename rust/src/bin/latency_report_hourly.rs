//! Print hourly latency summary to stdout (same logic as Telegram digest).

use std::path::PathBuf;

fn main() {
    let mut db: Option<PathBuf> = None;
    let mut hours: i64 = 1;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--db" => db = args.next().map(PathBuf::from),
            "--hours" => hours = args.next().and_then(|s| s.parse().ok()).unwrap_or(1).max(1),
            "-h" | "--help" => {
                eprintln!("Usage: latency_report_hourly --db PATH [--hours N]");
                std::process::exit(0);
            }
            _ => {
                eprintln!("unknown arg: {}", a);
                std::process::exit(2);
            }
        }
    }
    let Some(db_path) = db else {
        eprintln!("required: --db");
        std::process::exit(2);
    };
    let conn =
        neuro_surgeon_core::audit::latency_events::open_latency_db(db_path.to_str().unwrap_or(""))
            .unwrap_or_else(|e| {
                eprintln!("db: {}", e);
                std::process::exit(1);
            });
    let to = chrono::Utc::now().timestamp_millis();
    let from = to - hours * 3_600_000;
    let agg = neuro_surgeon_core::audit::latency_events::hourly_aggregate(&conn, from, to)
        .unwrap_or_else(|e| {
            eprintln!("query: {}", e);
            std::process::exit(1);
        });
    let label = format!("last {}h", hours);
    println!(
        "{}",
        neuro_surgeon_core::audit::latency_events::format_hourly_report_text(&agg, &label)
    );
}
