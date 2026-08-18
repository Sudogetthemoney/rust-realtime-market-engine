//! Update `order_sent_at_ms` / `order_ack_at_ms` by `signal_id` (same id as in `signals.jsonl`).
//!
//! Example:
//! `latency_mark_order --db data/latency_events.sqlite --signal-id 42 --sent-at-ms 1712400000123 --ack-at-ms 1712400000456`

use std::path::PathBuf;

fn main() {
    let mut db: Option<PathBuf> = None;
    let mut signal_id: Option<String> = None;
    let mut sent_at: Option<i64> = None;
    let mut ack_at: Option<i64> = None;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--db" => db = args.next().map(PathBuf::from),
            "--signal-id" => signal_id = args.next(),
            "--sent-at-ms" => sent_at = args.next().and_then(|s| s.parse().ok()),
            "--ack-at-ms" => ack_at = args.next().and_then(|s| s.parse().ok()),
            "-h" | "--help" => {
                eprintln!(
                    "Usage: latency_mark_order --db PATH --signal-id ID [--sent-at-ms MS] [--ack-at-ms MS]"
                );
                std::process::exit(0);
            }
            _ => {
                eprintln!("unknown arg: {}", a);
                std::process::exit(2);
            }
        }
    }
    let (Some(db_path), Some(sid)) = (db, signal_id) else {
        eprintln!("required: --db and --signal-id");
        std::process::exit(2);
    };
    if sent_at.is_none() && ack_at.is_none() {
        eprintln!("at least one of --sent-at-ms / --ack-at-ms required");
        std::process::exit(2);
    }
    let conn =
        neuro_surgeon_core::audit::latency_events::open_latency_db(db_path.to_str().unwrap_or(""))
            .unwrap_or_else(|e| {
                eprintln!("db: {}", e);
                std::process::exit(1);
            });
    neuro_surgeon_core::audit::latency_events::db_mark_order(&conn, &sid, sent_at, ack_at)
        .unwrap_or_else(|e| {
            eprintln!("update: {}", e);
            std::process::exit(1);
        });
    println!("ok signal_id={}", sid);
}
