//! Ad-hoc SQL-style summary: last N hours, optional dump of raw rows (limit).

use std::path::PathBuf;

fn main() {
    let mut db: Option<PathBuf> = None;
    let mut hours: i64 = 24;
    let mut dump_limit: i64 = 0;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--db" => db = args.next().map(PathBuf::from),
            "--hours" => {
                hours = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(24)
                    .max(1)
            }
            "--dump-limit" => {
                dump_limit = args.next().and_then(|s| s.parse().ok()).unwrap_or(0).max(0)
            }
            "-h" | "--help" => {
                eprintln!("Usage: latency_backfill_summary --db PATH [--hours N] [--dump-limit K]");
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
    println!(
        "--- aggregate {}h ---\n{}",
        hours,
        neuro_surgeon_core::audit::latency_events::format_hourly_report_text(
            &agg,
            &format!("last {}h", hours)
        )
    );
    if dump_limit > 0 {
        let mut stmt = conn
            .prepare(
                "SELECT signal_id, source_type, ticker, data_received_at_ms, signal_built_at_ms, signal_published_at_ms, order_sent_at_ms, order_ack_at_ms FROM latency_events WHERE signal_built_at_ms >= ?1 AND signal_built_at_ms < ?2 ORDER BY signal_built_at_ms DESC LIMIT ?3",
            )
            .unwrap_or_else(|e| {
                eprintln!("prepare: {}", e);
                std::process::exit(1);
            });
        let rows = stmt
            .query_map(rusqlite::params![from, to, dump_limit], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, Option<i64>>(4)?,
                    r.get::<_, Option<i64>>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<i64>>(7)?,
                ))
            })
            .unwrap_or_else(|e| {
                eprintln!("query: {}", e);
                std::process::exit(1);
            });
        println!("--- sample rows ---");
        for row in rows {
            let row = row.unwrap_or_else(|e| {
                eprintln!("row: {}", e);
                std::process::exit(1);
            });
            println!(
                "sid={} src={} sym={} dr={:?} sb={:?} sp={:?} os={:?} oa={:?}",
                row.0, row.1, row.2, row.3, row.4, row.5, row.6, row.7
            );
        }
    }
}
