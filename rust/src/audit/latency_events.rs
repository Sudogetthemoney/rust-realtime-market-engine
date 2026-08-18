//! End-to-end latency: wall-clock timestamps from market recv → signal JSONL → order send (optional) → ack (optional).
//! SQLite + background writer thread; idempotent upsert by `signal_id` or linking via `order_link_id`.

use std::path::Path;
use std::thread::JoinHandle;

use flume::Sender;
use rusqlite::{params, Connection};

const QUEUE_CAP: usize = 8192;

fn pending_row_key(order_link_id: &str) -> String {
    format!("pending:{}", order_link_id)
}

fn init_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        r#"
        PRAGMA journal_mode = WAL;
        CREATE TABLE IF NOT EXISTS latency_events (
            signal_id TEXT PRIMARY KEY,
            order_link_id TEXT,
            event_id TEXT,
            source_type TEXT NOT NULL DEFAULT '',
            ticker TEXT NOT NULL DEFAULT '',
            action TEXT,
            data_received_at_ms INTEGER,
            signal_built_at_ms INTEGER,
            signal_published_at_ms INTEGER,
            order_sent_at_ms INTEGER,
            order_ack_at_ms INTEGER,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_latency_order_link_id ON latency_events(order_link_id);
        CREATE INDEX IF NOT EXISTS idx_latency_updated_at ON latency_events(updated_at_ms);
        "#,
    )?;
    Ok(())
}

/// Open DB and apply schema (for CLI / HTTP sidecar).
pub fn open_latency_db(path: &str) -> rusqlite::Result<Connection> {
    if let Some(parent) = Path::new(path).parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let conn = Connection::open(path)?;
    init_schema(&conn)?;
    Ok(conn)
}

enum LatencyMsg {
    OrderEnqueued {
        order_link_id: String,
        data_received_at_ms: Option<u64>,
        order_sent_at_ms: u64,
        source_type: String,
        ticker: String,
        action: String,
        now_ms: u64,
    },
    SignalStages {
        signal_id: String,
        order_link_id: Option<String>,
        source_type: String,
        ticker: String,
        action: String,
        data_received_at_ms: Option<u64>,
        signal_built_at_ms: Option<u64>,
        signal_published_at_ms: Option<u64>,
        now_ms: u64,
    },
    MarkOrder {
        signal_id: String,
        order_sent_at_ms: Option<u64>,
        order_ack_at_ms: Option<u64>,
        now_ms: u64,
    },
}

fn apply_order_enqueued(conn: &Connection, m: LatencyMsg) -> rusqlite::Result<()> {
    let LatencyMsg::OrderEnqueued {
        order_link_id,
        data_received_at_ms,
        order_sent_at_ms,
        source_type,
        ticker,
        action,
        now_ms,
    } = m
    else {
        return Ok(());
    };
    let sid = pending_row_key(&order_link_id);
    conn.execute(
        r#"
        INSERT INTO latency_events (
            signal_id, order_link_id, data_received_at_ms, order_sent_at_ms,
            source_type, ticker, action, created_at_ms, updated_at_ms
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
        ON CONFLICT(signal_id) DO UPDATE SET
            order_link_id = COALESCE(latency_events.order_link_id, excluded.order_link_id),
            data_received_at_ms = COALESCE(latency_events.data_received_at_ms, excluded.data_received_at_ms),
            order_sent_at_ms = COALESCE(latency_events.order_sent_at_ms, excluded.order_sent_at_ms),
            source_type = CASE WHEN excluded.source_type != '' THEN excluded.source_type ELSE latency_events.source_type END,
            ticker = CASE WHEN excluded.ticker != '' THEN excluded.ticker ELSE latency_events.ticker END,
            action = COALESCE(NULLIF(excluded.action, ''), latency_events.action),
            updated_at_ms = excluded.updated_at_ms
        "#,
        params![
            sid,
            order_link_id,
            data_received_at_ms.map(|x| x as i64),
            order_sent_at_ms as i64,
            source_type,
            ticker,
            action,
            now_ms as i64,
        ],
    )?;
    Ok(())
}

fn apply_signal_stages(conn: &Connection, m: LatencyMsg) -> rusqlite::Result<()> {
    let LatencyMsg::SignalStages {
        signal_id,
        order_link_id,
        source_type,
        ticker,
        action,
        data_received_at_ms,
        signal_built_at_ms,
        signal_published_at_ms,
        now_ms,
    } = m
    else {
        return Ok(());
    };

    if let Some(ref ol) = order_link_id {
        if !ol.is_empty() {
            let pend = pending_row_key(ol);
            let n = conn.execute(
                r#"
                UPDATE latency_events SET
                    signal_id = ?1,
                    data_received_at_ms = COALESCE(data_received_at_ms, ?2),
                    signal_built_at_ms = COALESCE(signal_built_at_ms, ?3),
                    signal_published_at_ms = COALESCE(signal_published_at_ms, ?4),
                    source_type = CASE WHEN length(?5) > 0 THEN ?5 ELSE source_type END,
                    ticker = CASE WHEN length(?6) > 0 THEN ?6 ELSE ticker END,
                    action = CASE WHEN length(?7) > 0 THEN ?7 ELSE action END,
                    updated_at_ms = ?8
                WHERE order_link_id = ?9 OR signal_id = ?10
                "#,
                params![
                    signal_id.as_str(),
                    data_received_at_ms.map(|x| x as i64),
                    signal_built_at_ms.map(|x| x as i64),
                    signal_published_at_ms.map(|x| x as i64),
                    source_type.as_str(),
                    ticker.as_str(),
                    action.as_str(),
                    now_ms as i64,
                    ol.as_str(),
                    pend.as_str(),
                ],
            )?;
            if n > 0 {
                return Ok(());
            }
        }
    }

    let ol_sql = order_link_id.as_deref();
    conn.execute(
        r#"
        INSERT INTO latency_events (
            signal_id, order_link_id, source_type, ticker, action,
            data_received_at_ms, signal_built_at_ms, signal_published_at_ms,
            created_at_ms, updated_at_ms
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)
        ON CONFLICT(signal_id) DO UPDATE SET
            order_link_id = COALESCE(latency_events.order_link_id, excluded.order_link_id),
            source_type = CASE WHEN length(excluded.source_type) > 0 THEN excluded.source_type ELSE latency_events.source_type END,
            ticker = CASE WHEN length(excluded.ticker) > 0 THEN excluded.ticker ELSE latency_events.ticker END,
            action = CASE WHEN length(excluded.action) > 0 THEN excluded.action ELSE latency_events.action END,
            data_received_at_ms = COALESCE(latency_events.data_received_at_ms, excluded.data_received_at_ms),
            signal_built_at_ms = COALESCE(latency_events.signal_built_at_ms, excluded.signal_built_at_ms),
            signal_published_at_ms = COALESCE(latency_events.signal_published_at_ms, excluded.signal_published_at_ms),
            updated_at_ms = excluded.updated_at_ms
        "#,
        params![
            signal_id.as_str(),
            ol_sql,
            source_type.as_str(),
            ticker.as_str(),
            action.as_str(),
            data_received_at_ms.map(|x| x as i64),
            signal_built_at_ms.map(|x| x as i64),
            signal_published_at_ms.map(|x| x as i64),
            now_ms as i64,
        ],
    )?;
    Ok(())
}

fn apply_mark_order(conn: &Connection, m: LatencyMsg) -> rusqlite::Result<()> {
    let LatencyMsg::MarkOrder {
        signal_id,
        order_sent_at_ms,
        order_ack_at_ms,
        now_ms,
    } = m
    else {
        return Ok(());
    };
    let n = conn.execute(
        r#"
        UPDATE latency_events SET
            order_sent_at_ms = COALESCE(order_sent_at_ms, ?2),
            order_ack_at_ms = COALESCE(order_ack_at_ms, ?3),
            updated_at_ms = ?4
        WHERE signal_id = ?1
        "#,
        params![
            signal_id,
            order_sent_at_ms.map(|x| x as i64),
            order_ack_at_ms.map(|x| x as i64),
            now_ms as i64,
        ],
    )?;
    if n == 0 {
        conn.execute(
            r#"
            INSERT INTO latency_events (signal_id, order_sent_at_ms, order_ack_at_ms, source_type, ticker, created_at_ms, updated_at_ms)
            VALUES (?1, ?2, ?3, '', '', ?4, ?4)
            ON CONFLICT(signal_id) DO UPDATE SET
                order_sent_at_ms = COALESCE(latency_events.order_sent_at_ms, excluded.order_sent_at_ms),
                order_ack_at_ms = COALESCE(latency_events.order_ack_at_ms, excluded.order_ack_at_ms),
                updated_at_ms = excluded.updated_at_ms
            "#,
            params![
                signal_id,
                order_sent_at_ms.map(|x| x as i64),
                order_ack_at_ms.map(|x| x as i64),
                now_ms as i64,
            ],
        )?;
    }
    Ok(())
}

fn writer_loop(rx: flume::Receiver<LatencyMsg>, path: String) {
    let Ok(conn) = open_latency_db(&path) else {
        tracing::error!("[LATENCY_DB] open {} failed", path);
        return;
    };
    while let Ok(msg) = rx.recv() {
        let r = match msg {
            LatencyMsg::OrderEnqueued { .. } => apply_order_enqueued(&conn, msg),
            LatencyMsg::SignalStages { .. } => apply_signal_stages(&conn, msg),
            LatencyMsg::MarkOrder { .. } => apply_mark_order(&conn, msg),
        };
        if let Err(e) = r {
            tracing::warn!("[LATENCY_DB] write error: {}", e);
        }
    }
}

/// Non-blocking facade used from strategy hot path.
#[derive(Clone)]
pub struct LatencyEventSink {
    tx: Sender<LatencyMsg>,
}

impl LatencyEventSink {
    pub fn try_order_enqueued(
        &self,
        order_link_id: &str,
        data_received_at_ms: Option<u64>,
        order_sent_at_ms: u64,
        source_type: &str,
        ticker: &str,
        action: &str,
    ) {
        if order_link_id.is_empty() {
            return;
        }
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        match self.tx.try_send(LatencyMsg::OrderEnqueued {
            order_link_id: order_link_id.to_string(),
            data_received_at_ms,
            order_sent_at_ms,
            source_type: source_type.to_string(),
            ticker: ticker.to_string(),
            action: action.to_string(),
            now_ms,
        }) {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    target: "audit",
                    "[AUDIT_LATENCY_TRYSEND_FAILED] channel=latency_events event=order_enqueued action=drop_latency_event err={}",
                    e
                );
            }
        }
    }

    /// After `log_signal` succeeds: `signal_id` is decimal string from JSONL.
    pub fn try_signal_stages(
        &self,
        signal_id: u64,
        order_link_id: Option<&str>,
        source_type: &str,
        ticker: &str,
        action: &str,
        data_received_at_ms: Option<u64>,
        signal_built_at_ms: Option<u64>,
        signal_published_at_ms: Option<u64>,
    ) {
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        match self.tx.try_send(LatencyMsg::SignalStages {
            signal_id: signal_id.to_string(),
            order_link_id: order_link_id.map(|s| s.to_string()),
            source_type: source_type.to_string(),
            ticker: ticker.to_string(),
            action: action.to_string(),
            data_received_at_ms,
            signal_built_at_ms,
            signal_published_at_ms,
            now_ms,
        }) {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    target: "audit",
                    "[AUDIT_LATENCY_TRYSEND_FAILED] channel=latency_events event=signal_stages action=drop_latency_event err={}",
                    e
                );
            }
        }
    }

    pub fn try_mark_order(
        &self,
        signal_id: &str,
        order_sent_at_ms: Option<u64>,
        order_ack_at_ms: Option<u64>,
    ) {
        if signal_id.is_empty() {
            return;
        }
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        match self.tx.try_send(LatencyMsg::MarkOrder {
            signal_id: signal_id.to_string(),
            order_sent_at_ms,
            order_ack_at_ms,
            now_ms,
        }) {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(
                    target: "audit",
                    "[AUDIT_LATENCY_TRYSEND_FAILED] channel=latency_events event=mark_order action=drop_latency_event err={}",
                    e
                );
            }
        }
    }
}

pub struct LatencyWriterHandle {
    pub sink: LatencyEventSink,
    _jh: JoinHandle<()>,
}

/// Starts background writer; returns [`None`] if spawn fails.
pub fn start_latency_writer(path: &str) -> Option<LatencyWriterHandle> {
    let (tx, rx) = flume::bounded::<LatencyMsg>(QUEUE_CAP);
    let path = path.to_string();
    let jh = std::thread::Builder::new()
        .name("latency_sqlite".into())
        .spawn(move || writer_loop(rx, path))
        .ok()?;
    Some(LatencyWriterHandle {
        sink: LatencyEventSink { tx },
        _jh: jh,
    })
}

// --- CLI / HTTP synchronous API ---

pub fn db_mark_order(
    conn: &Connection,
    signal_id: &str,
    order_sent_at_ms: Option<i64>,
    order_ack_at_ms: Option<i64>,
) -> rusqlite::Result<usize> {
    let now_ms = chrono::Utc::now().timestamp_millis().max(0);
    let n = conn.execute(
        r#"
        UPDATE latency_events SET
            order_sent_at_ms = COALESCE(order_sent_at_ms, ?2),
            order_ack_at_ms = COALESCE(order_ack_at_ms, ?3),
            updated_at_ms = ?4
        WHERE signal_id = ?1
        "#,
        params![signal_id, order_sent_at_ms, order_ack_at_ms, now_ms],
    )?;
    if n == 0 {
        conn.execute(
            r#"
            INSERT INTO latency_events (signal_id, order_sent_at_ms, order_ack_at_ms, source_type, ticker, created_at_ms, updated_at_ms)
            VALUES (?1, ?2, ?3, '', '', ?4, ?4)
            "#,
            params![signal_id, order_sent_at_ms, order_ack_at_ms, now_ms],
        )?;
        Ok(1)
    } else {
        Ok(n)
    }
}

#[derive(Clone, Debug, Default)]
pub struct LatencySample {
    pub parse_to_signal_ms: Option<i64>,
    pub signal_to_publish_ms: Option<i64>,
    pub publish_to_order_ms: Option<i64>,
    pub order_to_ack_ms: Option<i64>,
    pub end_to_end_order_ms: Option<i64>,
    pub end_to_end_ack_ms: Option<i64>,
}

fn diff_ms(a: i64, b: i64) -> Option<i64> {
    if a <= 0 || b <= 0 {
        return None;
    }
    Some(b.saturating_sub(a))
}

pub fn row_to_sample(
    dr: Option<i64>,
    sb: Option<i64>,
    sp: Option<i64>,
    os: Option<i64>,
    oa: Option<i64>,
) -> LatencySample {
    let mut s = LatencySample::default();
    s.parse_to_signal_ms = dr.zip(sb).and_then(|(a, b)| diff_ms(a, b));
    s.signal_to_publish_ms = sb.zip(sp).and_then(|(a, b)| diff_ms(a, b));
    s.publish_to_order_ms = sp.zip(os).and_then(|(a, b)| diff_ms(a, b));
    s.order_to_ack_ms = os.zip(oa).and_then(|(a, b)| diff_ms(a, b));
    s.end_to_end_order_ms = dr.zip(os).and_then(|(a, b)| diff_ms(a, b));
    s.end_to_end_ack_ms = dr.zip(oa).and_then(|(a, b)| diff_ms(a, b));
    s
}

pub fn percentile_sorted(sorted: &[i64], p: f64) -> Option<i64> {
    if sorted.is_empty() {
        return None;
    }
    let n = sorted.len();
    let i = ((n as f64 * p).floor() as usize).min(n.saturating_sub(1));
    Some(sorted[i])
}

pub fn mean_i64(v: &[i64]) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.iter().sum::<i64>() as f64 / v.len() as f64
}

#[derive(Default, Debug, Clone)]
pub struct HourlyAgg {
    pub samples: usize,
    pub parse_to_signal: StatBlock,
    pub signal_to_publish: StatBlock,
    pub publish_to_order: StatBlock,
    pub order_sent_to_ack: StatBlock,
    pub end_to_end_order: StatBlock,
    pub end_to_end_ack: StatBlock,
}

#[derive(Default, Debug, Clone)]
pub struct StatBlock {
    pub n: usize,
    pub mean_ms: f64,
    pub p50_ms: Option<i64>,
    pub p90_ms: Option<i64>,
    pub p99_ms: Option<i64>,
}

fn stat_block_from_values(mut v: Vec<i64>) -> StatBlock {
    if v.is_empty() {
        return StatBlock::default();
    }
    v.sort_unstable();
    let n = v.len();
    StatBlock {
        n,
        mean_ms: mean_i64(&v),
        p50_ms: percentile_sorted(&v, 0.50),
        p90_ms: percentile_sorted(&v, 0.90),
        p99_ms: percentile_sorted(&v, 0.99),
    }
}

/// Rows with `signal_built_at_ms` in [from_ms, to_ms).
pub fn hourly_aggregate(
    conn: &Connection,
    from_ms: i64,
    to_ms: i64,
) -> rusqlite::Result<HourlyAgg> {
    let mut stmt = conn.prepare(
        r#"
        SELECT data_received_at_ms, signal_built_at_ms, signal_published_at_ms, order_sent_at_ms, order_ack_at_ms,
               source_type, action
        FROM latency_events
        WHERE signal_built_at_ms IS NOT NULL
          AND signal_built_at_ms >= ?1 AND signal_built_at_ms < ?2
          AND signal_id NOT LIKE 'pending:%'
        "#,
    )?;
    let rows = stmt.query_map(params![from_ms, to_ms], |r| {
        Ok((
            r.get::<_, Option<i64>>(0)?,
            r.get::<_, Option<i64>>(1)?,
            r.get::<_, Option<i64>>(2)?,
            r.get::<_, Option<i64>>(3)?,
            r.get::<_, Option<i64>>(4)?,
            r.get::<_, String>(5)?,
            r.get::<_, Option<String>>(6)?,
        ))
    })?;

    let mut parse_v = Vec::new();
    let mut sig_pub_v = Vec::new();
    let mut pub_ord_v = Vec::new();
    let mut ord_ack_v = Vec::new();
    let mut e2e_o = Vec::new();
    let mut e2e_a = Vec::new();
    let mut samples = 0usize;

    for row in rows {
        let (dr, sb, sp, os, oa, _st, _act) = row?;
        let s = row_to_sample(dr, sb, sp, os, oa);
        samples += 1;
        if let Some(x) = s.parse_to_signal_ms {
            parse_v.push(x);
        }
        if let Some(x) = s.signal_to_publish_ms {
            sig_pub_v.push(x);
        }
        if let Some(x) = s.publish_to_order_ms {
            pub_ord_v.push(x);
        }
        if let Some(x) = s.order_to_ack_ms {
            ord_ack_v.push(x);
        }
        if let Some(x) = s.end_to_end_order_ms {
            e2e_o.push(x);
        }
        if let Some(x) = s.end_to_end_ack_ms {
            e2e_a.push(x);
        }
    }

    Ok(HourlyAgg {
        samples,
        parse_to_signal: stat_block_from_values(parse_v),
        signal_to_publish: stat_block_from_values(sig_pub_v),
        publish_to_order: stat_block_from_values(pub_ord_v),
        order_sent_to_ack: stat_block_from_values(ord_ack_v),
        end_to_end_order: stat_block_from_values(e2e_o),
        end_to_end_ack: stat_block_from_values(e2e_a),
    })
}

pub fn hourly_aggregate_by_source(
    conn: &Connection,
    from_ms: i64,
    to_ms: i64,
) -> rusqlite::Result<Vec<(String, HourlyAgg)>> {
    let mut stmt = conn.prepare(
        r#"
        SELECT DISTINCT source_type FROM latency_events
        WHERE signal_built_at_ms IS NOT NULL
          AND signal_built_at_ms >= ?1 AND signal_built_at_ms < ?2
          AND signal_id NOT LIKE 'pending:%'
          AND source_type != ''
        "#,
    )?;
    let types: Vec<String> = stmt
        .query_map(params![from_ms, to_ms], |r| r.get(0))?
        .filter_map(|x| x.ok())
        .collect();

    let mut out = Vec::new();
    for st in types {
        let mut stmt2 = conn.prepare(
            r#"
            SELECT data_received_at_ms, signal_built_at_ms, signal_published_at_ms, order_sent_at_ms, order_ack_at_ms
            FROM latency_events
            WHERE signal_built_at_ms IS NOT NULL
              AND signal_built_at_ms >= ?1 AND signal_built_at_ms < ?2
              AND signal_id NOT LIKE 'pending:%'
              AND source_type = ?3
            "#,
        )?;
        let rows = stmt2.query_map(params![from_ms, to_ms, st.as_str()], |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, Option<i64>>(4)?,
            ))
        })?;

        let mut parse_v = Vec::new();
        let mut sig_pub_v = Vec::new();
        let mut pub_ord_v = Vec::new();
        let mut ord_ack_v = Vec::new();
        let mut e2e_o = Vec::new();
        let mut e2e_a = Vec::new();
        let mut samples = 0usize;
        for row in rows {
            let (dr, sb, sp, os, oa) = row?;
            let s = row_to_sample(dr, sb, sp, os, oa);
            samples += 1;
            if let Some(x) = s.parse_to_signal_ms {
                parse_v.push(x);
            }
            if let Some(x) = s.signal_to_publish_ms {
                sig_pub_v.push(x);
            }
            if let Some(x) = s.publish_to_order_ms {
                pub_ord_v.push(x);
            }
            if let Some(x) = s.order_to_ack_ms {
                ord_ack_v.push(x);
            }
            if let Some(x) = s.end_to_end_order_ms {
                e2e_o.push(x);
            }
            if let Some(x) = s.end_to_end_ack_ms {
                e2e_a.push(x);
            }
        }
        out.push((
            st,
            HourlyAgg {
                samples,
                parse_to_signal: stat_block_from_values(parse_v),
                signal_to_publish: stat_block_from_values(sig_pub_v),
                publish_to_order: stat_block_from_values(pub_ord_v),
                order_sent_to_ack: stat_block_from_values(ord_ack_v),
                end_to_end_order: stat_block_from_values(e2e_o),
                end_to_end_ack: stat_block_from_values(e2e_a),
            },
        ));
    }
    Ok(out)
}

fn fmt_block(name: &str, b: &StatBlock) -> String {
    if b.n == 0 {
        return format!("{}: (no samples)", name);
    }
    format!(
        "{}: mean {:.0}ms / p90 {}ms / p99 {}ms (n={})",
        name,
        b.mean_ms,
        b.p90_ms.unwrap_or(0),
        b.p99_ms.unwrap_or(0),
        b.n
    )
}

pub fn format_hourly_report_text(agg: &HourlyAgg, window_label: &str) -> String {
    let lines = vec![
        format!("LATENCY REPORT ({})", window_label),
        format!("samples: {}", agg.samples),
        fmt_block("data→signal", &agg.parse_to_signal),
        fmt_block("signal→publish", &agg.signal_to_publish),
        fmt_block("publish→order_sent", &agg.publish_to_order),
        fmt_block("order_sent→ack", &agg.order_sent_to_ack),
        fmt_block("end-to-end(order)", &agg.end_to_end_order),
        fmt_block("end-to-end(ack)", &agg.end_to_end_ack),
    ];
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_to_sample_skips_partial() {
        let s = row_to_sample(Some(1000), Some(1100), Some(1150), None, Some(1200));
        assert_eq!(s.parse_to_signal_ms, Some(100));
        assert_eq!(s.signal_to_publish_ms, Some(50));
        assert_eq!(s.publish_to_order_ms, None);
        assert_eq!(s.end_to_end_order_ms, None);
        assert_eq!(s.end_to_end_ack_ms, Some(200));
    }
}
