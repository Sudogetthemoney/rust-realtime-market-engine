//! P12: round-trip latency HTTP place → private WS execution (Trade).
//! V3.1: also persists segment samples so RTT is observable under `alerts=warn`.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

const MAX_SAMPLES: usize = 1000;

/// Named latency segments for V3.1 observability.
#[derive(Clone, Copy, Debug)]
pub enum RttSegment {
    /// Monotonic Instant: REST place request → REST ack (true HTTP RTT).
    HttpRequestAck,
    RequestToAck,
    PlacementLatency,
    TpExecToProtectionRequest,
    ProtectionRequestToExchangeAck,
    /// Place T1 wall → private WS execution receive (NOT placement→fill alone).
    PlaceToWsFill,
}

impl RttSegment {
    pub fn as_str(self) -> &'static str {
        match self {
            RttSegment::HttpRequestAck => "http_request_ack",
            RttSegment::RequestToAck => "request_to_ack",
            RttSegment::PlacementLatency => "placement_latency",
            RttSegment::TpExecToProtectionRequest => "tp_exec_to_protection_request",
            RttSegment::ProtectionRequestToExchangeAck => "protection_request_to_exchange_ack",
            RttSegment::PlaceToWsFill => "place_to_ws_fill",
        }
    }
}

/// T1 = local wall ms before REST place; T2 = local wall ms when WS execution received; RTT = T2 - T1.
pub struct OrderRttTracker {
    inner: Mutex<Inner>,
    persist_path: PathBuf,
}

struct Inner {
    pending_t1_ms: HashMap<String, u64>,
    samples_ms: VecDeque<u64>,
    /// segment → samples
    segments: HashMap<&'static str, VecDeque<u64>>,
}

impl OrderRttTracker {
    pub fn new() -> Self {
        let persist_path = PathBuf::from("logs/rtt_samples.jsonl");
        if let Some(p) = persist_path.parent() {
            let _ = std::fs::create_dir_all(p);
        }
        Self {
            inner: Mutex::new(Inner {
                pending_t1_ms: HashMap::new(),
                samples_ms: VecDeque::with_capacity(256),
                segments: HashMap::new(),
            }),
            persist_path,
        }
    }

    pub fn record_sent(&self, order_id: &str, t1_ms: u64) {
        if order_id.is_empty() {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            g.pending_t1_ms.insert(order_id.to_string(), t1_ms);
        }
    }

    /// Record REST HTTP RTT from monotonic Instant elapsed (request → ack).
    /// This is the primary RTT sample for `RTT_STATS` when WS fill path is delayed/absent.
    pub fn record_http_rtt_ms(&self, symbol: &str, order_id: &str, http_rtt_ms: u64) {
        if let Ok(mut g) = self.inner.lock() {
            while g.samples_ms.len() >= MAX_SAMPLES {
                g.samples_ms.pop_front();
            }
            g.samples_ms.push_back(http_rtt_ms);
            let q = g
                .segments
                .entry(RttSegment::HttpRequestAck.as_str())
                .or_insert_with(|| VecDeque::with_capacity(128));
            while q.len() >= MAX_SAMPLES {
                q.pop_front();
            }
            q.push_back(http_rtt_ms);
        }
        let _ = self.append_persist(
            RttSegment::HttpRequestAck.as_str(),
            http_rtt_ms,
            symbol,
            order_id,
        );
        tracing::info!(
            target: "strategy",
            "[RTT_SAMPLE] symbol={} order_id={} rtt_ms={} event=HttpRequestAck segment=http_request_ack",
            symbol,
            order_id,
            http_rtt_ms
        );
    }

    pub fn record_segment(&self, segment: RttSegment, ms: u64, symbol: &str, order_id: &str) {
        if let Ok(mut g) = self.inner.lock() {
            let q = g
                .segments
                .entry(segment.as_str())
                .or_insert_with(|| VecDeque::with_capacity(128));
            while q.len() >= MAX_SAMPLES {
                q.pop_front();
            }
            q.push_back(ms);
        }
        let _ = self.append_persist(segment.as_str(), ms, symbol, order_id);
        tracing::info!(
            target: "strategy",
            "[RTT_SEGMENT] segment={} ms={} symbol={} order_id={}",
            segment.as_str(),
            ms,
            symbol,
            order_id
        );
    }

    fn append_persist(
        &self,
        segment: &str,
        ms: u64,
        symbol: &str,
        order_id: &str,
    ) -> std::io::Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.persist_path)?;
        writeln!(
            f,
            "{{\"segment\":\"{segment}\",\"ms\":{ms},\"symbol\":\"{symbol}\",\"order_id\":\"{order_id}\"}}"
        )?;
        Ok(())
    }

    /// First matching WS event per order_id; records sample and returns RTT ms.
    pub fn on_ws_execution(
        &self,
        symbol: &str,
        order_id: &str,
        t2_ms: u64,
        event: &str,
    ) -> Option<u64> {
        if order_id.is_empty() {
            return None;
        }
        let mut g = self.inner.lock().ok()?;
        let t1 = g.pending_t1_ms.remove(order_id)?;
        let rtt = t2_ms.saturating_sub(t1);
        while g.samples_ms.len() >= MAX_SAMPLES {
            g.samples_ms.pop_front();
        }
        g.samples_ms.push_back(rtt);
        drop(g);
        let _ = self.append_persist(RttSegment::PlaceToWsFill.as_str(), rtt, symbol, order_id);
        tracing::info!(
            target: "strategy",
            "[RTT_SAMPLE] symbol={} order_id={} rtt_ms={} event={}",
            symbol,
            order_id,
            rtt,
            event
        );
        Some(rtt)
    }

    /// Percentiles on a sorted copy; p ∈ (0,1] uses index floor(n*p) capped to n-1.
    pub fn stats_snapshot(&self) -> RttStatsSnapshot {
        let g = match self.inner.lock() {
            Ok(x) => x,
            Err(e) => e.into_inner(),
        };
        let n = g.samples_ms.len();
        if n == 0 {
            return RttStatsSnapshot::default();
        }
        let mut v: Vec<u64> = g.samples_ms.iter().copied().collect();
        v.sort_unstable();
        let pct = |p: f64| -> u64 {
            let i = ((n as f64 * p).floor() as usize).min(n.saturating_sub(1));
            v[i]
        };
        RttStatsSnapshot {
            p50_ms: pct(0.50),
            p95_ms: pct(0.95),
            p99_ms: pct(0.99),
            max_ms: *v.last().unwrap_or(&0),
            samples: n,
        }
    }

    /// Heartbeat: dual-target so stats survive `alerts=warn`.
    pub fn log_aggregate_stats(&self) {
        let s = self.stats_snapshot();
        tracing::info!(
            target: "strategy",
            "[RTT_STATS] p50={} p95={} p99={} max={} samples={}",
            s.p50_ms,
            s.p95_ms,
            s.p99_ms,
            s.max_ms,
            s.samples
        );
        tracing::info!(
            target: "alerts",
            "[RTT_STATS] p50={} p95={} p99={} max={} samples={}",
            s.p50_ms,
            s.p95_ms,
            s.p99_ms,
            s.max_ms,
            s.samples
        );
    }
}

impl Default for OrderRttTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_capped_at_1000() {
        let t = OrderRttTracker::new();
        for i in 0..1200 {
            t.record_sent(&format!("o{i}"), 1000);
            t.on_ws_execution("BTC/USDT:USDT", &format!("o{i}"), 2000, "Filled");
        }
        let s = t.stats_snapshot();
        assert_eq!(s.samples, 1000);
    }

    #[test]
    fn http_rtt_records_nonzero_sample() {
        let t = OrderRttTracker::new();
        t.record_http_rtt_ms("ADA/USDT:USDT", "oid-1", 42);
        let s = t.stats_snapshot();
        assert_eq!(s.samples, 1);
        assert_eq!(s.p50_ms, 42);
        assert_eq!(s.max_ms, 42);
    }

    #[test]
    fn place_to_ws_fill_requires_prior_record_sent() {
        let t = OrderRttTracker::new();
        assert!(t
            .on_ws_execution("ADA/USDT:USDT", "missing", 2000, "Filled")
            .is_none());
        t.record_sent("oid-2", 1000);
        assert_eq!(
            t.on_ws_execution("ADA/USDT:USDT", "oid-2", 1125, "Filled"),
            Some(125)
        );
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RttStatsSnapshot {
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
    pub max_ms: u64,
    pub samples: usize,
}
