//! Step 9: Prometheus/InfluxDB-совместимый экспорт метрик для Grafana.
//! Latency (ts_recv → now), Fill Rate (limit filled vs cancelled), Slippage (expected vs fill).

use std::sync::atomic::{AtomicU64, Ordering};

const ORDERING: Ordering = Ordering::Relaxed;

/// Атомарные счётчики и последние значения для экспорта в Prometheus.
#[derive(Default)]
pub struct TradingMetrics {
    /// Последняя зафиксированная задержка обработки события (мкс): now_ms - ts_recv_local_ms.
    last_latency_us: AtomicU64,
    /// Число обработанных событий (для rate).
    event_processed_total: AtomicU64,
    /// Ордера исполнены (Filled).
    orders_filled_total: AtomicU64,
    /// Ордера отменены (Cancelled).
    orders_cancelled_total: AtomicU64,
    /// Последнее проскальзывание в б.п. (fill vs expected), храним f64 через to_bits.
    last_slippage_bps_bits: AtomicU64,
    /// Число замеров проскальзывания.
    slippage_samples_total: AtomicU64,
}

impl TradingMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Задержка от приёма события в IO до обработки в Strategy (мкс).
    #[inline]
    pub fn record_latency_us(&self, us: u64) {
        self.last_latency_us.store(us, ORDERING);
        self.event_processed_total.fetch_add(1, ORDERING);
    }

    /// Учёт исполненного ордера (лимит/маркет).
    #[inline]
    pub fn record_filled(&self) {
        self.orders_filled_total.fetch_add(1, ORDERING);
    }

    /// Учёт отменённого ордера.
    #[inline]
    pub fn record_cancelled(&self) {
        self.orders_cancelled_total.fetch_add(1, ORDERING);
    }

    /// Проскальзывание в базисных пунктах: (fill - expected).abs() / expected * 10000.
    #[inline]
    pub fn record_slippage_bps(&self, bps: f64) {
        self.last_slippage_bps_bits.store(bps.to_bits(), ORDERING);
        self.slippage_samples_total.fetch_add(1, ORDERING);
    }

    /// Текущая задержка в мкс (для дашборда).
    #[inline]
    pub fn last_latency_us(&self) -> u64 {
        self.last_latency_us.load(ORDERING)
    }

    /// Fill rate: filled / (filled + cancelled), 0.0 если нет данных.
    pub fn fill_rate(&self) -> f64 {
        let f = self.orders_filled_total.load(ORDERING);
        let c = self.orders_cancelled_total.load(ORDERING);
        let t = f + c;
        if t == 0 {
            0.0
        } else {
            f as f64 / t as f64
        }
    }

    /// Последнее проскальзывание в б.п.
    pub fn last_slippage_bps(&self) -> f64 {
        f64::from_bits(self.last_slippage_bps_bits.load(ORDERING))
    }

    /// Prometheus text format (для GET /metrics).
    pub fn snapshot_prometheus(&self) -> String {
        let latency_us = self.last_latency_us.load(ORDERING);
        let events = self.event_processed_total.load(ORDERING);
        let filled = self.orders_filled_total.load(ORDERING);
        let cancelled = self.orders_cancelled_total.load(ORDERING);
        let slippage_bps = f64::from_bits(self.last_slippage_bps_bits.load(ORDERING));
        let slippage_n = self.slippage_samples_total.load(ORDERING);
        let fill_rate = if filled + cancelled > 0 {
            filled as f64 / (filled + cancelled) as f64
        } else {
            f64::NAN
        };

        let mut out = String::with_capacity(1024);
        let latency_ns = latency_us.saturating_mul(1000);
        out.push_str("# HELP sentinel_event_processing_latency_us Event processing latency (ts_recv to now), microseconds.\n");
        out.push_str("# TYPE sentinel_event_processing_latency_us gauge\n");
        out.push_str(&format!(
            "sentinel_event_processing_latency_us {}\n",
            latency_us
        ));
        out.push_str("# HELP sentinel_event_processing_latency_ns Same latency in nanoseconds (Grafana/InfluxDB).\n");
        out.push_str("# TYPE sentinel_event_processing_latency_ns gauge\n");
        out.push_str(&format!(
            "sentinel_event_processing_latency_ns {}\n",
            latency_ns
        ));
        out.push_str("# HELP sentinel_events_processed_total Total market events processed.\n");
        out.push_str("# TYPE sentinel_events_processed_total counter\n");
        out.push_str(&format!("sentinel_events_processed_total {}\n", events));
        out.push_str("# HELP sentinel_orders_filled_total Orders filled (executed).\n");
        out.push_str("# TYPE sentinel_orders_filled_total counter\n");
        out.push_str(&format!("sentinel_orders_filled_total {}\n", filled));
        out.push_str("# HELP sentinel_orders_cancelled_total Orders cancelled.\n");
        out.push_str("# TYPE sentinel_orders_cancelled_total counter\n");
        out.push_str(&format!("sentinel_orders_cancelled_total {}\n", cancelled));
        out.push_str("# HELP sentinel_fill_rate Fill rate (filled / (filled + cancelled)), 0-1.\n");
        out.push_str("# TYPE sentinel_fill_rate gauge\n");
        if fill_rate.is_nan() {
            out.push_str("sentinel_fill_rate 0\n");
        } else {
            out.push_str(&format!("sentinel_fill_rate {:.6}\n", fill_rate));
        }
        out.push_str("# HELP sentinel_slippage_bps_last Last observed slippage (|fill - expected|/expected), basis points.\n");
        out.push_str("# TYPE sentinel_slippage_bps_last gauge\n");
        out.push_str(&format!("sentinel_slippage_bps_last {:.4}\n", slippage_bps));
        out.push_str("# HELP sentinel_slippage_samples_total Number of slippage samples.\n");
        out.push_str("# TYPE sentinel_slippage_samples_total counter\n");
        out.push_str(&format!("sentinel_slippage_samples_total {}\n", slippage_n));
        out
    }

    /// Одна строка JSON для структурированного лога (Grafana Loki / InfluxDB-style).
    /// Логировать раз в 60 с из main: latency_ns, fill_rate, counters.
    pub fn snapshot_structured_log(&self) -> String {
        let latency_us = self.last_latency_us.load(ORDERING);
        let latency_ns = latency_us.saturating_mul(1000);
        let fill_rate = self.fill_rate();
        let filled = self.orders_filled_total.load(ORDERING);
        let cancelled = self.orders_cancelled_total.load(ORDERING);
        let events = self.event_processed_total.load(ORDERING);
        let slippage_bps = self.last_slippage_bps();
        format!(
            r#"{{"latency_ns":{},"latency_us":{},"fill_rate":{:.6},"orders_filled":{},"orders_cancelled":{},"events_processed":{},"slippage_bps":{:.4}}}"#,
            latency_ns, latency_us, fill_rate, filled, cancelled, events, slippage_bps
        )
    }
}
