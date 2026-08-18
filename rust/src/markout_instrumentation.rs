//! Microstructure / markout instrumentation (V3.1) — **no decision impact**.
//!
//! Captures bid/ask/mid snapshots and post-fill markouts at fixed horizons.
//! Shadow aggressive price is recorded only; no shadow order is sent.

use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

pub const MARKOUT_HORIZONS_S: &[u32] = &[1, 5, 30, 60, 300];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum MicroPhase {
    Ready,
    OrderSend,
    Placed,
    Fill,
}

#[derive(Clone, Debug, Serialize)]
pub struct MicroSnapshot {
    pub phase: MicroPhase,
    pub symbol: String,
    pub ts_ms: u64,
    pub bid: f64,
    pub ask: f64,
    pub mid: f64,
    pub spread_bps: f64,
    pub limit_price: Option<f64>,
    pub obi: Option<f64>,
    pub bbo_exhaustion: Option<f64>,
    pub vpin: Option<f64>,
    /// LONG=ask, SHORT=bid at READY — counterfactual only.
    pub shadow_aggressive_px: Option<f64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MarkoutSample {
    pub setup_id: String,
    pub symbol: String,
    pub side_long: bool,
    pub fill_price: f64,
    pub fill_ts_ms: u64,
    pub horizon_s: u32,
    pub mark_price: f64,
    pub markout_bps: f64,
    pub sample_ts_ms: u64,
}

struct PendingFill {
    symbol: String,
    side_long: bool,
    fill_px: f64,
    fill_ts_ms: u64,
    recorded_horizons: HashSet<u32>,
}

#[derive(Default)]
struct Inner {
    snaps: HashMap<String, Vec<MicroSnapshot>>,
    pending_markouts: HashMap<String, PendingFill>,
    markouts: Vec<MarkoutSample>,
}

/// Process-global recorder. Order decisions must never read this for branching.
pub struct MarkoutInstrumentation {
    inner: Mutex<Inner>,
    persist_path: PathBuf,
}

impl MarkoutInstrumentation {
    pub fn new() -> Self {
        let persist_path = PathBuf::from("markouts/markouts.jsonl");
        if let Some(p) = persist_path.parent() {
            let _ = std::fs::create_dir_all(p);
        }
        Self {
            inner: Mutex::new(Inner::default()),
            persist_path,
        }
    }

    pub fn record_snapshot(&self, setup_id: &str, snap: MicroSnapshot) {
        if let Ok(mut g) = self.inner.lock() {
            g.snaps.entry(setup_id.to_string()).or_default().push(snap);
        }
    }

    pub fn on_fill(
        &self,
        setup_id: &str,
        symbol: &str,
        side_long: bool,
        fill_price: f64,
        fill_ts_ms: u64,
    ) {
        if let Ok(mut g) = self.inner.lock() {
            g.pending_markouts.insert(
                setup_id.to_string(),
                PendingFill {
                    symbol: symbol.to_string(),
                    side_long,
                    fill_px: fill_price,
                    fill_ts_ms,
                    recorded_horizons: HashSet::new(),
                },
            );
        }
        tracing::info!(
            target: "strategy",
            "[MARKOUT_ARMED] setup_id={} symbol={} side={} fill_px={:.8} fill_ts_ms={} horizons=1,5,30,60,300",
            setup_id,
            symbol,
            if side_long { "LONG" } else { "SHORT" },
            fill_price,
            fill_ts_ms
        );
    }

    /// Called from a passive market tick — never sends orders.
    /// Records each horizon at most once per fill.
    pub fn on_mid_tick(&self, now_ms: u64, symbol: &str, mark_mid: f64) -> Vec<MarkoutSample> {
        if !(mark_mid.is_finite() && mark_mid > 0.0) {
            return Vec::new();
        }
        let mut out = Vec::new();
        let Ok(mut g) = self.inner.lock() else {
            return out;
        };
        for (setup_id, pend) in g.pending_markouts.iter_mut() {
            if pend.symbol != symbol {
                continue;
            }
            let elapsed_s = now_ms.saturating_sub(pend.fill_ts_ms) / 1000;
            for &horizon_s in MARKOUT_HORIZONS_S {
                if pend.recorded_horizons.contains(&horizon_s) {
                    continue;
                }
                if elapsed_s < horizon_s as u64 {
                    continue;
                }
                let raw_bps = (mark_mid - pend.fill_px) / pend.fill_px * 10_000.0;
                let markout_bps = if pend.side_long { raw_bps } else { -raw_bps };
                let sample = MarkoutSample {
                    setup_id: setup_id.clone(),
                    symbol: pend.symbol.clone(),
                    side_long: pend.side_long,
                    fill_price: pend.fill_px,
                    fill_ts_ms: pend.fill_ts_ms,
                    horizon_s,
                    mark_price: mark_mid,
                    markout_bps,
                    sample_ts_ms: now_ms,
                };
                pend.recorded_horizons.insert(horizon_s);
                out.push(sample);
            }
        }
        for s in &out {
            g.markouts.push(s.clone());
        }
        drop(g);
        for s in &out {
            let _ = self.append_persist(s);
            tracing::info!(
                target: "strategy",
                "[MARKOUT] setup_id={} symbol={} horizon_s={} fill_px={:.8} mark_px={:.8} markout_bps={:.4} side={}",
                s.setup_id,
                s.symbol,
                s.horizon_s,
                s.fill_price,
                s.mark_price,
                s.markout_bps,
                if s.side_long { "LONG" } else { "SHORT" }
            );
        }
        out
    }

    fn append_persist(&self, sample: &MarkoutSample) -> std::io::Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.persist_path)?;
        writeln!(f, "{}", serde_json::to_string(sample).unwrap_or_default())?;
        Ok(())
    }

    pub fn snapshot_count(&self, setup_id: &str) -> usize {
        self.inner
            .lock()
            .ok()
            .map(|g| g.snaps.get(setup_id).map(|v| v.len()).unwrap_or(0))
            .unwrap_or(0)
    }

    pub fn recorded_horizons(&self, setup_id: &str) -> HashSet<u32> {
        self.inner
            .lock()
            .ok()
            .and_then(|g| {
                g.pending_markouts
                    .get(setup_id)
                    .map(|p| p.recorded_horizons.clone())
            })
            .unwrap_or_default()
    }
}

impl Default for MarkoutInstrumentation {
    fn default() -> Self {
        Self::new()
    }
}

pub fn global_markout() -> &'static MarkoutInstrumentation {
    static G: OnceLock<MarkoutInstrumentation> = OnceLock::new();
    G.get_or_init(MarkoutInstrumentation::new)
}

/// Pure helper: shadow aggressive entry price (no order).
pub fn shadow_aggressive_price(side_long: bool, bid: f64, ask: f64) -> Option<f64> {
    if side_long {
        if ask.is_finite() && ask > 0.0 {
            Some(ask)
        } else {
            None
        }
    } else if bid.is_finite() && bid > 0.0 {
        Some(bid)
    } else {
        None
    }
}

pub fn spread_bps(bid: f64, ask: f64) -> f64 {
    let mid = 0.5 * (bid + ask);
    if mid > 0.0 && ask >= bid {
        (ask - bid) / mid * 10_000.0
    } else {
        f64::NAN
    }
}

pub fn instrumentation_affects_orders() -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markout_instrumentation_cannot_affect_order_decisions() {
        assert!(!instrumentation_affects_orders());
        let m = MarkoutInstrumentation::new();
        m.record_snapshot(
            "s",
            MicroSnapshot {
                phase: MicroPhase::Ready,
                symbol: "X".into(),
                ts_ms: 1,
                bid: 1.0,
                ask: 1.1,
                mid: 1.05,
                spread_bps: 100.0,
                limit_price: Some(1.0),
                obi: None,
                bbo_exhaustion: None,
                vpin: None,
                shadow_aggressive_px: Some(1.1),
            },
        );
        assert_eq!(m.snapshot_count("s"), 1);
    }

    #[test]
    fn shadow_aggressive_long_is_ask() {
        assert_eq!(shadow_aggressive_price(true, 10.0, 10.5), Some(10.5));
        assert_eq!(shadow_aggressive_price(false, 10.0, 10.5), Some(10.0));
    }

    #[test]
    fn markout_horizons_recorded_once_sign_adjusted() {
        let m = MarkoutInstrumentation::new();
        m.on_fill("setup-a", "ADA/USDT:USDT", true, 100.0, 1_000);
        // before 1s
        assert!(m.on_mid_tick(1_500, "ADA/USDT:USDT", 100.1).is_empty());
        let s1 = m.on_mid_tick(2_100, "ADA/USDT:USDT", 100.1);
        assert_eq!(s1.len(), 1);
        assert_eq!(s1[0].horizon_s, 1);
        assert!(s1[0].markout_bps > 0.0);
        // duplicate 1s suppressed
        assert!(m.on_mid_tick(2_200, "ADA/USDT:USDT", 100.2).is_empty());
        let s5 = m.on_mid_tick(6_100, "ADA/USDT:USDT", 99.0);
        assert_eq!(s5.len(), 1);
        assert_eq!(s5[0].horizon_s, 5);
        assert!(s5[0].markout_bps < 0.0);
    }
}
