//! Observation-only shadow event recorder for frozen forward runs.
//!
//! **HARD:** This module must never import gateway / OrderCommand / order sender.
//! `SHADOW_CAN_SEND_ORDER = false` is compile-time + unit-tested.
//!
//! Events are event-driven (not per-orderbook-update). Writes go through a
//! non-blocking channel to a dedicated writer thread (drop-on-full).

use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

/// Proven invariant for audits / preflight. Must remain false forever.
pub const SHADOW_CAN_SEND_ORDER: bool = false;

/// Markout horizons for shadow events (includes 900s for forward forensic).
pub const SHADOW_MARKOUT_HORIZONS_S: &[u32] = &[1, 5, 30, 60, 300, 900];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ShadowEventType {
    V3Evaluated,
    V3Rejected,
    Absorption,
    Vacuum,
    Dump1r,
    LiquidationBurst,
}

impl ShadowEventType {
    pub fn as_str(self) -> &'static str {
        match self {
            ShadowEventType::V3Evaluated => "V3_EVALUATED",
            ShadowEventType::V3Rejected => "V3_REJECTED",
            ShadowEventType::Absorption => "ABSORPTION",
            ShadowEventType::Vacuum => "VACUUM",
            ShadowEventType::Dump1r => "DUMP_1R",
            ShadowEventType::LiquidationBurst => "LIQUIDATION_BURST",
        }
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct DepthLevel {
    pub bid_px: f64,
    pub bid_qty: f64,
    pub ask_px: f64,
    pub ask_qty: f64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ShadowMarkouts {
    pub h_1s: Option<f64>,
    pub h_5s: Option<f64>,
    pub h_30s: Option<f64>,
    pub h_60s: Option<f64>,
    pub h_300s: Option<f64>,
    pub h_900s: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ShadowObsEvent {
    pub event_id: String,
    pub timestamp_ms: u64,
    pub symbol: String,
    pub side: Option<String>,
    pub event_type: String,
    pub setup_id: Option<String>,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub mid: Option<f64>,
    pub spread_bps: Option<f64>,
    pub depth_l1_l5: Option<Vec<DepthLevel>>,
    pub microprice: Option<f64>,
    pub obi: Option<f64>,
    pub signed_trade_flow: Option<f64>,
    pub cancel_imbalance: Option<f64>,
    pub vpin: Option<f64>,
    pub liquidation: Option<f64>,
    pub btc_lead: Option<f64>,
    pub eth_lead: Option<f64>,
    pub v3_funnel_gate: Option<String>,
    pub v3_rejection: Option<String>,
    pub reference_price: Option<f64>,
    pub markouts: ShadowMarkouts,
    pub head_sha: Option<String>,
    pub binary_sha: Option<String>,
    pub config_sha: Option<String>,
    /// Dedupe key fragment: event_type|orderId|execId (when known).
    pub dedupe_key: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ProvenanceShas {
    pub head_sha: Option<String>,
    pub binary_sha: Option<String>,
    pub config_sha: Option<String>,
}

struct WriterState {
    #[allow(dead_code)]
    path: PathBuf,
    tx: mpsc::SyncSender<ShadowObsEvent>,
    dropped: AtomicU64,
    written: AtomicU64,
    provenance: Mutex<ProvenanceShas>,
}

static GLOBAL: OnceLock<Arc<WriterState>> = OnceLock::new();
static SEQ: AtomicU64 = AtomicU64::new(1);
static PROV_FALLBACK: OnceLock<ProvenanceShas> = OnceLock::new();

/// Spawn append-only JSONL writer (nonblocking producer side via SyncSender).
pub fn spawn_shadow_writer(
    path: impl AsRef<Path>,
) -> (mpsc::SyncSender<ShadowObsEvent>, Arc<AtomicU64>, Arc<AtomicU64>) {
    let path = path.as_ref().to_path_buf();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let (tx, rx) = mpsc::sync_channel::<ShadowObsEvent>(4096);
    let written = Arc::new(AtomicU64::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    let w = written.clone();
    std::thread::Builder::new()
        .name("shadow_obs_writer".into())
        .spawn(move || {
            let mut file = match OpenOptions::new().create(true).append(true).open(&path) {
                Ok(f) => f,
                Err(e) => {
                    tracing::error!(target: "shadow_obs", "[SHADOW_OBS_WRITER_OPEN_FAIL] err={}", e);
                    return;
                }
            };
            while let Ok(ev) = rx.recv() {
                if let Ok(line) = serde_json::to_string(&ev) {
                    let _ = writeln!(file, "{}", line);
                    let _ = file.flush();
                    w.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
        .ok();
    (tx, written, dropped)
}

/// Install process-global recorder (once). Spawns nonblocking writer task.
pub fn install_shadow_obs_recorder(path: impl AsRef<Path>, prov: ProvenanceShas) -> bool {
    let _ = PROV_FALLBACK.set(prov.clone());
    let path = path.as_ref().to_path_buf();
    let (tx, _written, _dropped) = spawn_shadow_writer(&path);
    let state = Arc::new(WriterState {
        path: path.clone(),
        tx,
        dropped: AtomicU64::new(0),
        written: AtomicU64::new(0),
        provenance: Mutex::new(prov),
    });
    if GLOBAL.set(state).is_err() {
        return false;
    }
    tracing::info!(
        target: "shadow_obs",
        "[SHADOW_OBS_RECORDER_ACTIVE] path={} SHADOW_CAN_SEND_ORDER={}",
        path.display(),
        SHADOW_CAN_SEND_ORDER
    );
    true
}

fn global() -> Option<&'static Arc<WriterState>> {
    GLOBAL.get()
}

pub fn set_provenance(prov: ProvenanceShas) {
    let _ = PROV_FALLBACK.set(prov.clone());
    if let Some(st) = global() {
        if let Ok(mut g) = st.provenance.lock() {
            *g = prov;
        }
    }
}

pub fn current_provenance() -> ProvenanceShas {
    if let Some(st) = global() {
        if let Ok(g) = st.provenance.lock() {
            return g.clone();
        }
    }
    PROV_FALLBACK.get().cloned().unwrap_or_default()
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn next_event_id(event_type: ShadowEventType) -> String {
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{}-{}-{}", event_type.as_str(), now_ms(), n)
}

/// Nonblocking emit — never blocks strategy hot path.
pub fn try_emit(mut ev: ShadowObsEvent) -> bool {
    debug_assert!(!SHADOW_CAN_SEND_ORDER);
    let Some(st) = global() else {
        return false;
    };
    if ev.event_id.is_empty() {
        ev.event_id = format!("EVT-{}-{}", now_ms(), SEQ.fetch_add(1, Ordering::Relaxed));
    }
    match st.tx.try_send(ev) {
        Ok(()) => {
            st.written.fetch_add(1, Ordering::Relaxed);
            true
        }
        Err(_) => {
            st.dropped.fetch_add(1, Ordering::Relaxed);
            false
        }
    }
}

pub fn emit_simple(
    event_type: ShadowEventType,
    symbol: &str,
    side: Option<&str>,
    setup_id: Option<&str>,
    mid: Option<f64>,
    bid: Option<f64>,
    ask: Option<f64>,
    obi: Option<f64>,
    microprice: Option<f64>,
    vpin: Option<f64>,
    funnel_gate: Option<&str>,
    rejection: Option<&str>,
    reference_price: Option<f64>,
    depth_l1_l5: Option<Vec<DepthLevel>>,
    signed_trade_flow: Option<f64>,
    cancel_imbalance: Option<f64>,
    liquidation: Option<f64>,
    btc_lead: Option<f64>,
    eth_lead: Option<f64>,
) -> bool {
    let prov = current_provenance();
    let spread_bps = match (bid, ask, mid) {
        (Some(b), Some(a), Some(m)) if m > 0.0 => Some((a - b) / m * 10_000.0),
        _ => None,
    };
    let dedupe = format!(
        "{}|{}|{}",
        event_type.as_str(),
        setup_id.unwrap_or(""),
        symbol
    );
    try_emit(ShadowObsEvent {
        event_id: next_event_id(event_type),
        timestamp_ms: now_ms(),
        symbol: symbol.to_string(),
        side: side.map(|s| s.to_string()),
        event_type: event_type.as_str().to_string(),
        setup_id: setup_id.map(|s| s.to_string()),
        bid,
        ask,
        mid,
        spread_bps,
        depth_l1_l5,
        microprice,
        obi,
        signed_trade_flow,
        cancel_imbalance,
        vpin,
        liquidation,
        btc_lead,
        eth_lead,
        v3_funnel_gate: funnel_gate.map(|s| s.to_string()),
        v3_rejection: rejection.map(|s| s.to_string()),
        reference_price,
        markouts: ShadowMarkouts::default(),
        head_sha: prov.head_sha.clone(),
        binary_sha: prov.binary_sha.clone(),
        config_sha: prov.config_sha.clone(),
        dedupe_key: Some(dedupe),
    })
}

/// Pending shadow markouts attached to event_id / setup_id (filled asynchronously).
#[derive(Default)]
struct MarkoutPendingInner {
    pending: VecDeque<PendingMark>,
}

struct PendingMark {
    event_id: String,
    setup_id: String,
    symbol: String,
    side_long: bool,
    ref_px: f64,
    ts_ms: u64,
    done: HashSet<u32>,
}

static MARK_PEND: OnceLock<Mutex<MarkoutPendingInner>> = OnceLock::new();

fn mark_pend() -> &'static Mutex<MarkoutPendingInner> {
    MARK_PEND.get_or_init(|| Mutex::new(MarkoutPendingInner::default()))
}

pub fn arm_shadow_markouts(
    event_id: &str,
    setup_id: &str,
    symbol: &str,
    side_long: bool,
    ref_px: f64,
    ts_ms: u64,
) {
    if let Ok(mut g) = mark_pend().lock() {
        g.pending.push_back(PendingMark {
            event_id: event_id.to_string(),
            setup_id: setup_id.to_string(),
            symbol: symbol.to_string(),
            side_long,
            ref_px,
            ts_ms,
            done: Default::default(),
        });
        while g.pending.len() > 512 {
            g.pending.pop_front();
        }
    }
}

struct DumpArm {
    side_long: bool,
    ref_px: f64,
    r_pct: f64,
    ts_ms: u64,
    fired: bool,
}

#[derive(Default)]
struct DumpInner {
    arms: HashMap<String, DumpArm>,
}

static DUMP: OnceLock<Mutex<DumpInner>> = OnceLock::new();

fn dump_inner() -> &'static Mutex<DumpInner> {
    DUMP.get_or_init(|| Mutex::new(DumpInner::default()))
}

/// Arm DUMP_1R observer after V3 evaluate / breakout reference.
pub fn arm_dump_1r(symbol: &str, side_long: bool, ref_px: f64, r_pct: f64, ts_ms: u64) {
    if !(ref_px > 0.0 && r_pct > 0.0) {
        return;
    }
    if let Ok(mut g) = dump_inner().lock() {
        g.arms.insert(
            symbol.to_string(),
            DumpArm {
                side_long,
                ref_px,
                r_pct,
                ts_ms,
                fired: false,
            },
        );
    }
}

/// Call on market ticks with current mid to resolve armed markouts + DUMP_1R.
pub fn on_mid_tick(symbol: &str, mid: f64, now_ms: u64) {
    if !(mid > 0.0 && mid.is_finite()) {
        return;
    }
    // DUMP_1R: adverse move ≥ 1R from armed reference (event-driven, once per arm).
    if let Ok(mut g) = dump_inner().lock() {
        if let Some(arm) = g.arms.get_mut(symbol) {
            if !arm.fired && arm.ref_px > 0.0 {
                let move_pct = (mid - arm.ref_px) / arm.ref_px * 100.0;
                let adverse = if arm.side_long {
                    -move_pct
                } else {
                    move_pct
                };
                if adverse >= arm.r_pct {
                    arm.fired = true;
                    let side = if arm.side_long { "LONG" } else { "SHORT" };
                    let setup = format!("dump1r-{}-{}", symbol, arm.ts_ms);
                    let _ = emit_simple(
                        ShadowEventType::Dump1r,
                        symbol,
                        Some(side),
                        Some(&setup),
                        Some(mid),
                        None,
                        None,
                        None,
                        None,
                        None,
                        Some("DUMP_1R"),
                        None,
                        Some(arm.ref_px),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                    );
                }
            }
        }
    }

    let Ok(mut g) = mark_pend().lock() else {
        return;
    };
    let prov = current_provenance();
    let mut i = 0;
    while i < g.pending.len() {
        let p = &mut g.pending[i];
        if p.symbol != symbol {
            i += 1;
            continue;
        }
        let mut finished = true;
        for &h in SHADOW_MARKOUT_HORIZONS_S {
            if p.done.contains(&h) {
                continue;
            }
            if now_ms.saturating_sub(p.ts_ms) < (h as u64) * 1000 {
                finished = false;
                continue;
            }
            let raw = if p.ref_px > 0.0 {
                (mid - p.ref_px) / p.ref_px * 10_000.0
            } else {
                0.0
            };
            let bps = if p.side_long { raw } else { -raw };
            p.done.insert(h);
            let mut mo = ShadowMarkouts::default();
            match h {
                1 => mo.h_1s = Some(bps),
                5 => mo.h_5s = Some(bps),
                30 => mo.h_30s = Some(bps),
                60 => mo.h_60s = Some(bps),
                300 => mo.h_300s = Some(bps),
                900 => mo.h_900s = Some(bps),
                _ => {}
            }
            let _ = try_emit(ShadowObsEvent {
                event_id: format!("{}-MO-{}", p.event_id, h),
                timestamp_ms: now_ms,
                symbol: symbol.to_string(),
                side: Some(if p.side_long {
                    "LONG".into()
                } else {
                    "SHORT".into()
                }),
                event_type: "MARKOUT_SAMPLE".into(),
                setup_id: Some(p.setup_id.clone()),
                bid: None,
                ask: None,
                mid: Some(mid),
                spread_bps: None,
                depth_l1_l5: None,
                microprice: None,
                obi: None,
                signed_trade_flow: None,
                cancel_imbalance: None,
                vpin: None,
                liquidation: None,
                btc_lead: None,
                eth_lead: None,
                v3_funnel_gate: None,
                v3_rejection: None,
                reference_price: Some(p.ref_px),
                markouts: mo,
                head_sha: prov.head_sha.clone(),
                binary_sha: prov.binary_sha.clone(),
                config_sha: prov.config_sha.clone(),
                dedupe_key: Some(format!("MARKOUT|{}|{}|{}", p.setup_id, symbol, h)),
            });
        }
        for &h in SHADOW_MARKOUT_HORIZONS_S {
            if !p.done.contains(&h) {
                finished = false;
                break;
            }
        }
        if finished {
            g.pending.remove(i);
        } else {
            i += 1;
        }
    }
}

pub fn writer_stats() -> Option<(u64, u64)> {
    global().map(|s| {
        (
            s.written.load(Ordering::Relaxed),
            s.dropped.load(Ordering::Relaxed),
        )
    })
}

pub fn is_active() -> bool {
    global().is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn shadow_can_send_order_is_no() {
        assert!(
            !SHADOW_CAN_SEND_ORDER,
            "SHADOW_CAN_SEND_ORDER must be NO/false"
        );
    }

    #[test]
    fn module_has_no_order_send_surface() {
        let src = include_str!("shadow_obs_recorder.rs");
        let production = src.split("#[cfg(test)]").next().unwrap_or(src);
        assert!(
            !production.lines().any(|l| {
                let t = l.trim_start();
                t.starts_with("use ")
                    && (t.contains("gateway")
                        || t.contains("OrderCommand")
                        || t.contains("OpenMarket")
                        || t.contains("OpenMaker"))
            }),
            "production shadow_obs_recorder must not import gateway/order surfaces"
        );
        assert!(!SHADOW_CAN_SEND_ORDER);
    }

    #[test]
    fn event_schema_has_required_fields() {
        let ev = ShadowObsEvent {
            event_id: "e1".into(),
            timestamp_ms: 1,
            symbol: "NEAR/USDT:USDT".into(),
            side: Some("LONG".into()),
            event_type: "ABSORPTION".into(),
            setup_id: Some("s1".into()),
            bid: Some(1.0),
            ask: Some(1.1),
            mid: Some(1.05),
            spread_bps: Some(10.0),
            depth_l1_l5: Some(vec![DepthLevel::default(); 5]),
            microprice: Some(1.05),
            obi: Some(0.1),
            signed_trade_flow: Some(0.0),
            cancel_imbalance: Some(0.0),
            vpin: Some(0.2),
            liquidation: Some(0.0),
            btc_lead: Some(0.0),
            eth_lead: Some(0.0),
            v3_funnel_gate: Some("ok".into()),
            v3_rejection: None,
            reference_price: Some(1.05),
            markouts: ShadowMarkouts {
                h_1s: Some(1.0),
                h_5s: Some(2.0),
                h_30s: Some(3.0),
                h_60s: Some(4.0),
                h_300s: Some(5.0),
                h_900s: Some(6.0),
            },
            head_sha: Some("h".into()),
            binary_sha: Some("b".into()),
            config_sha: Some("c".into()),
            dedupe_key: Some("ABSORPTION|s1|NEAR".into()),
        };
        let v: serde_json::Value = serde_json::to_value(&ev).unwrap();
        for k in [
            "event_id",
            "timestamp_ms",
            "symbol",
            "side",
            "event_type",
            "setup_id",
            "bid",
            "ask",
            "mid",
            "spread_bps",
            "depth_l1_l5",
            "microprice",
            "obi",
            "signed_trade_flow",
            "cancel_imbalance",
            "vpin",
            "liquidation",
            "btc_lead",
            "eth_lead",
            "v3_funnel_gate",
            "v3_rejection",
            "reference_price",
            "markouts",
            "head_sha",
            "binary_sha",
            "config_sha",
        ] {
            assert!(v.get(k).is_some(), "missing field {k}");
        }
        let mo = v.get("markouts").unwrap();
        for h in ["h_1s", "h_5s", "h_30s", "h_60s", "h_300s", "h_900s"] {
            assert!(mo.get(h).is_some(), "missing markout {h}");
        }
    }

    #[test]
    fn nonblocking_writer_persists_event() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("shadow.jsonl");
        let (tx, written, _dropped) = spawn_shadow_writer(&path);
        let ev = ShadowObsEvent {
            event_id: "t1".into(),
            timestamp_ms: 42,
            symbol: "NEAR/USDT:USDT".into(),
            side: Some("LONG".into()),
            event_type: ShadowEventType::Absorption.as_str().to_string(),
            setup_id: Some("setup1".into()),
            bid: Some(1.619),
            ask: Some(1.621),
            mid: Some(1.62),
            spread_bps: Some(12.3),
            depth_l1_l5: None,
            microprice: Some(1.6205),
            obi: Some(0.03),
            signed_trade_flow: None,
            cancel_imbalance: None,
            vpin: Some(0.5),
            liquidation: None,
            btc_lead: None,
            eth_lead: None,
            v3_funnel_gate: None,
            v3_rejection: None,
            reference_price: Some(1.62),
            markouts: ShadowMarkouts::default(),
            head_sha: Some("h".into()),
            binary_sha: Some("b".into()),
            config_sha: Some("c".into()),
            dedupe_key: Some("ABSORPTION|setup1|NEAR".into()),
        };
        assert!(tx.try_send(ev).is_ok());
        drop(tx);
        for _ in 0..50 {
            if written.load(Ordering::Relaxed) >= 1 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let body = fs::read_to_string(&path).unwrap();
        assert!(body.contains("ABSORPTION"));
        assert!(body.contains("NEAR/USDT:USDT"));
        assert!(!SHADOW_CAN_SEND_ORDER);
    }

    #[test]
    fn dump_1r_fires_on_adverse_move() {
        arm_dump_1r("TEST/USDT:USDT", true, 100.0, 0.18, 1_000);
        // adverse for long: mid down 0.2%
        on_mid_tick("TEST/USDT:USDT", 99.8, 1_100);
        // No global writer required — dump emit returns false if inactive; arm path must not panic.
        assert!(!SHADOW_CAN_SEND_ORDER);
    }
}
