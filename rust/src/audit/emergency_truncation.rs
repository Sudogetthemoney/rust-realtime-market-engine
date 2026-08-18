//! MOMENTUM_V2 EmergencyExit / VPIN truncation audit.
//!
//! Audit-only: records JSONL rows, shadow outcomes, and 5m counters. It must
//! never place orders or feed decisions back into strategy logic.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

const QUEUE_CAP: usize = 4096;
pub const SHADOW_WINDOWS_MS: [u64; 4] = [10_000, 30_000, 60_000, 300_000];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InterventionClassification {
    SavedLoss,
    CutWinner,
    Neutral,
    Inconclusive,
}

impl InterventionClassification {
    pub fn as_str(self) -> &'static str {
        match self {
            InterventionClassification::SavedLoss => "saved_loss",
            InterventionClassification::CutWinner => "cut_winner",
            InterventionClassification::Neutral => "neutral",
            InterventionClassification::Inconclusive => "inconclusive",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ShadowWindowResult {
    pub window_ms: u64,
    pub max_favorable_pct: f64,
    pub max_adverse_pct: f64,
    pub would_tp0_hit: bool,
    pub would_tp1_hit: bool,
    pub would_tp2_hit: bool,
    pub would_sl_hit: bool,
    pub would_be_hit: bool,
    #[serde(default)]
    pub classification: Option<InterventionClassification>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmergencyRegimeAuditRecord {
    pub ts_ms: u64,
    pub cause: String,
    #[serde(default)]
    pub affected_symbols: Vec<String>,
    pub duration_ms: u64,
    pub release_reason: String,
    pub risk_gate_before: bool,
    pub risk_gate_after: bool,
    pub entries_blocked_during_lock: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExitInterventionAuditRecord {
    pub ts_ms: u64,
    pub symbol: String,
    pub side: String,
    pub entry_price: f64,
    pub exit_price: f64,
    pub exit_reason: String,
    pub tp0_hit: bool,
    pub tp1_hit: bool,
    pub tp2_hit: bool,
    pub mfe_before_exit_pct: f64,
    pub mae_before_exit_pct: f64,
    pub tp0_distance_remaining_pct: Option<f64>,
    pub tp1_distance_remaining_pct: Option<f64>,
    pub tp2_distance_remaining_pct: Option<f64>,
    pub position_age_ms: u64,
    pub emergency_cause_active: String,
    pub vpin: f64,
    pub vpin_zscore: f64,
    pub obi: f64,
    pub spread_pct: f64,
    pub bbo_decay: bool,
    pub sl_price: f64,
    pub be_price: Option<f64>,
    #[serde(default)]
    pub shadow_result: Option<ShadowWindowResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockedEntryAuditRecord {
    pub ts_ms: u64,
    pub symbol: String,
    pub side: String,
    pub setup_time_ms: u64,
    pub entry_candidate_price: f64,
    pub block_cause: String,
    pub sl_price: f64,
    pub tp0_price: Option<f64>,
    pub tp1_price: Option<f64>,
    pub tp2_price: Option<f64>,
    #[serde(default)]
    pub shadow_result: Option<ShadowWindowResult>,
}

#[derive(Debug, Clone)]
pub struct ShadowSpec {
    pub symbol: String,
    pub side_long: bool,
    pub entry_price: f64,
    pub start_price: f64,
    pub sl_price: f64,
    pub be_price: Option<f64>,
    pub tp_prices: [Option<f64>; 3],
}

#[derive(Debug, Clone)]
struct HitEvent {
    threshold: &'static str,
    ts_ms: u64,
}

#[derive(Debug, Clone)]
pub struct ShadowTracker {
    spec: ShadowSpec,
    start_ms: u64,
    deadline_ms: u64,
    max_favorable_pct: f64,
    max_adverse_pct: f64,
    hit_events: Vec<HitEvent>,
    seen_market: bool,
}

impl ShadowTracker {
    pub fn new(spec: ShadowSpec, start_ms: u64) -> Self {
        Self {
            spec,
            start_ms,
            deadline_ms: start_ms.saturating_add(SHADOW_WINDOWS_MS[3]),
            max_favorable_pct: 0.0,
            max_adverse_pct: 0.0,
            hit_events: Vec::new(),
            seen_market: false,
        }
    }

    pub fn symbol(&self) -> &str {
        self.spec.symbol.as_str()
    }

    pub fn update(&mut self, ts_ms: u64, price: f64) {
        if ts_ms < self.start_ms || ts_ms > self.deadline_ms || price <= 0.0 || !price.is_finite() {
            return;
        }
        self.seen_market = true;
        let entry = self.spec.entry_price.max(1e-12);
        let pnl_pct = if self.spec.side_long {
            (price - entry) / entry * 100.0
        } else {
            (entry - price) / entry * 100.0
        };
        self.max_favorable_pct = self.max_favorable_pct.max(pnl_pct.max(0.0));
        self.max_adverse_pct = self.max_adverse_pct.max((-pnl_pct).max(0.0));

        let hits = [
            ("tp0", self.spec.tp_prices[0]),
            ("tp1", self.spec.tp_prices[1]),
            ("tp2", self.spec.tp_prices[2]),
            ("sl", Some(self.spec.sl_price)),
            ("be", self.spec.be_price),
        ];
        for (name, level) in hits {
            if level.is_some_and(|px| crossed(self.spec.side_long, price, px, name)) {
                if !self.hit_events.iter().any(|e| e.threshold == name) {
                    self.hit_events.push(HitEvent {
                        threshold: name,
                        ts_ms,
                    });
                }
            }
        }
    }

    pub fn complete(&self, window_ms: u64) -> ShadowWindowResult {
        let cutoff = self.start_ms.saturating_add(window_ms);
        let hit = |name: &str| {
            self.hit_events
                .iter()
                .find(|e| e.threshold == name && e.ts_ms <= cutoff)
                .map(|e| e.ts_ms)
        };
        let first_sl = hit("sl");
        let first_tp0 = hit("tp0");
        let first_tp1 = hit("tp1");
        let first_tp2 = hit("tp2");
        let class =
            classify_shadow_result(self.seen_market, first_sl, first_tp0, first_tp1, first_tp2);
        ShadowWindowResult {
            window_ms,
            max_favorable_pct: self.max_favorable_pct,
            max_adverse_pct: self.max_adverse_pct,
            would_tp0_hit: first_tp0.is_some(),
            would_tp1_hit: first_tp1.is_some(),
            would_tp2_hit: first_tp2.is_some(),
            would_sl_hit: first_sl.is_some(),
            would_be_hit: hit("be").is_some(),
            classification: Some(class),
        }
    }

    pub fn is_complete(&self, now_ms: u64) -> bool {
        now_ms >= self.deadline_ms
    }
}

#[inline]
fn crossed(long: bool, price: f64, level: f64, name: &str) -> bool {
    if level <= 0.0 || !level.is_finite() {
        return false;
    }
    match name {
        "tp0" | "tp1" | "tp2" => {
            if long {
                price >= level
            } else {
                price <= level
            }
        }
        "sl" | "be" => {
            if long {
                price <= level
            } else {
                price >= level
            }
        }
        _ => false,
    }
}

pub fn classify_shadow_result(
    has_data: bool,
    sl_hit_ts: Option<u64>,
    tp0_hit_ts: Option<u64>,
    tp1_hit_ts: Option<u64>,
    tp2_hit_ts: Option<u64>,
) -> InterventionClassification {
    if !has_data {
        return InterventionClassification::Inconclusive;
    }
    let first_tp0 = tp0_hit_ts.unwrap_or(u64::MAX);
    let first_winner = tp1_hit_ts.or(tp2_hit_ts).unwrap_or(u64::MAX);
    let first_sl = sl_hit_ts.unwrap_or(u64::MAX);
    if first_sl != u64::MAX && first_sl < first_tp0 {
        return InterventionClassification::SavedLoss;
    }
    if first_winner != u64::MAX && first_winner < first_sl {
        return InterventionClassification::CutWinner;
    }
    InterventionClassification::Neutral
}

#[derive(Default)]
pub struct EmergencyTruncationSummaryAgg {
    emergency_exits_total: AtomicU64,
    toxic_exits_total: AtomicU64,
    blocked_entries_total: AtomicU64,
    exits_saved_loss_count: AtomicU64,
    exits_cut_winner_count: AtomicU64,
    exits_neutral_count: AtomicU64,
    blocked_entries_would_tp0: AtomicU64,
    blocked_entries_would_tp1: AtomicU64,
    blocked_entries_would_tp2: AtomicU64,
    blocked_entries_would_sl: AtomicU64,
    post_exit_mfe_60s_micro_sum: AtomicI64,
    post_exit_mae_60s_micro_sum: AtomicI64,
    post_exit_60s_count: AtomicU64,
    blocked_entry_mfe_60s_micro_sum: AtomicI64,
    blocked_entry_mae_60s_micro_sum: AtomicI64,
    blocked_entry_60s_count: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct EmergencyTruncationSummarySnap {
    pub emergency_exits_total: u64,
    pub toxic_exits_total: u64,
    pub blocked_entries_total: u64,
    pub exits_saved_loss_count: u64,
    pub exits_cut_winner_count: u64,
    pub exits_neutral_count: u64,
    pub blocked_entries_would_tp0: u64,
    pub blocked_entries_would_tp1: u64,
    pub blocked_entries_would_tp2: u64,
    pub blocked_entries_would_sl: u64,
    pub avg_post_exit_mfe_60s: f64,
    pub avg_post_exit_mae_60s: f64,
    pub avg_blocked_entry_mfe_60s: f64,
    pub avg_blocked_entry_mae_60s: f64,
}

impl EmergencyTruncationSummaryAgg {
    pub fn record_exit_started(&self, reason: &str) {
        self.emergency_exits_total.fetch_add(1, Ordering::Relaxed);
        if reason.contains("TOXIC") {
            self.toxic_exits_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_blocked_entry_started(&self) {
        self.blocked_entries_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_exit_result(&self, result_60s: &ShadowWindowResult) {
        match result_60s
            .classification
            .unwrap_or(InterventionClassification::Inconclusive)
        {
            InterventionClassification::SavedLoss => {
                self.exits_saved_loss_count.fetch_add(1, Ordering::Relaxed);
            }
            InterventionClassification::CutWinner => {
                self.exits_cut_winner_count.fetch_add(1, Ordering::Relaxed);
            }
            InterventionClassification::Neutral => {
                self.exits_neutral_count.fetch_add(1, Ordering::Relaxed);
            }
            InterventionClassification::Inconclusive => {}
        }
        add_micro(
            &self.post_exit_mfe_60s_micro_sum,
            result_60s.max_favorable_pct,
        );
        add_micro(
            &self.post_exit_mae_60s_micro_sum,
            result_60s.max_adverse_pct,
        );
        self.post_exit_60s_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_blocked_entry_result(&self, result_60s: &ShadowWindowResult) {
        if result_60s.would_tp0_hit {
            self.blocked_entries_would_tp0
                .fetch_add(1, Ordering::Relaxed);
        }
        if result_60s.would_tp1_hit {
            self.blocked_entries_would_tp1
                .fetch_add(1, Ordering::Relaxed);
        }
        if result_60s.would_tp2_hit {
            self.blocked_entries_would_tp2
                .fetch_add(1, Ordering::Relaxed);
        }
        if result_60s.would_sl_hit {
            self.blocked_entries_would_sl
                .fetch_add(1, Ordering::Relaxed);
        }
        add_micro(
            &self.blocked_entry_mfe_60s_micro_sum,
            result_60s.max_favorable_pct,
        );
        add_micro(
            &self.blocked_entry_mae_60s_micro_sum,
            result_60s.max_adverse_pct,
        );
        self.blocked_entry_60s_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn take_snapshot(&self) -> EmergencyTruncationSummarySnap {
        let post_n = self.post_exit_60s_count.swap(0, Ordering::Relaxed);
        let block_n = self.blocked_entry_60s_count.swap(0, Ordering::Relaxed);
        EmergencyTruncationSummarySnap {
            emergency_exits_total: self.emergency_exits_total.swap(0, Ordering::Relaxed),
            toxic_exits_total: self.toxic_exits_total.swap(0, Ordering::Relaxed),
            blocked_entries_total: self.blocked_entries_total.swap(0, Ordering::Relaxed),
            exits_saved_loss_count: self.exits_saved_loss_count.swap(0, Ordering::Relaxed),
            exits_cut_winner_count: self.exits_cut_winner_count.swap(0, Ordering::Relaxed),
            exits_neutral_count: self.exits_neutral_count.swap(0, Ordering::Relaxed),
            blocked_entries_would_tp0: self.blocked_entries_would_tp0.swap(0, Ordering::Relaxed),
            blocked_entries_would_tp1: self.blocked_entries_would_tp1.swap(0, Ordering::Relaxed),
            blocked_entries_would_tp2: self.blocked_entries_would_tp2.swap(0, Ordering::Relaxed),
            blocked_entries_would_sl: self.blocked_entries_would_sl.swap(0, Ordering::Relaxed),
            avg_post_exit_mfe_60s: avg_micro(
                self.post_exit_mfe_60s_micro_sum.swap(0, Ordering::Relaxed),
                post_n,
            ),
            avg_post_exit_mae_60s: avg_micro(
                self.post_exit_mae_60s_micro_sum.swap(0, Ordering::Relaxed),
                post_n,
            ),
            avg_blocked_entry_mfe_60s: avg_micro(
                self.blocked_entry_mfe_60s_micro_sum
                    .swap(0, Ordering::Relaxed),
                block_n,
            ),
            avg_blocked_entry_mae_60s: avg_micro(
                self.blocked_entry_mae_60s_micro_sum
                    .swap(0, Ordering::Relaxed),
                block_n,
            ),
        }
    }

    pub fn format_5m_line(s: &EmergencyTruncationSummarySnap) -> String {
        format!(
            "[MOMENTUM_V2_EMERGENCY_TRUNCATION_SUMMARY] 5m: emergency_exits_total={} toxic_exits_total={} blocked_entries_total={} exits_saved_loss_count={} exits_cut_winner_count={} exits_neutral_count={} blocked_entries_would_tp0={} blocked_entries_would_tp1={} blocked_entries_would_tp2={} blocked_entries_would_sl={} avg_post_exit_mfe_60s={:.6} avg_post_exit_mae_60s={:.6} avg_blocked_entry_mfe_60s={:.6} avg_blocked_entry_mae_60s={:.6}",
            s.emergency_exits_total,
            s.toxic_exits_total,
            s.blocked_entries_total,
            s.exits_saved_loss_count,
            s.exits_cut_winner_count,
            s.exits_neutral_count,
            s.blocked_entries_would_tp0,
            s.blocked_entries_would_tp1,
            s.blocked_entries_would_tp2,
            s.blocked_entries_would_sl,
            s.avg_post_exit_mfe_60s,
            s.avg_post_exit_mae_60s,
            s.avg_blocked_entry_mfe_60s,
            s.avg_blocked_entry_mae_60s,
        )
    }
}

#[inline]
fn add_micro(dst: &AtomicI64, v: f64) {
    if v.is_finite() {
        dst.fetch_add((v * 1_000_000.0).round() as i64, Ordering::Relaxed);
    }
}

#[inline]
fn avg_micro(sum: i64, n: u64) -> f64 {
    if n == 0 {
        0.0
    } else {
        sum as f64 / 1_000_000.0 / n as f64
    }
}

pub struct JsonlAuditWriter<T> {
    tx: flume::Sender<T>,
    dropped: AtomicU64,
}

impl<T> JsonlAuditWriter<T>
where
    T: Serialize + Send + 'static,
{
    pub fn new(path: impl AsRef<Path>, thread_name: &'static str) -> Self {
        let path_buf = path.as_ref().to_path_buf();
        let (tx, rx) = flume::bounded::<T>(QUEUE_CAP);
        if let Err(e) = std::thread::Builder::new()
            .name(thread_name.to_string())
            .spawn(move || jsonl_writer_loop(rx, path_buf))
        {
            tracing::error!(
                target: "audit",
                "[EMERGENCY_TRUNCATION_WORKER_START_FAILED] thread_name={} err={}",
                thread_name,
                e
            );
        }
        Self {
            tx,
            dropped: AtomicU64::new(0),
        }
    }

    pub fn append(&self, record: T) {
        match self.tx.try_send(record) {
            Ok(()) => {}
            Err(e) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_TRYSEND_FAILED] channel=emergency_truncation event=record action=drop_audit_event err={}",
                    e
                );
            }
        }
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

fn jsonl_writer_loop<T>(rx: flume::Receiver<T>, path: std::path::PathBuf)
where
    T: Serialize,
{
    let mut file = match OpenOptions::new().append(true).create(true).open(&path) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!(
                target: "audit",
                "[EMERGENCY_TRUNCATION_IO_ERROR] op=open path={} err={}",
                path.display(),
                e
            );
            return;
        }
    };
    let mut count = 0u64;
    while let Ok(record) = rx.recv() {
        let line = match serde_json::to_string(&record) {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_SERIALIZE_FAILED] err={}",
                    e
                );
                continue;
            }
        };
        if let Err(e) = writeln!(file, "{}", line) {
            tracing::error!(
                target: "audit",
                "[EMERGENCY_TRUNCATION_IO_ERROR] op=writeln err={}",
                e
            );
            continue;
        }
        count = count.wrapping_add(1);
        if count % 10 == 0 {
            if let Err(e) = file.sync_all() {
                tracing::error!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_IO_ERROR] op=sync_all err={}",
                    e
                );
            }
        }
    }
}

pub struct EmergencyTruncationAuditor {
    regime: JsonlAuditWriter<EmergencyRegimeAuditRecord>,
    exit: JsonlAuditWriter<ExitInterventionAuditRecord>,
    blocked: JsonlAuditWriter<BlockedEntryAuditRecord>,
    pub summary: Arc<EmergencyTruncationSummaryAgg>,
    exit_shadows: Mutex<Vec<(ExitInterventionAuditRecord, ShadowTracker)>>,
    blocked_shadows: Mutex<Vec<(BlockedEntryAuditRecord, ShadowTracker)>>,
}

impl EmergencyTruncationAuditor {
    pub fn new(log_dir: impl AsRef<Path>) -> Self {
        let dir = log_dir.as_ref();
        let _ = std::fs::create_dir_all(dir);
        Self {
            regime: JsonlAuditWriter::new(
                dir.join("emergency_regime_audit.jsonl"),
                "emergency_regime_audit_writer",
            ),
            exit: JsonlAuditWriter::new(
                dir.join("exit_intervention_audit.jsonl"),
                "exit_intervention_audit_writer",
            ),
            blocked: JsonlAuditWriter::new(
                dir.join("blocked_entry_audit.jsonl"),
                "blocked_entry_audit_writer",
            ),
            summary: Arc::new(EmergencyTruncationSummaryAgg::default()),
            exit_shadows: Mutex::new(Vec::new()),
            blocked_shadows: Mutex::new(Vec::new()),
        }
    }

    pub fn append_regime(&self, rec: EmergencyRegimeAuditRecord) {
        tracing::info!(
            target: "strategy",
            "[EMERGENCY_REGIME_AUDIT] ts_ms={} cause={} affected_symbols={} duration_ms={} release_reason={} risk_gate_before={} risk_gate_after={} entries_blocked_during_lock={}",
            rec.ts_ms,
            rec.cause,
            rec.affected_symbols.join(","),
            rec.duration_ms,
            rec.release_reason,
            rec.risk_gate_before,
            rec.risk_gate_after,
            rec.entries_blocked_during_lock,
        );
        self.regime.append(rec);
    }

    pub fn start_exit_shadow(&self, rec: ExitInterventionAuditRecord, tracker: ShadowTracker) {
        self.summary.record_exit_started(&rec.exit_reason);
        tracing::info!(
            target: "strategy",
            "[MOMENTUM_V2_EXIT_INTERVENTION_AUDIT] symbol={} side={} exit_reason={} entry_price={:.8} exit_price={:.8} tp0={} tp1={} tp2={} mfe_before={:.6} mae_before={:.6} age_ms={} emergency_cause={} vpin={:.6} zscore={:.3} obi={:.6} spread_pct={:.6} bbo_decay={}",
            rec.symbol,
            rec.side,
            rec.exit_reason,
            rec.entry_price,
            rec.exit_price,
            rec.tp0_hit,
            rec.tp1_hit,
            rec.tp2_hit,
            rec.mfe_before_exit_pct,
            rec.mae_before_exit_pct,
            rec.position_age_ms,
            rec.emergency_cause_active,
            rec.vpin,
            rec.vpin_zscore,
            rec.obi,
            rec.spread_pct,
            rec.bbo_decay,
        );
        self.exit.append(rec.clone());
        match self.exit_shadows.lock() {
            Ok(mut g) => {
                g.push((rec, tracker));
            }
            Err(_) => {
                tracing::warn!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_MUTEX_POISONED] component=exit_shadows action=skip_shadow_register function=start_exit_shadow reason=mutex_poisoned"
                );
            }
        }
    }

    pub fn start_blocked_entry_shadow(&self, rec: BlockedEntryAuditRecord, tracker: ShadowTracker) {
        self.summary.record_blocked_entry_started();
        tracing::info!(
            target: "strategy",
            "[MOMENTUM_V2_BLOCKED_ENTRY_AUDIT] symbol={} side={} setup_time_ms={} entry_candidate_price={:.8} block_cause={}",
            rec.symbol,
            rec.side,
            rec.setup_time_ms,
            rec.entry_candidate_price,
            rec.block_cause,
        );
        self.blocked.append(rec.clone());
        match self.blocked_shadows.lock() {
            Ok(mut g) => {
                g.push((rec, tracker));
            }
            Err(_) => {
                tracing::warn!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_MUTEX_POISONED] component=blocked_shadows action=skip_shadow_register function=start_blocked_entry_shadow reason=mutex_poisoned"
                );
            }
        }
    }

    pub fn update_market(&self, symbol: &str, ts_ms: u64, price: f64) {
        self.update_exit_shadows(symbol, ts_ms, price);
        self.update_blocked_shadows(symbol, ts_ms, price);
    }

    fn update_exit_shadows(&self, symbol: &str, ts_ms: u64, price: f64) {
        let mut g = match self.exit_shadows.lock() {
            Ok(g) => g,
            Err(_) => {
                tracing::warn!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_MUTEX_POISONED] component=exit_shadows action=skip_tick_updates function=update_exit_shadows reason=mutex_poisoned"
                );
                return;
            }
        };
        let mut i = 0;
        while i < g.len() {
            if g[i].1.symbol() == symbol {
                g[i].1.update(ts_ms, price);
            }
            if g[i].1.is_complete(ts_ms) {
                let (base, tr) = g.swap_remove(i);
                for w in SHADOW_WINDOWS_MS {
                    let mut out = base.clone();
                    let res = tr.complete(w);
                    out.shadow_result = Some(res);
                    if w == 60_000 {
                        self.summary.record_exit_result(&res);
                    }
                    tracing::info!(
                        target: "strategy",
                        "[MOMENTUM_V2_EXIT_SHADOW_RESULT] symbol={} side={} exit_reason={} window_ms={} mfe={:.6} mae={:.6} tp0={} tp1={} tp2={} sl={} be={} classification={}",
                        out.symbol,
                        out.side,
                        out.exit_reason,
                        w,
                        res.max_favorable_pct,
                        res.max_adverse_pct,
                        res.would_tp0_hit,
                        res.would_tp1_hit,
                        res.would_tp2_hit,
                        res.would_sl_hit,
                        res.would_be_hit,
                        res.classification.unwrap_or(InterventionClassification::Inconclusive).as_str(),
                    );
                    self.exit.append(out);
                }
            } else {
                i += 1;
            }
        }
    }

    fn update_blocked_shadows(&self, symbol: &str, ts_ms: u64, price: f64) {
        let mut g = match self.blocked_shadows.lock() {
            Ok(g) => g,
            Err(_) => {
                tracing::warn!(
                    target: "audit",
                    "[EMERGENCY_TRUNCATION_MUTEX_POISONED] component=blocked_shadows action=skip_tick_updates function=update_blocked_shadows reason=mutex_poisoned"
                );
                return;
            }
        };
        let mut i = 0;
        while i < g.len() {
            if g[i].1.symbol() == symbol {
                g[i].1.update(ts_ms, price);
            }
            if g[i].1.is_complete(ts_ms) {
                let (base, tr) = g.swap_remove(i);
                for w in SHADOW_WINDOWS_MS {
                    let mut out = base.clone();
                    let res = tr.complete(w);
                    out.shadow_result = Some(res);
                    if w == 60_000 {
                        self.summary.record_blocked_entry_result(&res);
                    }
                    tracing::info!(
                        target: "strategy",
                        "[MOMENTUM_V2_BLOCKED_ENTRY_SHADOW_RESULT] symbol={} side={} block_cause={} window_ms={} mfe={:.6} mae={:.6} tp0={} tp1={} tp2={} sl={} classification={}",
                        out.symbol,
                        out.side,
                        out.block_cause,
                        w,
                        res.max_favorable_pct,
                        res.max_adverse_pct,
                        res.would_tp0_hit,
                        res.would_tp1_hit,
                        res.would_tp2_hit,
                        res.would_sl_hit,
                        res.classification.unwrap_or(InterventionClassification::Inconclusive).as_str(),
                    );
                    self.blocked.append(out);
                }
            } else {
                i += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::de::DeserializeOwned;

    fn roundtrip_json<T>(value: &T) -> T
    where
        T: Serialize + DeserializeOwned,
    {
        let json = serde_json::to_string(value).unwrap();
        serde_json::from_str(&json).unwrap()
    }

    fn spec() -> ShadowSpec {
        ShadowSpec {
            symbol: "BTC/USDT:USDT".into(),
            side_long: true,
            entry_price: 100.0,
            start_price: 100.0,
            sl_price: 99.0,
            be_price: Some(100.0),
            tp_prices: [Some(101.0), Some(102.0), Some(103.0)],
        }
    }

    #[test]
    fn classification_saved_loss() {
        assert_eq!(
            classify_shadow_result(true, Some(1), Some(2), None, None),
            InterventionClassification::SavedLoss
        );
    }

    #[test]
    fn classification_cut_winner() {
        assert_eq!(
            classify_shadow_result(true, Some(5), Some(2), Some(3), None),
            InterventionClassification::CutWinner
        );
    }

    #[test]
    fn classification_neutral_and_missing() {
        assert_eq!(
            classify_shadow_result(true, None, None, None, None),
            InterventionClassification::Neutral
        );
        assert_eq!(
            classify_shadow_result(false, None, None, None, None),
            InterventionClassification::Inconclusive
        );
    }

    #[test]
    fn shadow_tracker_windows() {
        let mut tr = ShadowTracker::new(spec(), 1_000);
        tr.update(11_000, 101.5);
        tr.update(31_000, 102.5);
        tr.update(61_000, 98.5);
        assert!(tr.complete(10_000).would_tp0_hit);
        assert!(!tr.complete(10_000).would_tp1_hit);
        assert!(tr.complete(30_000).would_tp1_hit);
        assert!(tr.complete(60_000).would_sl_hit);
        assert!(tr.complete(300_000).would_sl_hit);
    }

    #[test]
    fn jsonl_records_are_roundtrip_safe() {
        let rec = EmergencyRegimeAuditRecord {
            ts_ms: 1,
            cause: "VPIN".into(),
            affected_symbols: vec!["BTC".into()],
            duration_ms: 10,
            release_reason: "vpin_cooldown".into(),
            risk_gate_before: false,
            risk_gate_after: true,
            entries_blocked_during_lock: 2,
        };
        let back: EmergencyRegimeAuditRecord = roundtrip_json(&rec);
        assert_eq!(back.cause, "VPIN");
        let legacy = r#"{"ts_ms":1,"cause":"VPIN","duration_ms":1,"release_reason":"x","risk_gate_before":false,"risk_gate_after":true,"entries_blocked_during_lock":0}"#;
        let back: EmergencyRegimeAuditRecord = serde_json::from_str(legacy).unwrap();
        assert!(back.affected_symbols.is_empty());
    }

    #[test]
    fn summary_aggregation_resets() {
        let agg = EmergencyTruncationSummaryAgg::default();
        agg.record_exit_started("TOXIC_FLOW");
        let res = ShadowWindowResult {
            window_ms: 60_000,
            max_favorable_pct: 1.0,
            max_adverse_pct: 0.5,
            classification: Some(InterventionClassification::CutWinner),
            ..Default::default()
        };
        agg.record_exit_result(&res);
        let s = agg.take_snapshot();
        assert_eq!(s.emergency_exits_total, 1);
        assert_eq!(s.toxic_exits_total, 1);
        assert_eq!(s.exits_cut_winner_count, 1);
        let s2 = agg.take_snapshot();
        assert_eq!(s2.emergency_exits_total, 0);
    }
}
