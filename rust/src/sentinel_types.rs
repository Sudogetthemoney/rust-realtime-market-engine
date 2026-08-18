//! Sentinel 3.0: общие типы событий и команд между IO / Strategy / Gateway тредами.
use arrayvec::{ArrayString, ArrayVec};

// P5 / P5.3 Zero-Alloc: фиксированный символ (CCXT linear) и до 50 уровней стакана (orderbook.50).
pub const MAX_SYMBOL_LEN: usize = 24;
pub const MAX_BOOK_DEPTH: usize = 50;
/// Сторона в legacy `MarketEvent::Liquidation` / подпись в логах (Buy/Sell).
pub const MAX_LIQ_SIDE_LEN: usize = 8;

/// Должен совпадать по памяти с `(f64, f64)` для zero-copy `price_levels_as_pairs`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct PriceLevel {
    pub price: f64,
    pub size: f64,
}

/// Представление `&[PriceLevel]` как `&[(f64, f64)]` без копирования уровней.
#[inline]
pub fn price_levels_as_pairs(levels: &[PriceLevel]) -> &[(f64, f64)] {
    debug_assert_eq!(
        std::mem::size_of::<PriceLevel>(),
        std::mem::size_of::<(f64, f64)>()
    );
    debug_assert_eq!(
        std::mem::align_of::<PriceLevel>(),
        std::mem::align_of::<(f64, f64)>()
    );
    unsafe { std::slice::from_raw_parts(levels.as_ptr().cast::<(f64, f64)>(), levels.len()) }
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub enum TradeSide {
    Buy,
    Sell,
}

impl Default for TradeSide {
    fn default() -> Self {
        Self::Buy
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum MarketDataV2 {
    OrderBook {
        bids: ArrayVec<PriceLevel, MAX_BOOK_DEPTH>,
        asks: ArrayVec<PriceLevel, MAX_BOOK_DEPTH>,
        is_snapshot: bool,
        /// Bybit `data.u` (update id), если есть в JSON.
        update_id: Option<u64>,
        /// Bybit `data.seq` (cross sequence), если есть в JSON.
        cross_seq: Option<u64>,
    },
    Trade {
        price: f64,
        size: f64,
        side: TradeSide,
    },
    Ticker {
        bid: f64,
        ask: f64,
        last: f64,
    },
    Liquidation {
        side: TradeSide,
        size_usd: f64,
    },
}

impl Default for MarketDataV2 {
    fn default() -> Self {
        Self::Trade {
            price: 0.0,
            size: 0.0,
            side: TradeSide::Buy,
        }
    }
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct MarketEventEnvelopeV2 {
    pub symbol: ArrayString<MAX_SYMBOL_LEN>,
    pub ts_exchange: u64,
    pub ts_local: u64,
    pub data: MarketDataV2,
}

impl MarketEventEnvelopeV2 {
    /// Сброс перед возвратом в пул ([`crate::infrastructure::object_pool::PooledEvent`] / P5.3).
    #[inline]
    pub fn reset_for_pool(&mut self) {
        self.symbol.clear();
        self.ts_exchange = 0;
        self.ts_local = 0;
        self.data = MarketDataV2::default();
    }
}

/// События с маркета (legacy-path, тесты, adapters). **Горячий путь продакшена:** [`MarketEventEnvelopeV2`] + пул.
/// Все поля — stack (`ArrayString` / `ArrayVec`), без heap.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum MarketEvent {
    OrderBookDelta {
        symbol: ArrayString<MAX_SYMBOL_LEN>,
        bids: ArrayVec<PriceLevel, MAX_BOOK_DEPTH>,
        asks: ArrayVec<PriceLevel, MAX_BOOK_DEPTH>,
        ts_ms: u64,
        /// true = snapshot (full replace), false = delta.
        is_snapshot: bool,
        update_id: Option<u64>,
        cross_seq: Option<u64>,
    },
    Trade {
        symbol: ArrayString<MAX_SYMBOL_LEN>,
        price: f64,
        size: f64,
        is_buy: bool,
        ts_ms: u64,
    },
    Ticker {
        symbol: ArrayString<MAX_SYMBOL_LEN>,
        bid: f64,
        ask: f64,
        last: f64,
        ts_ms: u64,
    },
    Liquidation {
        symbol: ArrayString<MAX_SYMBOL_LEN>,
        side: ArrayString<MAX_LIQ_SIDE_LEN>,
        size_usd: f64,
        ts_ms: u64,
    },
}

impl MarketEvent {
    /// Символ инструмента (для роутинга по шардам в 4.1).
    pub fn symbol(&self) -> &str {
        match self {
            MarketEvent::OrderBookDelta { symbol, .. } => symbol.as_str(),
            MarketEvent::Trade { symbol, .. } => symbol.as_str(),
            MarketEvent::Ticker { symbol, .. } => symbol.as_str(),
            MarketEvent::Liquidation { symbol, .. } => symbol.as_str(),
        }
    }

    /// Stack-only конструкторы (возврат `Err` при превышении лимитов длины / глубины).
    pub fn try_orderbook_delta(
        symbol: &str,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        ts_ms: u64,
        is_snapshot: bool,
        update_id: Option<u64>,
        cross_seq: Option<u64>,
    ) -> Result<Self, ()> {
        let mut symbol_s = ArrayString::<MAX_SYMBOL_LEN>::new();
        symbol_s.try_push_str(symbol).map_err(|_| ())?;
        let mut bids_v = ArrayVec::<PriceLevel, MAX_BOOK_DEPTH>::new();
        for &(p, s) in bids.iter().take(MAX_BOOK_DEPTH) {
            bids_v
                .try_push(PriceLevel { price: p, size: s })
                .map_err(|_| ())?;
        }
        let mut asks_v = ArrayVec::<PriceLevel, MAX_BOOK_DEPTH>::new();
        for &(p, s) in asks.iter().take(MAX_BOOK_DEPTH) {
            asks_v
                .try_push(PriceLevel { price: p, size: s })
                .map_err(|_| ())?;
        }
        Ok(MarketEvent::OrderBookDelta {
            symbol: symbol_s,
            bids: bids_v,
            asks: asks_v,
            ts_ms,
            is_snapshot,
            update_id,
            cross_seq,
        })
    }

    pub fn try_trade(
        symbol: &str,
        price: f64,
        size: f64,
        is_buy: bool,
        ts_ms: u64,
    ) -> Result<Self, ()> {
        let mut symbol_s = ArrayString::<MAX_SYMBOL_LEN>::new();
        symbol_s.try_push_str(symbol).map_err(|_| ())?;
        Ok(MarketEvent::Trade {
            symbol: symbol_s,
            price,
            size,
            is_buy,
            ts_ms,
        })
    }

    pub fn try_ticker(symbol: &str, bid: f64, ask: f64, last: f64, ts_ms: u64) -> Result<Self, ()> {
        let mut symbol_s = ArrayString::<MAX_SYMBOL_LEN>::new();
        symbol_s.try_push_str(symbol).map_err(|_| ())?;
        Ok(MarketEvent::Ticker {
            symbol: symbol_s,
            bid,
            ask,
            last,
            ts_ms,
        })
    }

    pub fn try_liquidation(
        symbol: &str,
        side: &str,
        size_usd: f64,
        ts_ms: u64,
    ) -> Result<Self, ()> {
        let mut symbol_s = ArrayString::<MAX_SYMBOL_LEN>::new();
        symbol_s.try_push_str(symbol).map_err(|_| ())?;
        let mut side_s = ArrayString::<MAX_LIQ_SIDE_LEN>::new();
        side_s.try_push_str(side).map_err(|_| ())?;
        Ok(MarketEvent::Liquidation {
            symbol: symbol_s,
            side: side_s,
            size_usd,
            ts_ms,
        })
    }
}

/// Метрики потока для шардов стратегии: давление стакана (OFI) и токсичность (VPIN).
/// Заполняется в Strategy при каждом OrderBookDelta (OFI) и Trade (VPIN); блок входа при vpin > threshold.
#[derive(Clone, Debug, Default)]
pub struct TickData {
    /// Сглаженное OFI (EMA) — изменение объёмов на best bid/ask между тиками.
    pub ofi_smoothed: f64,
    /// Сырое OFI (последний тик).
    pub ofi_raw: f64,
    /// VPIN (Volume-Positive Informed Trading) в скользящем окне (тики/время/бакеты объёма).
    pub vpin: f64,
    /// Время последнего обновления (мс биржи).
    pub ts_ms: u64,
}

/// Обёртка события с локальной меткой времени приёма (5.0a Data Freshness Guard).
/// В IO присваивается ts_recv_local_ms при отправке в канал; Strategy проверяет возраст до обработки.
#[derive(Clone, Debug)]
pub struct MarketEventEnvelope {
    pub event: MarketEvent,
    /// Время приёма события в процесс (мс, wall-clock). Заполняется в IO при send.
    pub ts_recv_local_ms: u64,
}

impl MarketEventEnvelope {
    #[inline]
    pub fn new(event: MarketEvent, ts_recv_local_ms: u64) -> Self {
        Self {
            event,
            ts_recv_local_ms,
        }
    }

    #[inline]
    pub fn symbol(&self) -> &str {
        self.event.symbol()
    }
}

/// Уровень TP для команд (цена и доля позиции).
#[derive(Clone, Copy, Debug, Default)]
pub struct TpLevelSpec {
    pub price: f64,
    pub close_pct: f64,
}

// ─── P6: zero-alloc IPC (OrderCommand / GatewayResult) ─────────────────────

/// UUID / Bybit `orderId` — как правило ≤36 символов.
pub const MAX_ORDER_ID_LEN: usize = 36;
/// Имя стратегии (ABSORPTION, VACUUM, `MOMENTUM_V3_LIMIT_PULLBACK`, …).
pub const MAX_STRATEGY_NAME_LEN: usize = 40;
/// Количество ступеней TP-лесенки в команде (и коэффициентов R / close_pct).
pub const MAX_TP_RUNGS: usize = 10;
/// Причина `CloseMarket` / `NotifyExitRequest.reason`.
pub const MAX_CLOSE_REASON_LEN: usize = 64;
/// Текст ошибки от Gateway → Strategy (в т.ч. обрезанный `format!` с биржи).
pub const MAX_GATEWAY_REASON_LEN: usize = 192;
/// P0-1: Bybit `orderLinkId` (алфавитно-цифровой идемпотентный ключ create-ордера).
pub const MAX_ORDER_LINK_ID_LEN: usize = 48;
/// Короткая причина `Skipped`.
pub const MAX_SKIP_REASON_LEN: usize = 48;
/// Причина выхода в `PositionClosed` (TP0, SL, …).
pub const MAX_EXIT_REASON_LEN: usize = 48;

pub type SymbolBuf = ArrayString<MAX_SYMBOL_LEN>;
pub type OrderIdBuf = ArrayString<MAX_ORDER_ID_LEN>;
pub type StrategyNameBuf = ArrayString<MAX_STRATEGY_NAME_LEN>;
pub type CloseReasonBuf = ArrayString<MAX_CLOSE_REASON_LEN>;
pub type GatewayReasonBuf = ArrayString<MAX_GATEWAY_REASON_LEN>;
pub type SkipReasonBuf = ArrayString<MAX_SKIP_REASON_LEN>;
pub type ExitReasonBuf = ArrayString<MAX_EXIT_REASON_LEN>;
pub type OrderLinkIdBuf = ArrayString<MAX_ORDER_LINK_ID_LEN>;
/// P1-4: `execId` из private WS execution (Bybit).
pub const MAX_EXEC_ID_LEN: usize = 48;
pub type ExecIdBuf = ArrayString<MAX_EXEC_ID_LEN>;

/// P1-4: событие исполнения лимитного ордера с private WS → ускоренное подтверждение Maker fill в Gateway.
#[derive(Debug, Clone)]
pub struct MakerFillEvent {
    pub symbol: SymbolBuf,
    pub order_id: OrderIdBuf,
    pub order_link_id: Option<OrderLinkIdBuf>,
    pub fill_price: f64,
    pub fill_qty: f64,
    pub cum_qty: f64,
    pub exec_id: ExecIdBuf,
    pub ts_ms: u64,
}

pub type TpRatiosBuf = ArrayVec<f64, MAX_TP_RUNGS>;
pub type TpClosePctsBuf = ArrayVec<f64, MAX_TP_RUNGS>;
pub type TpLevelsCmdBuf = ArrayVec<TpLevelSpec, MAX_TP_RUNGS>;

#[inline]
fn push_str_trunc<const N: usize>(out: &mut ArrayString<N>, s: &str) {
    out.clear();
    if out.try_push_str(s).is_err() {
        let mut end = N;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        let _ = out.try_push_str(&s[..end]);
    }
}

/// Копирует `s` в stack-строку с усечением по UTF-8 границам.
#[inline]
pub fn copy_str_stack<const N: usize>(s: &str) -> ArrayString<N> {
    let mut out = ArrayString::new();
    push_str_trunc(&mut out, s);
    out
}

#[inline]
pub fn symbol_buf(s: &str) -> SymbolBuf {
    copy_str_stack(s)
}

#[inline]
pub fn order_id_buf(s: &str) -> OrderIdBuf {
    copy_str_stack(s)
}

#[inline]
pub fn strategy_name_buf(s: &str) -> StrategyNameBuf {
    copy_str_stack(s)
}

#[inline]
pub fn close_reason_buf(s: &str) -> CloseReasonBuf {
    copy_str_stack(s)
}

#[inline]
pub fn gateway_reason_buf(s: &str) -> GatewayReasonBuf {
    copy_str_stack(s)
}

#[inline]
pub fn skip_reason_buf(s: &str) -> SkipReasonBuf {
    copy_str_stack(s)
}

#[inline]
pub fn exit_reason_buf(s: &str) -> ExitReasonBuf {
    copy_str_stack(s)
}

#[inline]
pub fn order_link_id_buf(s: &str) -> OrderLinkIdBuf {
    copy_str_stack(s)
}

/// Снимок позиции на момент `CloseMarket` → прокидывается в `PositionClosed` для JSONL, если `pending_exit_notify` потерян.
#[derive(Clone, Debug)]
pub struct CloseMarketExitAudit {
    pub entry_order_link_id: OrderLinkIdBuf,
    pub entry_ts_ms: u64,
    pub entry_obi: f64,
    pub entry_vpin: f64,
    pub tp0_hit: bool,
    pub tp1_hit: bool,
    pub tp2_hit: bool,
    pub contracts_opened_max: f64,
    pub sl_price_final: f64,
    /// Если не пусто — подменяет `exit_reason` в аудите / TG (напр. `BE_VIOLATION_EXIT` при TIME_EXIT + нарушении BE).
    pub audit_close_reason_override: CloseReasonBuf,
}

impl Default for CloseMarketExitAudit {
    fn default() -> Self {
        Self {
            entry_order_link_id: OrderLinkIdBuf::new(),
            entry_ts_ms: 0,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            tp0_hit: false,
            tp1_hit: false,
            tp2_hit: false,
            contracts_opened_max: 0.0,
            sl_price_final: 0.0,
            audit_close_reason_override: close_reason_buf(""),
        }
    }
}

/// P0-1: уникальный в пределах процесса `orderLinkId` (повторный retry с тем же id не создаёт второй ордер).
#[inline]
pub fn format_order_link_id(
    symbol: &str,
    direction_long: bool,
    ts_ms: u64,
    shard_id: usize,
    seq: u64,
) -> OrderLinkIdBuf {
    let compact: String = symbol
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(6)
        .collect();
    let compact = if compact.is_empty() {
        "x".to_string()
    } else {
        compact
    };
    let d = if direction_long { 'L' } else { 'S' };
    let raw = format!("sn{}{}{:x}{:x}{:x}", compact, d, shard_id, ts_ms, seq);
    let mut out = OrderLinkIdBuf::new();
    let end = raw.len().min(MAX_ORDER_LINK_ID_LEN);
    if let Some(slice) = raw.get(..end) {
        let _ = out.try_push_str(slice);
    }
    out
}

/// Синтетический id для закрытия: `"close_"` + reason (с усечением).
#[inline]
pub fn close_fill_order_id(reason: &str) -> OrderIdBuf {
    const PREF: &str = "close_";
    let mut id = OrderIdBuf::new();
    let _ = id.try_push_str(PREF);
    let cap = MAX_ORDER_ID_LEN;
    let used = id.len();
    let room = cap.saturating_sub(used);
    if room == 0 || reason.is_empty() {
        return id;
    }
    let mut end = reason.len().min(room);
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    let _ = id.try_push_str(&reason[..end]);
    id
}

#[inline]
pub fn tp_ratios_from_slice(src: &[f64]) -> TpRatiosBuf {
    let mut v = TpRatiosBuf::new();
    for &x in src.iter().take(MAX_TP_RUNGS) {
        let _ = v.try_push(x);
    }
    v
}

#[inline]
pub fn tp_close_pcts_from_slice(src: &[f64]) -> TpClosePctsBuf {
    let mut v = TpClosePctsBuf::new();
    for &x in src.iter().take(MAX_TP_RUNGS) {
        let _ = v.try_push(x);
    }
    v
}

#[inline]
pub fn tp_levels_from_specs<I>(iter: I) -> TpLevelsCmdBuf
where
    I: IntoIterator<Item = TpLevelSpec>,
{
    let mut v = TpLevelsCmdBuf::new();
    for t in iter.into_iter().take(MAX_TP_RUNGS) {
        let _ = v.try_push(t);
    }
    v
}

/// P7: контекст входа (OBI/VPIN/режим/сайзинг) для Telegram и аудита — только stack.
#[derive(Clone, Copy, Debug, Default)]
pub struct EntryContextCmd {
    pub obi: f64,
    pub vpin: f64,
    pub atr_pct: f64,
    pub spread_pct: f64,
    pub confidence_score: u8,
    pub regime: ArrayString<16>,
    pub fill_latency_ms: u64,
    pub sizing_method: ArrayString<16>,
    /// Снимок на момент сигнала: `ShadowLedger::available + pending` или иначе equity из wallet WS.
    pub equity_at_open: f64,
    pub open_positions_count: u8,
    /// `rolling_win_rate() * 100.0` для строки «WR: N%» в ENTRY.
    pub rolling_win_rate_pct: f64,
    /// MOMENTUM_V2 + включённый EV-фильтр: снимок `momentum_v2_ev_gate` для логов / Telegram P7.
    pub m2_ev_snapshot_valid: bool,
    /// `ev * 100` (доля цены, согласована с `d_sl`/`d_tp` в гейте).
    pub m2_ev_pct: f64,
    pub m2_p_real: f64,
    pub m2_p_base: f64,
    pub m2_z_penalty: f64,
    /// `sl_pct`, переданный в EV-гейт (проценты от mid, как в IOC).
    pub m2_d_sl_ev_pct: f64,
    /// TOXIC_FLOW v2: mid стакана в момент сигнала (до IOC).
    pub entry_mid_price: f64,
    /// TOXIC_FLOW v2: микропрайс в момент сигнала.
    pub entry_microprice: f64,
}

/// Команды на исполнение (Strategy Thread → Gateway Thread).
/// sent_at_ms — момент отправки (для latency kill-switch в Gateway).
/// **P6:** только stack (`ArrayString` / `ArrayVec`), без heap в вариантах.
#[derive(Clone, Debug)]
pub enum OrderCommand {
    OpenMarket {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts: f64,
        sl_pct: f64,
        sl_price: f64,
        tp_ratios: TpRatiosBuf,
        tp_close_pcts: TpClosePctsBuf,
        strategy_name: StrategyNameBuf,
        leverage: f64,
        /// P0-1: Bybit `orderLinkId` для market create (идемпотентность retry).
        order_link_id: OrderLinkIdBuf,
        sent_at_ms: u64,
        /// P7: контекст сигнала на момент отправки (fill latency в Gateway перезаписывается по `age_ms`).
        entry_context: EntryContextCmd,
    },
    /// Limit IOC: лимитный ордер с timeInForce=IOC для входа без taker-комиссии маркета.
    OpenLimitIOC {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts: f64,
        limit_price: f64,
        sl_pct: f64,
        tp_ratios: TpRatiosBuf,
        tp_close_pcts: TpClosePctsBuf,
        strategy_name: StrategyNameBuf,
        leverage: f64,
        signal_price: f64,
        /// P0-1: Bybit `orderLinkId` для IOC create.
        order_link_id: OrderLinkIdBuf,
        sent_at_ms: u64,
        /// Pre-calculated notional (contracts × price × ct_val) из Strategy — без await в Gateway.
        notional_usdt: Option<f64>,
        entry_context: EntryContextCmd,
    },
    OpenMaker {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts: f64,
        entry_price: f64,
        sl_price: f64,
        sl_pct: f64,
        tp_ratios: TpRatiosBuf,
        tp_close_pcts: TpClosePctsBuf,
        tp_levels: TpLevelsCmdBuf,
        strategy_name: StrategyNameBuf,
        leverage: f64,
        timeout_ms: u64,
        /// P0-1: Bybit `orderLinkId` для лимитного входа (Maker).
        order_link_id: OrderLinkIdBuf,
        sent_at_ms: u64,
        /// Pre-calculated notional (contracts × entry_price × ct_val) из Strategy — без await в Gateway.
        notional_usdt: Option<f64>,
        entry_context: EntryContextCmd,
    },
    /// MOMENTUM_V3_LIMIT_PULLBACK: post-only limit, TTL/runaway/spread cancel, optional requote (gateway).
    MomentumV3LimitPullback {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts: f64,
        limit_price: f64,
        sl_pct: f64,
        tp_ratios: TpRatiosBuf,
        tp_close_pcts: TpClosePctsBuf,
        strategy_name: StrategyNameBuf,
        leverage: f64,
        signal_price: f64,
        order_link_id: OrderLinkIdBuf,
        sent_at_ms: u64,
        notional_usdt: Option<f64>,
        entry_context: EntryContextCmd,
        ttl_ms: u64,
        cancel_runaway_bps: f64,
        cancel_spread_widen_bps: f64,
        baseline_spread_bps: f64,
        mid_at_place: f64,
        zone_low: f64,
        zone_high: f64,
        tick_size: f64,
        max_requotes: u8,
        requote_min_improvement_bps: f64,
        limit_price_mode_wire: u8,
        /// Anchor for signal→fill latency (`momentum_v2_entry_signal_ref_ms` domain).
        signal_ref_ms: u64,
        shadow_tp0_px: f64,
        shadow_sl_px: f64,
        entry_fee_bps_est: f64,
        /// Уровень пробоя / референс зоны (не цена лимита).
        breakout_ref_price: f64,
        /// V2-style IOC limit (`lim_ioc_mk`) для сравнения edge vs passive fill.
        ioc_reference_price: f64,
        zone_tolerance_bps: f64,
        zone_invalidation_bps: f64,
        /// Абсолютный deadline wall-ms: после этого — `stale_zone`.
        zone_signal_deadline_ms: u64,
        /// Экстремум отката (как в стратегии) для `PullbackEdge` при requote.
        pullback_extreme_px: f64,
        /// Stable V3 setup fingerprint (`symbol|side|breakout_ts|level|zone_low|zone_high`).
        v3_setup_id: String,
    },
    CloseMarket {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts: f64,
        entry_price: f64,
        reason: CloseReasonBuf,
        /// Стратегия входа (VACUUM / ABSORPTION / MOMENTUM_BREAKOUT / …) для PnL по стратегиям.
        strategy_name: StrategyNameBuf,
        /// P0-1: `orderLinkId` для market reduce-only close.
        order_link_id: OrderLinkIdBuf,
        sent_at_ms: u64,
        /// Входной `orderLinkId` и контекст позиции для `trades_exit.jsonl` при гонках с `pending_exit_notify`.
        exit_audit: CloseMarketExitAudit,
    },
    /// Снять все ордера по символу и обнулить trading-stop TP/SL (после residual dust give-up).
    SymbolTradingProtectionsCleanup {
        symbol: SymbolBuf,
        direction_long: bool,
        sent_at_ms: u64,
    },
    CancelOrder {
        symbol: SymbolBuf,
        order_id: OrderIdBuf,
        sent_at_ms: u64,
    },
    /// Перенос SL в безубыток после TP0: отменить текущий стоп, выставить новый на be_price.
    /// entry_price нужен для ensure_stop_loss_on_correct_side (SL ниже entry для long, выше для short).
    UpdateSl {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts_remaining: f64,
        entry_price: f64,
        new_sl_price: f64,
        sent_at_ms: u64,
        /// Отладка трейла: peak/якорь из Strategy (`calc_volatility_scaled_trailing_sl` / ticker `trail_anchor`). 0 = BE или не применимо.
        peak_price_debug: f64,
        /// TP0→BE для `MOMENTUM_V3_LIMIT_PULLBACK`: строгая отмена старых SL перед `set_trading_stop` и диагностика в gateway.
        v3_tp0_breakeven_diag: bool,
    },
    /// SmartLimitExit этап A: отменить только Limit reduceOnly (TP), SL на бирже не трогаем.
    SmartExitCancelTpLimits { symbol: SymbolBuf, sent_at_ms: u64 },
    /// Post-Only reduce-only на L1 (лонг → Sell @ ask, шорт → Buy @ bid).
    SmartExitChasePlace {
        symbol: SymbolBuf,
        direction_long: bool,
        contracts: f64,
        limit_price: f64,
        order_link_id: OrderLinkIdBuf,
        sent_at_ms: u64,
    },
    SmartExitChaseAmend {
        symbol: SymbolBuf,
        order_id: OrderIdBuf,
        new_price: f64,
        sent_at_ms: u64,
    },
}

/// Принудительное закрытие остатка: SL / time / toxic и т.п. (не TP0/1/2 как финальная причина).
#[inline]
pub fn is_hard_exit_reason(reason: &str) -> bool {
    matches!(
        reason,
        "STOP_LOSS"
            | "SL"
            | "sl"
            | "SL_BE"
            | "STOP"
            | "SL_HIT"
            | "MAX_LOSS"
            | "LIQUIDATION"
            | "BRAKE_GLASS"
            | "TOXIC_FLOW"
            | "TIME_EXIT"
            | "BE_VIOLATION_EXIT"
            | "STALE_EXIT"
            | "REGIME_CHANGE"
            | "SMART_EXIT"
            | "MAKER_EXIT"
            | "DUST"
            | "PREDICTIVE_OBI_FLIP"
            | "PREDICTIVE_OBI_INVALID"
            | "MOMENTUM_TIME_STOP"
            | "MOMENTUM_FAILURE"
            | "MOMENTUM_TRAIL"
            | "feed_stale_unprotected"
            | "EmergencyExit"
            | "emergency"
            | "closed_externally"
            | "SlippageGuard"
            | "slippage"
            | "ChoC"
    )
}

/// Флаги частичных TP к моменту закрытия (для контекста в TG CLOSE).
#[derive(Clone, Copy, Debug, Default)]
pub struct NotifyTpFlags {
    pub t0: bool,
    pub t1: bool,
    pub t2: bool,
}

/// Запрос на асинхронную отправку notify_exit (Strategy → Notification Worker). P5: расширенный контекст для Telegram.
#[derive(Clone, Debug)]
pub struct NotifyExitRequest {
    pub symbol: SymbolBuf,
    pub order_id: OrderIdBuf,
    pub direction_long: bool,
    pub entry_price: f64,
    pub fill_px: f64,
    /// True if `fill_px` was substituted (book mid or entry) because gateway `PositionClosed` had no fill price.
    pub exit_fill_estimated: bool,
    /// True when the request was produced by the synthetic reconciliation path
    /// (`close_already_flat`, startup-recovery ghost drop, exchange-already-flat cleanup).
    /// Used by `notification_worker` to suppress normal user-facing CLOSE TG when the
    /// exchange has no matching closed-PnL record — see [SYNTHETIC_EXIT_*] log tags.
    pub synthetic_recovery: bool,
    pub fill_sz: f64,
    pub reason: CloseReasonBuf,
    pub hold_duration_ms: u64,
    pub tp0_hit: bool,
    pub tp1_hit: bool,
    pub tp2_hit: bool,
    pub tp_flags: NotifyTpFlags,
    pub max_unrealized_pct: f64,
    pub max_adverse_pct: f64,
    pub sl_updates_count: u8,
    /// Только если биржа подтвердила BE SL (`TpSlSetResult ok` для pending BE).
    pub be_triggered: bool,
    /// Ожидается ответ биржи на BE `UpdateSl` (ещё не подтверждено).
    pub be_sl_pending_exchange_ack: bool,
    /// Был отправлен BE `UpdateSl`, но подтверждения ещё не было на момент notify.
    pub be_sl_requested_not_confirmed: bool,
    /// Число `TpSlSetResult ok=false` по profit-lock / BE `UpdateSl` за жизнь позиции.
    pub be_sl_exchange_reject_events: u8,
    pub strategy: StrategyNameBuf,
    pub confidence_score: u8,
    pub entry_obi: f64,
    pub entry_vpin: f64,
    /// Макс. открытый объём за жизнь сделки (для строки Size в CLOSE: fill / max).
    pub contracts_opened_max: f64,
    /// Латентность закрытия (мс): fill_wall − первая инициация CloseMarket / closing.
    pub close_latency_ms: u64,
    /// Последний SL на позиции для строки в TG CLOSE (0 = не показывать).
    pub sl_price_final: f64,
    /// Smart post-TP1 trail: хотя бы одно подтверждённое биржей обновление SL.
    pub smart_trail_confirmed: bool,
    pub smart_trail_update_count: u32,
    /// Последний подтверждённый smart-trail SL (0 если нет).
    pub smart_trail_last_confirmed_sl: f64,
    /// Immutable 1R price distance at entry (`|entry − initial_sl|`). 0 = unknown.
    pub initial_risk_px: f64,
    /// Initial SL price at entry (before BE/trail). 0 = unknown.
    pub initial_sl_price: f64,
    /// Opening exchange orderId for lifecycle CLOSED dedupe (may be empty).
    pub open_order_id: OrderIdBuf,
    /// Instrument tickSize for Telegram price formatting (0 = fallback `{:.4}`).
    pub tick_size: f64,
    /// When true, notification worker records session/strategy stats after final net PnL.
    pub record_session_stats: bool,
}

/// Exchange-truth fields for one fill (from private WS / REST execution).
/// Never infer maker from Limit intent.
#[derive(Clone, Debug, Default)]
pub struct ExecFillTruth {
    pub exec_id: String,
    pub exec_time_ms: u64,
    pub is_maker: Option<bool>,
    pub exec_fee: Option<f64>,
    /// Exchange `feeRate` fraction when present (e.g. 0.00055 = 5.5 bps).
    pub fee_rate: Option<f64>,
    pub order_type: String,
    pub time_in_force: String,
    pub side: String,
}

/// MOMENTUM_V3 limit-fill telemetry (`GatewayResult::Filled`), only для V3 open-fill.
#[derive(Clone, Debug, Default)]
pub struct MomentumV3FillMeta {
    pub requotes_used: u8,
    pub intended_limit_price: f64,
    pub signal_mid_price: f64,
    pub ioc_reference_price: f64,
    pub improvement_bps_vs_signal_mid: f64,
    pub improvement_bps_vs_ioc_ref: f64,
    pub queue_wait_ms: u64,
    pub was_post_only: bool,
    /// Must come from exchange `isMaker` when known — never hardcode "maker".
    pub liquidity: String,
}

/// Сводка для `[MOMENTUM_V3_ENTRY_FUNNEL]` по одной gateway-сессии V3 (прикладывается к `Skipped`).
#[derive(Clone, Debug, Default)]
pub struct MomentumV3GatewayFunnelSnap {
    pub requote_requested: u64,
    pub requote_accepted: u64,
    pub requote_rejected: u64,
    pub zone_invalidated: u64,
}

/// Результат исполнения (Gateway Thread → Strategy Thread).
/// **P6:** только stack-строки / буферы.
#[derive(Clone, Debug)]
pub enum GatewayResult {
    Filled {
        symbol: SymbolBuf,
        fill_price: f64,
        /// Инкремент исполнения (execQty из Bybit execution report).
        fill_size_delta: f64,
        /// Кумулятивный исполненный объём (cumExecQty). Для gateway_thread — эквивалент fill_size_delta.
        fill_size_cum: f64,
        order_id: OrderIdBuf,
        /// Заполняется только для open-fill MOMENTUM_V3_LIMIT_PULLBACK.
        v3_fill_meta: Option<MomentumV3FillMeta>,
        /// Exchange-truth execution fields when available (WS preferred).
        exec_truth: Option<ExecFillTruth>,
    },
    /// IOC не исполнился в таймаут — не входить (cleanup pending).
    Skipped {
        symbol: SymbolBuf,
        reason: SkipReasonBuf,
        /// Заполняется только для финального `Skipped` сессии MOMENTUM_V3_LIMIT_PULLBACK.
        momentum_v3_funnel: Option<MomentumV3GatewayFunnelSnap>,
    },
    Cancelled {
        symbol: SymbolBuf,
        order_id: OrderIdBuf,
    },
    Error {
        symbol: SymbolBuf,
        reason: GatewayReasonBuf,
    },
    /// Позиция закрыта (после CloseMarket + notify_exit). subtract_exposure в Gateway (`notional_usd`); Strategy — PnL / tracker.
    PositionClosed {
        symbol: SymbolBuf,
        pnl_usd: Option<f64>,
        /// Notional закрытой позиции (contracts × fill_price × ct_val) для Safety Switch.
        notional_usd: f64,
        /// Причина выхода для аудита и TradeTracker: TP0, TP1, TP2, SL, EmergencyExit, SlippageGuard, closed_externally.
        exit_reason: ExitReasonBuf,
        /// Цена и объём закрытия для trades.jsonl.
        close_fill_price: f64,
        close_fill_size: f64,
        direction_long: bool,
        strategy_name: StrategyNameBuf,
        /// Цена входа с команды `CloseMarket` (= `OpenPosition.entry_price` в шарде на момент отправки). Для аудита, если `pending_exit_notify` пуст или с нулём.
        entry_price: f64,
        /// Копия с `CloseMarket` — fallback для `order_link_id` / `hold_duration_ms` / TP-флагов.
        exit_audit: CloseMarketExitAudit,
    },
    /// P11: результат `set_trading_stop` (POST `/v5/position/trading-stop`) — для `tp_sl_confirmed` в `OpenPosition`.
    TpSlSetResult {
        symbol: SymbolBuf,
        ok: bool,
        detail: GatewayReasonBuf,
        /// Exchange orderIds for TP0/TP1/TP2 reduce-only legs (empty if unknown / not placed).
        tp_leg_order_ids: [OrderIdBuf; 3],
    },
    /// MOMENTUM_V3: passive limit accepted on exchange (REST place ok); strategy lifecycle only.
    MomentumV3LimitPlaced {
        symbol: SymbolBuf,
        setup_id: String,
        order_id: OrderIdBuf,
    },
    SmartExitTpCancelled {
        symbol: SymbolBuf,
        cancelled: u32,
    },
    SmartExitChasePlaced {
        symbol: SymbolBuf,
        order_id: OrderIdBuf,
    },
    /// Amend чейзера прошёл — Strategy обновляет `time_exit_smart_chase_limit_px` (без оптимистичного забегания вперёд REST).
    SmartExitChaseAmendOk {
        symbol: SymbolBuf,
        order_id: OrderIdBuf,
        applied_price: f64,
    },
    /// Amend не прошёл (ордер уже исполнен/снят, post-only отказ, rate limit…). Strategy сбрасывает OID и при необходимости переставляет чейзер.
    SmartExitChaseAmendFailed {
        symbol: SymbolBuf,
        order_id: OrderIdBuf,
        reason: GatewayReasonBuf,
    },
}

impl GatewayResult {
    /// Символ инструмента (для роутинга по шардам в 4.1).
    pub fn symbol(&self) -> &str {
        match self {
            GatewayResult::Filled { symbol, .. } => symbol.as_str(),
            GatewayResult::Skipped { symbol, .. } => symbol.as_str(),
            GatewayResult::Cancelled { symbol, .. } => symbol.as_str(),
            GatewayResult::Error { symbol, .. } => symbol.as_str(),
            GatewayResult::PositionClosed { symbol, .. } => symbol.as_str(),
            GatewayResult::TpSlSetResult { symbol, .. } => symbol.as_str(),
            GatewayResult::MomentumV3LimitPlaced { symbol, .. } => symbol.as_str(),
            GatewayResult::SmartExitTpCancelled { symbol, .. } => symbol.as_str(),
            GatewayResult::SmartExitChasePlaced { symbol, .. } => symbol.as_str(),
            GatewayResult::SmartExitChaseAmendOk { symbol, .. } => symbol.as_str(),
            GatewayResult::SmartExitChaseAmendFailed { symbol, .. } => symbol.as_str(),
        }
    }
}

#[cfg(test)]
mod momentum_v3_order_command_contract_tests {
    use super::*;

    #[test]
    fn momentum_v3_limit_pullback_carries_limit_and_meta_fields() {
        let cmd = OrderCommand::MomentumV3LimitPullback {
            symbol: symbol_buf("NEAR/USDT:USDT"),
            direction_long: true,
            contracts: 3875.7,
            limit_price: 1.2898,
            sl_pct: 0.4,
            tp_ratios: tp_ratios_from_slice(&[1.0, 2.0]),
            tp_close_pcts: tp_close_pcts_from_slice(&[0.5, 0.5]),
            strategy_name: strategy_name_buf("MOMENTUM_V3_LIMIT_PULLBACK"),
            leverage: 10.0,
            signal_price: 1.29,
            order_link_id: order_link_id_buf("test-olid-v3"),
            sent_at_ms: 1,
            notional_usdt: Some(5000.0),
            entry_context: EntryContextCmd::default(),
            ttl_ms: 15_000,
            cancel_runaway_bps: 50.0,
            cancel_spread_widen_bps: 30.0,
            baseline_spread_bps: 0.8,
            mid_at_place: 1.29,
            zone_low: 1.28,
            zone_high: 1.30,
            tick_size: 0.0001,
            max_requotes: 2,
            requote_min_improvement_bps: 1.0,
            limit_price_mode_wire: 0,
            signal_ref_ms: 12345,
            shadow_tp0_px: 1.31,
            shadow_sl_px: 1.28,
            entry_fee_bps_est: 2.0,
            breakout_ref_price: 1.288,
            ioc_reference_price: 1.2901,
            zone_tolerance_bps: 10.0,
            zone_invalidation_bps: 20.0,
            zone_signal_deadline_ms: 99_000,
            pullback_extreme_px: 1.2881,
            v3_setup_id: "test-setup-id".to_string(),
        };
        match cmd {
            OrderCommand::MomentumV3LimitPullback {
                limit_price,
                ttl_ms,
                max_requotes,
                signal_ref_ms,
                shadow_tp0_px,
                shadow_sl_px,
                ..
            } => {
                assert!((limit_price - 1.2898).abs() < 1e-9);
                assert_eq!(ttl_ms, 15_000);
                assert_eq!(max_requotes, 2);
                assert_eq!(signal_ref_ms, 12345);
                assert!((shadow_tp0_px - 1.31).abs() < 1e-9);
                assert!((shadow_sl_px - 1.28).abs() < 1e-9);
            }
            _ => panic!("expected MomentumV3LimitPullback"),
        }
    }

    #[test]
    fn momentum_v3_strategy_name_full_length_in_strategy_name_buf() {
        let n = "MOMENTUM_V3_LIMIT_PULLBACK";
        assert!(
            n.len() <= MAX_STRATEGY_NAME_LEN,
            "strategy name len {} exceeds MAX_STRATEGY_NAME_LEN {}",
            n.len(),
            MAX_STRATEGY_NAME_LEN
        );
        let b = strategy_name_buf(n);
        assert_eq!(b.as_str(), n);
    }
}
