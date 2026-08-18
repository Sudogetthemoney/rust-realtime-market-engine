//! Sentinel 3.0: только helper-функции для расчёта размера позиции, SL и TP.

/// Проверка что сумма долей закрытия по TP уровням равна 1.0 (с допуском 0.01).
#[inline]
pub fn validate_tp_close_pcts(pcts: &[f64]) -> bool {
    let sum: f64 = pcts.iter().sum();
    (sum - 1.0).abs() < 0.01
}

/// Маппинг score (0..1) в долю маржи от баланса (%).
#[inline]
pub fn score_to_margin_pct(score: f64, min_pct: f64, max_pct: f64) -> f64 {
    min_pct + (max_pct - min_pct) * score.clamp(0.0, 1.0)
}

/// Выравнивание объёма к шагу лота: для **входа** предпочитаем `ceil` по `qtyStep`, чтобы сырой размер вроде 0.0007 при шаге 0.001 не обнулялся после `floor`.
#[inline]
pub fn align_qty_to_lot_up(raw: f64, lot_sz: f64, min_sz: f64) -> f64 {
    if !raw.is_finite() || raw <= 0.0 {
        return 0.0;
    }
    if lot_sz <= 0.0 || !lot_sz.is_finite() {
        return raw.max(min_sz);
    }
    let mut out = (raw / lot_sz).ceil() * lot_sz;
    if lot_sz >= 1.0 {
        out = out.round();
    }
    out.max(min_sz)
}

/// Расчёт размера позиции по силе сигнала (score 0..1): margin_pct от баланса, затем notional = margin * leverage.
#[inline]
pub fn calc_position_size_by_score(
    balance: f64,
    entry_price: f64,
    ct_val: f64,
    lot_sz: f64,
    min_sz: f64,
    signal_score: f64,
    leverage: f64,
    margin_min_pct: f64,
    margin_max_pct: f64,
) -> f64 {
    if balance <= 0.0 || entry_price <= 0.0 || ct_val <= 0.0 || lot_sz <= 0.0 || leverage <= 0.0 {
        return 0.0;
    }
    let margin_pct = score_to_margin_pct(signal_score, margin_min_pct, margin_max_pct);
    let margin_usdt = balance * (margin_pct / 100.0);
    let notional = margin_usdt * leverage;
    let contracts_raw = notional / (entry_price * ct_val);
    let contracts = align_qty_to_lot_up(contracts_raw, lot_sz, min_sz);
    contracts.max(0.0)
}

/// Расчёт размера позиции в контрактах по балансу, риску и дистанции до SL.
/// risk_pct — доля баланса на риск (например 0.01 = 1%).
/// sl_dist_pct — дистанция до стопа в % от entry (например 0.5 = 0.5%).
#[inline]
pub fn calc_position_size(
    balance: f64,
    risk_pct: f64,
    sl_dist_pct: f64,
    _leverage: i32,
    ct_val: f64,
    _min_sz: f64,
    lot_sz: f64,
) -> f64 {
    if balance <= 0.0 || risk_pct <= 0.0 || sl_dist_pct <= 0.0 || ct_val <= 0.0 || lot_sz <= 0.0 {
        return 0.0;
    }
    let risk_usd = balance * risk_pct;
    let risk_per_unit_pct = sl_dist_pct / 100.0;
    let loss_per_contract = ct_val * risk_per_unit_pct;
    if loss_per_contract <= 0.0 {
        return 0.0;
    }
    let contracts_raw = risk_usd / loss_per_contract;
    align_qty_to_lot_up(contracts_raw, lot_sz, 0.0)
}

/// Минимальное число **базовых** контрактов (до умножения на `downstream_scale`), чтобы
/// `contracts * entry * ct_val * downstream_scale >= min_entry_usdt` после лот-округления вверх.
/// `downstream_scale` — произведение множителей вроде session/flat, которые применяются **после** `calc_contracts_for_open`.
#[inline]
pub fn min_base_contracts_for_scaled_min_notional(
    entry: f64,
    ct_val: f64,
    lot_sz: f64,
    min_sz: f64,
    min_entry_usdt: f64,
    downstream_scale: f64,
) -> f64 {
    if min_entry_usdt <= 0.0
        || entry <= 0.0
        || !entry.is_finite()
        || ct_val <= 0.0
        || !ct_val.is_finite()
        || lot_sz <= 0.0
        || !lot_sz.is_finite()
    {
        return min_sz.max(0.0);
    }
    let sc = downstream_scale.max(1e-12);
    let need = min_entry_usdt / (entry * ct_val * sc);
    align_qty_to_lot_up(need.max(min_sz), lot_sz, min_sz)
}

/// Итог **финального** sizing MOMENTUM_V2 (после floor, align, clamp maxMkt и sentinel max exposure).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MomentumV2FinalSizing {
    pub final_contracts: f64,
    pub contracts_for_min_notional: f64,
    pub contracts_for_exchange_min_qty: f64,
    pub exposure_cap_hit: bool,
}

/// Снимок при отклонении: `impossible_under_exchange_constraints`.
#[derive(Clone, Copy, Debug)]
pub struct MomentumV2FinalSizingImpossible {
    pub risk_based_contracts: f64,
    pub contracts_for_min_notional: f64,
    pub contracts_for_exchange_min_qty: f64,
    pub after_align: f64,
    pub after_max_mkt_clamp: f64,
    pub after_exposure_clamp: f64,
    pub final_notional: f64,
    pub exposure_cap_hit: bool,
}

/// FINAL SIZING FLOOR для MOMENTUM_V2: `max(risk, min_notional, exchange_min_qty)` → align → clamp maxMkt → clamp exposure.
/// Если после clamp номинал < `min_entry_notional_usdt` или контракты < `exchange_min_qty` — `Err` с диагностикой (честный reject, не пыль).
///
/// **`entry_price`:** для IOC должен совпадать с **`limit_price` ордера** (тот же, что в `OrderCommand::OpenLimitIOC` и в
/// `RiskGate::check_before_open(contracts * limit * ct_val)`). Раньше сюда передавали mid — для LONG лимит ≥ mid,
/// номинал по лимиту получался выше клампа по mid → `risk_gate: max_exposure_usdt` при «ровно» cap.
#[inline]
pub fn resolve_momentum_v2_final_contracts(
    risk_based_contracts_after_all_strategy_scales: f64,
    entry_price: f64,
    ct_val: f64,
    qty_step: f64,
    exchange_min_qty: f64,
    min_entry_notional_usdt: f64,
    sentinel_max_exposure_usdt: f64,
    max_mkt_order_qty: f64,
) -> Result<MomentumV2FinalSizing, MomentumV2FinalSizingImpossible> {
    let min_ex = exchange_min_qty.max(0.0);
    if entry_price <= 0.0
        || !entry_price.is_finite()
        || ct_val <= 0.0
        || !ct_val.is_finite()
        || qty_step <= 0.0
        || !qty_step.is_finite()
    {
        return Err(MomentumV2FinalSizingImpossible {
            risk_based_contracts: risk_based_contracts_after_all_strategy_scales,
            contracts_for_min_notional: 0.0,
            contracts_for_exchange_min_qty: min_ex,
            after_align: 0.0,
            after_max_mkt_clamp: 0.0,
            after_exposure_clamp: 0.0,
            final_notional: 0.0,
            exposure_cap_hit: false,
        });
    }

    let c_min_n = if min_entry_notional_usdt > 0.0 {
        min_base_contracts_for_scaled_min_notional(
            entry_price,
            ct_val,
            qty_step,
            min_ex,
            min_entry_notional_usdt,
            1.0,
        )
    } else {
        min_ex
    };

    let rb = if risk_based_contracts_after_all_strategy_scales.is_finite() {
        risk_based_contracts_after_all_strategy_scales.max(0.0)
    } else {
        0.0
    };

    let mut c = rb.max(c_min_n).max(min_ex);
    c = align_qty_to_lot_up(c.max(1e-12), qty_step, min_ex);
    let after_align = c;

    let mut after_mkt = c;
    if max_mkt_order_qty > 0.0 && max_mkt_order_qty.is_finite() {
        after_mkt = (c.min(max_mkt_order_qty) / qty_step).floor() * qty_step;
        after_mkt = after_mkt.max(min_ex);
    }
    c = after_mkt;

    let mut exposure_cap_hit = false;
    if sentinel_max_exposure_usdt > 0.0 && sentinel_max_exposure_usdt.is_finite() {
        let n = c * entry_price * ct_val;
        if n > sentinel_max_exposure_usdt + 1e-9 {
            let before = c;
            c = (sentinel_max_exposure_usdt / (entry_price * ct_val) / qty_step).floor() * qty_step;
            c = c.max(min_ex);
            exposure_cap_hit = before > c + 1e-12;
        }
    }
    let after_exposure = c;
    let final_notional = c * entry_price * ct_val;

    let ok_min_n =
        min_entry_notional_usdt <= 0.0 || final_notional + 1e-9 >= min_entry_notional_usdt;
    let ok_min_q = c + 1e-12 >= min_ex;

    if ok_min_n && ok_min_q {
        return Ok(MomentumV2FinalSizing {
            final_contracts: c,
            contracts_for_min_notional: c_min_n,
            contracts_for_exchange_min_qty: min_ex,
            exposure_cap_hit,
        });
    }

    Err(MomentumV2FinalSizingImpossible {
        risk_based_contracts: rb,
        contracts_for_min_notional: c_min_n,
        contracts_for_exchange_min_qty: min_ex,
        after_align,
        after_max_mkt_clamp: after_mkt,
        after_exposure_clamp: after_exposure,
        final_notional,
        exposure_cap_hit,
    })
}

/// P2-3: размер в контрактах от доли риска на балансе и денежного SL = `ATR * sl_atr_mult * ct_val`.
/// `risk_per_trade_pct` — проценты (1.0 = 1%). При `atr <= 0` или невалидных данных — `None`.
#[inline]
pub fn calc_position_size_atr_adjusted(
    equity: f64,
    risk_per_trade_pct: f64,
    atr: f64,
    sl_atr_mult: f64,
    ct_val: f64,
    _leverage: f64,
    min_sz: f64,
    lot_sz: f64,
    max_contracts: f64,
) -> Option<f64> {
    if equity <= 0.0
        || risk_per_trade_pct <= 0.0
        || atr <= 0.0
        || ct_val <= 0.0
        || sl_atr_mult <= 0.0
    {
        return None;
    }
    let risk_usdt = equity * risk_per_trade_pct / 100.0;
    let sl_usdt_per_contract = atr * sl_atr_mult * ct_val;
    if sl_usdt_per_contract <= 0.0 {
        return None;
    }
    let raw_contracts = risk_usdt / sl_usdt_per_contract;
    // `0` / non-finite = no upper cap (`SentinelConfig::max_contracts_per_symbol` default 0).
    let cap = if max_contracts > 0.0 && max_contracts.is_finite() {
        max_contracts
    } else {
        f64::INFINITY
    };
    let clamped = raw_contracts.max(min_sz).min(cap);
    let mut rounded = if lot_sz > 0.0 {
        align_qty_to_lot_up(clamped, lot_sz, min_sz)
    } else {
        clamped
    };
    if rounded > cap && lot_sz > 0.0 {
        rounded = (cap / lot_sz).floor() * lot_sz;
        if lot_sz >= 1.0 {
            rounded = rounded.floor();
        }
    }
    rounded = rounded.max(min_sz);
    if rounded > cap || rounded <= 0.0 || !rounded.is_finite() {
        return None;
    }
    Some(rounded)
}

/// Минимальная стоимость позиции в USDT (ниже — пыль).
pub const MIN_POSITION_NOTIONAL_USDT: f64 = 10.0;
/// Максимальная стоимость одной позиции в USDT.
pub const MAX_POSITION_NOTIONAL_USDT: f64 = 200.0;

/// Ограничить размер позиции по номиналу в USDT и лимитам биржи (max_order_qty, max_mkt_qty).
/// entry — цена входа (или gap_center), ct_val — стоимость одного контракта в USD.
/// max_order_qty — лимит для лимитных ордеров; max_mkt_qty — для рыночных (maxMktOrderQty); 0 = не ограничивать.
/// symbol — для лога [SENTINEL_CLAMP], можно None.
#[inline]
pub fn clamp_position_by_notional(
    contracts: f64,
    entry: f64,
    ct_val: f64,
    lot_sz: f64,
    min_sz: f64,
    min_notional_usd: f64,
    max_notional_usd: f64,
    max_order_qty: f64,
    max_mkt_qty: f64,
    symbol: Option<&str>,
) -> f64 {
    let contracts_before = contracts;
    if entry <= 0.0 || ct_val <= 0.0 || lot_sz <= 0.0 {
        return contracts.max(min_sz);
    }
    let notional = contracts * entry * ct_val;
    let mut out = contracts;
    if notional < min_notional_usd {
        let need_contracts = min_notional_usd / (entry * ct_val);
        out = (need_contracts / lot_sz).ceil() * lot_sz;
        if lot_sz >= 1.0 {
            out = out.ceil();
        }
        out = out.max(min_sz);
    }
    if out * entry * ct_val > max_notional_usd {
        out = max_notional_usd / (entry * ct_val);
        out = (out / lot_sz).floor() * lot_sz;
        if lot_sz >= 1.0 {
            out = out.floor();
        }
        out = out.max(min_sz);
    }
    if max_order_qty > 0.0 {
        out = out.min(max_order_qty);
        out = (out / lot_sz).floor() * lot_sz;
        out = out.max(min_sz);
    }
    if max_mkt_qty > 0.0 {
        out = out.min(max_mkt_qty);
        out = (out / lot_sz).floor() * lot_sz;
        out = out.max(min_sz);
    }
    let out = out.max(0.0);
    let notional_after = out * entry * ct_val;
    if let Some(sym) = symbol {
        tracing::info!(
            "[SENTINEL_CLAMP] {} before={} notional={:.2} after={} notional_after={:.2}",
            sym,
            contracts_before,
            notional,
            out,
            notional_after
        );
    }
    out
}

/// Цена SL от точки входа по проценту.
/// sl_pct — в процентах (например 0.3 = 0.3%, 0.2 = 0.2%).
/// LONG:  sl = entry * (1.0 - sl_pct/100).
/// SHORT: sl = entry * (1.0 + sl_pct/100).
#[inline]
pub fn calc_sl_price(entry: f64, sl_pct: f64, direction_long: bool) -> f64 {
    let pct = sl_pct / 100.0;
    if direction_long {
        (entry * (1.0 - pct)).max(0.0)
    } else {
        entry * (1.0 + pct)
    }
}

/// Дистанция до стопа в единицах цены — та же формула, что в [`calc_tp_prices_atr`]:
/// `max(|fill_px| * sl_pct/100, atr * sl_atr_mult)`.
#[inline]
pub fn sl_distance_pct_or_atr(fill_px: f64, atr: f64, sl_pct: f64, sl_atr_mult: f64) -> f64 {
    let pct_sl_dist = fill_px.abs() * (sl_pct / 100.0).max(0.0);
    let atr_sl_dist = (atr * sl_atr_mult).max(0.0);
    pct_sl_dist.max(atr_sl_dist)
}

/// SL на бирже с той же дистанцией, что и лестница TP. При `atr <= 0` совпадает с [`calc_sl_price`].
#[inline]
pub fn calc_sl_price_atr_aligned(
    fill_px: f64,
    direction_long: bool,
    atr: f64,
    sl_pct: f64,
    sl_atr_mult: f64,
) -> f64 {
    let d = sl_distance_pct_or_atr(fill_px, atr, sl_pct, sl_atr_mult);
    if direction_long {
        (fill_px - d).max(0.0)
    } else {
        fill_px + d
    }
}

/// `UpdateSl` / trading-stop: после TP0 **breakeven** для long — SL **выше** entry; для short — **ниже** entry.
/// [`ensure_stop_loss_on_correct_side`] это ломало (пересчёт в «классический» SL ниже entry для long).
#[inline]
pub fn update_trading_stop_sl_price(
    entry: f64,
    new_sl: f64,
    sl_pct_fallback: f64,
    direction_long: bool,
) -> f64 {
    if !new_sl.is_finite() || new_sl <= 0.0 || !entry.is_finite() || entry <= 0.0 {
        return ensure_stop_loss_on_correct_side(entry, new_sl, sl_pct_fallback, direction_long);
    }
    let rel = entry.abs() * 1e-9;
    let be_lock_long = direction_long && new_sl > entry + rel;
    let be_lock_short = !direction_long && new_sl < entry - rel;
    if be_lock_long || be_lock_short {
        return new_sl;
    }
    ensure_stop_loss_on_correct_side(entry, new_sl, sl_pct_fallback, direction_long)
}

/// Bybit linear: для **long** классический риск-SL **ниже** entry; для **short** — **выше** (`base_price` = avg entry).
/// **Не** использовать для post-TP0 BE — см. [`update_trading_stop_sl_price`].
/// Если из-за неверного `direction_long` или краевых значений `sl` с неправильной стороны — пересчёт и лог.
#[inline]
pub fn ensure_stop_loss_on_correct_side(
    entry: f64,
    sl: f64,
    sl_pct: f64,
    direction_long: bool,
) -> f64 {
    if !entry.is_finite() || entry <= 0.0 || !sl_pct.is_finite() || sl_pct < 0.0 {
        return sl;
    }
    let on_side = if direction_long {
        sl.is_finite() && sl < entry
    } else {
        sl.is_finite() && sl > entry
    };
    if on_side {
        return sl;
    }
    let fixed = calc_sl_price(entry, sl_pct, direction_long);
    let ok = if direction_long {
        fixed < entry
    } else {
        fixed > entry
    };
    if ok {
        tracing::warn!(
            "[SL_ENSURE] entry={:.6} direction_long={} sl_in={:.6} → recalc sl={:.6} (sl_pct={})",
            entry,
            direction_long,
            sl,
            fixed,
            sl_pct
        );
        return fixed;
    }
    let flipped = calc_sl_price(entry, sl_pct, !direction_long);
    let ok2 = if direction_long {
        flipped < entry
    } else {
        flipped > entry
    };
    if ok2 {
        tracing::warn!(
            "[SL_ENSURE] entry={:.6} assumed direction_long={} was wrong; using inverted side sl={:.6}",
            entry,
            direction_long,
            flipped
        );
        return flipped;
    }
    let eps = (entry.abs() * 1e-6).max(1e-8);
    let fallback = if direction_long {
        (entry - eps).max(0.0)
    } else {
        entry + eps
    };
    tracing::error!(
        "[SL_ENSURE] entry={:.6} long={} sl_pct={} — fallback sl={:.6}",
        entry,
        direction_long,
        sl_pct,
        fallback
    );
    fallback
}

/// Как [`ensure_stop_loss_on_correct_side`], но пересчёт SL через [`calc_sl_price_atr_aligned`]
/// (согласован с `calc_tp_prices_atr`).
#[inline]
pub fn ensure_stop_loss_on_correct_side_atr(
    entry: f64,
    sl_pct: f64,
    direction_long: bool,
    atr: f64,
    sl_atr_mult: f64,
) -> f64 {
    let sl = calc_sl_price_atr_aligned(entry, direction_long, atr, sl_pct, sl_atr_mult);
    if !entry.is_finite() || entry <= 0.0 || !sl_pct.is_finite() || sl_pct < 0.0 {
        return sl;
    }
    let on_side = if direction_long {
        sl.is_finite() && sl < entry
    } else {
        sl.is_finite() && sl > entry
    };
    if on_side {
        return sl;
    }
    let fixed = calc_sl_price_atr_aligned(entry, direction_long, atr, sl_pct, sl_atr_mult);
    let ok = if direction_long {
        fixed < entry
    } else {
        fixed > entry
    };
    if ok {
        tracing::warn!(
            "[SL_ENSURE] entry={:.6} direction_long={} sl_in={:.6} → recalc sl={:.6} (atr_aligned sl_pct={})",
            entry,
            direction_long,
            sl,
            fixed,
            sl_pct
        );
        return fixed;
    }
    let flipped = calc_sl_price_atr_aligned(entry, !direction_long, atr, sl_pct, sl_atr_mult);
    let ok2 = if direction_long {
        flipped < entry
    } else {
        flipped > entry
    };
    if ok2 {
        tracing::warn!(
            "[SL_ENSURE] entry={:.6} assumed direction_long={} was wrong; using inverted side sl={:.6}",
            entry,
            direction_long,
            flipped
        );
        return flipped;
    }
    let eps = (entry.abs() * 1e-6).max(1e-8);
    let fallback = if direction_long {
        (entry - eps).max(0.0)
    } else {
        entry + eps
    };
    tracing::error!(
        "[SL_ENSURE] entry={:.6} long={} sl_pct={} — fallback sl={:.6}",
        entry,
        direction_long,
        sl_pct,
        fallback
    );
    fallback
}

/// Цены TP по проценту: tp = entry * (1 ± r * sl_pct/100).
/// TP не хуже BE-guard; уровни **строго монотонны** (long: tp0 < tp1 < tp2), иначе общий floor давал бы три одинаковые цены при узком SL.
/// R-only TP prices (no BE-guard / monotonic). Same formula as inside [`calc_tp_prices`].
#[inline]
pub fn calc_tp_raw_r_prices(
    fill_px: f64,
    sl_pct: f64,
    tp_ratios: &[f64],
    direction_long: bool,
) -> Vec<f64> {
    let mut out = Vec::with_capacity(tp_ratios.len());
    for &r in tp_ratios {
        let raw_tp = if direction_long {
            fill_px * (1.0 + sl_pct / 100.0 * r)
        } else {
            fill_px * (1.0 - sl_pct / 100.0 * r)
        };
        out.push(raw_tp);
    }
    out
}

/// BE-guard price used by [`calc_tp_prices`] (unchanged numerics).
#[inline]
pub fn calc_tp_be_guard(
    fill_px: f64,
    direction_long: bool,
    fee_total_pct: f64,
    be_extra_pct: f64,
) -> f64 {
    let be_price = if direction_long {
        fill_px * (1.0 + (fee_total_pct + be_extra_pct) / 100.0)
    } else {
        fill_px * (1.0 - (fee_total_pct + be_extra_pct) / 100.0)
    };
    if direction_long {
        be_price * 1.001
    } else {
        be_price * 0.999
    }
}

/// fee_total_pct, be_extra_pct — в процентах (например 0.18, 0.08).
#[inline]
pub fn calc_tp_prices(
    fill_px: f64,
    sl_pct: f64,
    tp_ratios: &[f64],
    direction_long: bool,
    fee_total_pct: f64,
    be_extra_pct: f64,
) -> Vec<f64> {
    let be_guard = calc_tp_be_guard(fill_px, direction_long, fee_total_pct, be_extra_pct);
    let tick_eps = (fill_px.abs() * 1e-8).max(1e-12);

    let mut out = Vec::with_capacity(tp_ratios.len());
    for raw_tp in calc_tp_raw_r_prices(fill_px, sl_pct, tp_ratios, direction_long) {
        let mut tp = if direction_long {
            raw_tp.max(be_guard)
        } else {
            raw_tp.min(be_guard)
        };
        if let Some(&prev) = out.last() {
            if direction_long {
                tp = tp.max(prev + tick_eps);
            } else {
                tp = tp.min(prev - tick_eps);
            }
        }
        out.push(tp);
    }
    out
}

/// Цены TP по «риску» как у SL: базовая дистанция `sl_distance = max(atr * sl_atr_mult, fill_px * sl_pct/100)`
/// (совпадает с идеей max(ATR-стоп, процентный стоп)); дальше `dist_i = sl_distance * mult_i`.
/// Так TP-лестница не схлопывается при узком ATR при широком `sl_pct` (R:R от реального SL).
/// min_tp_dist_usdt — минимальная дистанция TP0 в USDT; min_price_dist = min_tp_dist_usdt / (contracts * ct_val).
/// fee_total_pct, be_extra_pct — в процентах (0.15, 0.08). Уровни монотонны после BE-guard (как в `calc_tp_prices`).
#[inline]
pub fn calc_tp_prices_atr(
    fill_px: f64,
    direction_long: bool,
    atr: f64,
    sl_pct: f64,
    sl_atr_mult: f64,
    tp0_mult: f64,
    tp1_mult: f64,
    tp2_mult: f64,
    fee_total_pct: f64,
    be_extra_pct: f64,
    min_tp_dist_usdt: f64,
    ct_val: f64,
    contracts: f64,
) -> Vec<f64> {
    let be_price = if direction_long {
        fill_px * (1.0 + (fee_total_pct + be_extra_pct) / 100.0)
    } else {
        fill_px * (1.0 - (fee_total_pct + be_extra_pct) / 100.0)
    };
    let be_guard = if direction_long {
        be_price * 1.001
    } else {
        be_price * 0.999
    };
    let tick_eps = (fill_px.abs() * 1e-8).max(1e-12);

    let min_price_dist = if contracts * ct_val > 0.0 {
        min_tp_dist_usdt / (contracts * ct_val)
    } else {
        atr * 0.5
    };

    let sl_distance = sl_distance_pct_or_atr(fill_px, atr, sl_pct, sl_atr_mult);

    let mults = [tp0_mult, tp1_mult, tp2_mult];
    let m0 = tp0_mult.max(1e-12);
    let mut out = Vec::with_capacity(3);
    for &m in &mults {
        let r_dist = sl_distance * m;
        let dist = r_dist.max(min_price_dist * m / m0);
        let raw = if direction_long {
            fill_px + dist
        } else {
            fill_px - dist
        };
        let mut tp = if direction_long {
            raw.max(be_guard)
        } else {
            raw.min(be_guard)
        };
        if let Some(&prev) = out.last() {
            if direction_long {
                tp = tp.max(prev + tick_eps);
            } else {
                tp = tp.min(prev - tick_eps);
            }
        }
        out.push(tp);
    }
    out
}

/// P6-6a: trailing SL с масштабом по ATR_now / ATR_open.
#[inline]
pub fn calc_volatility_scaled_trailing_sl(
    peak_price: f64,
    direction_long: bool,
    current_atr: f64,
    atr_at_open: f64,
    base_trail_atr_mult: f64,
    min_trail_mult: f64,
    max_trail_mult: f64,
) -> f64 {
    let vol_ratio = if atr_at_open > 0.0 {
        (current_atr / atr_at_open).clamp(
            min_trail_mult / base_trail_atr_mult.max(1e-9),
            max_trail_mult / base_trail_atr_mult.max(1e-9),
        )
    } else {
        1.0
    };
    let effective_mult = (base_trail_atr_mult * vol_ratio).clamp(min_trail_mult, max_trail_mult);
    let trail_distance = current_atr * effective_mult;
    if direction_long {
        peak_price - trail_distance
    } else {
        peak_price + trail_distance
    }
}

#[cfg(test)]
mod tp_ladder_tests {
    use super::*;

    #[test]
    fn calc_tp_prices_three_distinct_when_sl_tight_and_be_clamps() {
        // Раньше все три уровня схлопывались в be_price*1.001.
        let tps = calc_tp_prices(100.0, 0.02, &[1.2, 2.2, 3.5], true, 0.18, 0.08);
        assert_eq!(tps.len(), 3);
        assert!(
            tps[0] < tps[1] && tps[1] < tps[2],
            "expected strict ladder {:?}",
            tps
        );
    }

    /// TP0 при `tp0_r=0` не равен entry: включается BE-guard (как ARB ~0.0887, узкий SL).
    #[test]
    fn calc_tp_prices_zero_r_clamped_above_entry_long() {
        let fill = 0.0887_f64;
        let sl_pct = (fill - 0.0886) / fill * 100.0;
        let tps = calc_tp_prices(fill, sl_pct, &[0.0, 0.0, 0.0], true, 0.18, 0.08);
        assert!(tps[0] > fill, "tp0={} should exceed entry {}", tps[0], fill);
        let risk = fill - 0.0886;
        let r_eff = (tps[0] - fill) / risk;
        assert!(r_eff > 0.5, "effective R should be >> 0, got {}", r_eff);
    }

    #[test]
    fn calc_tp_prices_atr_zero_atr_scales_min_dist_by_mult() {
        let tps = calc_tp_prices_atr(
            100.0, true, 0.0, 0.0, 1.5, 0.5, 1.0, 2.0, 0.18, 0.08, 50.0, 1.0, 1.0,
        );
        assert_eq!(tps.len(), 3);
        assert!(
            (tps[1] - tps[0]).abs() > 1e-9 && (tps[2] - tps[1]).abs() > 1e-9,
            "expected distinct TPs when ATR=0, got {:?}",
            tps
        );
        assert!(tps[0] < tps[1] && tps[1] < tps[2]);
    }

    #[test]
    fn ensure_sl_short_below_entry_gets_fixed() {
        let entry = 70_279.2;
        let sl_pct = 0.3;
        let bad = entry * (1.0 - sl_pct / 100.0);
        let out = ensure_stop_loss_on_correct_side(entry, bad, sl_pct, false);
        assert!(
            out > entry,
            "short SL must be above entry, got {} vs {}",
            out,
            entry
        );
    }

    #[test]
    fn ensure_sl_long_above_entry_legacy_recalcs_to_risk_side() {
        let entry = 70_279.2;
        let sl_pct = 0.3;
        let bad = entry * (1.0 + sl_pct / 100.0);
        let out = ensure_stop_loss_on_correct_side(entry, bad, sl_pct, true);
        assert!(
            out < entry,
            "legacy ensure: long SL above entry treated as wrong side, got {} vs {}",
            out,
            entry
        );
    }

    /// ATOM 2026-04-30: long BE 1.915286 > entry 1.9142 must not be rewritten to ~1.9046.
    #[test]
    fn update_trading_stop_preserves_long_be_above_entry_atom_case() {
        let entry = 1.9142_f64;
        let be_sl = 1.91528612_f64;
        let out = update_trading_stop_sl_price(entry, be_sl, 0.5, true);
        assert!(
            (out - be_sl).abs() < 1e-6,
            "expected BE SL preserved, got {} (entry {})",
            out,
            entry
        );
    }

    #[test]
    fn update_trading_stop_preserves_short_be_below_entry() {
        let entry = 100.0_f64;
        let be_sl = 99.4_f64;
        let out = update_trading_stop_sl_price(entry, be_sl, 0.5, false);
        assert!((out - be_sl).abs() < 1e-9);
    }

    #[test]
    fn v3_update_sl_preserves_long_profit_lock_ada_shape() {
        let entry = 0.2548_f64;
        let fee_dec = 0.00055_f64;
        let tick = 0.0001_f64;
        let be_sl = crate::lifecycle::momentum_v3_tp0_be_sl_price(entry, true, fee_dec, tick);
        assert!(be_sl >= entry, "be_sl={} entry={}", be_sl, entry);
        let out = update_trading_stop_sl_price(entry, be_sl, 0.5, true);
        assert!(
            (out - be_sl).abs() < 1e-8,
            "expected profit-lock SL preserved, got {} (want {})",
            out,
            be_sl
        );
    }

    #[test]
    fn update_trading_stop_long_risk_sl_still_clamped() {
        let entry = 1.9142_f64;
        let risk_sl = 1.904629_f64;
        let out = update_trading_stop_sl_price(entry, risk_sl, 0.5, true);
        assert!(out < entry, "classic long SL below entry, got {}", out);
    }

    #[test]
    fn sl_atr_aligned_matches_tp_sl_distance_long() {
        let fill = 70_000.0_f64;
        let atr = 500.0;
        let sl_pct = 0.2;
        let sl_atr_mult = 1.5;
        let d = sl_distance_pct_or_atr(fill, atr, sl_pct, sl_atr_mult);
        assert!(
            (d - atr * sl_atr_mult).abs() < 1e-6,
            "ATR должен доминировать"
        );
        let sl = calc_sl_price_atr_aligned(fill, true, atr, sl_pct, sl_atr_mult);
        assert!((fill - sl - d).abs() < 1e-3);
        let tps = calc_tp_prices_atr(
            fill,
            true,
            atr,
            sl_pct,
            sl_atr_mult,
            1.0,
            1.5,
            2.0,
            0.18,
            0.08,
            0.0,
            1.0,
            1.0,
        );
        assert!((tps[0] - fill - d).abs() < fill * 1e-4);
    }

    /// Узкий ATR, широкий sl_pct: дистанция TP0 ≈ sl_pct×tp0_mult, не atr×tp0_mult.
    #[test]
    fn calc_tp_prices_atr_sl_distance_maxes_pct_over_narrow_atr() {
        let fill = 70_000.0;
        let atr = 25.0;
        let sl_pct = 0.5;
        let sl_atr_mult = 1.5;
        let pct_dist = fill * sl_pct / 100.0;
        let atr_dist = atr * sl_atr_mult;
        assert!(pct_dist > atr_dist, "fixture: % SL wider than ATR×mult");
        let tps = calc_tp_prices_atr(
            fill,
            true,
            atr,
            sl_pct,
            sl_atr_mult,
            1.0,
            1.5,
            2.0,
            0.18,
            0.08,
            0.0,
            1.0,
            1.0,
        );
        let tp0_reward = tps[0] - fill;
        let expected = pct_dist * 1.0;
        assert!(
            (tp0_reward - expected).abs() < fill * 1e-4,
            "tp0_reward={} expected~{}",
            tp0_reward,
            expected
        );
    }
}

#[cfg(test)]
mod atr_sizing_tests {
    use super::*;

    #[test]
    fn atr_sizing_basic() {
        let r = calc_position_size_atr_adjusted(
            10000.0, 1.0, 100.0, 1.5, 0.001, 10.0, 0.001, 0.001, 1000.0,
        );
        assert!(r.is_some());
        let c = r.unwrap();
        assert!(c > 600.0 && c < 700.0);
    }

    #[test]
    fn atr_zero_returns_none() {
        assert!(calc_position_size_atr_adjusted(
            10000.0, 1.0, 0.0, 1.5, 0.001, 10.0, 0.001, 0.001, 1000.0
        )
        .is_none());
    }

    #[test]
    fn max_contracts_clamped() {
        let r = calc_position_size_atr_adjusted(
            10000.0, 1.0, 0.001, 1.5, 0.001, 10.0, 0.001, 0.001, 100.0,
        );
        assert_eq!(r.unwrap(), 100.0);
    }

    #[test]
    fn max_contracts_zero_means_no_cap() {
        let r0 = calc_position_size_atr_adjusted(
            10000.0, 1.0, 100.0, 1.5, 0.001, 10.0, 0.001, 0.001, 0.0,
        );
        let r_inf = calc_position_size_atr_adjusted(
            10000.0, 1.0, 100.0, 1.5, 0.001, 10.0, 0.001, 0.001, 1e15,
        );
        assert_eq!(r0, r_inf);
        assert!(r0.unwrap() > 600.0);
    }
}

#[cfg(test)]
mod momentum_v2_scaled_min_notional_tests {
    use super::*;

    /// SOL-подобный: высокая цена, session×flat сильно режет — базовый размер должен вырасти так, чтобы notional после scale ≥ min.
    #[test]
    fn high_price_symbol_sol_like_notional_after_scale_meets_min() {
        let entry = 150.0;
        let ct = 1.0;
        let lot = 0.1;
        let min_sz = 0.1;
        let min_entry = 100.0;
        let downstream = 0.05_f64;
        let base = min_base_contracts_for_scaled_min_notional(
            entry, ct, lot, min_sz, min_entry, downstream,
        );
        let n = base * entry * ct * downstream;
        assert!(
            n + 1e-6 >= min_entry,
            "notional after scale {} < {}",
            n,
            min_entry
        );
        assert!(base >= 13.2, "base={}", base);
    }

    /// Низкая цена альта: не схлопываемся в «пыль» при том же min 100 USDT.
    #[test]
    fn low_price_symbol_min_base_not_trivial() {
        let entry = 0.42;
        let ct = 1.0;
        let lot = 1.0;
        let min_sz = 1.0;
        let min_entry = 100.0;
        let downstream = 0.08_f64;
        let base = min_base_contracts_for_scaled_min_notional(
            entry, ct, lot, min_sz, min_entry, downstream,
        );
        let n = base * entry * ct * downstream;
        assert!(n + 1e-6 >= min_entry, "n={}", n);
        assert!(base >= 2970.0, "base={}", base);
    }

    /// Реплика «до фикса»: маленький базовый риск × маленький session даёт << min; после формулы bump база даёт ≥ min.
    #[test]
    fn log_like_pre_post_fix_notional() {
        let entry = 140.0;
        let ct = 1.0;
        let lot = 0.1;
        let min_sz = 0.1;
        let min_entry = 100.0;
        let downstream = 0.07_f64;
        let risk_base = 1.2_f64;
        let notional_broken = risk_base * entry * ct * downstream;
        assert!(
            notional_broken + 1e-9 < min_entry,
            "fixture: broken notional should be below min, got {}",
            notional_broken
        );
        let fixed_base = min_base_contracts_for_scaled_min_notional(
            entry, ct, lot, min_sz, min_entry, downstream,
        )
        .max(risk_base);
        let notional_fixed = fixed_base * entry * ct * downstream;
        assert!(
            notional_fixed + 1e-6 >= min_entry,
            "after fix notional {} should be >= {}",
            notional_fixed,
            min_entry
        );
    }
}

#[cfg(test)]
mod momentum_v2_final_sizing_tests {
    use super::*;

    #[test]
    fn algo_like_final_meets_min_entry_or_ok() {
        let min_n = 200.0;
        let r = resolve_momentum_v2_final_contracts(
            0.0_f64,
            0.119052,
            1.0,
            0.1,
            0.1,
            min_n,
            50_000.0,
            1_000_000.0,
        );
        assert!(r.is_ok(), "{:?}", r);
        let s = r.unwrap();
        let n = s.final_contracts * 0.119052;
        assert!(n + 1e-6 >= min_n, "final_notional {} < {}", n, min_n);
    }

    #[test]
    fn ada_like_final_meets_min_entry_or_ok() {
        let min_n = 200.0;
        let r = resolve_momentum_v2_final_contracts(
            0.5_f64,
            0.243522,
            1.0,
            1.0,
            1.0,
            min_n,
            50_000.0,
            1_000_000.0,
        );
        assert!(r.is_ok());
        let n = r.unwrap().final_contracts * 0.243522;
        assert!(n + 1e-6 >= min_n);
    }

    #[test]
    fn high_risk_preserved_when_above_min_notional() {
        let entry = 50_000.0;
        let ct = 1.0;
        let risk_c = 0.5_f64;
        let r =
            resolve_momentum_v2_final_contracts(risk_c, entry, ct, 0.001, 0.001, 200.0, 1e9, 1e9);
        let s = r.unwrap();
        assert!((s.final_contracts - risk_c).abs() < 1e-6);
        assert!(s.final_contracts * entry >= 200.0);
    }

    #[test]
    fn max_exposure_tiny_gives_impossible() {
        let r = resolve_momentum_v2_final_contracts(
            100.0_f64,
            0.119052,
            1.0,
            0.1,
            0.1,
            200.0,
            5.0,
            1_000_000.0,
        );
        assert!(r.is_err());
        let e = r.unwrap_err();
        assert!(
            e.final_notional + 1e-9 < 200.0,
            "expected below min_entry after exposure cap, got {}",
            e.final_notional
        );
    }
}

#[cfg(test)]
mod trx_like_tp_ladder_tests {
    use super::calc_tp_prices;

    #[test]
    fn m2_ratio_tp_prices_monotonic_long_trx_like_entry() {
        let fill = 0.3336;
        let sl_pct = 0.36;
        let tp_r = [0.55_f64, 1.1, 1.65];
        let tps = calc_tp_prices(fill, sl_pct, &tp_r, true, 0.0, 0.0);
        assert_eq!(tps.len(), 3);
        assert!(
            tps[0] > fill && tps[0] < tps[1] && tps[1] < tps[2],
            "expected strict increase, got {:?}",
            tps
        );
        let tick = 0.00001_f64;
        let r0 = (tps[0] / tick).round() * tick;
        let r1 = (tps[1] / tick).round() * tick;
        let r2 = (tps[2] / tick).round() * tick;
        assert!(
            r0 < r1 && r1 < r2,
            "after TRX-like tick rounding ladder must stay distinct: {:?}",
            [r0, r1, r2]
        );
    }
}
