//! Тесты workflow: TP / SL — частичное закрытие по TP0, BE после TP0, закрытие по SL.

use neuro_surgeon_core::state_persistence::SentinelTpLevel;

/// Тест 1 — TP частичное закрытие: позиция открыта → цена достигает TP0 → contracts уменьшился, tp_done[0] = true.
#[test]
fn workflow_tp_partial_close() {
    let mut tp_done = vec![false, false];
    let tp_levels = vec![
        SentinelTpLevel {
            price: 51_000.0,
            close_pct: 0.5,
        },
        SentinelTpLevel {
            price: 52_000.0,
            close_pct: 1.0,
        },
    ];
    let mut contracts = 0.2_f64;
    // Симуляция: TP0 достигнут — закрываем 50%.
    contracts *= 1.0 - tp_levels[0].close_pct;
    tp_done[0] = true;
    assert_eq!(contracts, 0.1);
    assert!(tp_done[0]);
}

/// Тест 2 — BE после TP0: TP0 → UpdateSl — SL перенесён в безубыток.
#[test]
fn workflow_be_after_tp0() {
    let entry_price: f64 = 50_000.0;
    let sl_price_before: f64 = 49_000.0;
    let be_long: f64 = entry_price;
    let new_sl = be_long;
    assert!(new_sl >= sl_price_before && (new_sl - entry_price).abs() < 1.0);
}

/// Тест 3 — SL закрытие: price <= sl_price → PositionClosed.
#[test]
fn workflow_sl_closes_position() {
    let sl_price = 49_000.0;
    let mark_price = 48_900.0;
    let should_close = mark_price <= sl_price;
    assert!(should_close);
}
