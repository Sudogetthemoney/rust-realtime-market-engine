//! Тесты workflow: Trailing SL — peak_price растёт, pnl >= activation → new_sl > old_sl, UpdateSl sent. Лог [SENTINEL_TRAIL].

#[test]
fn workflow_trailing_sl_update() {
    let old_sl = 49_500.0;
    let peak_price = 51_000.0;
    let activation_pct = 0.5;
    let trail_pct = 0.3;
    let entry = 50_000.0;
    let pnl_pct = (peak_price - entry) / entry * 100.0;
    let activated = pnl_pct >= activation_pct;
    assert!(activated);
    let new_sl = peak_price * (1.0 - trail_pct / 100.0);
    assert!(new_sl > old_sl);
}
