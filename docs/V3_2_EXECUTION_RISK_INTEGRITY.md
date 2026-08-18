# V3.2 Execution Risk Integrity — Design

## Single risk contract (V3)

- `MOMENTUM_V3_LIMIT_PULLBACK` `ORDER_COMMAND.planned_sl` (`shadow_sl_px`) is the authoritative **initial** SL.
- Gateway validates / tick-quantizes / may reject; it must **not** ATR-widen initial SL.
- Through-market planned SL → fail closed (flatten + `emergency_only`); no widen.
- V2 path unchanged (ATR-aligned initial SL).
- ATR trail after initial protection may only **tighten** confirmed SL.

## Initial SL before TP

Sequence: `ENTRY_EXEC` → `INITIAL_SL_DISPATCH` → `INITIAL_SL_ACK` / `INITIAL_SL_EXCHANGE_EVENT` → `TP_DISPATCH_ALLOWED`.  
No `tokio::join!(TP, SL)` on the V3 fill path.

## Cross-symbol HOL

- Protective `UpdateSl` is dispatched on a detached tokio task so slow HTTP on symbol A cannot block protective work on B.
- Per-symbol scheduler (`gateway_symbol_scheduler`) encodes protective-first queues; full async worker wiring for all entry types is available as architecture/tests.
- **Rate-limit decision (not invented):** keep existing shared TokenBucket / `max_orders_per_second`. Do not change the numeric threshold without an explicit ops decision. If concurrent protective+entry load saturates the bucket, decide separately whether to reserve protective tokens vs raise the limit.

## Tick-aware prices

`/v5/position/trading-stop` prices use instrument `priceFilter.tickSize` via `format_trading_stop_price`. Missing tick → error (no `{:.4}` fallback). Initial V3 SL snap never increases risk distance.

## PostOnly monitor

Invariant applies only to intended PostOnly **entry** orderIds. Market StopLoss `isMaker=false` is normal. Shared classifier: `tools/postonly_invariant.py` + `classify_postonly_invariant`.

## REST TP false-miss

Shared `ProtectionOnceGuard::tp0_key(symbol, open_order_id, leg)`. If WS already claimed, REST logs `REST_RECONCILED_ALREADY_SEEN` and does not emit synthetic fill / duplicate BE/PnL/Telegram.
