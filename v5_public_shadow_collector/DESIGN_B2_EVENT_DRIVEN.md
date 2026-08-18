# V5 Stage B2 Event-Driven L1 Collector — Feed Contract

**definition_id:** `v5_stage_b2_event_driven_l1_collector_v1`  
**SHADOW_CAN_SEND_ORDER:** NO  
**Universe:** frozen 34 from `V5_STAGE_B2_LAUNCH_FREEZE` / `V5_STAGE_B2_UNIVERSE_FREEZE`  
**Does not alter:** 270-cell grid, economics, kill criteria, V3 strategy/config

## Topics (68)
For each symbol: `orderbook.1.{symbol}`, `publicTrade.{symbol}`

## orderbook.1
- Linear depth=1 is **snapshot-only**; never invent delta application.
- Persist clocks, topic, type, ts, cts, u, seq, bid/ask px/qty, connection_id, generation.
- Same `u` after ~3s → `SAME_U_REFRESH=YES` (not a gap).
- `u=1` → service restart → increment generation.
- Reject invalid: bid<=0, ask<=0, bid>ask, qty<0.

## publicTrade
- Persist each trade item; message may have ≤1024 trades.
- Do not dedupe by WS sequence alone.
- Dedupe only by stable trade id; else keep + `DEDUPE_ID_UNAVAILABLE`.

## Gaps
SUBSCRIBE_SENT/ACK per topic; 68/68 required.  
WS_CLOSE with reconnect bounds + exclusion intervals (±5s / ±30s for analysis).
