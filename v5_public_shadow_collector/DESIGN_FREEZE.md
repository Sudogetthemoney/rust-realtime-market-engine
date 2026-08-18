# V5 Public Shadow Collector — Design Freeze

**definition_id:** `v5_public_shadow_collector_stage_a_v1`  
**frozen_git_commit:** `3addcd1862c74d5e3e8db2ff03d8b816526af8d9`  
**frozen_at_utc:** 2026-08-10T08:07:45Z (collector start; commit on `V3_1_EXECUTION_INTEGRITY`)  
**PRECONDITION_WAIVED:** `PUBLIC_MARKET_DATA_COLLECTION_ONLY`  
**TRADING_PRECONDITIONS_WAIVED:** `NO` (Phase0 / TTL smoke still required before any trading path)  
**SHADOW_CAN_SEND_ORDER:** `NO`

After this freeze + commit, definitions below are **immutable** for Stage A (24h) and Stage B (7d). No outcome-driven parameter changes.

---

## 0. Non-goals / hard isolation

| Rule | Value |
|------|-------|
| Load `.env` | **FORBIDDEN** |
| API keys / secrets | **FORBIDDEN** |
| Private WS | **FORBIDDEN** |
| REST order / position / wallet endpoints | **FORBIDDEN** |
| `gateway` / `OrderCommand` / bot imports | **FORBIDDEN** |
| Touch existing 72h RUN / ETH drain | **FORBIDDEN** |
| Process role | **NOT a bot instance** — public collector only |
| Orders | **NEVER** |

Current RUN continues protected ETH drain independently.

---

## 1. Timestamp contract

| Field | Meaning |
|-------|---------|
| `ts_exchange_ms` | Venue event time (Bybit trade `T`, ticker payload time when present) |
| `ts_local_recv_ms` | Local wall receipt (`time.time_ns()//1e6`) |
| `ts_monotonic_ns` | `time.monotonic_ns()` for gap/stall detection |
| `ts_write_ms` | Local time when record flushed |

**Rule:** analytics use `ts_exchange_ms` for event ordering; staleness uses `ts_local_recv_ms - ts_exchange_ms` and/or monotonic deltas between messages.

NTP: require `System clock synchronized: yes` at start (chrony/systemd-timesyncd). Record proof in start report.

---

## 2. Aggressor-side normalization

| Venue | Taker buy | Taker sell |
|-------|-----------|------------|
| Bybit `publicTrade` | `side=Buy` | `side=Sell` |

Signed notional (USDT): `+qty*price` buy, `-qty*price` sell.  
Dedup key: `(symbol, trade_id)` else `(symbol, ts_exchange_ms, price, qty, side)`.

Missing aggressor → trade row kept, `aggressor=N/A`, excluded from signed CVD.

---

## 3. Schema (Stage A)

Files under `artifacts/v5_universe_l1_trades/`:

### 3.1 `bbo_snapshots/YYYYMMDD_HH.jsonl.zst` (or `.jsonl` if zstd unavailable)

One row per symbol per poll cycle:

```json
{
  "record_type": "bbo_snapshot",
  "schema_version": "v5_l1_a_v1",
  "symbol": "ETHUSDT",
  "ts_exchange_ms": 0,
  "ts_local_recv_ms": 0,
  "bid": 0.0,
  "ask": 0.0,
  "bid_sz": 0.0,
  "ask_sz": 0.0,
  "last_price": 0.0,
  "spread_bps": 0.0,
  "mid": 0.0,
  "source": "bybit_rest_tickers"
}
```

Poll interval (**frozen**): **1000 ms** full-universe REST `GET /v5/market/tickers?category=linear` (public).

### 3.2 `trades/YYYYMMDD_HH.jsonl.zst`

```json
{
  "record_type": "public_trade",
  "schema_version": "v5_l1_a_v1",
  "symbol": "ETHUSDT",
  "ts_exchange_ms": 0,
  "ts_local_recv_ms": 0,
  "ts_monotonic_ns": 0,
  "trade_id": "...",
  "price": 0.0,
  "qty": 0.0,
  "notional_usdt": 0.0,
  "aggressor": "BUY|SELL|N/A",
  "source": "bybit_ws_publicTrade"
}
```

### 3.3 Derived in-memory → hourly rollup `rollups/YYYYMMDD_HH.json`

Per symbol aggregates (no PnL):

- time-weighted spread mean/p50/p90
- spread opportunity seconds (spread_bps ≥ fee_rt_bps)
- trade count, buy/sell notional, intensity
- mid realized vol proxy (1s mid diffs)
- two-sided flow score
- stale/gap counters

---

## 4. Queue reconstruction rules (Stage B — frozen now, unused until L50)

Fill of hypothetical resting order **only if all** hold:

1. Trade flow notional at that side **consumes** estimated queue-ahead (size ahead at place).  
2. Shadow order still marked active (not canceled by model).  
3. Orderbook sequence continuous for that symbol (no gap flag since place).

**Forbidden as fill evidence:** candle touch, best-bid/ask touch alone, instant maker exit without queue.

Gap interval → **exclude** from queue simulation (Phase 4).

---

## 5. Instrument-ranking formula (Stage A → top 3)

Locked **before** any Stage A outcome. No PnL / gross-spread-only ranking.

For each symbol with ≥ `min_active_hours` coverage:

```
exec_spread_bps = tw_mean_spread_bps - MAKER_RT_FEE_BPS
  where MAKER_RT_FEE_BPS = 4.0   # 2 + 2 base maker round-trip

intensity = trades_per_hour
two_sided = min(buy_notional, sell_notional) / max(buy_notional + sell_notional, eps)
vol_penalty = clip(mid_vol_bps_per_sqrt_hour / VOL_REF, 0, 3)
stale_penalty = 1 - clip(stale_fraction, 0, 1)

score =
  w1 * softplus(exec_spread_bps) / softplus(EXEC_REF)
+ w2 * log1p(intensity) / log1p(INT_REF)
+ w3 * two_sided
- w4 * vol_penalty
+ w5 * stale_penalty
```

**Frozen weights / refs:**

| Const | Value |
|-------|-------|
| `MAKER_RT_FEE_BPS` | 4.0 |
| `TAKER_FEE_BPS` | 5.5 (economics later; not in Stage A rank) |
| `w1..w5` | 0.35, 0.25, 0.20, 0.10, 0.10 |
| `EXEC_REF` | 2.0 bps |
| `INT_REF` | 500 trades/hour |
| `VOL_REF` | 30 bps / √hour |
| `min_active_hours` | 18 / 24 |
| `min_trades_total` | 1000 |
| Top-K | **3** |

Eligibility filters (all required):

- `exec_spread_bps` median > 0  
- `two_sided` ≥ 0.25  
- `stale_fraction` ≤ 0.05  
- not delisted mid-run  

**No** adverse-selection / queue PF in Stage A selection (insufficient L50). Depth/refill enter only as Stage B observables after top-3 lock.

---

## 6. Missing / stale / gap handling

| Condition | Action |
|-----------|--------|
| REST ticker symbol missing one cycle | skip symbol that cycle; count `miss_tick` |
| `spread` invalid (bid≥ask or ≤0) | drop row; `bad_bbo++` |
| WS reconnect | log reconnect; mark `seq_gap=true` until first post-reconnect message |
| Trade without id | synthetic dedupe key; `dedupe_synth++` |
| Exchange ts in future > 2s vs local | `clock_skew++`; keep row |
| Stale ticker age > 5s | `stale_seconds` accumulate |
| Disk free < **20 GB** | **automatic collector STOP** (no artifact deletion) |
| Channel/queue full | drop newest with `drop_full++` (never block ETH bot) |

Gap windows: recorded in quality log; **excluded** from Stage B queue sims.

---

## 7. Fee assumptions (base verdict later)

| Leg | bps |
|-----|-----|
| Maker | **2.0** |
| Taker | **5.5** |
| Maker round-trip (rank / base) | **4.0** |

Sensitivity tables allowed later; **base verdict uses these fees only**.

---

## 8. Storage safety

| Rule | Value |
|------|-------|
| Format | JSONL + zstd if `zstandard` available, else JSONL |
| Rotation | hourly files |
| L50 Stage B | snapshot + deltas (not full book every update) |
| SHA manifest | hourly `SHA256SUMS` append |
| Disk report | in hourly quality |
| Stop if free disk | **< 20 GB** |
| Delete existing artifacts | **FORBIDDEN** |
| Priority | `nice 10` or higher niceness; low I/O priority if available |
| systemd-inhibit | block idle sleep while running (best-effort) |

Artifact roots:

- `artifacts/v5_universe_l1_trades/` — Stage A  
- `artifacts/v5_selected_l50/` — Stage B only after top-3 freeze  
- `artifacts/V5_DATA_QUALITY_HOURLY.jsonl` — quality stream  

---

## 9. Staged clocks

| Stage | Clock start | Duration |
|-------|-------------|----------|
| A universe L1 | collector start | **24h** |
| Top-3 freeze | end of A + ranking apply | instant artifact |
| B L50 | **after** top-3 file written | **7×24h** |

Until Stage B completes: **forbidden** to publish instrument winner, 30% return, queue PF, profitability verdict, demo order recommendation. Health/quality only.

---

## 10. Process identity

- Directory / name: `v5_public_shadow_collector`  
- PID file: `artifacts/v5_public_collector_meta/collector.pid`  
- Log: `artifacts/v5_public_collector_meta/collector.stdout`  
- argv0 / process title: `v5_public_shadow_collector`  

---

## 11. Immutability

Changing any constant in §§1–8 requires a **new** `definition_id` and explicit human decision — not silent edits mid-run.
