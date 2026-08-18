# Rust Realtime Market Engine

Sanitized portfolio edition based on a real-world project.

Rust engine for exchange market-data ingestion, order-book processing, demo/live execution research, risk gates, and trade-lifecycle telemetry. Built around a multi-thread pipeline (IO → strategy → gateway) with extensive unit and integration tests.

## What it demonstrates

- Low-latency Rust systems work on Tokio + dedicated threads
- WebSocket order-book / trade ingestion and reconstruction
- Execution path: IOC/limit research, rate limiting, ghost-order checks
- Risk controls: exposure caps, toxic-flow gates, circuit-breaker style stops
- Observability: latency histograms, trade lifecycle reports, audit modules
- Docker multi-stage build and GitHub Actions CI
- Secrets loaded from environment/files — never from `config.json`

## Architecture

```mermaid
flowchart TB
  WS[Exchange public/private WS] --> IO[io_thread]
  IO --> ST[strategy_thread]
  ST --> GW[gateway_thread]
  GW --> REST[Exchange REST]
  GW --> AUDIT[audit / lifecycle]
  RISK[risk_gate] --> ST
  RISK --> GW
```

Representative modules: `io_thread.rs`, `gateway_thread.rs`, `weighted_orderbook.rs`, `risk_gate.rs`, `secret_loader.rs`, `audit/`.

## Key engineering features

- Single crate `neuro_surgeon_bybit` / lib `neuro_surgeon_core`
- 734 `#[test]` cases in `rust/src` plus 81 files under `rust/tests`
- `live_test` cargo feature for optional exchange tests (not run in CI)
- Example config only — production-tuned parameter files are not included
- Optional Python public-data collector (`v5_public_shadow_collector`) for research ingestion

## Repository structure

```text
rust/src/           Engine, gateway, risk, exchange adapters
rust/tests/         Integration tests (non-live in CI)
config.example.json Conservative example settings
Dockerfile          Multi-stage release image
.github/workflows   Build + lib/integration tests
```

## Example workflow

1. Load secrets from env (`BYBIT_API_KEY` / `BYBIT_SECRET_KEY`).
2. IO thread shards public order-book and trade events.
3. Strategy thread evaluates gates and emits intended orders.
4. Gateway thread places/cancels, records fills, enforces risk.
5. Audit/lifecycle tools summarize latency and trade cost.

## Running locally

```bash
cp config.example.json config.json
cp .env.example .env   # placeholders only
cd rust
cargo test --lib
cargo build --release --bin neuro_surgeon_bybit
```

Live exchange tests (optional, requires your own keys):

```bash
cargo test --tests --features live_test -- --ignored
```

Do not enable live trading unless you understand the risk path. Demo mode is the intended local default (`bybit_demo: true`, `sentinel_live_trading: false` in the example config).

## Tests

CI runs `cargo test --lib` and `cargo test --tests` without the `live_test` feature.

## Security / privacy notes

- **No API keys, account IDs, or production configs** are in this repository.
- Large datasets, run artifacts, and logs were excluded.
- Strategy *parameters* from live research runs are not published; `config.example.json` contains conservative defaults only.
- Treat any real exchange keys as compromised if they ever lived in a local `.env` on the original machine — rotate them.

## Project status

Research/execution engine snapshot for portfolio review. Not packaged as a supported trading product.
