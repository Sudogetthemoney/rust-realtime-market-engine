#!/usr/bin/env bash
# Launch Stage A public collector. Never sources .env.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REPO="$(cd "$ROOT/.." && pwd)"
ART="$REPO/artifacts/v5_universe_l1_trades"
META="$REPO/artifacts/v5_public_collector_meta"
mkdir -p "$ART" "$META"
cd "$ROOT"

# Prefer venv local to collector
if [[ ! -d .venv ]]; then
  python3 -m venv .venv
  .venv/bin/pip -q install -r requirements.txt
fi
# Unset secrets if present in environment (do not use)
unset BYBIT_API_KEY BYBIT_SECRET_KEY BYBIT_API_SECRET API_KEY API_SECRET || true

# low priority relative to ETH bot
NICE=(nice -n 15)
if command -v ionice >/dev/null 2>&1; then
  NICE=(nice -n 15 ionice -c3)
fi

# best-effort inhibit idle sleep
INHIBIT=()
if command -v systemd-inhibit >/dev/null 2>&1; then
  INHIBIT=(systemd-inhibit --what=idle:sleep --who=v5_public_shadow_collector --why="Stage A public market data collection" --mode=block)
fi

DUR_H="${1:-24}"
exec "${INHIBIT[@]}" "${NICE[@]}" "$ROOT/.venv/bin/python" -u "$ROOT/src/collector_stage_a.py" \
  --art-root "$ART" \
  --meta-root "$META" \
  --duration-h "$DUR_H"
