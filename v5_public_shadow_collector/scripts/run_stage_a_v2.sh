#!/usr/bin/env bash
# Launch Stage A public collector (build 2+). Never sources .env.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REPO="$(cd "$ROOT/.." && pwd)"
cd "$ROOT"

if [[ ! -d .venv ]]; then
  python3 -m venv .venv
  .venv/bin/pip -q install -r requirements.txt
fi
unset BYBIT_API_KEY BYBIT_SECRET_KEY BYBIT_API_SECRET API_KEY API_SECRET || true

# Materialize immutable binary copy + SHA
BUILD_ID=2
SRC="$ROOT/src/collector_stage_a.py"
BUILDS="$ROOT/builds"
mkdir -p "$BUILDS"
BINARY="$BUILDS/collector_stage_a_build${BUILD_ID}.py"
cp -f "$SRC" "$BINARY"
SHA=$(sha256sum "$BINARY" | awk '{print $1}')
echo "$SHA  $(basename "$BINARY")" > "$BUILDS/collector_stage_a_build${BUILD_ID}.sha256"
cat > "$BUILDS/BUILD_MANIFEST_build${BUILD_ID}.json" <<EOF
{
  "collector_build_id": ${BUILD_ID},
  "definition_id": "v5_public_shadow_collector_stage_a_v1",
  "binary_path": "$BINARY",
  "binary_sha256": "$SHA",
  "built_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
EOF

RUN_TS="${RUN_TS:-$(date -u +%Y%m%d_%H%M%S)}"
RUN_DIR="${RUN_DIR:-$REPO/artifacts/v5_stage_a_runs/run_build${BUILD_ID}_${RUN_TS}}"
ART="$RUN_DIR/data"
META="$RUN_DIR/meta"
mkdir -p "$ART" "$META"
echo "$RUN_DIR" > "$META/run_dir.txt"
cp -f "$BUILDS/BUILD_MANIFEST_build${BUILD_ID}.json" "$META/BUILD_MANIFEST.json"
cp -f "$BUILDS/collector_stage_a_build${BUILD_ID}.sha256" "$META/binary.sha256"

# Ensure only one collector
if pgrep -f "v5_public_shadow_collector/.venv/bin/python -u .*collector_stage_a" >/dev/null 2>&1; then
  echo "FATAL: another collector_stage_a already running" >&2
  pgrep -af collector_stage_a || true
  exit 3
fi

NICE=(nice -n 15)
if command -v ionice >/dev/null 2>&1; then
  NICE=(nice -n 15 ionice -c3)
fi
INHIBIT=()
if command -v systemd-inhibit >/dev/null 2>&1; then
  INHIBIT=(systemd-inhibit --what=idle:sleep --who=v5_public_shadow_collector --why="Stage A public market data collection build2" --mode=block)
fi

DUR_H="${1:-24}"
echo "RUN_DIR=$RUN_DIR"
echo "BINARY_SHA256=$SHA"
exec "${INHIBIT[@]}" "${NICE[@]}" "$ROOT/.venv/bin/python" -u "$BINARY" \
  --art-root "$ART" \
  --meta-root "$META" \
  --duration-h "$DUR_H" \
  --binary-path "$BINARY" \
  --reconnect-test
