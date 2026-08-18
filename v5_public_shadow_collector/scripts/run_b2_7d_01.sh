#!/usr/bin/env bash
# V5_STAGE_B2_TARGETED_L1_7D_01 — single collector start (no auto-restart)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
RUN_ID="V5_STAGE_B2_TARGETED_L1_7D_01"
RUN_DIR="$ROOT/artifacts/v5_stage_b2_runs/$RUN_ID"
mkdir -p "$RUN_DIR"

python3 tools/v5_stage_b/b2_7d_preflight.py || { echo "PREFLIGHT_FAIL"; exit 1; }

# refuse if already running
if pgrep -f 'collector_b2_event_driven.py.*'"$RUN_ID" >/dev/null 2>&1; then
  echo "ALREADY_RUNNING"; exit 1
fi

START_MANIFEST="$RUN_DIR/START_MANIFEST.json"
python3 - <<'PY'
import json, subprocess
from datetime import datetime, timezone
from pathlib import Path
root = Path('.')
run = root/'artifacts/v5_stage_b2_runs/V5_STAGE_B2_TARGETED_L1_7D_01'
pre = json.loads((run/'PREFLIGHT.json').read_text())
m = {
  'run_id': 'V5_STAGE_B2_TARGETED_L1_7D_01',
  'started_at_utc': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
  'collector_cmd': 'systemd-inhibit python3 collector_b2_event_driven.py (no duration; supervisor deadline)',
  'supervisor': 'tools/v5_stage_b/b2_7d_supervisor.py',
  'auto_restart': False,
  'SHADOW_CAN_SEND_ORDER': False,
  'TRADING_CAPABILITY_PRESENT': False,
  'provenance': pre['provenance'],
  'disk_free_gb_start': pre['disk_free_gb_start'],
}
(run/'START_MANIFEST.json').write_text(json.dumps(m, indent=2))
print(json.dumps(m, indent=2))
PY

# Supervisor first (records clock after ACK)
nohup python3 tools/v5_stage_b/b2_7d_supervisor.py >> "$RUN_DIR/supervisor.log" 2>&1 &
echo $! > "$RUN_DIR/supervisor.pid"

# Collector under systemd-inhibit — NO duration flag; 7d clock managed by supervisor
if command -v systemd-inhibit >/dev/null 2>&1; then
  INHIBIT=(systemd-inhibit --what=idle:sleep:shutdown --who="$RUN_ID" --why="7d public market data collection" --mode=block)
else
  INHIBIT=()
  echo "WARN: systemd-inhibit not found" >> "$RUN_DIR/collector.log"
fi

nohup "${INHIBIT[@]}" python3 v5_public_shadow_collector/src/collector_b2_event_driven.py \
  --art-root "$RUN_DIR" \
  --universe-json v5_public_shadow_collector/config/b2_universe_34.json \
  >> "$RUN_DIR/collector_stdout.log" 2>&1 &
echo $! > "$RUN_DIR/collector.pid"

sleep 8
if ! kill -0 "$(cat "$RUN_DIR/collector.pid")" 2>/dev/null; then
  echo "COLLECTOR_FAILED_TO_START"
  tail -30 "$RUN_DIR/collector_stdout.log" || true
  exit 1
fi

python3 - <<'PY'
import json
from pathlib import Path
from datetime import datetime, timezone
run = Path('artifacts/v5_stage_b2_runs/V5_STAGE_B2_TARGETED_L1_7D_01')
status = {
  'V5_STAGE_B2_TARGETED_L1_7D_01': 'RUNNING',
  'COLLECTOR_7D_STARTED': True,
  'COLLECTOR_STARTED': True,
  'TRADING_BOT_STARTED': False,
  'SHADOW_CAN_SEND_ORDER': False,
  'TRADING_CAPABILITY_PRESENT': False,
  'collector_pid': int((run/'collector.pid').read_text()),
  'supervisor_pid': int((run/'supervisor.pid').read_text()),
  'run_dir': str(run),
  'clock_pending_ack': True,
  'updated_at_utc': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
}
Path('artifacts/V5_STAGE_B2_LAUNCH_STATUS.json').write_text(json.dumps(status, indent=2)+'\n')
print(json.dumps(status, indent=2))
PY

echo "STARTED run_dir=$RUN_DIR"
tail -5 "$RUN_DIR/collector.log" 2>/dev/null || tail -5 "$RUN_DIR/collector_stdout.log"
