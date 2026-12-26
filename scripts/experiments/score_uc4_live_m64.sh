#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
RUN_ID=uc4-live-speed1-m64-a
EXPORT=/tmp/uc4_export_live_m64
echo "== export $(date -u +%H:%M:%S)"
bash scripts/experiments/export_live_uc4.sh "$EXPORT" "$RUN_ID" eew_magnitude || exit 1
echo "== score"
.venv/bin/python course-assets-v1/scorer/scorer.py \
  --export "$EXPORT" \
  --assets course-assets-v1/data \
  --run-id "$RUN_ID" --uc 2,4 \
  --start 2019-07-04T17:00:00Z --end 2019-07-04T18:00:00Z \
  > /tmp/uc4_score_live_speed1_m64.json 2> /tmp/uc4_score_live_speed1_m64.err
echo "SCORE_EXIT=$?"
cat /tmp/uc4_score_live_speed1_m64.json
echo "--- stderr ---"
tail -5 /tmp/uc4_score_live_speed1_m64.err
