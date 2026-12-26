#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
RUN_ID=uc2-live-ft-m71-a
CKPT=/tmp/uc2_ckpt_live_ft_m71_a
TRIG_B=seis.uc1.triggers.ft.b
TRIG_LIVE=seis.uc1.triggers.ft
CAT=seis.catalog.feed.ft
echo "code_commit=$COMMIT start $(date -u +%H:%M:%S)"

# ending offsets for the bounded reference: bounded-trigger topic end + full catalog slice end (110626)
.venv/bin/python scripts/experiments/uc4_offsets_util.py end "$TRIG_B" /tmp/ft_uc2_trig_offsets.json >/dev/null
.venv/bin/python - <<'PY'
import json
trig = json.load(open("/tmp/ft_uc2_trig_offsets.json"))
cat = json.load(open("/tmp/ft_cat_ft_offsets.json"))
combined = dict(trig)
combined.update(cat)
json.dump(combined, open("/tmp/ft_uc2_ending_offsets.json", "w"), separators=(",", ":"))
print("uc2 ending offsets:", json.dumps(combined))
PY

# 1) bounded reference over the copied M7.1 trigger slice + catalog slice
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash /tmp/ckpt_uc2_bounded_m71_slice_a >/dev/null 2>&1
timeout 1200 .venv/bin/python -m seismic_pulse.streaming.uc2_job \
  --mode bounded --run-id uc2-bounded-m71-slice-a \
  --trigger-topic "$TRIG_B" --catalog-topic "$CAT" \
  --starting-offsets earliest --ending-offsets /tmp/ft_uc2_ending_offsets.json \
  --checkpoint /tmp/ckpt_uc2_bounded_m71_slice_a \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > /tmp/uc2_bounded_m71_slice_a.log 2>&1
echo "bounded exit=$? $(date -u +%H:%M:%S)"
grep -E 'uc2-job] finished|provenance' /tmp/uc2_bounded_m71_slice_a.log | tail -3
grep -iE 'Traceback|Exception|ERROR' /tmp/uc2_bounded_m71_slice_a.log | head -3

# 2) live run attempt 1, killed mid-slice
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "$CKPT" >/dev/null 2>&1
ATT1=/tmp/${RUN_ID}_attempt1.log
rm -f "$ATT1"
.venv/bin/python -m seismic_pulse.streaming.uc2_job \
  --mode live --run-id "$RUN_ID" \
  --trigger-topic "$TRIG_LIVE" --catalog-topic "$CAT" \
  --starting-offsets earliest --max-offsets-per-trigger 15000 \
  --trigger-interval "1 second" --run-seconds 240 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > "$ATT1" 2>&1 &
LAUNCH_PID=$!
for i in $(seq 1 1200); do
  nz=$(grep -c '\[uc2-sink\] batch=.*rows=[1-9]' "$ATT1" 2>/dev/null || true)
  if [ "${nz:-0}" -ge 1 ]; then break; fi
  sleep 0.25
done
sleep 1.5
echo "attempt1 before kill (nz=${nz:-0}):"
grep -E '\[uc2-sink\]|\[uc2-job\] started' "$ATT1" | tail -5
DRIVER_PID=$(pgrep -f "seismic_pulse.streaming.uc2_job.*--run-id ${RUN_ID}" | head -1)
JAVA_PID=$(pgrep -P "${DRIVER_PID}" -f java | head -1 || true)
KILL_MS=$(date +%s%3N)
echo "KILL at $(date -u +%H:%M:%S) epoch_ms=$KILL_MS driver=$DRIVER_PID java=$JAVA_PID"
[ -n "$JAVA_PID" ] && kill -9 "$JAVA_PID" 2>/dev/null || true
[ -n "$DRIVER_PID" ] && kill -9 "$DRIVER_PID" 2>/dev/null || true
wait "$LAUNCH_PID" 2>/dev/null || true
sleep 1
pkill -9 -f "seismic_pulse.streaming.uc2_job.*--run-id ${RUN_ID}" 2>/dev/null || true
pkill -9 -f "pyspark.daemon" 2>/dev/null || true
sleep 1
echo "after kill remaining: $(pgrep -f 'seismic_pulse.streaming.uc2_job' | wc -l)"

# 3) restart from the same checkpoint and finish the slice
ATT2=/tmp/${RUN_ID}_attempt2.log
rm -f "$ATT2"
.venv/bin/python -m seismic_pulse.streaming.uc2_job \
  --mode live --run-id "$RUN_ID" \
  --trigger-topic "$TRIG_LIVE" --catalog-topic "$CAT" \
  --starting-offsets earliest --max-offsets-per-trigger 15000 \
  --trigger-interval "1 second" --run-seconds 200 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > "$ATT2" 2>&1 &
RPID=$!
FIRST_OUT_MS=""
for i in $(seq 1 1600); do
  if grep -q '\[uc2-sink\] batch=' "$ATT2" 2>/dev/null; then
    FIRST_OUT_MS=$(date +%s%3N)
    break
  fi
  sleep 0.25
done
wait "$RPID"
echo "restart done $(date -u +%H:%M:%S) first_output_ms=$FIRST_OUT_MS recovery_ms=$((FIRST_OUT_MS - KILL_MS))"
grep -E '\[uc2-sink\]|\[uc2-job\] (started|finished)|provenance' "$ATT2" | tail -28
grep -iE 'Traceback|Exception|ERROR' "$ATT2" | head -5
echo "DONE $(date -u +%H:%M:%S)"
