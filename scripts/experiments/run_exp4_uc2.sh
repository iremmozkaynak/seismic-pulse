#!/usr/bin/env bash
# Exp4 UC2 live run with event-time-aligned micro-batches.
# The catalog slice spans 43 days (110,626 msgs) while the trigger slice spans
# one hour (230 msgs). With maxOffsetsPerTrigger=15000 Spark's proportional
# rate split let catalog batches overtake trigger event time, so the global
# event-time watermark expired later triggers. A limit of 56,000 yields two
# balanced micro-batches (catalog ends 2019-07-06 01:05 in batch 0, triggers
# through 03:19:58; rest in batch 1) that preserve chronological order.
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
RUN_ID=uc2-live-ft-m71-c
CKPT=/tmp/uc2_ckpt_live_ft_m71_c
TRIG_LIVE=seis.uc1.triggers.ft2
CAT=seis.catalog.feed.ft
OUT=/tmp/run_exp4_uc2_c.out
: > "$OUT"
exec > >(tee -a "$OUT") 2>&1
echo "code_commit=$COMMIT start $(date -u +%H:%M:%S)"

docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "$CKPT" >/dev/null 2>&1
ATT1=/tmp/${RUN_ID}_attempt1.log
rm -f "$ATT1"
.venv/bin/python -m seismic_pulse.streaming.uc2_job \
  --mode live --run-id "$RUN_ID" \
  --trigger-topic "$TRIG_LIVE" --catalog-topic "$CAT" \
  --starting-offsets earliest --max-offsets-per-trigger 56000 \
  --trigger-interval "1 second" --run-seconds 240 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > "$ATT1" 2>&1 &
LAUNCH_PID=$!
for i in $(seq 1 2400); do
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

ATT2=/tmp/${RUN_ID}_attempt2.log
rm -f "$ATT2"
.venv/bin/python -m seismic_pulse.streaming.uc2_job \
  --mode live --run-id "$RUN_ID" \
  --trigger-topic "$TRIG_LIVE" --catalog-topic "$CAT" \
  --starting-offsets earliest --max-offsets-per-trigger 56000 \
  --trigger-interval "1 second" --run-seconds 200 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > "$ATT2" 2>&1 &
RPID=$!
FIRST_OUT_MS=""
for i in $(seq 1 2400); do
  if grep -q '\[uc2-sink\] batch=' "$ATT2" 2>/dev/null; then
    FIRST_OUT_MS=$(date +%s%3N)
    break
  fi
  sleep 0.25
done
wait "$RPID"
echo "restart wait exit=$? $(date -u +%H:%M:%S) first_output_ms=$FIRST_OUT_MS recovery_ms=$((FIRST_OUT_MS - KILL_MS))"
grep -E '\[uc2-sink\]|\[uc2-job\] (started|finished)|provenance' "$ATT2" | tail -28
grep -iE 'Traceback|Exception|ERROR' "$ATT2" | head -5
echo "DONE $(date -u +%H:%M:%S)"
