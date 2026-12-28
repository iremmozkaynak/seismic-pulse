#!/usr/bin/env bash
# Retry of the exp4 UC1 live run (after the Spark 4.0.1 short-read bug fix):
# run id uc1-live-ft-m71-b, fresh checkpoint, live triggers on a clean topic
# seis.uc1.triggers.ft2. Bounded reference uc1-bounded-m71-slice-a already exists.
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
TOPIC=seis.waveform.chunks.ft
TRIG_LIVE=seis.uc1.triggers.ft2
RUN_ID=uc1-live-ft-m71-b
CKPT=/tmp/uc1_ckpt_live_ft_m71_b
OUT=/tmp/run_exp4_uc1_retry.out
: > "$OUT"
exec > >(tee -a "$OUT") 2>&1
echo "code_commit=$COMMIT start $(date -u +%H:%M:%S)"

# 1) live run attempt 1, killed mid-slice (after >= 3 sink batches)
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "$CKPT" >/dev/null 2>&1
ATT1=/tmp/${RUN_ID}_attempt1.log
rm -f "$ATT1"
.venv/bin/python -m seismic_pulse.streaming.uc1_job \
  --mode live --run-id "$RUN_ID" \
  --topic "$TOPIC" --starting-offsets earliest --max-offsets-per-trigger 4000 \
  --trigger-topic "$TRIG_LIVE" --trigger-partitions 1 \
  --trigger-interval "1 second" --run-seconds 160 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > "$ATT1" 2>&1 &
LAUNCH_PID=$!
for i in $(seq 1 480); do
  n=$(grep -c '\[uc1-sink\] batch=' "$ATT1" 2>/dev/null || true)
  if [ "${n:-0}" -ge 3 ]; then break; fi
  sleep 0.25
done
sleep 1.5
echo "attempt1 before kill (batches=${n:-0}):"
grep -E '\[uc1-sink\]|\[uc1-job\] started' "$ATT1" | tail -5
DRIVER_PID=$(pgrep -f "seismic_pulse.streaming.uc1_job.*--run-id ${RUN_ID}" | head -1)
JAVA_PID=$(pgrep -P "${DRIVER_PID}" -f java | head -1 || true)
KILL_MS=$(date +%s%3N)
echo "KILL at $(date -u +%H:%M:%S) epoch_ms=$KILL_MS driver=$DRIVER_PID java=$JAVA_PID"
[ -n "$JAVA_PID" ] && kill -9 "$JAVA_PID" 2>/dev/null || true
[ -n "$DRIVER_PID" ] && kill -9 "$DRIVER_PID" 2>/dev/null || true
wait "$LAUNCH_PID" 2>/dev/null || true
sleep 1
pkill -9 -f "seismic_pulse.streaming.uc1_job.*--run-id ${RUN_ID}" 2>/dev/null || true
pkill -9 -f "pyspark.daemon" 2>/dev/null || true
sleep 1
echo "after kill remaining: $(pgrep -f 'seismic_pulse.streaming.uc1_job' | wc -l)"

# 2) restart from the same checkpoint and finish the slice
ATT2=/tmp/${RUN_ID}_attempt2.log
rm -f "$ATT2"
.venv/bin/python -m seismic_pulse.streaming.uc1_job \
  --mode live --run-id "$RUN_ID" \
  --topic "$TOPIC" --starting-offsets earliest --max-offsets-per-trigger 4000 \
  --trigger-topic "$TRIG_LIVE" --trigger-partitions 1 \
  --trigger-interval "1 second" --run-seconds 120 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > "$ATT2" 2>&1 &
RPID=$!
FIRST_OUT_MS=""
for i in $(seq 1 1600); do
  if grep -q '\[uc1-sink\] batch=' "$ATT2" 2>/dev/null; then
    FIRST_OUT_MS=$(date +%s%3N)
    break
  fi
  sleep 0.25
done
wait "$RPID"
echo "restart wait exit=$? $(date -u +%H:%M:%S) first_output_ms=$FIRST_OUT_MS recovery_ms=$((FIRST_OUT_MS - KILL_MS))"
grep -E '\[uc1-sink\]|\[uc1-job\] (started|finished)|provenance' "$ATT2" | tail -26
grep -iE 'Traceback|Exception|ERROR' "$ATT2" | head -5
echo "DONE $(date -u +%H:%M:%S)"
