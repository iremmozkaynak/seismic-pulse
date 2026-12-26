#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
RUN_ID=uc3-live-ft-feed-a
CKPT=/tmp/uc3_ckpt_live_ft_feed_a
CAT=seis.catalog.feed.ft
echo "code_commit=$COMMIT start $(date -u +%H:%M:%S)"

docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "$CKPT" >/dev/null 2>&1
ATT1=/tmp/${RUN_ID}_attempt1.log
rm -f "$ATT1"
.venv/bin/python -m seismic_pulse.streaming.uc3_job \
  --mode live --run-id "$RUN_ID" \
  --catalog-topic "$CAT" \
  --warmup-until 2019-07-04T00:00:00Z \
  --starting-offsets earliest \
  --max-offsets-per-trigger 30000 \
  --trigger-interval "1 second" \
  --run-seconds 180 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --master 'local[2]' --shuffle-partitions 4 \
  --replay-speed 60 --code-commit "$COMMIT" \
  > "$ATT1" 2>&1 &
LAUNCH_PID=$!
for i in $(seq 1 1200); do
  n=$(grep -c '\[uc3-sink\] batch=.*rows=[1-9]' "$ATT1" 2>/dev/null || true)
  if [ "${n:-0}" -ge 1 ]; then break; fi
  sleep 0.25
done
sleep 1.0
echo "attempt1 before kill (sink lines=${n:-0}):"
grep -E '\[uc3-sink\]|\[uc3-job\] started' "$ATT1" | tail -5
DRIVER_PID=$(pgrep -f "seismic_pulse.streaming.uc3_job.*--run-id ${RUN_ID}" | head -1)
JAVA_PID=$(pgrep -P "${DRIVER_PID}" -f java | head -1 || true)
KILL_MS=$(date +%s%3N)
echo "KILL at $(date -u +%H:%M:%S) epoch_ms=$KILL_MS driver=$DRIVER_PID java=$JAVA_PID"
[ -n "$JAVA_PID" ] && kill -9 "$JAVA_PID" 2>/dev/null || true
[ -n "$DRIVER_PID" ] && kill -9 "$DRIVER_PID" 2>/dev/null || true
wait "$LAUNCH_PID" 2>/dev/null || true
sleep 1
pkill -9 -f "seismic_pulse.streaming.uc3_job.*--run-id ${RUN_ID}" 2>/dev/null || true
pkill -9 -f "pyspark.daemon" 2>/dev/null || true
sleep 1
echo "after kill remaining: $(pgrep -f 'seismic_pulse.streaming.uc3_job' | wc -l)"

ATT2=/tmp/${RUN_ID}_attempt2.log
rm -f "$ATT2"
.venv/bin/python -m seismic_pulse.streaming.uc3_job \
  --mode live --run-id "$RUN_ID" \
  --catalog-topic "$CAT" \
  --warmup-until 2019-07-04T00:00:00Z \
  --starting-offsets earliest \
  --max-offsets-per-trigger 30000 \
  --trigger-interval "1 second" \
  --run-seconds 150 \
  --checkpoint "$CKPT" \
  --output-base hdfs://namenode:8020/seismic \
  --master 'local[2]' --shuffle-partitions 4 \
  --replay-speed 60 --code-commit "$COMMIT" \
  > "$ATT2" 2>&1 &
RPID=$!
FIRST_OUT_MS=""
for i in $(seq 1 1800); do
  if grep -q '\[uc3-sink\] batch=.*rows=[1-9]' "$ATT2" 2>/dev/null; then
    FIRST_OUT_MS=$(date +%s%3N)
    break
  fi
  sleep 0.25
done
wait "$RPID"
echo "restart done $(date -u +%H:%M:%S) first_output_ms=$FIRST_OUT_MS recovery_ms=$((FIRST_OUT_MS - KILL_MS))"
grep -E '\[uc3-sink\]|\[uc3-job\] (started|finished)|provenance' "$ATT2" | tail -24
grep -iE 'Traceback|Exception|ERROR' "$ATT2" | head -5
echo "DONE $(date -u +%H:%M:%S)"
