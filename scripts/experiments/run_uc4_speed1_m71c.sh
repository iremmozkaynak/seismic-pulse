#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src

.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/uc4_m71c_start_offsets.json
rm -f /tmp/uc4_m71c_speed1_producer.jsonl /tmp/uc4_m71c_speed1_producer.out
.venv/bin/python course-assets-v1/producers/waveform_producer.py \
  --stations dev --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z \
  --speed 1 --log /tmp/uc4_m71c_speed1_producer.jsonl \
  > /tmp/uc4_m71c_speed1_producer.out 2>&1 &
PRODUCER_PID=$!
for i in $(seq 1 120); do
  if [ -s /tmp/uc4_m71c_speed1_producer.jsonl ]; then break; fi
  sleep 0.5
done
cat /tmp/uc4_m71c_speed1_producer.jsonl
OFFSET=$(.venv/bin/python -c "import json; print(json.loads(open('/tmp/uc4_m71c_speed1_producer.jsonl').readline())['replay_offset_ms'])")
echo "producer_pid=$PRODUCER_PID replay_offset_ms=$OFFSET"
date -u

docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash /tmp/uc4_ckpt_live_speed1_m71_c >/dev/null 2>&1
timeout 4000 .venv/bin/python -m seismic_pulse.streaming.uc4_job \
  --mode live --run-id uc4-live-speed1-m71-c \
  --starting-offsets /tmp/uc4_m71c_start_offsets.json \
  --checkpoint /tmp/uc4_ckpt_live_speed1_m71_c \
  --output-base hdfs://namenode:8020/seismic \
  --trigger-interval "1 second" --run-seconds 3730 \
  --replay-speed 1 --replay-offset-ms "$OFFSET" \
  --code-commit 03bb7cd --master 'local[2]' \
  > /tmp/uc4_live_speed1_m71_c.log 2>&1
JOB_EXIT=$?
echo "job exit=$JOB_EXIT"
date -u
wait "$PRODUCER_PID" || true
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/uc4_m71c_end_offsets.json
cat /tmp/uc4_m71c_end_offsets.json
echo
cat /tmp/uc4_m71c_speed1_producer.jsonl
grep -E "uc4-job" /tmp/uc4_live_speed1_m71_c.log | tail -8
echo "sink batches: $(grep -ac 'uc4-sink' /tmp/uc4_live_speed1_m71_c.log)"
grep -a 'uc4-sink' /tmp/uc4_live_speed1_m71_c.log | grep -v 'rows=0' | tail -6
echo "--- errors ---"
grep -aiE "Traceback|Exception|ERROR" /tmp/uc4_live_speed1_m71_c.log | head -10
echo "WRAPPER DONE $(date -u +%H:%M:%S)"
