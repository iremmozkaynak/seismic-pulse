#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
echo "code_commit=$COMMIT start $(date -u +%H:%M:%S)"

# 1) append a jittered replay (--jitter 5 --seed 0) of the same dev day to the
#    waveform topic; the original replay (jitter 0) is already at the dev-day
#    offset slice.
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/exp2_jitter_start_offsets.json
rm -f /tmp/exp2_jitter_producer.jsonl
echo "producer start $(date -u +%H:%M:%S)"
.venv/bin/python course-assets-v1/producers/waveform_producer.py \
  --stations dev --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z \
  --speed max --jitter 5 --seed 0 --log /tmp/exp2_jitter_producer.jsonl \
  > /tmp/exp2_jitter_producer.out 2>&1
echo "producer exit=$? $(date -u +%H:%M:%S)"
cat /tmp/exp2_jitter_producer.jsonl
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/exp2_jitter_end_offsets.json

run_uc1_and_uc2 () {
  local tag="$1" start="$2" end="$3" lateness="$4"
  local run_id="uc1-exp2-${tag}"
  local topic="seis.uc1.triggers.exp2.${tag}"
  local uc2_run_id="uc2-exp2-${tag}"
  local uc2_offsets_json="/tmp/${run_id}_uc2_offsets.json"

  docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "/tmp/ckpt_${run_id}" >/dev/null 2>&1
  docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "/tmp/ckpt_${uc2_run_id}" >/dev/null 2>&1
  echo "=== $run_id start $(date -u +%H:%M:%S)"
  timeout 1200 .venv/bin/python -m seismic_pulse.streaming.uc1_job \
    --mode bounded --run-id "$run_id" \
    --starting-offsets "$start" --ending-offsets "$end" \
    --lateness-ms "$lateness" \
    --trigger-topic "$topic" --trigger-partitions 1 \
    --checkpoint "/tmp/ckpt_${run_id}" \
    --output-base hdfs://namenode:8020/seismic \
    --code-commit "$COMMIT" --master 'local[2]' \
    > "/tmp/${run_id}.log" 2>&1
  echo "uc1 exit=$? $(date -u +%H:%M:%S)"
  grep -E "uc1-job] finished|provenance|published=" "/tmp/${run_id}.log" | tail -4
  grep -iE "Traceback|Exception|ERROR" "/tmp/${run_id}.log" | head -3

  # snapshot trigger topic end offsets and pin the catalog end to the dev-day slice (97928)
  .venv/bin/python scripts/experiments/uc4_offsets_util.py \
    end "$topic" "/tmp/${run_id}_trigger_offsets.json" >/dev/null
  .venv/bin/python scripts/experiments/make_exp2_uc2_offsets.py \
    "/tmp/${run_id}_trigger_offsets.json" "$uc2_offsets_json"

  echo "=== $uc2_run_id start $(date -u +%H:%M:%S)"
  timeout 1200 .venv/bin/python -m seismic_pulse.streaming.uc2_job \
    --mode bounded --run-id "$uc2_run_id" \
    --trigger-topic "$topic" --catalog-topic seis.catalog.feed \
    --starting-offsets earliest --ending-offsets "$uc2_offsets_json" \
    --checkpoint "/tmp/ckpt_${uc2_run_id}" \
    --output-base hdfs://namenode:8020/seismic \
    --code-commit "$COMMIT" --master 'local[2]' \
    > "/tmp/${uc2_run_id}.log" 2>&1
  echo "uc2 exit=$? $(date -u +%H:%M:%S)"
  grep -E "uc2-job] finished|provenance|uc2-sink" "/tmp/${uc2_run_id}.log" | tail -4
  grep -iE "Traceback|Exception|ERROR" "/tmp/${uc2_run_id}.log" | head -3
}

run_uc1_and_uc2 j0-l1 /tmp/uc1_devday_start_offsets.json /tmp/uc1_devday_end_offsets.json 1000
run_uc1_and_uc2 j0-l5 /tmp/uc1_devday_start_offsets.json /tmp/uc1_devday_end_offsets.json 5000
run_uc1_and_uc2 j5-l1 /tmp/exp2_jitter_start_offsets.json /tmp/exp2_jitter_end_offsets.json 1000
run_uc1_and_uc2 j5-l5 /tmp/exp2_jitter_start_offsets.json /tmp/exp2_jitter_end_offsets.json 5000
echo "ALL DONE $(date -u +%H:%M:%S)"
