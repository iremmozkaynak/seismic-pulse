#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
echo "code_commit=$COMMIT"

for p in 1 2 4; do
  run_id="uc1-exp5-par${p}"
  docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "/tmp/ckpt_${run_id}" >/dev/null 2>&1
  echo "=== $run_id start $(date -u +%H:%M:%S)"
  /usr/bin/time -f "wall_s=%e max_rss_kb=%M" -o "/tmp/${run_id}.time" \
    timeout 900 .venv/bin/python -m seismic_pulse.streaming.uc1_job \
      --mode bounded --run-id "$run_id" \
      --starting-offsets /tmp/uc1_devday_start_offsets.json \
      --ending-offsets /tmp/uc1_devday_end_offsets.json \
      --checkpoint "/tmp/ckpt_${run_id}" \
      --output-base hdfs://namenode:8020/seismic \
      --code-commit "$COMMIT" --master "local[${p}]" \
      > "/tmp/${run_id}.log" 2>&1
  echo "exit=$? $(date -u +%H:%M:%S)"
  cat "/tmp/${run_id}.time"
  grep -E "uc1-job] finished|provenance" "/tmp/${run_id}.log" | tail -2
  grep -c 'uc1-sink' "/tmp/${run_id}.log"
  grep -iE "Traceback|Exception|ERROR" "/tmp/${run_id}.log" | head -3
done
echo "ALL DONE $(date -u +%H:%M:%S)"
