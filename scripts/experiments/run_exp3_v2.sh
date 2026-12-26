#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
COMMIT=$(git rev-parse --short HEAD)
echo "code_commit=$COMMIT start $(date -u +%H:%M:%S)"

# 1) train UC4 eew_magnitude v2: detector threshold 3.5 and new defaulted field max_log_pd
timeout 2400 .venv/bin/python -m seismic_pulse.jobs.uc4_train \
  --run-id uc4-train-v2-a --model-version v2 --feature-version uc4_v2 \
  --trigger-on-ratio 3.5 --trigger-off-ratio 1.5 \
  --exclusions-out reports/data/uc4_v2_training_exclusions.json \
  --diagnostics-out reports/data/uc4_v2_training_rows.json \
  --workers 4 --master 'local[2]' --code-commit "$COMMIT" \
  > /tmp/uc4_train_v2_a.log 2>&1
echo "train v2 exit=$? $(date -u +%H:%M:%S)"
grep -E '\[uc4-train\]|Traceback|Exception|ERROR' /tmp/uc4_train_v2_a.log | tail -14
if [ ! -f configs/models/eew_magnitude_v2.json ]; then
  echo "v2 model file missing; aborting exp3"
  exit 1
fi

# 2) UC1 bounded v2 over the dev day (rule change only: TRIGGER_ON 4.0 -> 3.5)
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash /tmp/ckpt_uc1_bounded_v2_dev_day_a >/dev/null 2>&1
timeout 1200 .venv/bin/python -m seismic_pulse.streaming.uc1_job \
  --mode bounded --run-id uc1-bounded-v2-dev-day-a \
  --config configs/rules/uc1_v2.json --rule-version v2 \
  --starting-offsets /tmp/uc1_devday_start_offsets.json \
  --ending-offsets /tmp/uc1_devday_end_offsets.json \
  --checkpoint /tmp/ckpt_uc1_bounded_v2_dev_day_a \
  --output-base hdfs://namenode:8020/seismic \
  --code-commit "$COMMIT" --master 'local[2]' \
  > /tmp/uc1_bounded_v2_dev_day_a.log 2>&1
echo "uc1 v2 bounded exit=$? $(date -u +%H:%M:%S)"
grep -E 'uc1-job] finished|provenance' /tmp/uc1_bounded_v2_dev_day_a.log | tail -3
grep -iE 'Traceback|Exception|ERROR' /tmp/uc1_bounded_v2_dev_day_a.log | head -3

# 3) UC4 bounded v2 over the same dev day (rule v2 + model v2)
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash /tmp/uc4_ckpt_bounded_v2_dev_day_a >/dev/null 2>&1
timeout 2400 .venv/bin/python -m seismic_pulse.streaming.uc4_job \
  --mode bounded --run-id uc4-bounded-v2-dev-day-a \
  --config configs/rules/uc4_v2.json --rule-version v2 \
  --model-path configs/models/eew_magnitude_v2.json \
  --starting-offsets /tmp/uc1_devday_start_offsets.json \
  --ending-offsets /tmp/uc1_devday_end_offsets.json \
  --checkpoint /tmp/uc4_ckpt_bounded_v2_dev_day_a \
  --output-base hdfs://namenode:8020/seismic \
  --max-offsets-per-trigger 30000 --master 'local[2]' \
  --code-commit "$COMMIT" \
  > /tmp/uc4_bounded_v2_dev_day_a.log 2>&1
echo "uc4 v2 bounded exit=$? $(date -u +%H:%M:%S)"
grep -E 'uc4-job] finished|provenance|uc4-sink' /tmp/uc4_bounded_v2_dev_day_a.log | tail -5
grep -iE 'Traceback|Exception|ERROR' /tmp/uc4_bounded_v2_dev_day_a.log | head -3

# 4) UC4 live v2 from earliest offsets on the finite copied M7.1 hour slice,
#    beside the v1 live run (rule_version=v2, model_version=v2)
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash /tmp/uc4_ckpt_live_v2_m71_a >/dev/null 2>&1
timeout 600 .venv/bin/python -m seismic_pulse.streaming.uc4_job \
  --mode live --run-id uc4-live-v2-m71-a \
  --topic seis.waveform.chunks.ft --starting-offsets earliest \
  --config configs/rules/uc4_v2.json --rule-version v2 \
  --model-path configs/models/eew_magnitude_v2.json \
  --checkpoint /tmp/uc4_ckpt_live_v2_m71_a \
  --output-base hdfs://namenode:8020/seismic \
  --max-offsets-per-trigger 6000 --trigger-interval "1 second" --run-seconds 120 \
  --code-commit "$COMMIT" --master 'local[2]' \
  > /tmp/uc4_live_v2_m71_a.log 2>&1
echo "uc4 v2 live exit=$? $(date -u +%H:%M:%S)"
grep -E 'uc4-job] (started|finished)|provenance|uc4-sink' /tmp/uc4_live_v2_m71_a.log | tail -8
grep -iE 'Traceback|Exception|ERROR' /tmp/uc4_live_v2_m71_a.log | head -3
echo "ALL DONE $(date -u +%H:%M:%S)"
