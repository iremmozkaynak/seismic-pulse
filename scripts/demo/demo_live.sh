#!/usr/bin/env bash
# Seismic Pulse live demo: replay the M7.1-hour finite topics in live mode,
# show triggers and candidates arriving, and query them in Hive.
#
# Usage:
#   bash scripts/demo/demo_live.sh [TAG]
#   TAG defaults to a UTC timestamp; run ids are demo-uc1-<TAG> / demo-uc2-<TAG>
#   and the fresh trigger topic is seis.uc1.triggers.demo.<TAG>.
#
# Environment overrides:
#   OUTPUT_BASE   default hdfs://namenode:8020/seismic
#   SKIP_HIVE=1   skip MSCK + Hive queries
#   NO_PROVENANCE=1  pass --no-provenance (for throwaway OUTPUT_BASE tests)
#   RUN_SECONDS_UC1 (default 150), RUN_SECONDS_UC2 (default 120)
#
# Prerequisites: Docker stack up (docker_up.sh), topics seis.waveform.chunks.ft,
# seis.catalog.feed.ft and the 16 Hive tables already exist (see README).
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src

TAG="${1:-$(date -u +%Y%m%dT%H%M%SZ)}"
OUTPUT_BASE="${OUTPUT_BASE:-hdfs://namenode:8020/seismic}"
RUN_SECONDS_UC1="${RUN_SECONDS_UC1:-150}"
RUN_SECONDS_UC2="${RUN_SECONDS_UC2:-120}"
COMMIT=$(git rev-parse --short HEAD)
UC1_RUN="demo-uc1-${TAG}"
UC2_RUN="demo-uc2-${TAG}"
TRIG_TOPIC="seis.uc1.triggers.demo.${TAG}"
CKPT1="/tmp/${UC1_RUN}_ckpt"
CKPT2="/tmp/${UC2_RUN}_ckpt"
LOG1="/tmp/${UC1_RUN}.log"
LOG2="/tmp/${UC2_RUN}.log"
PROV_FLAG=""
if [ "${NO_PROVENANCE:-0}" = "1" ]; then PROV_FLAG="--no-provenance"; fi

echo "=== demo tag=$TAG commit=$COMMIT output_base=$OUTPUT_BASE"
echo "=== run ids: $UC1_RUN, $UC2_RUN; trigger topic: $TRIG_TOPIC"

# Fresh checkpoints for this demo run; the trigger topic is new too.
docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash "$CKPT1" "$CKPT2" >/dev/null 2>&1 || true

# ---- 1) UC1 live: 61,200 waveform chunks (M7.1 hour) -> triggers + station health
echo "=== [1/2] starting UC1 live (triggers arriving in $LOG1)"
rm -f "$LOG1"
.venv/bin/python -m seismic_pulse.streaming.uc1_job \
  --mode live --run-id "$UC1_RUN" \
  --topic seis.waveform.chunks.ft --starting-offsets earliest \
  --max-offsets-per-trigger 4000 \
  --trigger-topic "$TRIG_TOPIC" --trigger-partitions 1 \
  --trigger-interval "1 second" --run-seconds "$RUN_SECONDS_UC1" \
  --checkpoint "$CKPT1" --output-base "$OUTPUT_BASE" \
  --code-commit "$COMMIT" --master 'local[2]' $PROV_FLAG \
  > "$LOG1" 2>&1 &
PID1=$!
WAITED=0
while kill -0 "$PID1" 2>/dev/null; do
  sleep 5
  WAITED=$((WAITED + 5))
  LAST=$(grep -E '\[uc1-sink\] batch=' "$LOG1" 2>/dev/null | tail -1)
  echo "  [uc1 +${WAITED}s] ${LAST:-starting Spark...}"
  if [ "$WAITED" -ge 240 ]; then echo "UC1 timed out"; kill -9 "$PID1" 2>/dev/null || true; break; fi
done
wait "$PID1" 2>/dev/null
echo "=== UC1 finished (exit=$?); last lines:"
grep -E '\[uc1-sink\] batch=|\[uc1-job\] (started|finished)|provenance' "$LOG1" | tail -8
grep -iE 'Traceback|Exception|ERROR' "$LOG1" | head -5

# ---- 2) UC2 live: demo triggers + catalog feed slice -> candidates
echo "=== [2/2] starting UC2 live (candidates arriving in $LOG2)"
rm -f "$LOG2"
.venv/bin/python -m seismic_pulse.streaming.uc2_job \
  --mode live --run-id "$UC2_RUN" \
  --trigger-topic "$TRIG_TOPIC" --catalog-topic seis.catalog.feed.ft \
  --starting-offsets earliest --max-offsets-per-trigger 56000 \
  --trigger-interval "1 second" --run-seconds "$RUN_SECONDS_UC2" \
  --checkpoint "$CKPT2" --output-base "$OUTPUT_BASE" \
  --code-commit "$COMMIT" --master 'local[2]' $PROV_FLAG \
  > "$LOG2" 2>&1 &
PID2=$!
WAITED=0
while kill -0 "$PID2" 2>/dev/null; do
  sleep 5
  WAITED=$((WAITED + 5))
  LAST=$(grep -E '\[uc2-sink\] batch=' "$LOG2" 2>/dev/null | tail -1)
  echo "  [uc2 +${WAITED}s] ${LAST:-starting Spark...}"
  if [ "$WAITED" -ge 300 ]; then echo "UC2 timed out"; kill -9 "$PID2" 2>/dev/null || true; break; fi
done
wait "$PID2" 2>/dev/null
echo "=== UC2 finished (exit=$?); last lines:"
grep -E '\[uc2-sink\] batch=|\[uc2-job\] (started|finished)|provenance' "$LOG2" | tail -10
grep -iE 'Traceback|Exception|ERROR' "$LOG2" | head -5

# ---- 3) Hive: register new partitions and query the demo run ids
if [ "${SKIP_HIVE:-0}" != "1" ]; then
  echo "=== [Hive] MSCK REPAIR + queries for $UC1_RUN / $UC2_RUN"
  BEELINE=(docker exec docker-hiveserver2-1 /opt/hive/bin/beeline \
    -u jdbc:hive2://localhost:10000/default -n hive --silent=true --outputformat=tsv2)
  "${BEELINE[@]}" -e "MSCK REPAIR TABLE triggers_avro; MSCK REPAIR TABLE station_health_avro; MSCK REPAIR TABLE candidates_avro;" 2>&1 \
    | grep -vE 'SLF4J|WARN|No such file|Starting|Hive Session|^$' | tail -8
  echo "--- UC1 triggers by kind"
  "${BEELINE[@]}" -e "SELECT kind, COUNT(*) AS n FROM triggers_avro WHERE run_id='${UC1_RUN}' GROUP BY kind ORDER BY kind;" 2>&1 \
    | grep -vE 'SLF4J|WARN|No such file|^$'
  echo "--- UC1 station health rows"
  "${BEELINE[@]}" -e "SELECT COUNT(*) AS health_rows FROM station_health_avro WHERE run_id='${UC1_RUN}';" 2>&1 \
    | grep -vE 'SLF4J|WARN|No such file|^$'
  echo "--- UC2 candidates by final state"
  "${BEELINE[@]}" -e "SELECT state, COUNT(*) AS n FROM candidates_avro WHERE run_id='${UC2_RUN}' GROUP BY state ORDER BY state;" 2>&1 \
    | grep -vE 'SLF4J|WARN|No such file|^$'
  echo "--- UC2 distinct candidates and rows"
  "${BEELINE[@]}" -e "SELECT COUNT(*) AS rows_total, COUNT(DISTINCT candidate_id) AS candidates FROM candidates_avro WHERE run_id='${UC2_RUN}';" 2>&1 \
    | grep -vE 'SLF4J|WARN|No such file|^$'
  if [ "${NO_PROVENANCE:-0}" != "1" ]; then
    echo "--- experiment_runs provenance rows"
    "${BEELINE[@]}" -e "SELECT run_id, run_kind, code_commit, start_time, end_time FROM experiment_runs WHERE run_id IN ('${UC1_RUN}','${UC2_RUN}') ORDER BY run_id;" 2>&1 \
      | grep -vE 'SLF4J|WARN|No such file|^$'
  fi
fi
echo "=== demo done: $UC1_RUN, $UC2_RUN"
