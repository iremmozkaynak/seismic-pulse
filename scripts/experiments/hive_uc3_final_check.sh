#!/usr/bin/env bash
set -uo pipefail
run() {
  echo "=== $1 ==="
  docker exec docker-hiveserver2-1 /opt/hive/bin/beeline -u 'jdbc:hive2://localhost:10000/default' -n hive --silent=true --outputformat=tsv2 -e "$2" 2>&1 | grep -v 'SLF4J\|WARN\|^$\|beeline\|No such file' | tail -50
}
run "msck all" "
MSCK REPAIR TABLE region_profiles_pq;
MSCK REPAIR TABLE predictions_pq;
MSCK REPAIR TABLE predictions_avro;"
run "contract counts" "
SELECT 'region_profiles_pq' AS tbl, count(*) AS n FROM region_profiles_pq
UNION ALL SELECT 'predictions_pq', count(*) FROM predictions_pq
UNION ALL SELECT 'predictions_avro', count(*) FROM predictions_avro"
run "profiles per run" "
SELECT run_id, count(*) AS n_rows, count(DISTINCT region_cell) AS cells,
       min(slot_start) AS first_slot, max(slot_start) AS last_slot
FROM region_profiles_pq GROUP BY run_id ORDER BY run_id"
run "bounded predictions per run" "
SELECT run_id, model_name, model_version, count(*) AS n_rows,
       round(avg(prediction), 6) AS mean_forecast, round(avg(baseline), 6) AS mean_baseline
FROM predictions_pq GROUP BY run_id, model_name, model_version ORDER BY run_id"
run "live predictions per run" "
SELECT run_id, model_name, model_version, count(*) AS n_rows,
       round(avg(prediction), 6) AS mean_forecast, round(avg(baseline), 6) AS mean_baseline
FROM predictions_avro GROUP BY run_id, model_name, model_version ORDER BY run_id"
run "live vs bounded ridgecrest M7.1 slot" "
SELECT 'bounded' AS mode, entity_id, event_ms, round(prediction, 6) AS prediction,
       round(baseline, 6) AS baseline, is_warmup
FROM predictions_pq
WHERE run_id = 'uc3-bounded-feed-2019-a' AND entity_id = '35.5_-118.0'
  AND event_ms = 1562392800000
UNION ALL
SELECT 'live' AS mode, entity_id, event_ms, round(prediction, 6) AS prediction,
       round(baseline, 6) AS baseline, is_warmup
FROM predictions_avro
WHERE run_id = 'uc3-live-feed-2019-a' AND entity_id = '35.5_-118.0'
  AND event_ms = 1562392800000"
run "experiment_runs recent" "
SELECT run_id, track, run_kind, rule_version, feature_version, model_versions, replay_speed, code_commit
FROM experiment_runs ORDER BY start_time"
