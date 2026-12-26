#!/usr/bin/env bash
set -uo pipefail
run() {
  echo "=== $1 ==="
  docker exec docker-hiveserver2-1 /opt/hive/bin/beeline -u 'jdbc:hive2://localhost:10000/default' -n hive --silent=true --outputformat=tsv2 -e "$2" 2>&1 | grep -v 'SLF4J\|WARN\|^$\|beeline\|No such file' | tail -40
}
run "profiles by run" "
SELECT run_id, count(*) AS n_rows, count(DISTINCT region_cell) AS cells,
       min(slot_start) AS first_slot, max(slot_start) AS last_slot
FROM region_profiles_pq
GROUP BY run_id ORDER BY run_id"
run "predictions by run" "
SELECT run_id, model_name, model_version, count(*) AS n_rows,
       count(DISTINCT dt) AS days,
       round(avg(prediction), 6) AS mean_forecast,
       round(avg(baseline), 6) AS mean_baseline
FROM predictions_pq
GROUP BY run_id, model_name, model_version
ORDER BY run_id"
run "slots 2018/2019" "
SELECT year(slot_start) AS yr, count(DISTINCT slot_start) AS slots, count(*) AS n_rows
FROM region_profiles_pq
WHERE run_id = 'uc3-bounded-2017-2020-a' AND year(slot_start) IN (2018, 2019)
GROUP BY year(slot_start) ORDER BY yr"
run "first live slot three cells" "
SELECT region_cell, slot_start, n_1d, n_7d, n_30d, n_m3_30d, max_mag_7d,
       hours_since_m3, rate_ratio_7d, fault_km
FROM region_profiles_pq
WHERE run_id = 'uc3-bounded-2017-2020-a'
  AND slot_start = timestamp '2019-07-04 00:00:00'
  AND region_cell IN ('35.5_-118.0', '33.5_-116.5', '34.0_-118.0')
ORDER BY region_cell"
run "matching predictions at first live slot" "
SELECT entity_id, event_ms, round(prediction, 6) AS prediction,
       round(baseline, 6) AS baseline, is_warmup
FROM predictions_pq
WHERE run_id = 'uc3-bounded-2017-2020-a'
  AND event_ms = 1562198400000
  AND entity_id IN ('35.5_-118.0', '33.5_-116.5', '34.0_-118.0')
ORDER BY entity_id"
run "ridgecrest 2019-07-04..07" "
SELECT slot_start, n_1d, n_7d, n_30d, n_m3_30d, round(max_mag_7d,2) AS max_mag_7d,
       round(hours_since_m3,2) AS hours_since_m3, round(rate_ratio_7d,3) AS rate_ratio
FROM region_profiles_pq
WHERE run_id = 'uc3-bounded-2017-2020-a' AND region_cell = '35.5_-118.0'
  AND slot_start >= timestamp '2019-07-03 18:00:00' AND slot_start <= timestamp '2019-07-08 00:00:00'
ORDER BY slot_start"
