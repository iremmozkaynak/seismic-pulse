#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
.venv/bin/python scripts/experiments/independent_uc3_check.py | tee reports/data/uc3_independent_check.txt
echo "==== hive region_profiles_pq at first live slot (2019-07-04 00:00:00)"
BEELINE="docker exec docker-hiveserver2-1 /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --outputformat=tsv2"
$BEELINE -e "SELECT region_cell, slot_start, n_1d, n_7d, n_30d, n_m3_30d, ROUND(max_mag_7d,3) AS max_mag_7d, ROUND(hours_since_m3,3) AS hours_since_m3, ROUND(rate_ratio_7d,3) AS rate_ratio_7d FROM region_profiles_pq WHERE run_id='uc3-bounded-2017-2020-a' AND slot_start = timestamp '2019-07-04 00:00:00' AND region_cell IN ('35.5_-118.0','33.5_-116.5','34.0_-118.0') ORDER BY region_cell;" 2>&1 | grep -vE 'SLF4J|WARN|^$|Connecting|Connected|Driver|Transaction|Beeline|Scan|Closing|Hive|JDBC|_c0|rows selected|No such file' | tee reports/data/uc3_hive_first_live_slot_three_cells.tsv
echo "==== hive prediction at first live slot"
$BEELINE -e "SELECT entity_id, event_ms, ROUND(prediction,6) AS prediction, ROUND(baseline,6) AS baseline, is_warmup FROM predictions_pq WHERE run_id='uc3-bounded-2017-2020-a' AND event_ms=1562198400000 AND entity_id IN ('35.5_-118.0','33.5_-116.5','34.0_-118.0') ORDER BY entity_id;" 2>&1 | grep -vE 'SLF4J|WARN|^$|Connecting|Connected|Driver|Transaction|Beeline|Scan|Closing|Hive|JDBC|_c0|rows selected|No such file' | tee reports/data/uc3_hive_first_live_slot_predictions.tsv
