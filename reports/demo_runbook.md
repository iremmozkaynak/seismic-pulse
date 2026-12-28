
# Live demo runbook (30 December 2026)

The live demo replays the **M7.1 hour slice** in live mode, shows triggers and candidates
arriving, and queries them in Hive. It uses the same code as the experiments; only the
run ids are new (`demo-uc1-<TAG>`, `demo-uc2-<TAG>`), so committed evidence (Sections
7–8 of the report) is never overwritten. The demo adds rows under `/seismic/live/...`
for the new run ids and two `experiment_runs` rows; Hive queries filter by `run_id`.

## 0. Before the demo (do once, 2–3 minutes before)

```bash
# Start existing containers only (never recreate them — HDFS lives in the container FS).
wsl -d Ubuntu-24.04 -- bash /mnt/c/Users/Adnan/AppData/Local/Temp/opencode/docker_up.sh
# or, from WSL: docker start docker-namenode-1 docker-datanode-1 docker-kafka-1 \
#                       docker-metastore-1 docker-hiveserver2-1

# Wait until HiveServer2 answers (takes ~1–2 min after a cold start):
docker exec docker-hiveserver2-1 /opt/hive/bin/beeline \
  -u jdbc:hive2://localhost:10000/default -n hive --silent=true \
  --outputformat=tsv2 -e "SELECT COUNT(*) FROM experiment_runs;"

# Sanity: HDFS contracts and the finite topics used by the demo
docker exec docker-namenode-1 hdfs dfs -ls /seismic
```

Data already in place (created by `scripts/experiments/ft_prepare.sh`, never modified by
the demo): `seis.waveform.chunks.ft` (61,200 messages, 12 partitions, 2019-07-06
02:45–03:45 UTC) and `seis.catalog.feed.ft` (110,626 messages, 1 partition). The demo
creates a fresh trigger topic `seis.uc1.triggers.demo.<TAG>` and fresh HDFS checkpoints
under `/tmp/`.

## 1. One-command live demo

```bash
cd ~/seismic-pulse
bash scripts/demo/demo_live.sh "$(date -u +%Y%m%dT%H%M%SZ)"
```

What happens (about 5 minutes; the job `--run-seconds` are fixed windows — triggers
appear from ~1 min, UC2 batch 0 at ~2.8 min and batch 1 at ~3 min):

1. **UC1 live** (`uc1_job --mode live --topic seis.waveform.chunks.ft --starting-offsets
   earliest --max-offsets-per-trigger 4000 --run-seconds 150`): reads the 61,200
   waveform chunks as fast as the 1 s micro-batch cadence allows, writes
   `triggers_avro` and `station_health_avro` under `/seismic/live/`, and republishes
   `TRIGGER_ON` rows to `seis.uc1.triggers.demo.<TAG>`. Every 5 s the script prints the
   latest `[uc1-sink] batch=` line, e.g. `counts={'station_health': 20, 'trigger': 26}`.
2. **UC2 live** (`uc2_job --mode live --trigger-topic seis.uc1.triggers.demo.<TAG>
   --catalog-topic seis.catalog.feed.ft --starting-offsets earliest
   --max-offsets-per-trigger 56000 --run-seconds 120`): two event-time-aligned
   micro-batches (the fix from Section 8.4); batch 0 writes 70 rows and batch 1 writes
   136 rows to `candidates_avro`. The script prints the latest `[uc2-sink] batch=` line.
3. **Hive**: `MSCK REPAIR TABLE` on the three Avro tables, then counts by kind / state
   and the `experiment_runs` rows for `demo-uc1-<TAG>` and `demo-uc2-<TAG>`.

Expected result (same as the exp-4 reference runs, and verified in a rehearsal on
28 Dec 2026): UC1 **230 `TRIGGER_ON` + 230 `TRIGGER_OFF`** and **300 station-health
rows** (5 stations × 60 min); UC2 **206 candidate rows / 73 distinct candidates** with
final states `DISCARDED` 46, `REVISED` 25, `UNMATCHED` 2 (batch 0: 70 rows, batch 1:
136 rows); one provenance row per demo job.

## 2. What to show while it runs

Open two extra WSL terminals (or run these before the script):

```bash
# Triggers arriving in live mode:
tail -f /tmp/demo-uc1-<TAG>.log | grep -E '\[uc1-sink\] batch=|\[uc1-job\]'
# Candidates arriving in live mode:
tail -f /tmp/demo-uc2-<TAG>.log | grep -E '\[uc2-sink\] batch=|\[uc2-job\]'
```

Talking points: same Structured Streaming job as bounded mode (`--mode live` vs
`--mode bounded`); Avro live / Parquet bounded sinks; event-time watermark shift +
heartbeats; trigger topic feeds UC2; candidates go through
`PRELIMINARY → CONFIRMED → PENDING_VALIDATION → MATCHED/UNMATCHED` (and `REVISED`).

## 3. Manual Hive queries (if asked)

```bash
BEELINE='docker exec docker-hiveserver2-1 /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --outputformat=tsv2'
# count triggers by kind for the demo run
$BEELINE -e "SELECT kind, COUNT(*) AS n FROM triggers_avro WHERE run_id='demo-uc1-<TAG>' GROUP BY kind ORDER BY kind;"
# count candidates by final state for the demo run
$BEELINE -e "SELECT state, COUNT(*) AS n FROM candidates_avro WHERE run_id='demo-uc2-<TAG>' GROUP BY state ORDER BY state;"
# provenance rows written by the demo jobs
$BEELINE -e "SELECT run_id, run_kind, rule_version, code_commit, start_time, end_time FROM experiment_runs WHERE run_id LIKE 'demo-%' ORDER BY run_id;"
# the canonical bounded dev-day evidence is unchanged (filter by run id)
$BEELINE -e "SELECT run_id, kind, COUNT(*) FROM triggers_pq WHERE run_id='uc1-bounded-dev-day-a' GROUP BY run_id, kind;"
```

Hive table counts shown in the report (`reports/figures/hive_table_counts.png`) are the
counts at evidence-extraction time (28 Dec 2026); after the demo, the two `demo-*` run
ids add rows to the live Avro tables and to `experiment_runs`, and every report metric
is still reproducible by filtering on the published run ids.

## 4. Fallback (if the live cluster is slow on demo day)

The bounded reference runs on the same `.ft` topics take ~1–2 minutes each and are
already in Hive under fixed run ids:

| Use case | Run id to show |
|---|---|
| UC1 triggers + health | `uc1-bounded-m71-slice-a` / `uc1-live-ft-m71-b` |
| UC2 candidates | `uc2-bounded-m71-slice-a` / `uc2-live-ft-m71-c` |
| UC4 predictions (live M7.1 hour) | `uc4-live-ft-m71-a` / `uc4-live-speed1-m71-c` |
| UC3 live feed | `uc3-live-ft-feed-a` / `uc3-live-feed-2019-a` |

For a throwaway rehearsal that writes **nothing** to `/seismic` or `experiment_runs`:

```bash
OUTPUT_BASE=hdfs://namenode:8020/tmp_demo_check NO_PROVENANCE=1 SKIP_HIVE=1 \
  bash scripts/demo/demo_live.sh rehearsal
# cleanup: docker exec docker-namenode-1 hdfs dfs -rm -r -f -skipTrash /tmp_demo_check \
#          /tmp/demo-uc1-rehearsal_ckpt /tmp/demo-uc2-rehearsal_ckpt
```
