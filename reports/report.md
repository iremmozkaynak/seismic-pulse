# Seismic Pulse — Term Project Report

**Track A — Apache Spark Structured Streaming**

| Group member | Student number |
|---|---|
| _{{NAME_1}}_ | _{{NUMBER_1}}_ |
| _{{NAME_2}}_ | _{{NUMBER_2}}_ |
| _{{NAME_3}}_ | _{{NUMBER_3}}_ |
| _{{NAME_4}}_ | _{{NUMBER_4}}_ |

Repository: `https://github.com/iremmozkaynak/seismic-pulse`, branch `main`.
Project dates: 21–30 December 2026. All times are UTC. All evidence rows, run ids and
scorer outputs quoted below come from the runs committed under `reports/data/` and from the
Hive tables of this deployment (Section 5.6).

> **Scope and honesty note.** The full tier (40 stations × 14 days, ~4.8 billion samples)
> does not fit on the 16-core / 7.5 GB WSL2 laptop used for this project. Everything was
> built, tested and measured on the **Dev tier** (5 stations: CLC, JRC2, SLA, SRT, TOW2;
> dev day 2019-07-06; UC3/UC4 history from the fixed assets) plus the two fixed
> `--speed 1` windows (M6.4 2019-07-04 17:00–18:00 UTC and M7.1 2019-07-06 02:45–03:45 UTC).
> Section 9 states every limitation explicitly; no number in this report was produced at
> full tier.

---

## 1. Track and why we chose it

We chose **Track A — Apache Spark Structured Streaming 4.0.1** (PySpark).

* **One engine for streaming and the ML platform.** The project needs stateful event-time
  stream processing (UC1–UC4) *and* a shared ML platform with bounded training (linear and
  logistic models). Spark gives both: `transformWithStateInPandas` for keyed state and
  event-time timers, and Spark MLlib (`LinearRegression`, `LogisticRegression`) for the
  bounded training jobs, all in Python. No second runtime or build toolchain was needed.
* **Same code for live and bounded (Kappa).** The four streaming jobs read Kafka through
  the same structured-streaming query in both modes (`--mode live` vs `--mode bounded`).
  Bounded mode uses the same query with `Trigger.AvailableNow` plus a deterministic
  end-offset bound captured at start (Spark 4.0.1's Kafka source has no `endingOffsets`
  option, so the stream is filtered to offsets below the snapshot). State, timers and
  feature functions are identical; only the sink format differs (Avro live, Parquet
  bounded) and sink format is the only thing the `--mode` flag changes for output.
* **The stack was already specified.** Kafka 4.1 (KRaft), HDFS 3.4 and Hive 4.0.1 are
  common to all tracks and were supplied as Docker services. Spark connects to them from
  the WSL host without extra infrastructure. Dynamic allocation is not available in local
  mode, but `local[1]`, `local[2]`, `local[4]` cover experiment 5's parallelism sweep.
* **Trade-offs we accepted.** Structured Streaming is micro-batch, so the 1-second trigger
  gives second-scale, not per-record, latency; Python workers add serialisation overhead
  and memory pressure on a 7.5 GB machine; and the sink API is at-least-once per
  `foreachBatch` (Section 8.4), which we handle by deterministic logical keys and
  reconciliation rather than exactly-once file commits. Kafka Streams (Track B) would give
  per-record low latency and exactly-once v2 but has no bounded mode or HDFS writer and
  would force JVM/Scala; Flink (Track C) has true event-time timers and a bounded source in
  streaming mode, but more API churn (1.x → 2.x) and an extra service. For a Python ML
  platform on a laptop, Spark was the lowest-risk complete choice.

---

## 2. Technology spike

Before building the full jobs we proved the risky mechanics on a few minutes of Dev data.
Each item below was verified with the same code that the final jobs use.

1. **Keyed state with event-time timers on a quiet partition.** `uc1_job` uses
   `transformWithStateInPandas` keyed by `seed_id`, with `timeMode="eventTime"`. Each
   station's state is one JSON blob (`ChannelState`), so per-channel state is only a few
   numbers plus the small pending-chunk list. Heartbeats (`type="heartbeat"`, null key) are
   routed to a sentinel key (`__heartbeat__`) purely to advance Spark's global watermark,
   so timers fire on quiet partitions where no chunk arrives. Registered timers are placed
   at `deadline - D` while the processor's core watermark is shifted by
   `D = 86_400_000 ms` (`WATERMARK_DELAY = "86400 seconds"`); this is a deliberate
   workaround for Spark's micro-batch watermark semantics and is documented in
   `uc1_stateful.py`. Verified: pending chunks are released on time when the watermark
   passes `end + L`, station-health minutes fire on quiet stations, and no heartbeat ever
   enters the signal.
2. **Same job live and bounded with identical logical output.** `uc1_job`–`uc4_job` accept
   `--mode live` or `--mode bounded`. Bounded runs snapshot Kafka end offsets at start and
   filter with `offset_bound_filter`; they stop through `Trigger.AvailableNow`. Verified on
   the dev day and on a copied M7.1 hour slice: reconciliation of logical keys and values
   gives 0 mismatches (Section 8.1).
3. **Avro that Hive can read, and schema resolution.** Live sinks write Avro
   (`deflate` codec so the official scorer's `fastavro` reads them without Snappy);
   bounded sinks write Parquet (`snappy`). External Hive tables `triggers_avro`,
   `candidates_avro`, `station_health_avro`, `predictions_avro` read `/seismic/live/...`
   via `MSCK REPAIR TABLE`; the bounded tables (`*_pq`) read `/seismic/bounded/...`.
   Verified with beeline queries and, for v2, with an Avro schema-resolution test: an old
   file without `max_log_pd` reads as `NULL` through the same Hive table after
   `ALTER TABLE ... ADD COLUMNS`.
4. **Kafka/HDFS/Hive topology.** Five containers from the course compose file plus our
   override: `apache/kafka:4.1.0` (KRaft, host port 9092), `apache/hadoop:3.4.1`
   NameNode/DataNode (`hdfs://namenode:8020`, host ports 8020/9870, DataNode transfer
   port 9866 exposed by the override so Spark on the WSL host can write), and
   `apache/hive:4.0.1` metastore + HiveServer2 (beeline at `jdbc:hive2://localhost:10000`).
   Versions used: Spark 4.0.1, Python 3.11.18, Kafka 4.1.0, Hadoop 3.4.1, Hive 4.0.1.
5. **Operational lesson (data loss incident).** HDFS containers keep their data in the
   container filesystem (no named volumes). A Docker Desktop restart followed by a
   compose `up` recreated the NameNode container, which formatted a fresh HDFS (new
   cluster id); the DataNode then had a stale cluster id and was recreated too. We fixed
   the root cause with `docker/docker-compose.override.yml`
   (`ENSURE_NAMENODE_DIR=/tmp/hadoop-hadoop/dfs/name`, the path the image actually uses,
   so the entrypoint does not reformat on start), restored the HDFS data from local
   exports, re-applied the Hive DDL, restored the UC4 model registry row from the
   restored model artifact, and re-ran the UC4 training job to verify the pipeline on
   the restored cluster (Section 6.4). This incident is the reason the fault-tolerance
   experiment (Section 8.4) is reported with the guarantees the sinks actually provide.

---

## 3. Architecture and deployment

```
 course-assets-v1/producers/waveform_producer.py      course-assets-v1/producers/catalog_producer.py
        (--stations dev, --speed 1|60|max, --jitter)            (--start 2019-06-04, slot ticks, revisions)
                    │                                                        │
                    ▼                                                        ▼
   Kafka (KRaft) ┌──────────────────────────┐               ┌───────────────────────────────┐
                 │ seis.waveform.chunks     │ 12 partitions │ seis.catalog.feed  (1 part.)  │
                 │ (chunks + 1 heartbeat/s  │ ~61,200 msgs  │ 110,626 msgs 2019-06-04 →     │
                 │  per partition)          │ per hour      │ 2019-07-18; revisions + ticks │
                 └────────────┬─────────────┘               └──────────────┬────────────────┘
                              │                                            │
                              ▼                                            │
                 ┌──────────────────────────┐   TRIGGER_ON JSON             │
                 │ Spark job uc1_job        │──────────────► Kafka topic ───┤
                 │ (local[2]/[p], stateful  │   seis.uc1.triggers           │
                 │  keyed by seed_id)       │   (+ test topics *.ft, *.ft.b,│
                 └────────────┬─────────────┘    *.exp2.<tag>)              │
                              │                                            │
                              ▼                                            │
       triggers_avro / station_health_avro / late_chunks                   │
                              │                                            │
                              ▼                                            ▼
                 ┌──────────────────────────┐    catalog + triggers        │
                 │ Spark job uc2_job        │◄──────────────────────────────┘
                 │ (stateful, one global key│
                 │  Engine JSON in chunks)  │
                 └────────────┬─────────────┘
                              │ candidates_avro (PRELIMINARY → CONFIRMED → PENDING_VALIDATION
                              │                   → MATCHED/UNMATCHED, REVISED, DISCARDED)
                              ▼
   ┌──────────────────────────┐        ┌──────────────────────────┐
   │ Spark job uc3_job        │        │ Spark job uc4_job        │
   │ catalog feed → 140 cells │        │ waveform chunks → UC1+UC2│
   │ every 6 h (slot ticks)   │        │ internals → PRELIMINARY  │
   │ forecast_m3_7d (JSON)    │        │ → eew_magnitude (JSON)   │
   └────────────┬─────────────┘        └────────────┬─────────────┘
                │ predictions_avro + region_profiles_pq                │ predictions_avro + candidates_avro
                ▼                                                     ▼
   HDFS  hdfs://namenode:8020/seismic/
         ├── live/<table>/...                 Avro, deflate    (partitioned by rule_version/dt or model_name/model_version/dt)
         ├── bounded/<table>/...              Parquet, snappy  (partitioned by rule_version/dt or model_name/model_version/dt)
         └── ml/{training_sets,models,model_registry,model_labels,model_evaluations}
                │
                ▼
   Hive 4.0.1 external tables (16 tables, configs/hive/seismic_pulse_tables.hql)
                │
                ├── beeline / Hive queries (evidence, screenshots)
                └── course-assets-v1/scorer/scorer.py (official metrics, reads the export tree)
```

Spark runs on the WSL host (not a container) against Kafka on `localhost:9092` and HDFS at
`hdfs://namenode:8020`. Live and bounded outputs of a job never overwrite each other: live
goes to `/seismic/live/<contract table>/`, bounded to `/seismic/bounded/<contract table>/`.
The contract tables and their partitions are listed in Section 5.2. The ML jobs
(`uc3_train`, `uc4_train`, `ml_delayed_join`) are bounded Spark jobs reading the same
HDFS/asset files and writing under `/seismic/ml/`.

---

## 4. How to run everything

All commands are run inside WSL (Ubuntu 24.04) from `~/seismic-pulse`. The Python
environment is `.venv` (Python 3.11: `pyspark==4.0.1`, `confluent-kafka`, `fastavro`,
`pyarrow`, `pandas`, `numpy`, `pytest`). Every module is run with `PYTHONPATH=src`.

### 4.1 Cluster

```bash
cd ~/seismic-pulse/course-assets-v1/docker
docker compose -f docker-compose.yml -f ../../docker/docker-compose.override.yml up -d
# Kafka 4.1 (KRaft) :9092 · NameNode UI :9870 / RPC :8020 · DataNode :9866 · HiveServer2 :10000
# If the containers already exist and are stopped (HDFS data lives in the container FS,
# no named volumes), start them instead of recreating them:
docker start docker-namenode-1 docker-datanode-1 docker-kafka-1 docker-metastore-1 docker-hiveserver2-1
```

### 4.2 Hive DDL

```bash
# create/refresh the external tables under /seismic/ (16 tables: contract,
# side outputs, ML tables; DDL is idempotent):
docker exec -i docker-hiveserver2-1 /opt/hive/bin/beeline \
  -u jdbc:hive2://localhost:10000/default -n hive \
  < configs/hive/seismic_pulse_tables.hql
# v2 migration (already applied in this deployment; do NOT re-run blindly):
#   configs/hive/v2_migration.hql  adds nullable max_log_pd to predictions_avro,
#   predictions_pq, training_sets with ALTER TABLE ... ADD COLUMNS
# register new partitions after any run:
#   beeline -e "MSCK REPAIR TABLE predictions_avro;"   (similarly for every partitioned table)
```

### 4.3 Producers (reference producers from `course-assets-v1/producers/`)

```bash
# dev-day replay (jitter 0), as used for the bounded dev-day runs:
.venv/bin/python course-assets-v1/producers/waveform_producer.py \
  --stations dev --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max \
  --log /tmp/uc1_devday_producer.jsonl
# catalogue feed (dev slice 2019-06-04 → 2019-07-18; warm-up from 2019-06-04):
.venv/bin/python course-assets-v1/producers/catalog_producer.py \
  --start 2019-06-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max \
  --log /tmp/catalog_dev_producer.jsonl

# speed-1 latency window (M7.1 shown; same pattern for M6.4 2019-07-04T17:00:00Z–18:00:00Z):
.venv/bin/python course-assets-v1/producers/waveform_producer.py \
  --stations dev --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z --speed 1 \
  --log /tmp/uc4_m71c_speed1_producer.jsonl        # first line carries replay_offset_ms
# snapshot the Kafka offsets BEFORE starting the producer and pass them as --starting-offsets:
#   .venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/uc4_m71c_start_offsets.json
```

`--jitter <s> --seed <n>` add delayed chunks for experiment 2. The catalog topic holds the
dev slice (`seis.catalog.feed`, 110,626 messages); `seis.catalog.history` (217,803
messages) is the 2017–2020 feed used for the UC3 bounded history backtest.

### 4.4 Streaming jobs (same code in live and bounded mode)

```bash
export PYTHONPATH=src

# UC1 bounded (dev day), publishing TRIGGER_ON rows on a derived topic:
.venv/bin/python -m seismic_pulse.streaming.uc1_job --mode bounded \
  --run-id uc1-bounded-dev-day-a \
  --starting-offsets /tmp/uc1_devday_start_offsets.json \
  --ending-offsets   /tmp/uc1_devday_end_offsets.json \
  --lateness-ms 1000 --trigger-topic seis.uc1.triggers --trigger-partitions 1 \
  --checkpoint /tmp/uc1_ckpt_bounded_dev_day_a \
  --output-base hdfs://namenode:8020/seismic --code-commit "$(git rev-parse --short HEAD)" --master 'local[6]'

# UC1 live (e.g. M7.1 hour slice; bounded end = offset snapshot taken at start):
.venv/bin/python -m seismic_pulse.streaming.uc1_job --mode live --run-id <run-id> \
  --topic seis.waveform.chunks --starting-offsets earliest --max-offsets-per-trigger 4000 \
  --trigger-interval "1 second" --run-seconds <wall-seconds> --trigger-topic seis.uc1.triggers \
  --checkpoint /tmp/<checkpoint> --output-base hdfs://namenode:8020/seismic --master 'local[2]'

# UC2 bounded / live (two Kafka sources: trigger topic + catalog topic):
.venv/bin/python -m seismic_pulse.streaming.uc2_job --mode bounded --run-id uc2-bounded-dev-day-a \
  --trigger-topic seis.uc1.triggers --catalog-topic seis.catalog.feed \
  --starting-offsets earliest --ending-offsets <json or file with trigger and catalog end offsets> \
  --checkpoint /tmp/ckpt_uc2_bounded_dev_day_a --output-base hdfs://namenode:8020/seismic --master 'local[2]'
# live: --mode live --trigger-topic ... --catalog-topic ... --starting-offsets earliest \
#       --trigger-interval "1 second" --run-seconds <wall-seconds>

# UC3 bounded history backtest (2017–2020), feed run, live feed run:
.venv/bin/python -m seismic_pulse.streaming.uc3_job --mode bounded --run-id uc3-bounded-2017-2020-a \
  --catalog-topic seis.catalog.history --warmup-until 2018-01-01T00:00:00Z \
  --starting-offsets earliest --ending-offsets '{"seis.catalog.history":{"0":217803}}' \
  --checkpoint /tmp/uc3_ckpt_bounded_history_a --output-base hdfs://namenode:8020/seismic --master 'local[2]'
# feed bounded: --catalog-topic seis.catalog.feed --ending-offsets '{"seis.catalog.feed":{"0":110626}}'
#               --warmup-until 2019-07-04T00:00:00Z   (run id uc3-bounded-feed-2019-a)
# feed live   : --mode live --catalog-topic seis.catalog.feed --starting-offsets earliest \
#               --warmup-until 2019-07-04T00:00:00Z --trigger-interval "1 second" --run-seconds 150

# UC4 bounded dev day and live speed-1 windows:
.venv/bin/python -m seismic_pulse.streaming.uc4_job --mode bounded --run-id uc4-bounded-dev-day-a \
  --config configs/rules/uc4_v1.json --model-path configs/models/eew_magnitude_v1.json \
  --starting-offsets /tmp/uc1_devday_start_offsets.json \
  --ending-offsets   /tmp/uc1_devday_end_offsets.json \
  --max-offsets-per-trigger 30000 --checkpoint /tmp/uc4_ckpt_bounded_dev_day_a \
  --output-base hdfs://namenode:8020/seismic --code-commit "$(git rev-parse --short HEAD)" --master 'local[2]'
# live speed-1 (M7.1; wrapper scripts/experiments/run_uc4_speed1_m71c.sh):
.venv/bin/python -m seismic_pulse.streaming.uc4_job --mode live --run-id uc4-live-speed1-m71-c \
  --starting-offsets /tmp/uc4_m71c_start_offsets.json --checkpoint /tmp/uc4_ckpt_live_speed1_m71_c \
  --output-base hdfs://namenode:8020/seismic --trigger-interval "1 second" --run-seconds 3730 \
  --replay-speed 1 --replay-offset-ms "$OFFSET" --code-commit 03bb7cd --master 'local[2]'
# M6.4 window uses the same script with start/end 2019-07-04T17:00:00Z–18:00:00Z and run id
# uc4-live-speed1-m64-a (scripts/experiments/run_uc4_speed1_m64.sh). The aborted run
# uc4-live-speed1-m71-b was interrupted by a laptop suspend and is excluded from all metrics.
```

Common options: `--stations`, `--bootstrap localhost:9092`, `--spark-packages` (default
`org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1`),
`--shuffle-partitions 4`, `--no-provenance` (test-only), `--replay-speed`,
`--replay-offset-ms`, `--lateness-ms`, `--trigger-on-ratio`, `--trigger-off-ratio`.
Every real run writes one `experiment_runs` row at the end (Section 5.6).

### 4.5 Models, training and the shared ML platform

```bash
# UC3 model (bounded Spark MLlib LogisticRegression over point-in-time training sets):
.venv/bin/python -m seismic_pulse.jobs.uc3_train --run-id uc3-train-v1-a \
  --code-commit "$(git rev-parse --short HEAD)"
# UC4 model v1 (bounded Spark MLlib LinearRegression over 492 events → 472 feature rows):
.venv/bin/python -m seismic_pulse.jobs.uc4_train --run-id uc4-train-v1-a \
  --model-version v1 --feature-version uc4_v1 --workers 4 --master 'local[2]' --code-commit 03bb7cd
# UC4 v2 (experiment 3): detector TRIGGER_ON 4.0 → 3.5 and new defaulted field max_log_pd
.venv/bin/python -m seismic_pulse.jobs.uc4_train --run-id uc4-train-v2-a \
  --model-version v2 --feature-version uc4_v2 --trigger-on-ratio 3.5 --trigger-off-ratio 1.5 \
  --exclusions-out reports/data/uc4_v2_training_exclusions.json \
  --diagnostics-out reports/data/uc4_v2_training_rows.json \
  --workers 4 --master 'local[2]' --code-commit 03bb7cd
# shared delayed-label join (both models, shared tables model_labels + model_evaluations):
.venv/bin/python -m seismic_pulse.jobs.ml_delayed_join --run-id ml-delayed-label-join-a \
  --uc3-runs uc3-bounded-2017-2020-a,uc3-bounded-feed-2019-a,uc3-live-feed-2019-a \
  --uc4-runs uc4-bounded-dev-day-a,uc4-live-speed1-m71-c,uc4-live-speed1-m64-a \
  --summary-out reports/data/ml_delayed_label_join.json \
  --code-commit "$(git rev-parse --short HEAD)" --master 'local[2]'
```

Model JSON format (`configs/models/*.json`): `model_name`, `model_version`, `type`
(`linear` | `logistic`), `feature_version`, `features` (ordered list), `coefficients`
(per feature plus `intercept`), optional `defaults` (default value for a feature absent
in an older prediction), optional provenance metadata. One scoring function
(`seismic_pulse.ml.model.score_model`) applies defaults and computes the linear predictor
or its logistic probability for every model and every track. `configs/models/` holds
`forecast_m3_7d_v1.json`, `eew_magnitude_v1.json`, and (after experiment 3)
`eew_magnitude_v2.json`. The same JSON files are copied to
`/seismic/ml/models/<model_name>/<version>/model.json` and recorded in
`model_registry`.

### 4.6 Official scorer and evidence

```bash
# UC3 bounded history backtest (reads the Hive-equivalent export tree; see README for export):
.venv/bin/python course-assets-v1/scorer/scorer.py --export /tmp/uc3_export_history \
  --assets course-assets-v1/data --run-id uc3-bounded-2017-2020-a --uc 3
# (default window 2019-07-04 → 2019-07-18; UC1/UC2/UC4 use the window of the run,
#  e.g. --start 2019-07-06T02:45:00Z --end 2019-07-06T03:45:00Z for the M7.1 live run)
```

Exports are made with the helpers in `scripts/experiments/` (`export_live_uc4.sh`,
`export_all_contracts.sh`); Hive evidence queries are in `hive_evidence.py` and write TSV
files to `reports/data/`. Screenshots / saved Hive outputs are listed under each
acceptance check and experiment.

### 4.7 Live demo

`bash scripts/demo/demo_live.sh <TAG>` replays the M7.1-hour `.ft` topics live (UC1
triggers → UC2 candidates), runs `MSCK REPAIR` and queries the demo run ids in Hive;
`reports/demo_runbook.md` lists the step-by-step commands, expected counts and fallback.

---

## 5. Configuration, storage contract and provenance

### 5.1 Kafka topics

| Topic | Partitions | Role |
|---|---|---|
| `seis.waveform.chunks` | 12 | Fixed source: JSON chunks `{seed_id, start_event_ms, sampling_rate, samples}` keyed by SEED id, Kafka timestamp = chunk start; one heartbeat `{type:"heartbeat", event_ms}` per partition per event-second. Dev-tier topic: ~1,468,800 messages per dev day; the M7.1 hour slice is 61,200 messages. |
| `seis.catalog.feed` | 1 | Fixed source, dev feed 2019-06-04 → 2019-07-18: 110,626 messages (publications with revisions, 6-hourly slot ticks, one heartbeat per event-minute). |
| `seis.catalog.history` | 1 | Fixed source for UC3 history: 217,803 messages covering the 2017–2020 backtest window (plus the 2000–2017 climatology is read from the static `catalog_feed.csv` at training time). |
| `seis.uc1.triggers` | 1 | Derived (our design): JSON trigger records `{run_id, trigger_id, seed_id, kind, trigger_event_ms, peak_ratio, rule_version}` published by `uc1_job` for every `TRIGGER_ON`; consumed by `uc2_job`. |
| scratch topics | 1 each | `.ft`, `.ft.b` path copies of the M7.1 waveform/catalog slice used for experiment 3/4 runs; `seis.uc1.triggers.ft`, `.ft.b`, `seis.uc1.triggers.exp2.<tag>` derived trigger topics. Never part of production state. |

Trigger publishing is at-least-once (published before the HDFS write; a retried
`foreachBatch` republishes the same `trigger_id`); `Uc2Engine` deduplicates by
`trigger_id`. Test topics are created with `retention.ms=-1` (`TriggerPublisher.ensure_topic`).

### 5.2 Hive external tables (`configs/hive/seismic_pulse_tables.hql`)

| Table | Store / location | Partitions | Written by |
|---|---|---|---|
| `triggers_avro` | Avro `/seismic/live/triggers_avro` | `rule_version, dt` | UC1 live (and live FT tests) |
| `triggers_pq` | Parquet `/seismic/bounded/triggers_avro` | `rule_version, dt` | UC1 bounded (and FT tests) |
| `station_health_avro` | Avro `/seismic/live/station_health_avro` | `dt` | UC1 live |
| `station_health_pq` | Parquet `/seismic/bounded/station_health_avro` | `dt` | UC1 bounded |
| `late_chunks_avro` | Avro `/seismic/live/late_chunks` | `rule_version, dt` | UC1 live too-late side output |
| `late_chunks_pq` | Parquet `/seismic/bounded/late_chunks` | `rule_version, dt` | UC1 bounded too-late side output |
| `candidates_avro` | Avro `/seismic/live/candidates_avro` | `rule_version, dt` | UC2/UC4 live |
| `candidates_pq` | Parquet `/seismic/bounded/candidates_avro` | `rule_version, dt` | UC2/UC4 bounded |
| `predictions_avro` | Avro `/seismic/live/predictions_avro` | `model_name, model_version, dt` | UC3/UC4 live |
| `predictions_pq` | Parquet `/seismic/bounded/predictions_avro` | `model_name, model_version, dt` | UC3/UC4 bounded |
| `region_profiles_pq` | Parquet `/seismic/bounded/region_profiles_pq` | `rule_version, dt` | UC3 (always Parquet) |
| `experiment_runs` | Parquet `/seismic/bounded/experiment_runs` | — | every job (provenance row) |
| `training_sets` | Parquet `/seismic/ml/training_sets` | `model_name, feature_version` | `uc3_train`, `uc4_train` |
| `model_registry` | Parquet `/seismic/ml/model_registry` | — | `uc3_train`, `uc4_train` |
| `model_labels` | Parquet `/seismic/ml/model_labels` | — | `ml_delayed_join` |
| `model_evaluations` | Parquet `/seismic/ml/model_evaluations` | — | `ml_delayed_join` |

All tables are `EXTERNAL`, registered with `MSCK REPAIR TABLE`; every row carries `run_id`.
Times in Avro are epoch milliseconds (`BIGINT`, field names `*_ms`); in Parquet `dt` is a
`STRING` date partition and event times are epoch-ms `BIGINT` columns, as defined in the
supplied contract tables. `region_profiles_pq` carries `region_cell`, `slot_start`
(`TIMESTAMP`), the eight UC3 features (`n_1d`, `n_7d`, `n_30d`, `n_m3_30d`, `max_mag_7d`,
`hours_since_m3`, `rate_ratio_7d`, `fault_km`), `rule_version`, `dt`. `predictions_avro`
carries the contract fields `entity_id`, `features` (map), `prediction`, `baseline`,
`alerted`, `is_warmup`, `event_ms`, `third_chunk_arrival_wall_ms`, `ready_wall_ms`,
`emitted_wall_ms` and the v2 nullable `max_log_pd`. Partition columns
(`model_name/model_version/dt`, `rule_version/dt`) are stored in the directory structure,
as Hive expects for partitioned external tables; the Avro file schema itself has no
partition columns.

### 5.3 Rule and model files

| File | Purpose |
|---|---|
| `configs/rules/uc1_v1.json` | UC1 v1: `TRIGGER_ON` 4.0, `TRIGGER_OFF` 1.5, gap reset 1 s, warm-up 30 s, allowed lateness 1000 ms, band-pass 1–20 Hz, STA 1 s / LTA 30 s. |
| `configs/rules/uc1_v2.json` | Experiment 3: same with `TRIGGER_ON` 3.5. |
| `configs/rules/uc2_v1.json` | UC2 v1: 15 s association window, 150 km radius, 4-station confirm, 24 h UNMATCHED, 30 s match window, 150 km match radius, ±60 s rematch. |
| `configs/rules/uc3_v1.json` | UC3 v1: 140 cells, 6-hourly slots, warm-up until 2019-07-04T00:00Z, 1/7/30 d windows, M≥1.5/M≥3 thresholds, 8,760 h cap. |
| `configs/rules/uc4_v1.json` | UC4 v1: 3 s Pd/τc window, alert threshold 4.0, model path `configs/models/eew_magnitude_v1.json`. |
| `configs/rules/uc4_v2.json` | Experiment 3: `TRIGGER_ON` 3.5, model `eew_magnitude_v2.json`. |
| `configs/models/forecast_m3_7d_v1.json` | `forecast_m3_7d` v1, `logistic`, features `n_1d, n_7d, n_30d, n_m3_30d, max_mag_7d, hours_since_m3, rate_ratio_7d, fault_km`, coefficients, climatology cells. |
| `configs/models/eew_magnitude_v1.json` | `eew_magnitude` v1, `linear`, features `mean_log_pd, mean_tau_c, mean_log_dist`; intercept 5.0874, coefficients 0.5876 / 0.0817 / 0.8459. |
| `configs/models/eew_magnitude_v2.json` | `eew_magnitude` v2, `uc4_v2`, features + `max_log_pd`, `defaults: {"max_log_pd": -4.0}` (produced by experiment 3). |
| `configs/avro/*.avsc` | Contract Avro schemas (`triggers_avro`, `candidates_avro`, `station_health_avro`, `predictions_avro`), plus `predictions_avro_v2.avsc` (adds nullable defaulted `max_log_pd`) and `late_chunks_avro.avsc`. |
| `configs/hive/seismic_pulse_tables.hql` | Full 16-table DDL. |
| `configs/hive/v2_migration.hql` | `ALTER TABLE ... ADD COLUMNS (max_log_pd DOUBLE)` for `predictions_avro`, `predictions_pq`, `training_sets`. |
| `docker/docker-compose.override.yml` | WSL host overrides (DataNode ports, metastore port, fixed NameNode dir). |

### 5.4 Model scoring (one function, JSON models)

`seismic_pulse.ml.model.score_model(model, features)` takes the model JSON and a feature
mapping, fills absent features from `defaults` (e.g. `max_log_pd = -4.0` for v2), computes
`intercept + Σ coefficient[name] × features[name]`, and returns the value for `linear`
(eew_magnitude) or the logistic probability for `logistic` (forecast_m3_7d). Training
fits the same features with Spark MLlib and writes the same JSON fields (`type`,
`feature_version`, `features`, `coefficients`), so there is no separate scoring path.

### 5.5 Shared ML tables with `model_name`

* `training_sets` (`run_id, model_name, model_version, feature_version, entity_id, event_ms,
  year, split, features..., label, label_status, label_cutoff_ms, ...`) — point-in-time
  rows: for UC3, features computed from versions with `available_at <= slot_ms` and labels
  from final catalog events with `origin` in `(t, t+7d]`, decided only at `t+14d`; for
  UC4, one row per training-window event/candidate with catalog magnitude as label and
  split by year (train 2010–2017, validation 2018).
* `model_registry` (one row per trained model version: run_id, model_name, model_version,
  type, feature_version, features JSON, coefficients, defaults, n_train, n_validation,
  created_at_ms, ...).
* `model_labels` and `model_evaluations` (delayed-label join output, Section 6.5).

### 5.6 Provenance

Every streaming/training/join run writes one row to `experiment_runs` with `run_id`,
`track` (A), `run_kind`, `assets_version`, `code_commit`, `rule_version`,
`feature_version`, `model_versions`, `source_offsets` (JSON), `replay_speed`,
`replay_offset_ms`, `reorder_lateness_ms`, `start_time`, `end_time`. Every number in this
report names its `run_id`; the full table is in Section 8.6. Observations:

* Two early bounded dev-day runs (`uc1-bounded-dev-day-a`, `uc2-bounded-dev-day-a`) were
  executed before provenance rows were added (commit `a9ac5c2`); their results are
  reproduced by the seeded experiment runs (experiment 2 includes `uc1-exp2-j0-l1` /
  `uc2-exp2-j0-l1`, the same canonical dev day) and by the bounded FT runs in experiment 4.
* `uc3-bounded-2017-2020-a`, `uc3-bounded-feed-2019-a`, `uc3-live-feed-2019-a`,
  `uc3-train-v1-a`, `uc4-train-v1-a`, `uc4-bounded-dev-day-a`, `uc4-live-speed1-m71-c`,
  `uc4-live-speed1-m64-a`, the v2 training/deployment runs and the experiment runs all
  have provenance rows. The aborted `uc4-live-speed1-m71-a` (HDFS reformat) and
  `uc4-live-speed1-m71-b` (laptop suspend) wrote no provenance row; their partial outputs
  are excluded from every metric and listed in Section 9.

---

## 6. ML platform

Both models (the UC3 7-day M≥3 forecast and the UC4 magnitude estimate) live on one small
platform: JSON model documents, one scoring function, shared point-in-time `training_sets`
and `model_registry` tables, and one delayed-label join writing `model_labels` and
`model_evaluations`. Training is bounded Spark MLlib; scoring is a pure-Python function
that the streaming jobs and the training jobs call with the same JSON files.

### 6.1 Model format and the single scoring function

A model is a JSON document with the required keys `model_name`, `model_version`, `type`
(`linear` returns a real value, `logistic` returns a probability in [0, 1]),
`feature_version`, `features` (ordered list of feature names) and `coefficients`
(`{"intercept": b, "<feature>": w, ...}`). Optional keys are `defaults` (a value to use
when a feature is missing or NULL, used by the v2 reprocessing, Section 6.6),
`alert_threshold`, `climatology`, `training` metadata and `metrics`. The two production
models are:

| Model | Version | Type | Feature version | Features (coefficient) |
|---|---|---|---|---|
| `forecast_m3_7d` | `v1` | `logistic` | `uc3_v1` | intercept −3.82219; `n_1d` 0.06014; `n_7d` 0.00339; `n_30d` 0.00409; `n_m3_30d` 0.03004; `max_mag_7d` 0.63519; `hours_since_m3` −0.000192; `rate_ratio_7d` −0.03478; `fault_km` 0.0000999 |
| `eew_magnitude` | `v1` | `linear` | `uc4_v1` | intercept 5.08743; `mean_log_pd` 0.58760; `mean_tau_c` 0.08172; `mean_log_dist` 0.84587; `alert_threshold` 4.0 |

`forecast_m3_7d` also carries the frozen 2000–2018 climatology (6,575 days, 140 cells:
94,196 M≥1.5 events, 4,308 M≥3 events, weekly M≥1.5 counts per cell) used to compute the
`baseline` base-rate prediction in `uc3_job`. `eew_magnitude_v1.json` carries the metrics
of its 2010–2017 train and 2018 validation splits (Section 6.4).

`seismic_pulse.ml.model` is the only scoring code: `load_model` reads and validates a JSON
file (required keys, finite coefficients, feature/coefficient alignment), `save_model`
writes it, `score_model(model, features)` returns the value for `linear` or
`sigmoid(intercept + Σ w·x)` for `logistic`, filling an absent or `None` feature from
`defaults` and raising on a missing feature that has no default, and `score_rows` applies
the same computation to a batch. `uc3_job` (`uc3_stateful.py`) calls `score_rows` for every
cell-slot, `uc4_job` (`uc4_stateful.py`) calls `score_model` and sets
`alerted = prediction >= alert_threshold`; both training jobs score their metric rows with
the same functions and `tests/test_v2_features.py` checks the default-filled scoring path.
There is no second scoring implementation in either track.

### 6.2 Shared ML tables

All shared tables are Parquet under `/seismic/ml/` and are exposed as external Hive tables
(`configs/hive/seismic_pulse_tables.hql`); every row carries `run_id` (or the model
identity and the writing job's `run_id` where there is no `run_id` column).

* `training_sets` — partitioned by `model_name`, `feature_version`, `split`; union schema
  over the two model families (UC3 columns `slot_start`, `n_1d` … `fault_km`;
  UC4 columns `candidate_id`, `origin_ms`, `year`, `magnitude`, `mean_log_pd`,
  `mean_tau_c`, `mean_log_dist`, `max_log_pd`, `n_stations_ok`, `n_stations_excluded`;
  shared `entity_id`, `event_ms`, `label`, `label_status`, `label_cutoff_ms`; Parquet is
  read by column name so the other model's columns come back NULL).
* `model_registry` — one row per trained model version: `model_name`, `model_version`,
  `type`, `feature_version`, `features`, `coefficients`, `model_path`, `run_id`,
  `trained_at_ms`, `train_start_ms`, `train_end_ms`, `train_rows`, `validation_rows` and the
  Brier metrics for UC3.
* `model_labels` and `model_evaluations` — written by the delayed-label join
  (Section 6.5).

Counts in this deployment (Hive, before experiment 3 adds `uc4_v2` rows):
`training_sets` `forecast_m3_7d/uc3_v1` train 3,682,000, validation 204,400, test 204,400
rows; `eew_magnitude/uc4_v1` train 440, validation 32 rows; `model_registry` 2 rows
(`forecast_m3_7d` v1, `eew_magnitude` v1).

### 6.3 Point-in-time training sets

**UC3 (`forecast_m3_7d`).** A training row is one (cell, 6-hour slot) pair with features
computed only from what was known at the slot: the latest catalog version of every event
with `available_at <= slot_ms`, events counted by `origin_ms` in `(t − W, t]` for W = 1 d,
7 d, 30 d (`n_1d`, `n_7d`, `n_30d` for M≥1.5; `n_m3_30d` for M≥3; `max_mag_7d`;
`hours_since_m3` capped at 8,760 h; `rate_ratio_7d = n_7d / max(weekly_m15, …)` from the
climatology; static `fault_km`), so catalog revisions published after the slot cannot leak
into the features. The label is 1 if a final catalog event with M≥3 has `origin_ms` in
`(t, t + 7 d]` and 0 otherwise; it is decidable only at `label_cutoff_ms = t + 14 d`, and
rows before the cutoff are marked `PENDING_LABEL` in label tables. `uc3_train` replayed
29,220 slots (2017–2020, warm-up before 2018-01-01): 3,682,000 train rows (2010–2017
backfill from the catalog CSV plus the 2017 replay), 204,400 validation rows (2018) and
204,400 test rows (2019). The 2018/2019 validation Brier skill against the frozen
climatology baseline is 0.2880 / 0.2885 (Section 8, UC3). All features are produced by the
same functions in `seismic_pulse.core.uc3_profiles` and used by `uc3_job` and `uc3_train`.

**UC4 (`eew_magnitude`).** There is no static feature table for the waveform side: training
replays the training windows through the *same* UC1 detector and UC2 association code as
the bounded streaming job (`uc4_train` imports `seismic_pulse.core` and the streaming
feature helpers), keeps the first `PRELIMINARY` candidate per event, and computes
`mean_log_pd`, `mean_tau_c` (mean over the first three stations in trigger order of
`log10(Pd)` and τc over the 3 s window starting at the station's own trigger time) and
`mean_log_dist` (mean `log10(1 + d)` of station 2 and 3 distances from station 1). The
label is the catalog magnitude; the split is by year (train 2010–2017, validation 2018),
so validation is strictly out of time. Across 492 catalog events (2010–2018) the ingest
index has 8,092 rows (7,962 ok, 115 `no_file`, 10 `unreadable`, 5 `gap`); 472 events yield
a usable candidate feature row, 20 events are excluded and listed with reasons in
`reports/data/uc4_training_exclusions.json`
(`incomplete_3s_window` 8, `no_matching_preliminary_candidate` 8,
`fewer_than_3_usable_stations` 3, `no_preliminary_candidate` 1). The training labels only
cover magnitudes 2.5–4.45 (13 events ≥4, none ≥6), which limits what the linear model can
learn about large events; this is repeated in Section 9.

### 6.4 Training jobs, model registry and the HDFS restore

`jobs/uc3_train.py` fits `spark.ml.classification.LogisticRegression` (standardised
features, `regParam=0`, `maxIter=100`, intercept) on the 3.68 M train rows, evaluates on
2018 and 2019 with the shared `score_rows`, writes `training_sets`, the registry row and
`configs/models/forecast_m3_7d_v1.json` + `/seismic/ml/models/forecast_m3_7d/v1/model.json`.
Run `uc3-train-v1-a` finished in 359.7 s (fit 56.7 s); validation 2018 Brier 0.011245 vs
base rate 0.015794 (skill 0.2880), test 2019 Brier 0.016391 vs 0.023038 (skill 0.2885).

`jobs/uc4_train.py` replays the 492 training windows (4 workers, 31.8 s), builds the 472
feature rows, fits `spark.ml.regression.LinearRegression` (`regParam=0`, `maxIter=100`),
scores train/validation rows with `score_model` and writes the model JSON, a copy under
`/seismic/ml/models/eew_magnitude/v1/model.json`, `training_sets` rows, a
`model_registry` row and an `experiment_runs` provenance row. Run `uc4-train-v1-a`
finished in 58.5 s (fit 3.0 s): train MAE 0.2160 (440 rows), validation 2018 MAE 0.2295
(32 rows); at an alert threshold of 4.0 the model alerts on 1 of 12 training events ≥4
(hit 1, misses 11, 0 false alarms among 428 negatives) and on none of the validation rows
(0 alerts, 1 miss, 0 false alarms).

**HDFS data-loss incident and restore.** The course containers keep HDFS data in the
container writable layer (no named volumes). After a Docker Desktop restart, a compose
`up` recreated the NameNode and DataNode containers (new cluster id), wiping `/seismic`
(Section 2). We added `docker/docker-compose.override.yml` (fixed `ENSURE_NAMENODE_DIR` =
the path the image actually uses, DataNode ports) so future starts do not reformat, then
restored `/seismic/bounded`, `/seismic/live` and `/seismic/ml` from the local Parquet/Avro
exports taken earlier, re-applied the 16-table Hive DDL and `MSCK REPAIR`. To confirm the
UC4 training pipeline still worked end-to-end on the restored infrastructure we re-ran
`uc4_train` (`--run-id uc4-train-v1-a`): it regenerated the same 472 feature rows and
440/32 split and fitted the same coefficients, but failed at the final HDFS copy because
`/seismic/ml/models/eew_magnitude/v1/model.json` had already been restored (the job
refuses to overwrite an existing model path). The model JSON was already byte-identical to
the committed `configs/models/eew_magnitude_v1.json` from commit `bb4eff0`; the
`model_registry` row was restored from that JSON (`add_uc4_registry.py`) with the original
`run_id`, and the `experiment_runs` row of the original run was kept. Two provenance
deviations are recorded here and in Section 8.6: the `experiment_runs` row of
`uc4-train-v1-a` carries `code_commit=e9c7768` (the hash passed on the original command
line) while the committed training code is `bb4eff0`, and the restore re-run took 3,158 s
for the fit instead of 3.0 s because the machine was under memory pressure; its
diagnostics were not written back to `configs/models/`.

### 6.5 Delayed-label join

One bounded Spark job, `jobs/ml_delayed_join.py` (logic in
`seismic_pulse.ml.delayed_labels`), serves both models:

1. It reads all predictions from bounded Parquet and live Avro
   (`/seismic/{bounded,live}/predictions_avro`), normalises them and filters to the
   requested run ids (`--uc3-runs`, `--uc4-runs`). Avro schema resolution lets the same
   read cover v1 files (no `max_log_pd`) and v2 files.
2. It builds label observations per model. For UC3 the key is the prediction's
   `(entity_id, event_ms)` cell-slot: a `PENDING_LABEL` observation before
   `label_cutoff_ms = t + 14 d`, then one `MATURE` observation per label version with
   `label_available_ms = label_cutoff_ms`, label 1 if a final catalog event with M≥3 has
   origin in `(t, t + 7 d]`. For UC4 the key is the prediction's candidate: final
   non-`DISCARDED` candidate rows per run are matched greedily to catalog events with the
   same matching rule as the official scorer (distance, time, magnitude floor) and one
   observation is produced per catalog version ordered by `available_at`/version
   (`label` = that version's magnitude, `label_source=catalog_revision`).
3. `evaluate_observations` joins predictions to observations by key and emits
   `model_labels` (one row per observation, including `PENDING_LABEL`, with
   `label_status`, `label_available_ms`, `label_source`, `label_version`) and
   `model_evaluations`: `evaluation_reason="label_arrived"` when the first mature label
   becomes available, and `"label_changed"` (with `previous_label`,
   `label_version_before`, `label_version_after`) whenever a later revision changes the
   label value by more than `1e-9`. Every evaluation row scores all predictions made for
   that key (`squared_error`, `baseline_squared_error`).
4. Outputs overwrite `/seismic/ml/model_labels` and `/seismic/ml/model_evaluations`; the
   job writes a `run_kind="ml_join"` provenance row, with `feature_version` and
   `model_versions` derived from the processed runs' models, and an optional JSON summary
   (`--summary-out reports/data/ml_delayed_label_join.json`).

The matching code was validated offline against the official scorer on the bounded UC4
dev-day export: 630 = 630 matches (same candidates matched to the same catalog events).
The join was then run on this deployment with run id `ml-delayed-label-join-a`; its
summary, the Hive counts and the `label_changed` examples are reported in Section 8 (ML
platform) and committed in `reports/data/ml_delayed_label_join.json`.

### 6.6 v2 model and reprocessing

Experiment 3 tests the platform's ability to reprocess with a changed detection rule and
an additional feature without touching the core code:

* **Model v2** (`eew_magnitude` v2, `feature_version=uc4_v2`, `linear`) adds
  `max_log_pd = max(log_pd_1..3)` and `defaults: {"max_log_pd": -4.0}` so a v1 prediction
  row (NULL `max_log_pd`) can still be scored by the shared function. The training job
  accepts `--model-version v2 --feature-version uc4_v2 --trigger-on-ratio 3.5
  --trigger-off-ratio 1.5`, writes `training_sets/model_name=eew_magnitude/feature_version=uc4_v2/...`,
  a `model_registry` row for v2, `configs/models/eew_magnitude_v2.json` and
  `/seismic/ml/models/eew_magnitude/v2/model.json`, plus
  `reports/data/uc4_v2_training_exclusions.json` and `uc4_v2_training_rows.json`.
* **Rule v2** (`configs/rules/uc1_v2.json`, `uc4_v2.json`): `TRIGGER_ON` 4.0 → 3.5,
  `TRIGGER_OFF` 1.5 unchanged; the detector is more sensitive and the derived
  `TRIGGER_ON` stream changes, so reprocessing is a replay of the affected streaming
  jobs, not only a model-file swap: `uc1_job --rule-version v2` (writes
  `triggers_pq/rule_version=v2`; no trigger topic is published in this bounded run) and
  `uc4_job` with rule v2 and model v2. `uc2_job` is unchanged and reads whichever
  trigger topic the operator points it at.
* **Schema evolution**: `configs/avro/predictions_avro_v2.avsc` adds the nullable field
  `max_log_pd` with `default: null`; `configs/hive/v2_migration.hql` adds
  `max_log_pd DOUBLE` to `predictions_avro`, `predictions_pq` and `training_sets`. Avro
  schema resolution was verified empirically: files written with the v1 schema read as
  `NULL` for `max_log_pd` through a reader using the v2 schema, so old predictions and new
  predictions coexist in one table. The migration was applied once to this deployment
  (re-running it fails because Hive rejects duplicate columns); old v1 rows show
  `max_log_pd = NULL`.
* **Reprocessing runs**: `uc1-bounded-v2-dev-day-a` and `uc4-bounded-v2-dev-day-a` replay
  the dev day with the v2 rule; `uc4-live-v2-m71-a` runs in live mode for 120 s on the
  finite `.ft` copy of the M7.1 hour to show the v2 model serving through the live Avro
  sink (not a speed-1 latency run). Results and the v1/v2 comparison are in Section 8.3.

---

## 7. Acceptance checks

Each subsection names its run ids, quotes the official scorer output (saved JSON under
`reports/data/`) and shows the Hive evidence (TSV under `reports/data/`, rendered as
`reports/figures/hive_*.png`). Provenance rows are listed in Section 8.6.

### 7.1 UC1 — Station triggers (15 points)

**Ordering fixtures.** `tests/test_uc1_fixtures.py` replays every fixture in
`course-assets-v1/fixtures/ordering_*.jsonl` for L = 1 s and L = 5 s and compares the
result with `ordering_expected.json`; the same fixtures are replayed through the Spark
stateful processor (`tests/test_uc1_streaming_job.py::test_stateful_processor_matches_core_fixtures`,
`::test_event_time_timer_fires_on_quiet_key`). Both paths reproduce the expected values
exactly (`scripts/experiments/fixture_facts.sh`):

| Fixture | L | TRIGGER_ON event ms | TRIGGER_OFF event ms | duplicates | too late | resets |
|---|---|---|---|---|---|---|
| in_order | 1 s | 1563308138128 | 1563308142968 | 0 | 0 | 0 |
| in_order | 5 s | 1563308138128 | 1563308142968 | 0 | 0 | 0 |
| reversed | 1 s | — | — | 0 | 357 | 0 |
| reversed | 5 s | — | — | 0 | 353 | 0 |
| duplicated | 1 s | 1563308138128 | 1563308142968 | 36 | 0 | 0 |
| duplicated | 5 s | 1563308138128 | 1563308142968 | 36 | 0 | 0 |
| jittered_5s | 1 s | 1563308298178 | 1563308303208 | 0 | 52 | 20 |
| jittered_5s | 5 s | 1563308138128 | 1563308142968 | 0 | 0 | 0 |
| gapped_6s | 1 s | 1563308138118 | 1563308142968 | 0 | 0 | 1 |
| gapped_6s | 5 s | 1563308138118 | 1563308142968 | 0 | 0 | 1 |

What the table shows: in-order and duplicated input recover the exact trigger times and
drop the 36 duplicates; reversed input produces no triggers and counts 357 / 353 too-late
chunks instead of corrupting the STA/LTA state; the 6 s gap resets the detector once and
keeps the 30 s warm-up silent; jittered 5 s input with L = 1 s loses 52 chunks and resets
20 times (triggers shift by ~160 ms), while L = 5 s waits and emits the clean pair. This
is the sensitivity the spec asks us to study (experiment 2, Section 8.2).

**Dev day `uc1-bounded-dev-day-a`** (2019-07-06 00:00–24:00 UTC, 5 stations, L = 1 s,
scorer window set to the day):

```bash
.venv/bin/python course-assets-v1/scorer/scorer.py --export /tmp/uc1_export_day \
  --assets course-assets-v1/data --run-id uc1-bounded-dev-day-a --uc 1 \
  --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
```

`reports/data/uc1_scorer_devday.json`:

```json
"uc1": {"triggers": 5727, "picks": 5972, "matched": 2295,
        "precision": 0.4007333682556312, "recall": 0.38429336905559275,
        "trigger_minus_pick_ms": {"median": 100.0, "p95": 1639.2999999999997}},
"station_health": {"rows": 7200, "duplicates": 0, "chunks_too_late": 0, "gap_seconds": 0.0}
```

The run wrote 11,454 trigger rows (5,727 `TRIGGER_ON` + 5,727 `TRIGGER_OFF`, all distinct
`trigger_id`s) and 7,200 health rows (5 stations × 1,440 minutes, zero duplicates,
zero too-late chunks and zero gap seconds on the canonical day). The reference STA/LTA
rule (on 4.0 / off 1.5) fires about 1.9 times per analyst P pick on the
dev stations, so the one-to-one ±2 s matching gives precision 0.40 and recall 0.38; the
trigger latency is small (median +100 ms after the pick, p95 +1,639 ms), i.e. the
detector is not late, it is over-sensitive — the rule was kept at the reference
thresholds rather than tuned on the test day. (The scorer default window covers 14 days
and, with the dev-day export only, includes the 56,484 picks of the whole archive; we
quote the dev-day-window score, which is the run's window.) The same canonical day is
replayed with a provenance row by `uc1-exp2-j0-l1` in Section 8.2 (identical 11,454
rows).

### 7.2 UC2 — Candidates and catalog matching (15 points)

**Bounded dev day `uc2-bounded-dev-day-a`** (same window, same canonical triggers;
default `seis.uc1.triggers` topic):

```bash
.venv/bin/python course-assets-v1/scorer/scorer.py --export /tmp/uc2_export_day \
  --assets course-assets-v1/data --run-id uc2-bounded-dev-day-a --uc 2 \
  --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
```

`reports/data/uc2_scorer_devday.json`:

```json
"uc2": {"candidates": 1858, "discarded_share": 0.6227125941872982,
        "matched_rate": 0.9001426533523538, "false_candidates_per_day": 70.0,
        "catalog_recall_m2_5_within_100km": 0.2644694533762058,
        "group_matches_agreeing_with_official": 0.993660855784469,
        "time_to_match_s": {"median": 58219.234, "p95": 479391.6079}}
```

Interpretation: 1,858 candidates were formed; 1,157 (62.3 %) never reached 4 stations and
ended `DISCARDED`; of the 701 that reached `CONFIRMED`/`PENDING_VALIDATION`, 631 matched
a catalog event (matched rate 0.900), leaving 70 unmatched candidates per day. 99.37 % of
our matched pairs are identical to the scorer's official greedy matching (a handful of
ties/rematches differ). The M≥2.5 catalog recall within 100 km is 0.264 — the reference
detector simply misses many small aftershocks in the busy hour and the scorer counts
all catalog events, not only the ones we could have detected. Time-to-match is computed
by the scorer as the availability time of the matched catalog version minus the first
trigger time: median 58,219 s (16.2 h), p95 479,392 s (5.5 days), because the catalog
publishes many events hours or days after their origin; time-to-match is therefore a
property of catalog lateness, not of our matching latency.

Hive `candidates_pq` for the run (raw 5,146 rows / 1,858 distinct `candidate_id`s).
Final state per candidate (rank order `PRELIMINARY < CONFIRMED < PENDING_VALIDATION < UNMATCHED < MATCHED < REVISED < DISCARDED`, highest `catalog_version` within a state) and the raw rows in the table:

| final state | candidates | raw rows with that state in `candidates_pq` |
|---|---|---|
| DISCARDED | 1,157 | 1,157 (never reached 4 stations) |
| UNMATCHED | 70 | 76 (70 final + 6 that were later matched) |
| MATCHED | 6 | 631 (6 final + 625 later revised) |
| REVISED | 625 | 913 (some candidates revised twice) |

Raw state totals add up to the 5,146 rows: DISCARDED 1,157 + PRELIMINARY 967 +
CONFIRMED 701 + PENDING_VALIDATION 701 + REVISED 913 + MATCHED 631 + UNMATCHED 76.

**REVISED example** — candidate `c16b55fc26cddb2a3adda7a8d320d6bd3815e9ff4624d9da36cc6b412d30d5a7`
(rows in `candidates_avro` / `candidates_pq`): `PRELIMINARY → CONFIRMED → PENDING_VALIDATION →
MATCHED` (event `38456255`, version 1) `→ REVISED` (event `38456255`, version 2). The
candidate with six rows, `8104bbec9d2b5be2fe1c35b6131b0057e58115ae6546eff44008a7451f1812f2`,
shows a revision re-match: `MATCHED` 37490101 v1 → `REVISED` 38456287 v1 → `REVISED`
38456287 v2 (all pairs within ±60 s of the revised event are re-matched, retracting the
old match). In total 625 candidates end `REVISED`.

**Late UNMATCHED → MATCHED example** — candidate
`81ebbe92908ddefcc06b023adc2135c73f4cbc8859921600b37c21f5066583c8`, first trigger
2019-07-06 00:03:59.528 UTC: `PRELIMINARY → CONFIRMED → PENDING_VALIDATION → UNMATCHED`
(no catalog event within 24 h) `→ MATCHED` to catalog event `38456279` v1, whose
`available_at` is 2019-07-07T04:00:34.794Z (origin 2019-07-06T00:03:56.350Z, M 1.34).
Six candidates in the dev day have this sequence (events `38456279`, `38456711`,
`38456887`, `38460127`, `38461471`, `38466855`; the last is published 2019-07-09
15:14:50Z, almost three days after its origin).

**Busy aftershock hour 03:00–04:00 UTC** (`03:00–04:00` on 2019-07-06, containing the
M7.1 at 03:19:53 UTC): the catalog has 200 distinct events with origin in the hour (171
with M≥2.5, 45 with M≥4, largest M7.1). The bounded run formed 77 candidates: 49
`DISCARDED`, 27 `REVISED`, 1 `UNMATCHED`; the 27 matched candidates map to 27 distinct
catalog events — one-to-one, no catalog event is used twice. Replay identity: the
seeded jitter-0 run `uc2-exp2-j0-l1` gives the same 77 candidates, the same final
states and the same 27 pairs in this hour (Section 8.2), and the live FT run
`uc2-live-ft-m71-c` reproduces the bounded slice (Section 8.1).

### 7.3 UC3 — Regional profiles and forecasting (15 points)

**Independent check at the first live slot (2019-07-04 00:00 UTC).**
`scripts/experiments/independent_uc3_check.py` is a pure-Python read of
`catalog_feed.csv` that builds the latest-version map as of the slot (312,645 events)
and counts events by `origin_time`; its output is saved in
`reports/data/uc3_independent_check.txt`. The Hive query on `region_profiles_pq`
(run `uc3-bounded-2017-2020-a`, slot `2019-07-04 00:00:00`) returns the same values
(raw output `reports/data/uc3_hive_first_live_slot_three_cells.tsv`, rendered
`reports/figures/hive_uc3_first_live_slot.png`):

| region_cell | n_1d | n_7d | n_30d (independent) | n_30d (Hive) | n_m3_30d | max_mag_7d | hours_since_m3 | fault_km |
|---|---|---|---|---|---|---|---|---|
| `35.5_-118.0` | 0 | 1 | 3 | 3 | 0 | 1.61 | 8760.0 (capped) | 416.36 |
| `33.5_-116.5` | 0 | 1 | 1 | 1 | 0 | 1.83 | 5694.719 | 329.33 |
| `34.0_-118.0` | 0 | 10 | 95 | 95 | 3 | 3.02 | 147.154 | 474.83 |

(The independent script also reports the cell's latest-version map size — 10,936 / 10,681 / 5,184 events for the three cells — and `rate_ratio_7d` from Hive: 0.525, 0.611, 10.871. Hive `predictions_pq` at the same slot gives 0.011609 / 0.023311 / 0.147979 with baselines 0.049819 / 0.046779 / 0.017936; raw output
`reports/data/uc3_hive_first_live_slot_predictions.tsv`.)

The first live slot is identical in the history run and in the feed runs
(`uc3-bounded-feed-2019-a`, `uc3-live-feed-2019-a`), which both warm up from
2019-06-04 with the full history map.

**Revision fixtures.** `tests/test_uc3_profiles.py` replays the catalog fixtures
against `catalog_fixtures_expected.json`:

* `revision_m29_to_m31.csv`: v1 M2.9 becomes v2 M3.1; the event is counted once
  (`n_30d = 1` at both slots), `n_1d = 1`, and `n_m3_30d` goes 0 → 1 at the 18:00 slot once
  v2 is available — matching the expected deltas.
* `revision_moves_cell.csv`: v1 in cell `35.0_-118.0` moves to `35.5_-118.0` at v2; the old
  cell goes to 0 and the new cell to 1 for `n_1d` and `n_m3_30d`, matching the expected
  per-cell values (`hours_since_m3 = 2.0`).
* `duplicate_publication.csv`: the duplicate is dropped; `n_30d = n_m3_30d = 1` and the
  `n_1d` delta equals the expected value.

**Brier scores and calibration (mature labels only, `PENDING_LABEL` never counted as 0).**
The bounded history backtest `uc3-bounded-2017-2020-a` replays 2017-01-01 → 2020-01-01
(217,803 catalog messages, 657,600 rows, warm-up until 2018-01-01); the bounded and live
feed runs cover the 14-day window 2019-07-04 → 2019-07-18 (7,840 non-warm-up rows each,
warm-up 2019-06-04 → 2019-07-04). Official scorer output:

| run_id | rows | Brier | Brier base rate | Brier skill |
|---|---|---|---|---|
| `uc3-bounded-2017-2020-a` 2018 | 204,400 | 0.0112446 | 0.0157940 | 0.28804 |
| `uc3-bounded-2017-2020-a` 2019 | 204,400 | 0.0163915 | 0.0230384 | 0.28851 |
| `uc3-bounded-feed-2019-a` 2019 | 7,840 | 0.0277391 | 0.0380554 | 0.27108 |
| `uc3-live-feed-2019-a` 2019 | 7,840 | 0.0277391 | 0.0380554 | 0.27108 |

(`reports/data/uc3_scorer_history.json`, `uc3_scorer_bounded_feed.json`,
`uc3_scorer_live_feed.json`; `pending_label = 0` everywhere; the 2019 history score is
over all 140 cells × 4 slots × 365 days, the feed score over the 56 live slots × 140
cells.) The 10-bin calibration for 2019 (history, n = 204,400;
`reports/data/uc3_calibration_2019.csv`, plot `reports/figures/uc3_calibration_2019.png`):

| bin | n | mean forecast | observed |
|---|---|---|---|
| 0.0–0.1 | 199,116 | 0.0112 | 0.0129 |
| 0.1–0.2 | 3,682 | 0.1410 | 0.1779 |
| 0.2–0.3 | 692 | 0.2420 | 0.3728 |
| 0.3–0.4 | 233 | 0.3426 | 0.6738 |
| 0.4–0.5 | 91 | 0.4481 | 0.5275 |
| 0.5–0.6 | 44 | 0.5391 | 0.4091 |
| 0.6–0.7 | 50 | 0.6510 | 0.6200 |
| 0.7–0.8 | 39 | 0.7464 | 0.5897 |
| 0.8–0.9 | 43 | 0.8529 | 0.6279 |
| 0.9–1.0 | 410 | 0.9908 | 0.9049 |

The model is well calibrated in the dominant 0.0–0.1 bin and at the top, but
under-confident in the 0.1–0.4 bins (observed much higher than forecast) and
over-confident in the 0.6–0.9 bins (rare, small counts). The 2019 feed window
calibration (from `uc3_scorer_bounded_feed.json`) shows the same shape: 7,665 rows in
0.0–0.1 with 0.0082 forecast vs 0.0279 observed, 82 rows in 0.1–0.2 with 0.1559 vs
0.0610.

**Ridgecrest cell 35.5_-118.0, 4–17 July 2019** (`reports/data/uc3_ridgecrest_cell.csv`,
plot `reports/figures/uc3_ridgecrest_cell.png`). What the model saw before each event:

* *Before M6.4* (origin 2019-07-04 17:33:49 UTC; last slot before it is 12:00 UTC):
  the cell looked quiet — `n_1d = 0`, `n_7d = 1` (M1.61), `n_m3_30d = 0`,
  `hours_since_m3 = 8760` (capped), `rate_ratio_7d = 0.53`, forecast 0.0116 vs base rate
  0.0498. The model had no precursory signal to see.
* *After M6.4*: catalog version 1 (17:42:09 UTC, M6.59, lat 35.714, lon −117.452) places
  the epicentre in the neighbouring cell `35.5_-117.5`; only version 2 (2019-07-05
  03:18:02 UTC, M6.4, lat 35.705, lon −117.504) moves it into `35.5_-118.0`. The 18:00
  slot already shows the aftershock swarm in the cell (`n_1d = 53`, `n_m3_30d = 27`,
  `max_mag_7d = 4.61`, `rate_ratio_7d = 28.35`, forecast 0.9290); from 2019-07-05 00:00
  the forecast is 1.0000 (n_1d = 466, n_m3_30d = 74, rate_ratio_7d = 245.2), and the
  12:00 slot is the first with `max_mag_7d = 6.4` once v2 (available 03:18:02 UTC) is
  visible.
* *Before M7.1* (origin 2019-07-06 03:19:53 UTC; last slot 00:00 UTC): the model had
  already been at 1.0000 for a day after M6.4: `n_1d = 654`, `n_7d = 1,149`,
  `n_m3_30d = 110`, `max_mag_7d = 6.4`, `hours_since_m3 = 0.875`, `rate_ratio_7d = 603.26`.
* *After M7.1*: the 06:00 slot shows `n_1d = 934`, `n_7d = 1,634`, `n_m3_30d = 424`,
  `max_mag_7d = 7.12` (v1 published 03:28:48 UTC; v2 at 11:25:33 UTC changes magnitude to
  7.1 and moves the epicentre slightly), `hours_since_m3 = 0.136`, forecast 1.0000.
* *Pathology*: from 2019-07-08 12:00 the forecast decays (0.9971) although `n_7d` is
  still 4,525; 2019-07-09 00:00 0.5055, 06:00 0.0501, 12:00 0.0129, 18:00 0.0003, 2019-07-10
  00:00 0.000031, 06:00 0.000012 and ≤0.00004 from 2019-07-10 12:00 through 2019-07-13
  00:00 (0.000672 at 2019-07-13 06:00), while `n_7d` keeps rising to 5,735 at 2019-07-11
  12:00; then it recovers to 0.8965 at 2019-07-13 12:00, 0.9998 at 18:00 and 1.0 from
  2019-07-14 06:00. The cause is the fitted `rate_ratio_7d` coefficient (−0.0348):
  `rate_ratio_7d = n_7d / 1.905` for this cell, so the model's net dependence on `n_7d`
  is negative (−0.0149 per event), the decaying `n_1d` term (+54.2 → +13.5) loses
  against the negative `rate_ratio_7d` term (−77.9 → −96.0 on 2019-07-08 00:00 →
  2019-07-10 00:00), and the forecast collapses even though `n_7d` is rising; it recovers
  when the early aftershocks leave the 7-day window; we report this honestly as a model
  limitation (Section 9). Note also that `max_mag_7d` drops to 4.9 at 2019-07-13 06:00
  simply because the M7.1 origin leaves the 7-day window.

**Bounded vs live feed reconciliation** (`reports/data/uc3_reconcile_predictions.json`):
`uc3-bounded-feed-2019-a` and `uc3-live-feed-2019-a` each wrote 24,640 prediction rows
(176 slots × 140 cells, of which 120 warm-up slots = 16,800 rows and 7,840 live rows);
all logical keys are equal, `only_live = 0`, `only_bounded = 0`, and mismatches are 0 for
features, prediction, baseline, alerted, is_warmup, model and dt; the 24,640
`region_profiles_pq` rows per run are also equal. Details in Section 8.1.

### 7.4 UC4 — Early magnitude and alert latency (10 points)

**Training `uc4-train-v1-a` (2010–2018).** `uc4_train` replays each catalog event's
training window (all stations available in that year) through the same UC1 detector and
UC2 association code as the streaming job, keeps the first `PRELIMINARY` candidate and
computes `mean_log_pd`, `mean_tau_c` (mean over the first three stations in trigger order
of `log10(Pd)` and τc over the 3 s window from each station's own trigger) and
`mean_log_dist` (mean `log10(1+d)` of the distances from station 1 to stations 2 and 3).
Picks are used only to confirm the P phase within ±1 s. 492 events give 8,092
event–station–year index rows (7,962 ok, 115 `no_file`, 10 `unreadable`, 5 `gap`) and 472
feature rows; 20 events are excluded and listed with magnitude, reason and station in
`reports/data/uc4_training_exclusions.json` (all magnitudes 2.5–3.74, none ≥ 4):

| reason | events | details (event id, magnitude, station) |
|---|---|---|
| `incomplete_3s_window` | 8 | `CI.SLA..HHZ` ×3 (10528013 M3.53, 14595164 M3.11, 14886020 M3.74), `CI.LRL..HHZ` (14889484 M3.28), `CI.JRC2..HHZ` (36998159 M3.54), `CI.CLC..HHZ` (37217960 M2.54), `CI.WHF..HHZ` (37238128 M3.03), `CI.WRC2..HHZ` (37520472 M2.87) |
| `no_matching_preliminary_candidate` | 8 | 10542597 M2.6, 10545077 M2.74, 14889492 M3.03, 28213759 M2.6, 15472225 M3.01, 37136796 M2.66, 37137916 M2.55, 37535048 M2.72 |
| `fewer_than_3_usable_stations` | 3 | 25277759 M2.53 (2 usable), 25301759 M2.5 (1), 37345248 M2.58 (0 usable; 10 stations unreadable that year) |
| `no_preliminary_candidate` | 1 | 15118777 M2.67 |

Split by year: 440 train (2010–2017) / 32 validation (2018).
`configs/models/eew_magnitude_v1.json`: M̂ = 5.08743 + 0.58760·mean_log_pd +
0.08172·mean_tau_c + 0.84587·mean_log_dist, alert if M̂ ≥ 4.0. Train MAE 0.2160
(median 0.1666, RMSE 0.2757); **2018 validation MAE 0.2295** (median 0.1987, RMSE
0.2773); at the 4.0 threshold 1 hit / 11 misses / 0 false alarms in training (12 events
≥ 4) and 0 alerts on the 32 validation rows (1 miss, 31 true negatives). The training
labels cover M 2.5–4.45 (13 events ≥ 4, none ≥ 6), so large-magnitude extrapolation is
weak by construction.

**Bounded dev day `uc4-bounded-dev-day-a`** (2019-07-06 00:00–24:00 UTC, 5 dev stations,
L = 1 s, 49 micro-batches, 1,136.8 s; provenance `code_commit=4e59bae`). Scorer
`reports/data/uc4_scorer_bounded_dev_day.json`, `uc4.v1` block (the `uc2` block printed
in that export describes UC4's internal candidates, which never match the catalog — the
UC2 score is the one of `uc2-bounded-dev-day-a`, Section 7.2):

```json
"uc4": {"v1": {"predictions": 965, "mae_magnitude": 0.44727332037243084,
  "hits": 12, "misses": 60, "false_alarms": 5,
  "scoring_latency_ms": {"median": 16687.0, "p95": 18765.8},
  "end_to_end_latency_ms": {"median": 16689.0, "p95": 18777.2}}}
```

Interpretation: 965 predictions on 965 distinct candidates (17 alerted; 630 candidates
matched to catalog events, 265 predictions belong to candidates that ended `DISCARDED`).
MAE 0.447; 12 hits against the 72 catalog events of M ≥ 4 in the day, 60 misses, 5 false
alarms. Signed error (`magnitude − prediction`) on matched predictions: mean +0.363,
median +0.336 (the model over-predicts small events slightly); on the 21 matched
events with M ≥ 4 the mean signed error is −0.5535 and 20 of 21 are underestimated. The
largest events: M7.1 `38457511` → 4.773 (alerted, signed error −2.327), M5.44 `38457847` →
4.834 (largest prediction of the day), M5.5 `38457687` → 4.456 (alerted), M4.97 `38457487`
→ 4.469 (alerted). The latency columns of this bounded export (median 16.7 s) are the
wall-clock of batch processing of an 8-hour chunk — batch timing, not latency evidence;
only the `--speed 1` runs below measure latency.

**M7.1 speed-1 live window `uc4-live-speed1-m71-c`** (2019-07-06 02:45–03:45 UTC; 61,200
chunks on 12 partitions; `--trigger-interval "1 second"`, `--run-seconds 3730`; start
offsets 95,860 (×8 partitions) / 191,720 (×3) / 287,580 (×1) → end 99,460 (×8) / 198,920
(×3) / 298,380 (×1), snapshots in `reports/data/uc4_live_m71_c_offsets.json`; provenance
start 2026-12-25 08:35:41.818, end 09:37:51.943 DB session time (wall clock
11:35:36–12:37:59 UTC), `replay_offset_ms=235817440809`, `replay_speed=1`,
`code_commit=03bb7cd`). Scorer
`reports/data/uc4_scorer_live_m71_c.json`, `uc4.v1` block:

```json
"uc4": {"v1": {"predictions": 39, "mae_magnitude": 0.5548183901005845,
  "hits": 5, "misses": 35, "false_alarms": 4,
  "scoring_latency_ms": {"median": 8.0, "p95": 13.800000000000011},
  "end_to_end_latency_ms": {"median": 3662.0, "p95": 4350.400000000001},
  "lead_time_s": {"M7.1 38457511": {"Ridgecrest": -6.66, "Trona": -5.93,
    "Barstow": 19.49, "Bakersfield": 26.66, "Lancaster": 25.18,
    "San Bernardino": 41.26, "Los Angeles": 44.95, "Las Vegas": 52.34}}}}
```

* **Predictions and alert quality.** 39 predictions on 73 final candidates (46
  `DISCARDED`, 27 reached 4 stations), 9 alerted, 25 matched predictions, 12 predictions
  on candidates that ended `DISCARDED` (= false-alarm candidates by the scorer's rule).
  MAE **0.5548** on the 25 matched predictions; **hits 5, misses 35, false alarms 4**
  against the 40 catalog M ≥ 4 events with origin in the hour (the hour contains the M7.1
  and a dense aftershock sequence). Signed error on matched predictions: mean +0.204,
  median +0.237; of the 6 matched M ≥ 4 events 5 are underestimated (mean −0.657): M7.1
  −2.327, 4.97 −0.501, 4.84 −0.587, 4.35 −0.180, 4.09 −0.402, 4.01 +0.058.
* **Latency.** Scoring latency `emitted_wall_ms − ready_wall_ms`: n = 39, min 6 ms,
  median **8 ms**, p90 12 ms, p95 **13.8 ms**, p99 22.9 ms, max 24 ms, mean 9.5 ms.
  End-to-end latency `emitted_wall_ms − third_chunk_arrival_wall_ms`: min 3,466 ms, median
  **3,662 ms**, p90 4,032 ms, p95 **4,350 ms**, p99 4,827 ms, max 5,028 ms, mean 3,754 ms.
* **Lead time (speed 1 only).** The M7.1 candidate
  `cd125668fff6b9f3d301965c9434e915d504dbb4256980b002fdd8718aaa0e40` (prediction 4.773,
  alerted) was emitted at `emitted_wall_ms` → `alert_event_ms = 1562383205234`
  (2019-07-06 03:20:05.234 UTC), 12.19 s after the catalog origin 03:19:53.040 UTC,
  using `replay_offset_ms = 235817440809`. S-wave arrival at 3.5 km/s from the catalog
  hypocentre gives the lead times below (negative = the alert arrives after S shaking
  starts, i.e. the city is in the blind zone):

| city | lead time (s) | | city | lead time (s) |
|---|---|---|---|---|
| Ridgecrest | **−6.66** (blind zone) | | San Bernardino | +41.26 |
| Trona | **−5.93** (blind zone) | | Los Angeles | +44.95 |
| Barstow | +19.49 | | Bakersfield | +26.66 |
| Lancaster | +25.18 | | Las Vegas | +52.34 |

**M6.4 speed-1 live window `uc4-live-speed1-m64-a`** (2019-07-04 17:00–18:00 UTC; M6.4
origin 2019-07-04T17:33:49 UTC; 61,200 chunks on 12 partitions; `--trigger-interval
"1 second"`, `--run-seconds 3740`; start offsets 99,460 (×8 partitions) / 198,920 (×3) /
298,380 (×1) → end 103,060 (×8) / 206,120 (×3) / 309,180 (×1), snapshots in
`reports/data/uc4_live_m64_a_offsets.json`; provenance start 2026-12-26 08:25:14.580,
end 09:27:34.824 DB session time (wall clock 11:25:09–12:27:39 UTC),
`replay_offset_ms=236024713652`, `replay_speed=1`, `code_commit=03bb7cd`, 716 sink
batches). Scorer `reports/data/uc4_scorer_live_m64_a.json`, `uc4.v1` block:

```json
"uc4": {"v1": {"predictions": 24, "mae_magnitude": 0.4298815831294282,
  "hits": 1, "misses": 4, "false_alarms": 0,
  "scoring_latency_ms": {"median": 7.5, "p95": 11.849999999999998},
  "end_to_end_latency_ms": {"median": 3696.0, "p95": 4082.7},
  "lead_time_s": {"M6.4 38443183": {"Ridgecrest": -8.32, "Trona": -9.31,
    "Barstow": 14.6, "Bakersfield": 26.47, "Lancaster": 22.42,
    "San Bernardino": 36.93, "Los Angeles": 41.82, "Las Vegas": 48.46}}}}
```

* **Predictions and alert quality.** 24 predictions on 39 final candidates (21
  `DISCARDED`, 18 reached 4 stations), 1 alerted, 17 matched predictions, 6 predictions
  on candidates that ended `DISCARDED`. MAE **0.4299** on the 17 matched predictions;
  **hits 1, misses 4, false alarms 0** against the 5 catalog M ≥ 4 events within 100 km
  of the Ridgecrest reference point with origin in the hour. Signed error on matched
  predictions: mean +0.097, median −0.018. Both matched M ≥ 4 events are underestimated
  (mean −0.911): M6.4 `38443183` is predicted **4.856** (signed error −1.544, alerted;
  candidate `7842910057aee2264149f2c3deace5e1fd9e78faf17abb681252932f5e60cc95`), M4.13
  `38443231` → 3.852 (not alerted, −0.278). Top predictions: 4.856 (M6.4), 3.852
  (M4.13), 3.757 (M3.98), 3.716 (M3.8), 3.686 (unmatched candidate).
* **Latency.** Scoring latency `emitted_wall_ms − ready_wall_ms`: n = 24, min 5 ms,
  median **7.5 ms**, p90 11 ms, p95 **11.85 ms**, p99 14.3 ms, max 15 ms, mean 8.04 ms.
  End-to-end latency `emitted_wall_ms − third_chunk_arrival_wall_ms`: min 3,514 ms,
  median **3,696 ms**, p90 4,062 ms, p95 **4,083 ms**, p99 4,211 ms, max 4,248 ms, mean
  3,754 ms.
* **Lead time (speed 1 only).** The M6.4 candidate
  `7842910057aee2264149f2c3deace5e1fd9e78faf17abb681252932f5e60cc95` (prediction 4.856,
  alerted) was emitted at `emitted_wall_ms` → `alert_event_ms = 1562261643192`
  (2019-07-04 17:34:03.192 UTC), 14.19 s after the catalog origin 17:33:49.000 UTC,
  using `replay_offset_ms = 236024713652`. Lead times from the catalog hypocentre
  (negative = the alert arrives after S shaking starts, i.e. blind zone):

| city | lead time (s) | | city | lead time (s) |
|---|---|---|---|---|
| Ridgecrest | **−8.32** (blind zone) | | San Bernardino | +36.93 |
| Trona | **−9.31** (blind zone) | | Los Angeles | +41.82 |
| Barstow | +14.60 | | Bakersfield | +26.47 |
| Lancaster | +22.42 | | Las Vegas | +48.46 |

**Latency budget (3 s window, up to 2 s chunking, L, processing).** The stages are:
(i) the 3 s P window itself — the trigger of the third station plus 3,000 ms; (ii) the
chunk grid — chunks are 2 s of samples sent on a 2 s grid when their end time is reached,
so the chunk that completes the window can arrive up to ~2 s after the window end;
(iii) the allowed lateness L — the reorder buffer releases a chunk only when event time
has passed its end plus L, so the window can be closed and scored no earlier than L after
its last sample (`--lateness-ms 1000` in both speed-1 windows); (iv) micro-batch
scheduling and processing — Spark triggers every 1 s but a Python batch takes several
seconds on this laptop (the log shows "Current batch is falling behind ... spent 4–7 s"),
so a chunk arriving just after a batch starts waits ~one batch cadence before the batch
that marks the window ready, and scoring itself (`emitted − ready`) is ~8 ms median.
Measured for L = 1 s in the M7.1 window: end-to-end median 3,662 ms and p95 4,350 ms,
i.e. dominated by the micro-batch cadence (≈ 0–5 s) with the event-time conditions
(2 s chunk grid + 1 s lateness) fitting inside that wait; scoring latency 8 ms median /
13.8 ms p95. For L = 5 s no speed-1 window was replayed within the project time budget;
the same pipeline adds exactly 4 s of lateness before a window can close, so the
expected end-to-end budget is median ≈ 7.7 s and p95 ≈ 8.4 s (estimate, not a
measurement; same 3 s window, 2 s chunking and processing terms).

### 7.5 The shared ML platform

* **One model format and one scoring function.** Both models are JSON files with
  `model_name`, `model_version`, `type`, `feature_version`, `features`, `coefficients`
  (plus optional `defaults`, `alert_threshold`, `climatology`, `metrics`), scored only by
  `seismic_pulse.ml.model.score_model` / `score_rows` (Section 6.1): `forecast_m3_7d`
  v1 (`logistic`, 9 features + intercept, Brier metrics), `eew_magnitude` v1 (`linear`,
  3 features + intercept, `alert_threshold` 4.0) and `eew_magnitude` v2
  (`feature_version=uc4_v2`, adds `max_log_pd` with `defaults.max_log_pd = -4.0`). The
  same `score_rows` is called by `uc3_job`, `uc4_job`, `uc3_train`, `uc4_train` and the
  tests; there is no second scoring implementation.
* **Shared tables** (Hive, `/seismic/ml/`): `training_sets` (partitioned `model_name,
  feature_version, split`), `model_registry`, `model_labels`, `model_evaluations`
  (`reports/data/ml_registry.tsv`, `ml_training_sets_counts.tsv`,
  `reports/figures/hive_ml_platform.png`). The Hive registry now has three rows:

  | model | version | type | feature_version | run_id | train / val rows | Brier (train / val / test) |
  |---|---|---|---|---|---|---|
  | `forecast_m3_7d` | v1 | logistic | `uc3_v1` | `uc3-train-v1-a` | 3,682,000 / 204,400 | 0.014185 / 0.011245 / 0.016391 |
  | `eew_magnitude` | v1 | linear | `uc4_v1` | `uc4-train-v1-a` | 440 / 32 | — |
  | `eew_magnitude` | v2 | linear | `uc4_v2` | `uc4-train-v2-a` | 438 / 32 | — |

  `training_sets` (`ml_training_sets_counts.tsv`) has seven partitions and no pending
  labels: `forecast_m3_7d / uc3_v1` train 3,682,000 (mean label 0.015784), validation
  204,400 (0.01157), test 204,400 (0.020377); `eew_magnitude / uc4_v1` train 440
  (0.027273), validation 32 (0.03125); `eew_magnitude / uc4_v2` train 438 (0.027397),
  validation 32 (0.03125). `model_labels` holds 622,386 rows and `model_evaluations`
  663,861 rows from the join below.
* **Delayed-label join `ml-delayed-label-join-a`** (one bounded Spark job for both
  models, Section 6.5; evaluated over `uc3-bounded-2017-2020-a`,
  `uc3-bounded-feed-2019-a`, `uc3-live-feed-2019-a`, `uc4-bounded-dev-day-a`,
  `uc4-live-speed1-m71-c`, `uc4-live-speed1-m64-a`). Summary
  `reports/data/ml_delayed_label_join.json`, `code_commit=30abac9`, 178.4 s,
  `ml-delayed-label-join-a`):

  * **Inputs and outputs.** 671,348 prediction rows from six runs (three UC3:
    `uc3-bounded-2017-2020-a`, `uc3-bounded-feed-2019-a`, `uc3-live-feed-2019-a`; three
    UC4: `uc4-bounded-dev-day-a`, `uc4-live-speed1-m71-c`, `uc4-live-speed1-m64-a`);
    622,436 label observation rows → **622,386 `model_labels` rows** and **663,861
    `model_evaluations` rows**. UC3 prediction rows total 670,320 (621,040 in
    `uc3-bounded-2017-2020-a` + 24,640 in each 14-day feed run) and UC4 1,028 (965 + 39
    + 24). `model_labels`: `forecast_m3_7d` 621,040 rows (613,200 mature + 7,840
    `PENDING_LABEL` — the final 14 days of the 2017–2020 history run, whose
    `t + 14 d` label cutoff is after `as_of_ms = 1579046209715` = 2020-01-15 00:36:50
    UTC; both 2019 feed runs are fully mature), `eew_magnitude` 1,346 `MATURE` rows
    over 648 keys. Evaluations: `forecast_m3_7d` `label_arrived` 662,480
    rows (613,200 + 24,640 + 24,640); `eew_magnitude` `label_arrived` 672 and
    `label_changed` 709 rows.
  * **UC4 label matching and revisions.** 1,969 final candidates across the three UC4
    runs (745 non-discarded candidates usable for matching), 672 matched candidates
    (630 bounded dev day, 25 M7.1-c, 17 M6.4-a), 648 distinct prediction keys with a
    label and 672 prediction rows with a mature label. `eew_magnitude` final-label
    metrics: MAE 0.4508, MSE 0.3327 over those 672 rows. The 709 `label_changed`
    evaluations cover 647 distinct `(run_id, entity_id)` pairs: the first catalog
    version gives the initial magnitude (`label_arrived`) and each later revision with
    a different magnitude emits another evaluation carrying the previous value and
    both label versions (e.g. candidate `c16b55…` prediction 2.2057: 0.9 (v1) → 1.15
    (v2); `46440e…` 1.05 → 1.28 → 1.19 over v1 → v2 → v3). This is the delayed-label
    history the single join exists to expose; it does not rewrite earlier evaluations.
  * **UC3 final-label metrics.** `forecast_m3_7d` receives 662,480 `label_arrived`
    evaluations (613,200 from the history run, 24,640 each from the bounded and live
    2019 feed runs); final mature-label MSE 0.013991 vs baseline MSE 0.018869
    (MAE 0.02623). The 7,840 `PENDING_LABEL` history keys are kept in `model_labels`
    with `label = NULL` and `label_available_ms = NULL` and are not scored.
* **Hive view of the join** (`reports/data/ml_labels_by_model.tsv`,
  `ml_evaluations_by_model.tsv`, `ml_evaluations_by_run.tsv`,
  `ml_label_changed_examples.tsv`; rendered `hive_ml_platform.png`):

  * `ml_registry`: 3 rows (table above); `ml_training_sets_counts`: the seven
    partitions above, all `n_pending = 0`.
  * `ml_labels_by_model`: `eew_magnitude` `MATURE/catalog_feed` 1,346 rows over 648
    keys; `forecast_m3_7d` `MATURE/catalog_feed_final` 613,200 rows over 613,200 keys
    and `PENDING_LABEL/catalog_feed_final` 7,840 rows over 7,840 keys.
  * `ml_evaluations_by_model`: `eew_magnitude v1` `label_arrived` 672 rows / 3 runs /
    672 keys / avg squared error 0.366648; `label_changed` 709 rows / 3 runs / 647
    keys / avg squared error 0.334246 (baseline column null: UC4 has no baseline
    prediction); `forecast_m3_7d v1` `label_arrived` 662,480 rows / 3 runs / avg
    squared error 0.013991 / avg baseline squared error 0.018869. (`n_keys` in this
    TSV counts distinct `run_id:entity_id`, i.e. 140 cells × 3 UC3 runs = 420; a
    tighter key would include `event_ms`.)
  * `ml_evaluations_by_run`: UC4 bounded dev day 630 `label_arrived` / 665
    `label_changed` (avg SE 0.354316 / 0.323079); M6.4-a 17 / 18 (0.458480 /
    0.397408); M7.1-c 25 / 26 (0.614983 / 0.576141); UC3 history 613,200; bounded feed
    24,640; live feed 24,640 (avg SE 0.023215 each).
  * `ml_label_changed_examples` (25 rows): the first rows are dev-day candidates with
    v1 → v2 changes such as 0.90 → 1.15, 1.69 → 1.61, 0.51 → 0.61, and two candidates
    with three versions (1.05 → 1.28 → 1.19, 1.21 → 1.32 → 1.11), each carrying
    `previous_label`, `label_version_before/after` and `label_available_ms`.
* **v2 and reprocessing** are exercised by experiment 3 (Section 8.3): training v2
  writes `training_sets/.../feature_version=uc4_v2/...` and a `model_registry` row for
  `eew_magnitude` v2, the old v1 rows stay readable with `max_log_pd = NULL`, and the
  new model/rule versions are selected per run without rewriting old partitions.

---

## 8. Experiments (specification Section 5)

All experiments run on the Dev tier (Section 9 explains why the 40-station × 14-day tier
is out of reach on this laptop). Each subsection names its run ids, quotes the official
scorer where one applies, and points at the committed evidence: JSON/scorer files and
Hive TSVs under `reports/data/`, and the rendered Hive screenshots under
`reports/figures/hive_*.png` (produced by `scripts/experiments/render_hive_evidence.sh`
from those TSVs).

### 8.1 Experiment 1 — Reconciliation (Kappa)

**What is compared.** A Kappa reconciliation compares the logical final state produced
by the live pipeline with the bounded pipeline over the same canonical input, ignoring
wall-clock fields and file order, by deterministic keys. On the Dev tier the full
14-day 40-station waveform replay was not run; the canonical comparison is instantiated
on the complete 14-day catalog feed for UC3 and on the M7.1 hour slice for UC1, UC2 and
UC4 (the `.ft` finite topics of Section 8.4):

1. **UC3, 14-day feed, live vs bounded.** `uc3-live-feed-2019-a` (`--mode live`,
   `--replay-speed 60`, reading `seis.catalog.feed` from earliest to the end, writing
   Avro) against `uc3-bounded-feed-2019-a` (`--mode bounded`, `Trigger.AvailableNow`,
   same model `forecast_m3_7d` v1 and the same `region_profiles_pq` output).
   `reports/data/uc3_reconcile_predictions.json`: live 24,640 rows vs bounded 24,640
   rows; logical keys `(entity_id, event_ms)` equal; 0 only-live, 0 only-bounded; 0
   mismatches on `features`, `prediction`, `baseline`, `alerted`, `is_warmup`, model and
   `dt`; profiles 24,640 vs 24,640, 0 value mismatches on `n_1d, n_7d, n_30d, n_m3_30d,
   max_mag_7d, hours_since_m3, rate_ratio_7d, fault_km`. The official scorer agrees
   (`uc3_scorer_bounded_feed.json` vs `uc3_scorer_live_feed.json`): n = 7,840, Brier
   0.027739, base 0.038055, skill 0.2711 (Section 7.3).
2. **UC1/UC2/UC4/UC3, M7.1 hour slice, live (after kill/restart) vs bounded.**
   `scripts/experiments/export_all_contracts.sh` exports `/seismic/bounded` and
   `/seismic/live`; `scripts/experiments/reconcile_contracts.py` compares bounded runs
   `uc1-bounded-m71-slice-a`, `uc2-bounded-m71-slice-a`, `uc4-bounded-m71-slice-a`
   against live runs `uc1-live-ft-m71-b`, `uc2-live-ft-m71-c`, `uc4-live-ft-m71-a` and
   (UC3) `uc3-bounded-feed-2019-a` against `uc3-live-ft-feed-a`, all on the copied
   M7.1 slice (`seis.waveform.chunks.ft`, 61,200 chunks; `seis.catalog.feed.ft`,
   110,626 messages). `reports/data/exp1_reconciliation.json`:

| Comparison | Bounded rows | Live rows | Logical keys equal | Only bounded / live | Live duplicate rows | Field mismatches |
|---|---:|---:|---|---:|---:|---:|
| UC1 triggers (M7.1 slice) | 460 | 460 | yes | 0 / 0 | 0 | 0 |
| UC1 station health (M7.1 slice) | 300 | 300 | yes | 0 / 0 | 0 | 0 |
| UC2 candidates (M7.1 slice) | 206 | 206 | yes | 0 / 0 | 0 | 0 |
| UC4 candidates (M7.1 slice) | 139 | 139 | yes | 0 / 0 | 0 | 0 |
| UC4 predictions (M7.1 slice) | 39 | 39 | yes | 0 / 0 | 0 | 0 |
| UC3 predictions (14-day feed) | 24,640 | 24,640 | yes | 0 / 0 | – | 0 |
| UC3 profiles (14-day feed) | 24,640 | 24,640 | yes | 0 / 0 | – | 0 |
| UC3 predictions (FT live, after kill/restart) | 24,640 | 24,640 | yes | 0 / 0 | 0 | 0 |
| UC3 profiles (FT live, after kill/restart) | 24,640 | 24,640 | yes | 0 / 0 | 0 | 0 |

All 9 comparisons have identical logical key sets and zero value mismatches on every compared field. On the M7.1 slice the live runs reproduce: UC1 460 triggers / 300 station-health rows (ON/OFF 230/230 per run); UC2 206 candidate rows / 73 candidates (final states bounded `DISCARDED` 46, `REVISED` 25, `UNMATCHED` 2; live `DISCARDED` 46, `REVISED` 25, `UNMATCHED` 2); UC4 139 candidate rows and 39 predictions with 9 alerts (mean prediction 3.1625 in both); and UC3 24,640 FT predictions + 24,640 FT profiles, each matching the full-feed 24,640-row bounded reference. No section has physical duplicate live rows (0 wherever the column is recorded). The UC2 live run is the two-batch `uc2-live-ft-m71-c` described in Sections 8.4 and 9; the superseded `uc2-live-ft-m71-b` replay is excluded by run-id filters.

The `.ft` comparison deliberately uses the live runs that were killed mid-hour and
restarted from their checkpoints, so it doubles as the logical-key check of experiment
4: the at-least-once sinks can in principle append physical duplicate rows (the
`live_duplicate_rows` column above would report them), but none occurred in these runs
and the set of logical keys and every value are identical to the bounded reference.

### 8.2 Experiment 2 — Late-data sensitivity (robustness)

**Design.** The canonical dev day (2019-07-06 00:00–24:00 UTC, 5 stations, 1,468,800
waveform messages on 12 Kafka partitions) was replayed twice: the original
`--jitter 0` replay (offsets `/tmp/uc1_devday_start_offsets.json` →
`/tmp/uc1_devday_end_offsets.json`) and one extra replay appended to the topic with
`--jitter 5 --seed 0` at `--speed max` (`/tmp/exp2_jitter_start_offsets.json` →
`/tmp/exp2_jitter_end_offsets.json`; the producer reported `{"done": true, "chunks":
432000, "messages": 1468848}`, i.e. **1,468,848** waveform messages — 48 more than the
nominal 1,468,800 — with `replay_offset_ms = 235917445220`; start offsets 103,060
(partitions 3/8/11 at 206,120, partition 5 at 309,180) → end offsets 189,464
(partitions 3/8/11 at 378,924, partition 5 at 568,384): 86,404 messages on each of 8
partitions, 172,804 on partitions 3/8/11 and 259,204 on partition 5; the jitter
producer log is `/tmp/exp2_jitter_producer.jsonl`, snapshots
`/tmp/exp2_jitter_start_offsets.json` and `/tmp/exp2_jitter_end_offsets.json`). Each replay
is processed by two bounded UC1 runs, one for each allowed lateness L
(`--lateness-ms 1000` and `--lateness-ms 5000`): `uc1-exp2-j0-l1`, `uc1-exp2-j0-l5`,
`uc1-exp2-j5-l1`, `uc1-exp2-j5-l5`. Each UC1 run publishes its `TRIGGER_ON` rows to its
own one-partition trigger topic `seis.uc1.triggers.exp2.<tag>` and a paired bounded UC2
run (`uc2-exp2-<tag>`) reads that topic plus `seis.catalog.feed` up to the canonical
dev-day end offset 97,928 (`make_exp2_uc2_offsets.py`). All eight runs use the same
`uc1_job` / `uc2_job` code, rule v1 and config as the acceptance runs (they only differ
in the input replay and L).

**UC1 trigger and late-chunk counts** (`reports/data/exp2_triggers_totals.tsv`,
`exp2_late_chunks.tsv`; rendered in `reports/figures/hive_exp2_late_data.png`):

| Run | Jitter | L (ms) | TRIGGER_ON rows | TRIGGER_OFF rows | distinct `trigger_id` | too-late chunk rows |
|---|---|---|---|---|---|---|
| `uc1-exp2-j0-l1` | 0 ms | 1,000 | 5,727 | 5,727 | 11,454 | 0 |
| `uc1-exp2-j0-l5` | 0 ms | 5,000 | 5,727 | 5,727 | 11,454 | 0 |
| `uc1-exp2-j5-l1` | 5 ms | 1,000 | 185 | 74 | 259 | 57,122 (5 seeds) |
| `uc1-exp2-j5-l5` | 5 ms | 5,000 | 5,727 | 5,727 | 11,454 | 0 |

**UC1 health and UC2 candidates** (`exp2_health.tsv`, `exp2_candidates_final_all.tsv`;
the canonical `uc2-bounded-dev-day-a` row is included for comparison as the rerun of the
same day with L = 1 s):

| Run | L (ms) | trigger rows | health rows | duplicates | too late | gap s | candidates | final states |
|---|---|---|---|---|---|---|---|---|
| `uc1-exp2-j0-l1` / `uc2-exp2-j0-l1` | 1,000 | 11,454 | 7,200 | 0 | 0 | 0.0 | 1,857 | D 1,157 · M 6 · R 624 · U 70 |
| `uc1-exp2-j0-l5` / `uc2-exp2-j0-l5` | 5,000 | 11,454 | 7,200 | 0 | 0 | 0.0 | 1,857 | D 1,157 · M 6 · R 624 · U 70 |
| `uc1-exp2-j5-l1` / `uc2-exp2-j5-l1` | 1,000 | 259 | 7,200 | 0 | 57,122 | 101,028.15 | 174 | D 174 |
| `uc1-exp2-j5-l5` / `uc2-exp2-j5-l5` | 5,000 | 11,454 | 7,200 | 0 | 0 | 0.0 | 1,857 | D 1,157 · M 6 · R 624 · U 70 |
| `uc1-bounded-dev-day-a` / `uc2-bounded-dev-day-a` (canonical) | 1,000 | 11,454 | 7,200 | 0 | 0 | 0.0 | 1,858 | D 1,157 · M 6 · R 625 · U 70 |

(D = `DISCARDED`, M = `MATCHED`, R = `REVISED`, U = `UNMATCHED` final states; the
`j5-l1` UC1 run has 259 triggers = 185 `TRIGGER_ON` + 74 `TRIGGER_OFF`, the others
11,454 = 5,727 + 5,727.)

**Result.** Without jitter (`j0`), the 1 s and 5 s lateness bounds produce exactly the
same triggers, the same 0 too-late chunks and identical UC2 outputs. With 5 s jitter
and `L = 5 s`, every out-of-order chunk is absorbed: the output is byte-for-byte the
same trigger set as `j0` (11,454 rows, all 11,454 `trigger_id`s identical, 0 too-late
chunks, 0 gap seconds), and UC2 gives the same 1,857 candidates. With 5 s jitter and
`L = 1 s`, **57,122 chunks** on 5 seeds arrive after the watermark passed their end
time ("chunk ended before or at the watermark") and are dropped; the reported gap is
101,028.15 s over 7,200 station-minutes, the detector fires only **259 triggers**
(185 `TRIGGER_ON`, 74 `TRIGGER_OFF`) and UC2 produces **174 candidates, all
`DISCARDED`**. Dropping the too-late chunks does not crash or corrupt the job — the
state stays consistent and health rows are still emitted for every station-minute —
but recall collapses (UC1 recall 0.00887 vs 0.3843; UC2 recall 0.0 vs 0.2645). The
one-day sensitivity curve is therefore sharp: `L` must be at least the replay jitter
(5 s here); `L = 5 s` restores the unjittered result completely, `L = 1 s` loses
almost all detections. This motivates keeping the lateness bound configurable per
deployment and monitoring `station_health.chunks_too_late` / `gap_seconds` as the
alarm for too-tight bounds.

**Canonical vs rerun (honest delta).** All three reruns with `L = 5 s`-equivalent
output (`j0-l1`, `j0-l5`, `j5-l5`) agree with each other exactly (1,857 candidates,
5,140 candidate state rows), but the earlier canonical `uc2-bounded-dev-day-a` row has
1,858 candidates / 5,146 rows: one extra candidate that went
`PRELIMINARY → CONFIRMED → PENDING_VALIDATION → MATCHED → REVISED` (5 rows) plus one
extra `PRELIMINARY` row, and 625 instead of 624 final `REVISED` candidates. The UC1
trigger sets are identical (all 11,454 `trigger_id`s match the canonical export), so
the delta enters through the UC2 input: the canonical run consumed the shared
`seis.uc1.triggers` topic up to offset **5,973** (246 records more than the 5,727
`TRIGGER_ON` rows of the canonical UC1 export), whereas each exp2 rerun consumed a
dedicated 5,727-record trigger topic written by its own UC1 run. `candidate_id` is a
hash of the first trigger's event time and station, and 11 candidate ids differ between
canonical and rerun, i.e. a few triggers are grouped under a different first trigger.
We report the 6-row / 1-candidate (0.03 %) difference rather than hide it; it is
constant across all reruns and is not caused by jitter or lateness (the canonical row
differs from the unjittered rerun by the same amount as from the jittered `j5-l5`
rerun). The canonical run is kept as the acceptance baseline; the exp2 comparison uses
the reruns with their shared provenance.

**Busy hour 03:00–04:00 UTC 2019-07-06** (`exp2_busy_hour.tsv`, candidates with
`1562382000000 <= first_trigger_event_ms < 1562385600000`): the canonical run has 77 candidates (49 `DISCARDED`, 1
`UNMATCHED`, 27 `MATCHED` over 27 distinct events); `j0-l1`, `j0-l5` and `j5-l5` each
have 77 candidates (50 `DISCARDED`, 1 `UNMATCHED`, 26 `MATCHED` over 26 events — the
same 1-candidate canonical/rerun delta as above), while `j5-l1` has only **7**
candidates, all `DISCARDED`, with 0 unmatched and 0 matched. Losing the late chunks
therefore wipes out the whole matched recall in the busiest hour, not just a random
fraction of triggers.

Official scorer outputs for the four UC1 and four UC2 runs (bounded exports, window
2019-07-06 00:00 → 2019-07-07 00:00 UTC, Section 4.6 commands) are saved as
`reports/data/scorer_exp2_*.json`: UC1: `j0-l1`, `j0-l5` and `j5-l5` all give triggers 5,727,
picks 5,972, matched 2,295, precision 0.400733, recall 0.384293,
trigger-minus-pick median 100.0 ms / p95 1,639.3 ms, health rows 7,200, duplicates 0,
`chunks_too_late` 0, `gap_seconds` 0.0; `j5-l1` gives triggers 185, picks 5,972,
matched 53, precision 0.286486, recall 0.008875, median 83.0 ms / p95 1,720.4 ms,
`chunks_too_late` 57,122, `gap_seconds` 101,028.15. UC2: `j0-l1`, `j0-l5` and `j5-l5`
all give candidates 1,857, `discarded_share` 0.623048, `matched_rate` 0.9,
`false_candidates_per_day` 70.0, recall 0.264469, group agreement 0.993651,
time-to-match median 58,200.18 s / p95 479,720.61 s; `j5-l1` gives 174 candidates,
`discarded_share` 1.0, `matched_rate` null, `false_candidates_per_day` 0.0, recall 0.0,
group agreement null, time-to-match null. The canonical scorer values
(`uc2-bounded-dev-day-a`: `discarded_share` 0.622713, `matched_rate` 0.900143, group
agreement 0.993661, time-to-match median 58,219.23 s / p95 479,391.61 s, recall
unchanged) differ from the reruns only by the 1-candidate canonical/rerun delta
described above.

### 8.3 Experiment 3 — Reprocessing with v2 (Kappa)

**What changes in v2.** One detector rule changes (`TRIGGER_ON` ratio 4.0 → 3.5,
`TRIGGER_OFF` unchanged at 1.5, written to `configs/rules/uc1_v2.json` and
`configs/rules/uc4_v2.json` with `"rule_version": "v2"`) and one new prediction field is
added: `max_log_pd = max(log_pd_1, log_pd_2, log_pd_3)` with a default
`defaults.max_log_pd = -4.0` declared in the model JSON and in the Avro/Parquet schema
(`default: null` on the physical field, so old v1 files still resolve). The chosen model
is `eew_magnitude` v2 (`model_version = v2`, `feature_version = uc4_v2`, trained by
`uc4_train --feature-version uc4_v2 --trigger-on-ratio 3.5 --trigger-off-ratio 1.5`).
The v2 runs are new consumer groups/run ids beside v1, reading the same topics from the
earliest offset; no v1 partition is rewritten.

**Training `uc4-train-v2-a`.** Replaying the 492 catalog events of 2010–2018 with
rule `TRIGGER_ON = 3.5` (instead of 4.0) changes which events have a first
`PRELIMINARY` candidate and a complete 3 s window: 470 feature rows are extracted and
22 events are excluded (v1: 472 rows, 20 excluded), all with catalog magnitudes
2.5–3.53 and none ≥ 4 (`reports/data/uc4_v2_training_exclusions.json`,
`uc4_v2_training_rows.json`). Exclusion reasons: `incomplete_3s_window` 8,
`no_matching_preliminary_candidate` 10, `fewer_than_3_usable_stations` 3,
`no_preliminary_candidate` 1. The five newly excluded events versus v1 are 10933245
(M3.24, no matching candidate), 37231743 (M2.65, no matching candidate), 37395552
(M2.94, incomplete window at `CI.SLA..HHZ`), 37704759 (M3.43, no matching candidate)
and 38006480 (M3.19, incomplete window at `CI.SLA..HHZ`); three events excluded in v1
by an incomplete window (14595164, 14886020, 36998159) become usable under the lower
threshold. Splits: 438 train (2010–2017) / 32 validation (2018) vs 440/32 in v1.
`configs/models/eew_magnitude_v2.json`: M̂ = 5.15477 + 0.62755·mean_log_pd +
0.04933·mean_tau_c + 0.85864·mean_log_dist − 0.03158·max_log_pd, alert if M̂ ≥ 4.0,
with `defaults.max_log_pd = -4.0` for old rows. Train MAE 0.2201 (median 0.1740,
RMSE 0.2823); 2018 validation MAE **0.2231** (median 0.1882, RMSE 0.2814; v1:
0.2295). At the 4.0 threshold: train 1 hit / 11 misses / 0 false alarms (12 events
≥ 4), validation 0 alerts (1 miss, 31 true negatives). The new feature is statistically
weak on this small training set (negative coefficient −0.0316), and the model still
under-predicts large magnitudes; v2 is a reprocessing/deployment exercise, not a
claimed accuracy improvement (the bounded scorer result below is the judge).

**UC1 bounded v2 `uc1-bounded-v2-dev-day-a`** on the canonical dev day (rule v2, same
offsets as `uc1-bounded-dev-day-a`; `reports/data/exp3_triggers_pq_uc1_v1_v2.tsv`):

`reports/data/exp3_triggers_pq_uc1_v1_v2.tsv`: v1 has 5,727 `TRIGGER_ON` +
5,727 `TRIGGER_OFF` (11,454 rows, all distinct `trigger_id`s); v2 has **6,294**
`TRIGGER_ON` + **6,294** `TRIGGER_OFF` (12,588 rows, all distinct ids), i.e. +9.9%
triggers from lowering the on-threshold from 4.0 to 3.5. The v2 run reads the same
`uc1_devday_start_offsets.json` → `uc1_devday_end_offsets.json` slice, writes to
`rule_version=v2` partitions beside the v1 partitions and was scored with the official
scorer on the same 2019-07-06 window (`reports/data/uc1_scorer_v2_dev_day.json`,
quoted below).

**UC4 bounded v2 `uc4-bounded-v2-dev-day-a`** on the same dev day (rule v2 + model v2,
same offsets as `uc4-bounded-dev-day-a`; `reports/data/exp3_predictions_pq_v1_v2.tsv`,
`exp3_predictions_pq_max_log_pd_buckets.tsv`, `exp3_candidates_pq_v1_v2.tsv`,
`exp3_candidates_pq_final_states_v1_v2.tsv`; rendered
`reports/figures/hive_exp3_v1_v2.png`):

v2 writes **1,063** predictions on 1,063 distinct candidate entities (v1: 965),
mean prediction 2.8726 (v1: 2.8793, min 1.9127 vs 1.9010, max 4.8405 vs 4.8336),
**19 alerts** (v1: 17), and **`max_log_pd` non-null on all 1,063 rows** with mean
−5.5324 (v1 rows: 0 non-null, Hive reads NULL). Candidates: 3,802 rows / **1,976**
distinct candidates (v1: 3,522 / 1,857); final states `DISCARDED` 1,213 and
`PENDING_VALIDATION` 763 (v1: 1,157 / 700). The trigger threshold increase and the new
feature therefore add about 10% more triggers and predictions; the v2 model's bounded
scorer output is quoted below.

**Live v2 `uc4-live-v2-m71-a`** (live `uc4_job`, `configs/rules/uc4_v2.json` +
`configs/models/eew_magnitude_v2.json`, on the copied M7.1 `.ft` topic, beside the v1
live run `uc4-live-ft-m71-a`; `reports/data/exp3_predictions_avro_live_v1_v2.tsv`,
`exp3_predictions_avro_schema_resolution.tsv`):

the live v2 run wrote **45 predictions** (45 entities, **11 alerted**, mean prediction
3.1253; `max_log_pd` non-null on all 45 rows, range −7.1332 to −2.3451). The same Hive
table holds the other v1 live rows — `uc4-live-ft-m71-a` (39 predictions / 9 alerts,
mean 3.1625), speed-1 M7.1 `uc4-live-speed1-m71-c` (39 / 9), speed-1 M6.4
`uc4-live-speed1-m64-a` (24 / 1), the 20 partial rows of the aborted
`uc4-live-speed1-m71-b` (excluded from all metrics) and the two UC3 live feeds
(24,640 rows each in `forecast_m3_7d` v1) — all with `max_log_pd = NULL`. The
schema-resolution TSV shows `eew_magnitude` v1 `v1 → null` (122 rows, 0 non-null,
avg 3.0449), `eew_magnitude` v2 (45 rows, 45 non-null, avg −5.5324) and
`forecast_m3_7d` v1 (49,280 rows, 0 non-null, avg 0.0133); the same table query
returns every model version without rewriting files. This live run is a deployment check on the
finite `.ft` topic (120 s `run_seconds`, `--max-offsets-per-trigger 6000`, no
`--replay-speed`), not a matched A/B against the speed-1 `m71-c` window; the bounded
v2 run is the scorer comparison.

**Schema resolution keeps old files readable through the same Hive table.**
`ALTER TABLE predictions_avro ADD COLUMNS (max_log_pd DOUBLE)` (and the same on
`predictions_pq` and `training_sets`, applied once in `configs/hive/v2_migration.hql`)
adds the nullable column without touching the Avro/Parquet files: Hive returns
`max_log_pd = NULL` for every file written by the v1 runs and the non-null values for v2
files (`exp3_predictions_avro_schema_resolution.tsv`). Avro schema resolution and
Parquet column-by-name reading do the same for Spark: the shared predictions reader and
`score_rows` fill a missing/NULL feature from the model's `defaults`
(`max_log_pd = -4.0`), so a v1 file scored by the v2 model does not crash.

**Switch and roll-back.** Switching the live deployment to v2 means starting the UC1/UC4
jobs with the v2 config and model files and new run ids (new partition values
`rule_version=v2`, `model_version=v2` in the same tables); v1 keeps running beside it
and both are queried in one Hive table. Rolling back means pointing the jobs at
`configs/rules/uc1_v1.json` / `uc4_v1.json` and `configs/models/eew_magnitude_v1.json`
again (or simply not scheduling v2); the v1 partitions and rows are unchanged, the v2
partitions remain readable for audit, and `model_registry` records both versions
(`reports/data/ml_registry.tsv`).

**Official scorer on the v2 runs.** `uc1-bounded-v2-dev-day-a`
(`reports/data/uc1_scorer_v2_dev_day.json`): triggers **6,294** (v1 5,727), picks 5,972
(unchanged), matched **2,425** (v1 2,295), precision **0.385288** (v1 0.400733), recall
**0.406062** (v1 0.384293), trigger-minus-pick median 100.0 ms / p95 1,639.8 ms, health
rows 7,200, duplicates 0, `chunks_too_late` 0, `gap_seconds` 0.0. Lowering `TRIGGER_ON`
from 4.0 to 3.5 therefore adds 130 matched picks (+5.7 %, recall +2.18 points) at the
cost of 1.54 points of precision and no latency change. `uc4-bounded-v2-dev-day-a`
(`reports/data/uc4_scorer_bounded_v2_dev_day.json`): UC4 predictions **1,063** (v1
965), MAE **0.470808** (v1 0.447273), hits **12** (same), misses **60** (same), false
alarms **7** (v1 5), scoring latency median 15,444 ms / p95 16,972 ms and end-to-end
median 18,347 ms / p95 20,073 ms — these bounded-mode timing columns are batch wall
clock (the 1 s trigger interval during the batch loop) and are **not** streaming latency
evidence (Section 7.4 uses the speed-1 live runs). UC2's view of the same run: candidates
**1,976** (v1 1,857), `discarded_share` 0.613866 (v1 0.623048), `matched_rate` 0.893840
(v1 0.9), `false_candidates_per_day` **81** (v1 70), catalog recall **0.274920** (v1
0.264469), time-to-match null. Net effect: v2 keeps the same 12 hits and 60 misses, adds
98 predictions (19 vs 17 alerts), raises catalog recall by 1.0 point but adds 2 false
alarms and 11 false candidates per day and slightly worsens MAE (+0.024); the new
`max_log_pd` coefficient is weak and negative on this training set. v2 is therefore an
honest reprocessing and deployment exercise (rule/model versioning, schema evolution,
switch/roll-back) rather than a claimed accuracy improvement. Wall-clock durations:
`uc4-train-v2-a` 63.7 s, `uc1-bounded-v2-dev-day-a` 128.1 s, `uc4-bounded-v2-dev-day-a`
1,197.0 s, `uc4-live-v2-m71-a` 120.1 s; all exited 0 and wrote provenance rows
(`code_commit=fbfe9f0`).

### 8.4 Experiment 4 — Fault tolerance (robustness)

**Setup.** Four finite-topic copies make the M7.1 hour repeatable and let a killed job
resume exactly where it stopped: `seis.waveform.chunks.ft` (61,200 messages, 12
partitions), `seis.catalog.feed.ft` (110,626 messages, 1 partition), the bounded UC1
trigger topic `seis.uc1.triggers.ft.b` and the clean live trigger topic
`seis.uc1.triggers.ft2` (created by `scripts/experiments/ft_prepare.sh` /
`ft_create_topics.py` / `copy_kafka_slice.py`). For each use case a **bounded
reference** run reads the slice (`uc1-bounded-m71-slice-a`,
`uc2-bounded-m71-slice-a`, `uc4-bounded-m71-slice-a`; UC3 uses the existing
`uc3-bounded-feed-2019-a`), and a **live run** (`uc1-live-ft-m71-b`,
`uc2-live-ft-m71-c`, `uc4-live-ft-m71-a`, `uc3-live-ft-feed-a`) is started on the same
slice with a checkpoint under HDFS `/tmp/`, killed with `kill -9` on the driver and JVM
after it has produced output, and restarted with the same `run_id` and checkpoint. The
live job's sink is Avro; the bounded one is Parquet. Earlier attempts are kept in Hive
as superseded and are excluded by run-id filters: `uc1-live-ft-m71-a` (hit the Spark
4.0.1 state-server short-read bug before provenance was written; its partial 220-trigger
output remains in Hive, Section 9), and `uc2-live-ft-m71-a` (launched on a partially
populated trigger topic; 220 of 230 triggers) and `uc2-live-ft-m71-b` (complete, but
cross-topic replay skew expired later triggers; Section 9), both kept in Hive and
`experiment_runs`. `run_exp4_uc2.sh` records the two-batch `--max-offsets-per-trigger 56000`
setting used by `-c` so catalog and trigger micro-batches stay in event-time order.

**Kill → first new output.** Recovery is measured from the kill (`date +%s%3N` right
before `kill -9`) to the first micro-batch line printed after the restart
(`scripts/experiments/run_exp4_uc*.sh`; wall clock includes the new JVM/Spark start-up):

| Use case | Live run | Killed (2026-12-27 UTC) | Kill → first post-restart output |
|---|---|---|---:|
| UC1 triggers | `uc1-live-ft-m71-b` | 16:18:21 | 49,144 ms |
| UC2 candidates | `uc2-live-ft-m71-c` | 16:52:02 | 52,231 ms |
| UC4 predictions | `uc4-live-ft-m71-a` | 16:10:16 | 43,648 ms |
| UC3 live feed | `uc3-live-ft-feed-a` | 16:13:48 | 54,497 ms |

The times include starting a new JVM/Spark driver and loading checkpoint state; batch 0 of `uc2-live-ft-m71-c` was killed after its 70 output rows (checkpoint committed), so the 52.2 s restart resumed at batch 1. Earlier logs and exact epoch milliseconds are in `/tmp/run_exp4_uc{1,2,3,4}*.out` and `/tmp/uc2-live-ft-m71-c_attempt{1,2}.log`.

**Results by use case** (Hive evidence `reports/data/exp4_*.tsv`, rendered
`reports/figures/hive_exp4_fault_tolerance.png`; logical reconciliation in
`reports/data/exp1_reconciliation.json`):

* **UC1 station triggers** — `uc1-live-ft-m71-b` vs `uc1-bounded-m71-slice-a`
  (`exp4_uc1_live_bounded_triggers.tsv`, `exp4_uc1_live_bounded_diff.tsv`): bounded and live each have 230 `TRIGGER_ON` + 230 `TRIGGER_OFF` (460 rows, all distinct ids); `missing_in_live` = 0, `extra_in_live` = 0; reconciliation adds 0 value mismatches and 0 duplicate live rows.
* **UC2 candidates** — `uc2-live-ft-m71-c` vs `uc2-bounded-m71-slice-a`
  (`exp4_uc2_live_bounded_candidates.tsv`, `exp4_uc2_live_bounded_final_states.tsv`):
  bounded 206 rows / 73 candidates, live 206 rows / 73 candidates; all candidate-state logical rows equal (0 only-bounded, 0 only-live, 0 value mismatches, 0 duplicate live rows), and the final state per candidate is identical (bounded: `DISCARDED` 46, `REVISED` 25, `UNMATCHED` 2; live: `DISCARDED` 46, `REVISED` 25, `UNMATCHED` 2). `uc2-live-ft-m71-c` wrote batch 0 (70 rows, killed after output) and resumed batch 1 (136 rows) from its checkpoint, giving 206 rows; `uc2-live-ft-m71-b` (172 rows / 98 candidates) is the superseded replay-skew run explained in Section 9.
* **UC4 predictions** — `uc4-live-ft-m71-a` vs `uc4-bounded-m71-slice-a`
  (`exp4_uc4_live_bounded_predictions.tsv`): bounded and live both 39 predictions on 39 entities, 9 alerts, mean prediction 3.1625 (live 3.1625); reconciliation adds 0 value mismatches and 0 duplicate live rows, and UC4 candidates are also 139/139 with identical final states.
* **UC3 live feed** — `uc3-live-ft-feed-a` (written to the live `predictions_avro`
  partition beside `uc3-live-feed-2019-a` and to `region_profiles_pq`) vs
  `uc3-bounded-feed-2019-a` (`exp4_uc3_live_bounded_predictions.tsv`,
  `exp4_uc3_live_bounded_profiles.tsv`): bounded and live both 24,640 predictions on 24,640 `(entity_id, event_ms)` keys (sum prediction 327.8208, 0 alerts) and 24,640 profiles on 24,640 `(region_cell, slot_start)` keys; reconciliation adds 0 value mismatches and 0 duplicate live rows for both tables.

**Guarantee achieved.** The checkpointed Kafka source plus the per-key state store gives
**at-least-once** processing: every offset present in the input slice is processed to a
state that matches the bounded reference (no logical trigger, candidate, prediction or
slot profile is lost), and a batch replayed after a kill can append the same logical row
again because `foreachBatch` file writes are not transactional with the checkpoint. The
tables therefore reconcile **exactly once by logical key** after de-duplication
(`reconcile_contracts.py`, `exp4_*` distinct-key counts); differences are physical
duplicate rows, counted and reported above, never different values or missing keys.
`candidate_id` (hash of seed, seed-of-first-trigger time) and the trigger publisher's
idempotent `Uc2Engine` replay make the duplicate triggers harmless downstream.
In these authoritative runs no physical duplicate rows were written: each sink batch completed and Spark committed its offsets before the kill. The at-least-once risk is real and remains documented by the design (replaying a microbatch after a crash between the file write and the offset commit would append the same logical rows again; `reconcile_contracts.py` reports such duplicates in `live_duplicate_rows`). The superseded attempts (`uc1-live-ft-m71-a`, `uc2-live-ft-m71-a`, `uc2-live-ft-m71-b`) remain in Hive and `experiment_runs` but are excluded from all report metrics by run-id filters.

### 8.5 Experiment 5 — Performance (robustness)

**Throughput vs parallelism on the dev day.** The canonical dev-day UC1 bounded replay
(1,468,800 waveform messages, 12 Kafka partitions, L = 1 s) was run with
`--master local[1]`, `local[2]` and `local[4]` (`uc1-exp5-par1`, `uc1-exp5-par2`,
`uc1-exp5-par4`; per-run wall time from `/usr/bin/time -f "wall_s=%e max_rss_kb=%M"`,
job elapsed from the job's `finished` line; `reports/data/exp5_parallelism.json`):

| Run | master | wall (s) | job elapsed (s) | non-empty sink batches | trigger rows written | health rows written |
|---|---|---|---|---|---|---|
| `uc1-exp5-par1` | `local[1]` | 230.71 | 207.9 | 2 | 11,454 | 7,200 |
| `uc1-exp5-par2` | `local[2]` | 144.43 | 123.5 | 2 | 11,454 | 7,200 |
| `uc1-exp5-par4` | `local[4]` | 127.59 | 106.0 | 2 | 11,454 | 7,200 |

Wall time is the `/usr/bin/time` wrapper around the whole timed command (including
JVM/Spark start-up); job elapsed is the job's own `finished` line. The three runs wrote
the same 11,454 trigger rows (5,727 `TRIGGER_ON` + 5,727 `TRIGGER_OFF`) and 7,200
station-health rows, each in two non-empty micro-batches, so the parallelism changes
only the wall time (Hive view `exp5_hive.tsv`, rendered `hive_exp5.png`). Going from
1 to 2 local threads cuts wall time by 1.60× (230.7 → 144.4 s; job elapsed 1.68×) and
1 → 4 by 1.81× (wall; job elapsed 1.96×); the 2 → 4 step gives only 1.13× wall
(1.17× job elapsed). Scaling is therefore **sublinear** on this laptop: a large fixed
cost (Spark start-up, Kafka source setup and a single Python stateful operator per
key) plus the host's Docker containers limit the benefit, and 4 threads add little over
2 for a single-day dev slice. No full-tier throughput is extrapolated. Driver Python
peak RSS was ~140 MB in all three runs (`max_rss_kb` 140,232 / 140,064 / 140,056); the
Spark JVM heap is not included in that figure.

**Latency in the two speed-1 windows.** (Latency numbers are only taken from live runs
started with `--replay-speed 1 --replay-offset-ms <producer replay offset>` and the
post-`02cc0e7` wall-clock arrival stamping; bounded timing is batch wall clock, not
latency, Section 7.4.)

| Run | window | predictions | alerted | scoring latency median / p95 (ms) | end-to-end median / p95 (ms) |
|---|---|---|---|---|---|
| `uc4-live-speed1-m71-c` | 2019-07-06 02:45–03:45 UTC | 39 | 9 | 8.0 / 13.8 | 3,662.0 / 4,350.4 |
| `uc4-live-speed1-m64-a` | 2019-07-04 17:00–18:00 UTC | 24 | 1 | 7.5 / 11.85 | 3,696.0 / 4,082.7 |

The two speed-1 hours are consistent: scoring (model + state update after the 3 s
window is complete) is 7.5–8 ms median and 11.9–13.8 ms p95, while end-to-end latency
is 3.66–3.70 s median and 4.08–4.35 s p95. End-to-end is dominated by the deliberate
event-time waits (2 s chunk grid + 1 s lateness + 3 s P window) and by the 1 s Spark
trigger cadence on this laptop, not by the Python scoring step. The denser M7.1 hour
(39 predictions, 40 M ≥ 4 events) has the higher p95 (4.35 s vs 4.08 s), which is the
expected effect of heavier micro-batches. Both runs used `code_commit=03bb7cd`
(post-`02cc0e7` wall-clock arrival stamping) and `replay_speed=1` with the producer's
`replay_offset_ms`; the bounded dev-day run's 16.7 s timing is batch wall clock and is
not included.

**HDFS bytes and Avro vs Parquet query time** (`reports/data/exp5_hdfs_bytes.txt`,
`exp5_same_data_sizes.json`, `exp5_hive_query_timing.json`; measured after the two
speed-1 live windows and before experiments 3 and 4 added v2/live-FT partitions, so
the byte counts are the v1 baseline):

* **HDFS footprint (v1 baseline).** Live Avro: `candidates_avro` 113,913 B and
  `predictions_avro` 505,938 B (`forecast_m3_7d` 426,558 B, `eew_magnitude` 79,380 B).
  Bounded Parquet: `triggers_avro` 369,931 B, `station_health_avro` 110,907 B,
  `candidates_avro` 460,808 B, `predictions_avro` 12,976,096 B and
  `region_profiles_pq` 9,180,542 B; ML tables: `training_sets` 15,549,327 B, `models`
  34,235 B, `model_registry` 16,219 B. `/seismic/live/triggers_avro`,
  `/seismic/live/station_health_avro` and `/seismic/bounded/late_chunks` did not
  exist yet (UC1 live and late-chunk outputs are exercised by experiment 4).
* **Same 24,640 UC3 feed predictions, both formats.** Re-writing the identical rows
  locally as Parquet snappy gives **101,928 B**; Avro deflate gives **674,323 B**
  (6.6× larger), while the Spark-written live forecast Avro partition on HDFS is
  426,558 B across its batch files. Avro's per-record schema/field overhead and lack
  of columnar encoding are the main cost; Parquet's dictionary and columnar encoding
  win on these narrow, repetitive tables.
* **Hive query timing, identical query on the same 7,840 live-quality UC3 rows.**
  `SELECT COUNT(*), AVG(prediction), SUM(baseline), SUM(alerted)` over live Avro
  (`forecast_m3_7d`, `uc3-live-feed-2019-a`) vs bounded Parquet
  (`uc3-bounded-feed-2019-a`): Avro runs 18.148, 11.043, 10.249 s (median **11.043 s**),
  Parquet runs 9.595, 11.430, 9.689 s (median **9.689 s**), cold first run excluded
  from the comparison. All six runs returned identical results (n = 7,840,
  avg prediction 0.021095, sum baseline 207.2834, 0 alerts). The query-time gap is
  modest (~1.4 s median) because most of each beeline query is HiveServer2/Tez
  startup on this laptop; the storage-size gap is the stronger argument for bounded
  Parquet, while live Avro gives the schema-evolved append-only feed required by the
  contract.

### 8.6 Experiment 6 — Provenance

Every real run appends one row to the Parquet table `experiment_runs`
(`/seismic/bounded/experiment_runs`, Hive table `experiment_runs`) through the shared
`seismic_pulse.provenance.append_experiment_run` helper; tests and dry runs pass
`--no-provenance`. `reports/data/experiment_runs_all.tsv` and
`experiment_runs_counts.tsv` (rendered `reports/figures/hive_experiment_runs.png`) list
the rows, and `experiment_runs_duplicate_run_ids.tsv` is header-only (no run id is
recorded twice):

| run_id | kind | rule | feature | model | commit | replay |
|---|---|---|---|---|---|---|
| `uc3-train-v1-a` | train | v1 | uc3_v1 | forecast_m3_7d:v1 | `7051c25` | – |
| `uc3-bounded-2017-2020-a` | bounded | v1 | uc3_v1 | forecast_m3_7d:v1 | `bce2466` | max |
| `uc3-bounded-feed-2019-a` | bounded | v1 | uc3_v1 | forecast_m3_7d:v1 | `e9c7768` | max |
| `uc3-live-feed-2019-a` | live | v1 | uc3_v1 | forecast_m3_7d:v1 | `e9c7768` | 60 |
| `uc4-train-v1-a` | train | v1 | uc4_v1 | eew_magnitude:v1 | `e9c7768` | – |
| `uc4-bounded-dev-day-a` | bounded | v1 | uc4_v1 | eew_magnitude:v1 | `4e59bae` | – |
| `uc4-live-speed1-m71-c` | live | v1 | uc4_v1 | eew_magnitude:v1 | `03bb7cd` | 1 |
| `uc4-live-speed1-m64-a` | live | v1 | uc4_v1 | eew_magnitude:v1 | `03bb7cd` | 1 |
| `uc1-exp2-j0-l1` | bounded | v1 | – | – | `56b40a5` | – |
| `uc2-exp2-j0-l1` | bounded | v1 | – | – | `56b40a5` | – |
| `uc1-exp2-j0-l5` | bounded | v1 | – | – | `56b40a5` | – |
| `uc2-exp2-j0-l5` | bounded | v1 | – | – | `56b40a5` | – |
| `uc1-exp2-j5-l1` | bounded | v1 | – | – | `56b40a5` | – |
| `uc2-exp2-j5-l1` | bounded | v1 | – | – | `56b40a5` | – |
| `uc1-exp2-j5-l5` | bounded | v1 | – | – | `56b40a5` | – |
| `uc2-exp2-j5-l5` | bounded | v1 | – | – | `56b40a5` | – |
| `uc4-train-v2-a` | train | v2 | uc4_v2 | eew_magnitude:v2 | `fbfe9f0` | – |
| `uc1-bounded-v2-dev-day-a` | bounded | v2 | – | – | `fbfe9f0` | – |
| `uc4-bounded-v2-dev-day-a` | bounded | v2 | uc4_v2 | eew_magnitude:v2 | `fbfe9f0` | – |
| `uc4-live-v2-m71-a` | live | v2 | uc4_v2 | eew_magnitude:v2 | `fbfe9f0` | – |
| `uc1-exp5-par1` | bounded | v1 | – | – | `fbfe9f0` | – |
| `uc1-exp5-par2` | bounded | v1 | – | – | `fbfe9f0` | – |
| `uc1-exp5-par4` | bounded | v1 | – | – | `fbfe9f0` | – |
| `ml-delayed-label-join-a` | ml_join | – | uc3_v1,uc4_v1 | eew_magnitude:v1,forecast_m3_7d:v1 | `30abac9` | – |
| `uc1-bounded-m71-slice-a` | bounded | v1 | – | – | `65a38da` | – |
| `uc2-bounded-m71-slice-a` | bounded | v1 | – | – | `65a38da` | – |
| `uc2-live-ft-m71-a` | live | v1 | – | – | `65a38da` | – |
| `uc4-bounded-m71-slice-a` | bounded | v1 | uc4_v1 | eew_magnitude:v1 | `65a38da` | – |
| `uc4-live-ft-m71-a` | live | v1 | uc4_v1 | eew_magnitude:v1 | `65a38da` | – |
| `uc3-live-ft-feed-a` | live | v1 | uc3_v1 | forecast_m3_7d:v1 | `65a38da` | 60 |
| `uc1-live-ft-m71-b` | live | v1 | – | – | `38cdf37` | – |
| `uc2-live-ft-m71-b` | live | v1 | – | – | `38cdf37` | – |
| `uc2-live-ft-m71-c` | live | v1 | – | – | `38cdf37` | – |

`experiment_runs` has 33 rows with 33 distinct run ids (bounded 19, live 10, ml_join 1, train 3). `experiment_runs_duplicate_run_ids.tsv` contains only its header (1 line), so no run id is recorded twice. The table includes the superseded attempts `uc2-live-ft-m71-a` (partial trigger topic), `uc2-live-ft-m71-b` (replay skew; Section 9), plus the authoritative `uc2-live-ft-m71-c`; per §9 caveats, the two oldest dev-day runs have no provenance row and are reproduced by seeded experiment-2 runs. Times are stored in the Hive session time zone (UTC−3) and the full 13-column extract is `reports/data/experiment_runs_all.tsv`.

### 8.7 Evidence figures — Hive screenshots and model diagnostics

The Hive terminal screenshots below are rendered directly from saved beeline TSV
transcripts (`reports/data/*.tsv`) by `scripts/experiments/render_hive_evidence.sh`
(§8.4, §8.5 and §7); the model diagnostic plots are generated from the committed CSVs
(Section 7.3). All images are in `reports/figures/` and are copied into the submission
archive.

![Hive — UC3 first live slot compared with the independent Python check](figures/hive_uc3_first_live_slot.png)

*Figure 8.1 — UC3 first live slot (2019-07-04 00:00 UTC) from `region_profiles_pq`, checked against `independent_uc3_check.py` (Section 7.3).*

![Hive — UC1 and UC2 canonical dev day counts](figures/hive_uc1_uc2_dev_day.png)

*Figure 8.2 — UC1 triggers/station health and UC2 final candidate states for the canonical bounded dev day (Section 7.1–7.2).*

![Hive — UC4 bounded dev day predictions and candidates](figures/hive_uc4_bounded.png)

*Figure 8.3 — UC4 bounded dev day predictions and candidate counts from Hive (Section 7.4).*

![Hive — UC4 speed-1 live predictions and alerts](figures/hive_uc4_live.png)

*Figure 8.4 — UC4 speed-1 live runs `uc4-live-speed1-m71-c` and `uc4-live-speed1-m64-a`: predictions, alerts, candidate states and processing-clock latencies (Section 7.4).*

![Hive — Experiment 2 late-data sensitivity](figures/hive_exp2_late_data.png)

*Figure 8.5 — Experiment 2: trigger counts, late chunks and UC2 final candidate states for jitter 0/5 s × lateness 1/5 s (Section 8.2).*

![Hive — Experiment 3 v1 vs v2 reprocessing and Avro schema resolution](figures/hive_exp3_v1_v2.png)

*Figure 8.6 — Experiment 3: v1 and v2 triggers/predictions in the same tables, including old v1 rows with `max_log_pd = NULL` (Section 8.3).*

![Hive — Experiment 4 fault tolerance, bounded vs live](figures/hive_exp4_fault_tolerance.png)

*Figure 8.7 — Experiment 4: bounded vs live counts after kill/restart for UC1, UC2, UC4 and UC3; logical reconciliation is in Section 8.1 and 8.4 (Section 8.4).*

![Hive — Experiment 5 parallelism runs](figures/hive_exp5.png)

*Figure 8.8 — Experiment 5: `local[1]`, `local[2]`, `local[4]` write identical trigger sets; only wall-clock time differs (Section 8.5).*

![Hive — provenance table experiment_runs](figures/hive_experiment_runs.png)

*Figure 8.9 — Experiment 6: `experiment_runs` provenance counts and run list (Section 8.6).*

![Hive — row counts of the 16 external tables](figures/hive_table_counts.png)

*Figure 8.10 — Row counts of all 16 Hive external tables and the empty duplicate-`run_id` check (Section 5.2).*

![Hive — shared ML platform tables](figures/hive_ml_platform.png)

*Figure 8.11 — Shared ML platform tables: model registry, training sets, model labels, evaluations and label-change examples (Section 6).*

![UC3 2019 calibration](figures/uc3_calibration_2019.png)

*Figure 8.12 — UC3 2019 calibration plot; the Ridgecrest-cell pathology and calibration limits are discussed in Section 9.*

![UC3 Ridgecrest cell forecast trajectory](figures/uc3_ridgecrest_cell.png)

*Figure 8.13 — UC3 forecast trajectory for cell `35.5_-118.0` around the 2019 Ridgecrest sequence, showing the collinearity-driven dip documented in Section 9.*

---

## 9. Hardest data problems and limitations

**Two timelines and a replay offset.** Event time and wall time are separate clocks:
fields ending `_event_ms` are on the 2019 replay timeline, `*_wall_ms` fields are the
laptop clock. The producers start a replay at `--wall-zero` and log
`replay_offset_ms = producer_start_wall_ms − replay_start_event_ms` once;
`alert_event_ms = alert_emitted_wall_ms − replay_offset_ms` is the only bridge, and it
is used only for UC4 lead time in the two `--speed 1` windows. Every latency-style
metric is wall-clock arithmetic inside one run: `scoring_latency = emitted_wall_ms −
ready_wall_ms`, `end_to_end = emitted_wall_ms − third_chunk_arrival_wall_ms`. In
bounded runs the wall clock is meaningless (the whole day is processed in seconds), so
bounded timing numbers are reported as "wall-clock of batch processing", not as latency
evidence (Section 8.5). `uc4_job` originally stamped chunk arrival with the replayed
event time of the batch; commit `02cc0e7` changed it to processing wall clock
(`unix_millis(F.current_timestamp())`) and only the speed-1 live runs after that commit
are used as latency evidence.

**Host suspend, data loss and proof by rerun.** Containers without named volumes lost
HDFS when a compose `up` recreated the NameNode (Section 6.4). Data was restored from
exports, and the override file fixes the entrypoint's `ENSURE_NAMENODE_DIR` path. A
second failure mode hit during data collection: the laptop was suspended for ~24 h in
the middle of the M7.1 speed-1 live run `uc4-live-speed1-m71-b` (log ends at batch 468,
no finish line, no provenance row, no end-offset snapshot; its partial HDFS rows are
left in place under that run id and excluded from every metric). Partial output with a
run id is never mixed with a rerun: the authoritative M7.1 run uses a fresh run id
(`uc4-live-speed1-m71-c`) and a fresh start-offset snapshot. The same reasoning applies
to `uc4-live-speed1-m71-a`, whose HDFS output was lost in the NameNode reformat; only its
producer/run log remains. The machine is now kept awake (`powercfg` standby/hibernate
timeouts disabled) during live runs.

**Spark timers and bounded input.** Two Spark behaviors shaped the design. (1) Event-time
timers in `transformWithStateInPandas` advance with the global micro-batch watermark and
need input to move; a quiet station would never flush pending chunks or emit health
minutes. Heartbeats routed to a sentinel key keep the watermark moving, and a 24 h
watermark shift (`D = 86_400_000 ms`; timers registered at `deadline − D`, core
watermark `wm_spark + D`) makes the timer semantics deterministic at the cost of carrying
the offset in every stateful processor. (2) Spark 4.0.1's Kafka source does not accept
`endingOffsets`. Bounded runs are therefore the same streaming query with
`Trigger.AvailableNow`, an end-offset snapshot captured before the run starts, and a
manual `offset_bound_filter` on partition offsets. Offsets must be snapshotted *before*
the producer starts (done by the wrappers); a stale snapshot gives wrong bounds. Live
runs stop after `--run-seconds`; the wrapper waits for the producer and snapshots end
offsets afterwards, and the score window is the fixed hour of the run.

**Spark 4.0.1 state-server short-read bug.** The first experiment-4 UC1 live run
(`uc1-live-ft-m71-a`) was killed after two micro-batches and restarted from its checkpoint;
it then processed batches 2–14 and failed on batch 15 (the last 1,200 messages of the
61,200-message slice) in one partition with
`TransformWithStateInPandasStateServer: Error reading message: invalid pickle opcode: 0`
raised by `ValueState.update("channel_state", …)`. The RocksDB state snapshots were
intact: the JVM state server unpickles the bytes Python sends in
`ValueStateUpdate.value`, and Spark 4.0.1 reads the request protobuf with a single
`inputStream.read(messageBytes)` (source at tag `v4.0.1`), which may return short; the
zero-filled tail of the buffer then breaks unpickling. The upstream fix at tag `v4.0.2`
is `inputStream.readFully(messageBytes)`. The UC1 value state is one JSON document whose
`seen_starts` list grows by one entry per second of audio (2,880–3,600 chunk starts per
channel-hour ⇒ ~40–50 KB, plus pending chunks), far above the 8 KiB `BufferedInputStream`
direct-read threshold, so the race was triggered once the blob was large. It is a
protocol bug, not lost state: batches already committed were recovered and reconciled; the
run itself is excluded because its last batch never committed. We did not downgrade or
upgrade the environment; commit `38cdf37` stores the same `ChannelState` JSON split over
value states `channel_state`, `channel_state_1`, … with 3,072-character pieces and a
`"<count>:"` header in chunk 0 (trailing chunks are cleared when the blob shrinks), so
every state request stays below 8 KiB. `Uc1Processor`/`ChannelState` in `core/` are
untouched and the new unit tests `test_state_value_is_chunked_below_spark_message_limit`
and `test_state_accepts_legacy_single_blob_and_rejects_oversize` cover multi-chunk save/
load, shrinking and the capacity guard (32 chunks × 3,072 chars). UC2/UC3/UC4 state uses
`ListState.put`, which transports its rows as Arrow batches after a small protobuf
command, so those use cases were not exposed. The partial run's output and its 220
`TRIGGER_ON` rows on `seis.uc1.triggers.ft` are not mixed with the rerun: the
authoritative live runs use fresh run ids `uc1-live-ft-m71-b` and `uc2-live-ft-m71-c`
(after the replay-pacing fix below), fresh checkpoints, and a clean trigger topic
`seis.uc1.triggers.ft2` (Section 8.4).

**Two-topic replay skew (UC2 live).** The first complete retry, `uc2-live-ft-m71-b`
(`--max-offsets-per-trigger 15000`), produced 172 rows / 98 candidates against the
bounded 206 rows / 73 candidates. The cause was replay pacing, not the UC2 engine: the
catalog topic holds 110,626 messages spanning 43 days while the clean trigger topic
holds 230 messages spanning one hour. Spark's Kafka source split each 15,000-message
budget proportionally to backlog (about 14,968 catalog + 31 triggers per micro-batch),
so catalog batch 3 already reached 2019-07-06 13:46 UTC while trigger batch 3 ended at
03:23 UTC. The processor's monotonic event-time clock (and Spark's 24 h-shifted
watermark) was then ahead of the remaining triggers; triggers in batches 4–7 fell
behind the association watermark as soon as they arrived and were immediately closed
as single-station `DISCARDED` candidates, which is the specified late-data behaviour.
In a real deployment the two topics advance at wall-clock rate together; only the
compressed replay created the skew. We kept `-b` in Hive and `experiment_runs` as a
superseded attempt and reran as `uc2-live-ft-m71-c` with
`--max-offsets-per-trigger 56000`, which gives two balanced micro-batches: batch 0
consumes catalog through 2019-07-06 01:05 UTC and triggers through 03:19:58 UTC, and
batch 1 carries the remaining catalog (catalog lags the trigger clock by at most
2 h 14 min at the boundary; late catalog rows are matched retroactively against state)
and triggers 03:19:59–03:44:28 UTC in event-time order. `-c` was killed after batch 0
and resumed from its checkpoint (recovery 52,231 ms) and reconciles with the bounded
run at 206/206 rows, 73/73 candidates, 0 field mismatches (Sections 8.1 and 8.4).

**Micro-batch jitter and duplicate sink rows.** With `--trigger-interval "1 second"` on a
7.5 GB machine the Python batch often takes 4–7 s, so Spark logs "Current batch is
falling behind" and the effective cadence is one batch per few seconds while each batch
reads everything that arrived since the previous one. This keeps the live run in step
with the producer but adds several seconds to the latency (Section 8.5). Inside
`foreachBatch` the file write is at-least-once: a batch retried after a failure can
append the same logical rows again, and the Kafka trigger publisher publishes
`TRIGGER_ON` before the HDFS write, so a retry republishes the same `trigger_id`
(`Uc2Engine` deduplicates trigger ids; Hive tables keep physical duplicates and
reconciliation/deduplication is done by logical key; Section 8.4 shows the exact counts
from the kill/restart runs). `experiment_runs` is append-only; a job killed before its
finish line writes no provenance row (documented for the aborted runs).

**Catalog revisions, late entries and matching ambiguity.** The catalog is a stream of
publications, revisions and 6-hourly tick records; the same event can change magnitude
(M2.9 → M3.1) and even cell (the fixtures `revision_m29_to_m31.csv`,
`revision_moves_cell.csv`, `duplicate_publication.csv` test this). UC3 must count an
earthquake once at its latest version, at the slot where it was known: the engine keeps
`event_id → latest version` and only exposes versions with `available_at <= slot_ms`;
a naive "append all publications" would double count, and a naive "latest cell" would
leak future revisions into past features. Labels are decidable only at `t + 14 d`
(`PENDING_LABEL` before that; never treated as 0). On the UC2 side, the catalog also
contains late entries (events whose first publication arrives hours or days after the
origin): 6 bounded dev-day candidates went `UNMATCHED → MATCHED` when such a version
arrived (Section 7, UC2), and 625 candidates were `REVISED` when a matched event got a
new version; greedy one-to-one matching (score `|Δt|/30 s + d/150 km`, ties by event id
then candidate id) is sensitive to tie order and to re-matching only within ±60 s of a
revised event, which is why we mirror the reference rule rather than inventing a
heuristic. Catalog magnitudes during 2019 include many events below M2.5; UC4 training
only uses events whose windows pass the detector and whose 3 s P window exists, so the
training labels cover M 2.5–4.45 only (13 events ≥4, none ≥6).

**UC4 label noise and model limitations.** The 3 s P windows are sparse (only some
stations have data in a given year: 8,092 event–station-year rows, 7,962 readable,
115 missing files, 10 unreadable, 5 gaps); 20 of 492 events are excluded and listed with
reason, magnitude and station in `reports/data/uc4_training_exclusions.json` (8
`incomplete_3s_window` — the named culprit stations are `CI.SLA..HHZ` ×3, `CI.LRL..HHZ`,
`CI.JRC2..HHZ`, `CI.CLC..HHZ`, `CI.WHF..HHZ`, `CI.WRC2..HHZ`; 8
`no_matching_preliminary_candidate`; 3 `fewer_than_3_usable_stations`; 1
`no_preliminary_candidate`; all excluded magnitudes are 2.5–3.74, none ≥4). Picks are
used only to confirm the P wave ±1 s as the spec allows. The linear magnitude model is
trained on small magnitudes and will underestimate large events; the scorer's MAE,
hits/misses/false alarms and the live predictions for M6.4/M7.1 are reported without
rounding away that bias (Section 8.5/UC4). The UC4 messiness also reaches the join:
a candidate can be matched to a catalog event only after a version exists, and
magnitudes can change across versions, which is exactly what `model_evaluations`
(`label_arrived` then `label_changed`) is designed to expose.

**UC3 model pathology on the Ridgecrest cell.** The fitted logistic model gives
`rate_ratio_7d` a negative coefficient (−0.0348) although it is collinear with `n_7d`
(`rate_ratio_7d = n_7d / weekly_m15`, with `weekly_m15 = 1.905` for this cell, so the
net dependence on `n_7d` is −0.0348/1.905 + 0.00339 = −0.0149 per event). The Ridgecrest
cell `35.5_-118.0` forecast is 0.0116 before M6.4, 0.9290 at 2019-07-04 18:00 and 1.0
from 2019-07-05 00:00; it then decays from 0.9971 at 2019-07-08 12:00 to 0.5055 at
2019-07-09 00:00, 0.0501 at 06:00, 0.0129 at 12:00, 0.000322 at 18:00 and 0.000012 at
2019-07-10 06:00 (≈0 through 2019-07-13 06:00, 0.000672). The cause is visible in the
terms: `n_1d` decays from 901 (08 July 00:00) to 225 (13 July 12:00), so its positive
term falls from +54.2 to +13.5, while `n_7d` stays high and even rises (4,525 on
08 July 12:00 → 5,735 on 11 July 12:00 → 3,843 on 13 July 12:00); the negative
`rate_ratio_7d` term grows to −96.0 (10 July 00:00) before shrinking to −70.2
(13 July 12:00).
When the early aftershocks leave the 7-day window, `n_7d` falls to 3,843 and the
forecast recovers to 0.8965 at 2019-07-13 12:00, 0.9998 at 18:00 and 1.0 from 2019-07-14
06:00. The 2019 Brier skill (0.2885 history, 0.2711 on the 2019 feed window) hides this
behaviour, and we report it as a model limitation, not as a success; adding
features/model versions is allowed by the spec, but the reference model is what we
report. The 2019 history calibration is under-confident in the 0.1–0.4 bins (e.g.
0.1–0.2: observed 0.178 vs forecast 0.141) and over-confident in the 0.6–0.9 bins (43
rows in 0.8–0.9: 0.628 vs 0.853); the 7,840-row feed window has 7,665 rows in 0.0–0.1
(observed 0.0279 vs forecast 0.0082) and 82 rows in 0.1–0.2 (observed 0.0610 vs forecast
0.1559). Calibration plot `reports/figures/uc3_calibration_2019.png` and Ridgecrest
trajectory `reports/figures/uc3_ridgecrest_cell.png` are committed with the CSVs.

**Size: dev tier only.** The laptop has 16 logical cores exposed to WSL2, 7.5 GB RAM and
2 GB swap; Spark runs in local mode against Docker containers that take ~4 GB. The full
tier (40 stations × 14 days, ~4.8 billion samples) was not replayed; all four use cases
and the ML platform are built, tested and measured on the Dev tier (5 stations, one
dev day, plus the 2017–2020 UC3 backtest and the two speed-1 hours). The performance
experiment therefore reports what local[1]/local[2]/local[4] did on the dev day and
extrapolates nothing: no full-tier throughput number is claimed. Similarly, the Kappa
reconciliation is done on the canonical dev-tier feeds (the 24,640-row UC3 feed
bounded vs live, 0 mismatches; the M7.1 slice live vs bounded for UC1/UC2/UC4,
Section 8.1) rather than on 14 full days.

**Storage and Hive practicalities.** Each `foreachBatch` writes one Avro/Parquet file
per partition per non-empty batch: the live UC3 feed created 46 Avro files for 24,640
rows, and the speed-1 UC4 hour creates one file per batch that has output (hundreds of
small files over a day). Time/date partitioning (`dt`, `rule_version`, `model_name`,
`model_version`) and `MSCK REPAIR TABLE` keep Hive queries working; we did not
implement file rolling/compaction (Spark `foreachBatch` has no built-in rollover; a
Flink `FileSink` would roll natively, Section 10). Hive reserved words (`rows`) required
quoting in ad-hoc queries, and the v2 migration (`ALTER TABLE ADD COLUMNS`) is not
idempotent — re-running it fails, so it is documented as a one-time step in this
deployment. Schema resolution is what keeps the v2 experiment from breaking old data:
v2 Avro adds nullable `max_log_pd` with `default: null`, Hive `ALTER TABLE` shows NULL for
old files, and the scoring function fills missing features from the model's `defaults`
(`max_log_pd = -4.0`) so even an old-schema row passed to the v2 model scores without a
crash.

**Provenance caveats.** Two dev-day runs predate provenance rows (`uc1-bounded-dev-day-a`,
`uc2-bounded-dev-day-a`); they are reproduced by the seeded experiment-2 runs and the
bounded FT runs. The `uc4-train-v1-a` provenance row records the hash passed on the
original command line (`e9c7768`) while the committed code is `bb4eff0`; the HDFS
restore re-run was not registered as a new run because it failed at the model copy
(Section 6.4). No number in this report is attributed to a run that lacks either a
provenance row or a log/export recorded here; where a number comes from a test rather
than a run (fixtures, unit tests) the test is named.

---

## 10. What another track would have done differently

We chose Track A after comparing all three tracks in Section 1. Looking back with the
implementation finished, the interesting differences are concrete:

**Track C — Flink 2.x (DataStream).** Flink would have solved the two mechanics that cost
us the most time. First, event-time timers in a `KeyedProcessFunction`
(`ctx.timerService().registerEventTimeTimer(ts)`) fire when the watermark passes `ts`,
including on quiet keys once `withIdleness(...)` (plus heartbeats) keeps the watermark
moving. Spark's `transformWithStateInPandas` timers in event-time mode only fire when the
global micro-batch watermark advances, and its interaction with per-partition watermarks
forced us into a 24 h watermark shift (`D = 86_400_000 ms`, timers registered at
`deadline − D`, core watermark `wm_spark + D`) in `uc1_stateful.py`. Second, a Flink
`KafkaSource` can be bounded (`setBounded(endOffsets)`) while staying in `STREAMING`
mode, so bounded runs are genuinely the same topology with timers firing on bounded
input; Spark 4.0.1's Kafka source has no `endingOffsets` option, so our bounded mode is
the same query plus `Trigger.AvailableNow`, a start-time offset snapshot and an explicit
`offset_bound_filter`. Flink also processes record by record rather than in micro-batches:
our UC4 speed-1 latency is dominated by the 1-second trigger plus Python/`foreachBatch`
batch overhead (Section 8.5), and Flink's `FileSink` has built-in rolling by size/time,
whereas every Spark `foreachBatch` writes one file per partition per batch (the tiny-file
problem we mitigate with `dt` partitions and reconciliation by keys). Flink checkpoints
with two-phase-commit sinks give exactly-once end to end; our Spark sinks are
at-least-once (Section 8.4) and we rely on deterministic ids and logical-key
reconciliation. The price is a JVM/Scala (or PyFlink) toolchain, more API churn between
1.x and 2.x, and a separate Python runtime for the ML platform. A Flink version of this
project would keep the same Kafka topics, Avro/Parquet schemas, Hive tables, JSON model
format and `score_model`, and would replace `transformWithStateInPandas` processors with
keyed functions and `foreachBatch` sinks with `FileSink`; the ML training jobs would use
NumPy/scikit-learn instead of Spark MLlib.

**Track B — Kafka Streams.** `processing.guarantee=exactly_once_v2` with
`num.standby.replicas=1` and two instances would have given exactly-once and measurable
failover time almost for free, and no cluster beyond Kafka. But Kafka Streams has no
bounded mode (one would stop at recorded end offsets or use a second `application.id`) and
no HDFS writer (the Connect HDFS 3 sink is licence-encumbered; a custom sink or S3/Parquet
export would be needed). UC1–UC4 are multi-input stream joins with event-time semantics:
the waveform topic (12 partitions, heartbeats) and the catalog feed (1 partition,
revisions) must be processed together with explicit watermarks and quiet-partition
handling (`max.task.idle.ms`), and reprocessing/backfill beside v1 would mean new
application ids and changelog topics rather than a bounded Spark job. For a Java/Scala
team with a pure Kafka deployment this is attractive; for a Python ML platform writing
Hive-readable files it would have been more custom code.

**What is engine-independent.** The Kafka topic design, the Avro (live) / Parquet
(bounded) contract tables and partitions, Hive external tables with `MSCK REPAIR`, the
deterministic `candidate_id`, the replay offset (`producer_start_wall_ms −
replay_start_event_ms`), the JSON model format with one scoring function, the
point-in-time training sets, the delayed-label join and the v2 schema-resolution story
carry over unchanged to any track. The choice of Spark was driven by one Python runtime
for streaming and MLlib and by the provided Docker stack; its main costs are documented
in Sections 8.4–8.5 and 9.

---

## 11. References

**Project material**

1. *Seismic Pulse — Term Project (v4)*, course specification handout (2026).
2. Course assets archive `course-assets-v1/` used at run time: `producers/waveform_producer.py`
   and `producers/catalog_producer.py`, `scorer/scorer.py` (version 1.0.0), `data/`
   (`stations.csv`, `catalog_feed.csv`, `picks_2019-07-04_17.csv`, `cities.csv`),
   `fixtures/` (ordering, catalog-revision fixtures and expected outputs), and
   `seismohelpers/python` (distance helper).
3. Project repository: `https://github.com/iremmozkaynak/seismic-pulse`, branch `main`.

**Engine and platform documentation**

4. Apache Spark 4.0.1 — Structured Streaming Programming Guide (stateful processing with
   `transformWithState` / `transformWithStateInPandas`, event-time watermarking, triggers,
   Kafka connector): <https://spark.apache.org/docs/4.0.1/structured-streaming-programming-guide.html>
5. Apache Spark 4.0.1 — MLlib classification and regression (`LinearRegression`,
   `LogisticRegression`): <https://spark.apache.org/docs/4.0.1/ml-classification-regression.html>
6. Apache Kafka 4.1 — Documentation (KRaft mode, topics, offsets):
   <https://kafka.apache.org/documentation/>
7. Apache Hive 4.0.1 — Language Manual DDL (external tables, partitions, `MSCK REPAIR
   TABLE`, `ALTER TABLE ... ADD COLUMNS`) and AvroSerDe:
   <https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL>,
   <https://cwiki.apache.org/confluence/display/Hive/AvroSerDe>
8. Apache Hadoop 3.4.1 — HDFS Architecture:
   <https://hadoop.apache.org/docs/r3.4.1/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html>
9. Apache Avro — Specification (schema resolution, deflate codec):
   <https://avro.apache.org/docs/1.11.1/specification/>

**Seismology and evaluation background**

10. Allen, R. V. (1978). Automatic earthquake recognition and timing from single traces.
    *Bulletin of the Seismological Society of America*, 68(5), 1521–1532. (STA/LTA trigger.)
11. Withers, M., Aster, R., Young, C., Beiriger, J., Harris, M., Moore, S., & Trujillo, J.
    (1998). A comparison of select trigger algorithms for automated global seismic phase and
    event detection. *Bulletin of the Seismological Society of America*, 88(1), 95–106.
12. Allen, R. M., & Kanamori, H. (2003). The potential for earthquake early warning in
    southern California. *Science*, 300(5620), 786–789.
13. Kanamori, H. (2005). Real-time seismology and earthquake damage mitigation. *Annual
    Review of Earth and Planetary Sciences*, 33, 195–214.
14. Wu, Y.-M., & Kanamori, H. (2005). Experiment on an onsite early warning method for the
    Taiwan early warning system. *Bulletin of the Seismological Society of America*, 95(1),
    347–353. (τc magnitude scaling used as the second UC4 feature.)
15. Brier, G. W. (1950). Verification of forecasts expressed in terms of probability.
    *Monthly Weather Review*, 78(1), 1–3. (Brier score used for the UC3 forecast.)
16. Meng, X., Bradley, J., Yavuz, B., Sparks, E., Venkataraman, S., Liu, D., Freeman, J.,
    Tsai, D. B., Amde, M., Owen, S., Xin, D., Xin, R., Franklin, M. J., Zadeh, R., Zaharia,
    M., & Talwalkar, A. (2016). MLlib: Machine learning in Apache Spark. *Journal of Machine
    Learning Research*, 17(34), 1–7.

**Background reading**

17. Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly. (Ch. 4 Avro,
    Ch. 11 event time and joins, Ch. 12 reprocessing and Kappa.)
18. White, T. (2015). *Hadoop: The Definitive Guide* (4th ed.). O'Reilly. (Ch. 12 Avro,
    Ch. 13 Parquet, Ch. 17 Hive.)
19. Narkhede, N., Shapira, G., & Palino, T. (2017). *Kafka: The Definitive Guide*. O'Reilly.
20. Hueske, F., & Kalavri, V. (2019). *Stream Processing with Apache Flink*. O'Reilly.
21. Ryza, S., Owen, S., Wills, J., & Allen, D. (2015). *Advanced Analytics with Spark*.
    O'Reilly.
