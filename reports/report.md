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
   exports, re-applied the Hive DDL, and re-ran the affected UC4 training job (Section
   6.4). This incident is the reason the fault-tolerance experiment (Section 8.4) is
   reported with the guarantees the sinks actually provide.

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
   Hive 4.0.1 external tables (17 tables, configs/hive/seismic_pulse_tables.hql)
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
```

### 4.2 Hive DDL

```bash
# external tables under /seismic/ (17 tables: contract, side outputs, ML tables)
docker exec docker-hiveserver2-1 /opt/hive/bin/beeline \
  -u jdbc:hive2://localhost:10000/default -n hive \
  -f /contract/../configs/hive/...   # see README: the HQL file is copied into the container or piped on stdin
# from scratch:
docker exec -i docker-hiveserver2-1 /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/default -n hive \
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
  --log /tmp/uc4_m71b_speed1_producer.jsonl        # first line carries replay_offset_ms
# snapshot the Kafka offsets BEFORE starting the producer and pass them as --starting-offsets:
#   .venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/uc4_m71b_start_offsets.json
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
# live speed-1 (M7.1):
.venv/bin/python -m seismic_pulse.streaming.uc4_job --mode live --run-id uc4-live-speed1-m71-b \
  --starting-offsets /tmp/uc4_m71b_start_offsets.json --checkpoint /tmp/uc4_ckpt_live_speed1_m71_b \
  --output-base hdfs://namenode:8020/seismic --trigger-interval "1 second" --run-seconds 3710 \
  --replay-speed 1 --replay-offset-ms "$OFFSET" --code-commit 03bb7cd --master 'local[2]'
```

Common options: `--stations`, `--bootstrap localhost:9092`, `--spark-packages` (default
`org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.apache.spark:spark-avro_2.13:4.0.1`),
`--shuffle-partitions 4`, `--no-provenance` (test-only), `--replay-speed`,
`--replay-offset-ms`, `--lateness-ms`, `--trigger-on-ratio`, `--trigger-off-ratio`.
Every real run writes one `experiment_runs` row at the end (Section 5.6).

### 4.5 Models, training and the shared ML platform

```bash
# UC3 model (bounded Spark MLlib LogisticRegression over point-in-time training sets):
.venv/bin/python -m seismic_pulse.jobs.uc3_train --run-id uc3-train-v1-a --code-commit <sha>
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
  --uc4-runs uc4-bounded-dev-day-a,uc4-live-speed1-m71-b,uc4-live-speed1-m64-a \
  --summary-out reports/data/ml_delayed_label_join.json \
  --code-commit <sha> --master 'local[2]'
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
| `configs/hive/seismic_pulse_tables.hql` | Full 17-table DDL. |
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
  `uc3-train-v1-a`, `uc4-train-v1-a`, `uc4-bounded-dev-day-a`, `uc4-live-speed1-m71-b`,
  `uc4-live-speed1-m64-a`, the v2 training/deployment runs and the experiment runs all
  have provenance rows.

---
