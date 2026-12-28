# Seismic Pulse — Track A (Apache Spark Structured Streaming)

Replayable streaming pipeline for the Seismic Pulse term project: station triggers (UC1),
candidate association and catalog matching (UC2), regional 7-day M≥3 forecasts (UC3),
early magnitude estimation and alert latency (UC4), and a shared ML platform with one
delayed-label join. Everything runs on the course Docker stack (Kafka 4.1 KRaft, Hadoop
3.4 HDFS, Hive 4.0.1) with PySpark 4.0.1 on the WSL2 host.

The full report (design, acceptance checks, experiments, evidence, limitations) is in
[`reports/report.md`](reports/report.md) (PDF: `reports/report.pdf`); the presentation is
[`reports/presentation.md`](reports/presentation.md) (PDF: `reports/presentation.pdf`),
and the live demo procedure is [`reports/demo_runbook.md`](reports/demo_runbook.md).
Student names/numbers are kept as placeholders in the report and presentation and must
be filled in before submission (`{{NAME_1}}`, `{{NUMBER_1}}`, …).

## Repository layout

```text
src/seismic_pulse/
  core/        pure-Python engines: uc1_triggers, uc2_association, uc2_engine,
               uc2_matching, uc3_profiles, uc4_features (shared by training and streaming)
  streaming/   uc1_job, uc2_job, uc3_job, uc4_job + *_stateful processors,
               trigger_publisher (Kafka trigger topic)
  ml/          model.py (JSON model + score_model), features.py, v2_features.py,
               tables.py (ML table schemas), delayed_labels.py (shared label join)
  jobs/        uc3_train, uc4_train, ml_delayed_join (bounded Spark jobs)
  provenance.py  experiment_runs row builder/writer
configs/
  rules/       uc1_v1/v2, uc2_v1, uc3_v1, uc4_v1/v2 JSON
  models/      forecast_m3_7d_v1, eew_magnitude_v1 (v2 after experiment 3)
  avro/        contract Avro schemas + predictions_avro_v2 + late_chunks_avro
  hive/        seismic_pulse_tables.hql (16 external tables), v2_migration.hql
docker/        docker-compose.override.yml (DataNode/metastore ports, fixed NameNode dir)
scripts/       experiment runners/utilities, make_uc3_figures.py, helper scripts
tests/         pure-Python and streaming tests
reports/       report.md, data/ (scorer JSONs, Hive TSVs, CSV evidence), figures/
```

`course-assets-v1/` (provided producers, scorer, fixtures, data, seismohelpers) is
required at run time but is **not** committed (see `.gitignore`); it is not part of the
submission zip.

## Prerequisites

* WSL2 Ubuntu 24.04 with Docker Desktop WSL integration, ~8 GB RAM (the stack needs ~4 GB
  and one Spark job ~2 GB), 16 GB disk.
* Python 3.11 venv at `.venv` with `requirements.txt` (PySpark 4.0.1, confluent-kafka,
  fastavro, pyarrow, pandas, numpy, matplotlib, obspy, pytest).
* The course archive extracted as `course-assets-v1/` in the repository root.

## Cluster

```bash
cd ~/seismic-pulse/course-assets-v1/docker
docker compose -f docker-compose.yml -f ../../docker/docker-compose.override.yml up -d
# services: kafka (localhost:9092), namenode (hdfs://namenode:8020, UI :9870),
#           datanode (:9866), metastore (:9083), hiveserver2 (:10000)
```

The override fixes `ENSURE_NAMENODE_DIR` to the path the Hadoop image actually uses so a
container restart does not reformat HDFS (the containers have no named volumes), and
exposes the DataNode ports Spark on the WSL host needs. **Do not recreate containers**
without exporting HDFS first; start existing containers with `docker start ...`.

## Hive tables

```bash
# 16 external tables under /seismic/ (Avro live, Parquet bounded, ML tables)
docker exec -i docker-hiveserver2-1 /opt/hive/bin/beeline \
  -u jdbc:hive2://localhost:10000/default -n hive < configs/hive/seismic_pulse_tables.hql
# one-time v2 schema evolution (already applied here; re-running fails: duplicate column)
#   configs/hive/v2_migration.hql  -> adds nullable max_log_pd to predictions_avro,
#   predictions_pq, training_sets
# register new partitions after runs:
docker exec docker-hiveserver2-1 /opt/hive/bin/beeline \
  -u jdbc:hive2://localhost:10000/default -n hive --silent=true \
  -e "MSCK REPAIR TABLE predictions_avro; MSCK REPAIR TABLE predictions_pq; ..."
```

Table locations and partitions are listed in `configs/hive/seismic_pulse_tables.hql` and
in Section 5.2 of the report.

## Running

All jobs are run from `~/seismic-pulse` with `export PYTHONPATH=src`. Every real run
writes one `experiment_runs` provenance row unless `--no-provenance` is given (tests only).

### Producers (reference producers in `course-assets-v1/producers/`)

```bash
# waveform dev day (5 stations, 12 partitions): offsets snapshot before start, then replay
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/start.json
.venv/bin/python course-assets-v1/producers/waveform_producer.py \
  --stations dev --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z --speed max \
  --log /tmp/waveform_devday.jsonl
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/end.json
# catalog feed dev slice 2019-06-04 -> 2019-07-18 (110,626 msgs)
.venv/bin/python course-assets-v1/producers/catalog_producer.py \
  --start 2019-06-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max --log /tmp/catalog.jsonl
# UC3 2017-2020 history (217,803 msgs) -> seis.catalog.history (scripts/replay_catalog_history.py)
# speed-1 latency windows (M6.4 2019-07-04T17:00-18:00Z, M7.1 2019-07-06T02:45-03:45Z):
#   --speed 1 and the wrapper snapshots start offsets BEFORE the producer and
#   passes the producer's first log line (replay_offset_ms) to uc4_job
```

### Streaming jobs (same code for `--mode live` and `--mode bounded`)

* **UC1** `python -m seismic_pulse.streaming.uc1_job --mode bounded --run-id ... \
  --starting-offsets /tmp/start.json --ending-offsets /tmp/end.json --lateness-ms 1000 \
  --trigger-topic seis.uc1.triggers --trigger-partitions 1 --checkpoint /tmp/... \
  --output-base hdfs://namenode:8020/seismic --master 'local[6]'`
  (live: `--mode live --topic seis.waveform.chunks --starting-offsets earliest
  --trigger-interval "1 second" --run-seconds <s>`).
* **UC2** `python -m seismic_pulse.streaming.uc2_job --mode bounded --run-id ... \
  --trigger-topic seis.uc1.triggers --catalog-topic seis.catalog.feed \
  --starting-offsets earliest --ending-offsets <json or file> --checkpoint ...`
* **UC3** `python -m seismic_pulse.streaming.uc3_job --mode bounded --run-id ... \
  --catalog-topic seis.catalog.history|seis.catalog.feed \
  --warmup-until 2018-01-01T00:00:00Z|2019-07-04T00:00:00Z \
  --starting-offsets earliest --ending-offsets '{"seis.catalog.feed":{"0":110626}}'`
  (writes `region_profiles_pq` always Parquet + `predictions_avro` live / `predictions_pq`
  bounded; model path `--model-path configs/models/forecast_m3_7d_v1.json`).
* **UC4** `python -m seismic_pulse.streaming.uc4_job --mode bounded --run-id ... \
  --config configs/rules/uc4_v1.json --model-path configs/models/eew_magnitude_v1.json \
  --starting-offsets ... --ending-offsets ... --max-offsets-per-trigger 30000`
  (live: `--mode live --starting-offsets ... --trigger-interval "1 second"
  --run-seconds <s> --replay-speed 1 --replay-offset-ms <ms>`).

Common options: `--stations`, `--bootstrap localhost:9092`, `--spark-packages`
(default Kafka + Avro 4.0.1), `--shuffle-partitions 4`, `--output-base`, `--master`,
`--code-commit`, `--lateness-ms`, `--trigger-on-ratio`, `--trigger-off-ratio`.
Live runs write Avro (`deflate`) under `/seismic/live/<table>/`; bounded runs write
Parquet (`snappy`) under `/seismic/bounded/<table>/`; partitions are `rule_version, dt`
(UC1–UC3) or `model_name, model_version, dt` (predictions).

### Models, training and the delayed-label join

```bash
.venv/bin/python -m seismic_pulse.jobs.uc3_train --run-id uc3-train-v1-a \
  --code-commit "$(git rev-parse --short HEAD)"
.venv/bin/python -m seismic_pulse.jobs.uc4_train --run-id uc4-train-v1-a \
  --model-version v1 --feature-version uc4_v1 --workers 4 --master 'local[2]' \
  --code-commit "$(git rev-parse --short HEAD)"
# UC4 v2 (experiment 3): TRIGGER_ON 4.0 -> 3.5, feature max_log_pd with default -4.0
.venv/bin/python -m seismic_pulse.jobs.uc4_train --run-id uc4-train-v2-a \
  --model-version v2 --feature-version uc4_v2 --trigger-on-ratio 3.5 --trigger-off-ratio 1.5 \
  --exclusions-out reports/data/uc4_v2_training_exclusions.json \
  --diagnostics-out reports/data/uc4_v2_training_rows.json --workers 4 --master 'local[2]'
# shared delayed-label join (both models -> model_labels, model_evaluations)
.venv/bin/python -m seismic_pulse.jobs.ml_delayed_join --run-id ml-delayed-label-join-a \
  --uc3-runs uc3-bounded-2017-2020-a,uc3-bounded-feed-2019-a,uc3-live-feed-2019-a \
  --uc4-runs uc4-bounded-dev-day-a,uc4-live-speed1-m71-c,uc4-live-speed1-m64-a \
  --summary-out reports/data/ml_delayed_label_join.json \
  --code-commit "$(git rev-parse --short HEAD)" --master 'local[2]'
```

Model JSON format and the single scoring function `seismic_pulse.ml.model.score_model`
are described in Section 6 of the report.

## Experiments and evidence

`scripts/experiments/` contains the wrappers that produced the numbers in the report:

| Script | Purpose |
|---|---|
| `run_exp2_uc1.sh` | late-data sensitivity: jitter 0/5 × L 1 s/5 s, UC1 + UC2 bounded |
| `run_exp3_v2.sh` | v2 reprocessing: train v2, UC1 bounded v2, UC4 bounded v2, UC4 live v2 |
| `ft_prepare.sh`, `ft_create_topics.py`, `copy_kafka_slice.py` | finite `.ft` topic copies for experiments 3 and 4 |
| `run_exp4_uc1.sh`, `run_exp4_uc2.sh`, `run_exp4_uc3.sh`, `run_exp4_uc4.sh` | kill/restart fault-tolerance runs on the `.ft` topics |
| `run_exp5_parallelism.sh` | UC1 bounded dev day at `local[1]`, `local[2]`, `local[4]` |
| `exp5_measure.py` | HDFS bytes, query timing, file sizes, parallelism results |
| `hive_evidence.py` | Hive evidence queries -> `reports/data/*.tsv` |
| `export_all_contracts.sh`, `export_live_uc4.sh`, `reconcile_contracts.py` | exports for the official scorer and logical-key reconciliation |
| `uc4_offsets_util.py` | Kafka offset snapshot helper |

`scripts/demo/demo_live.sh` runs the live demo end to end (UC1 live triggers → UC2 live
candidates → Hive queries); see `reports/demo_runbook.md`.

Official scorer (course asset):

```bash
.venv/bin/python course-assets-v1/scorer/scorer.py --export <export dir> \
  --assets course-assets-v1/data --run-id <run_id> --uc 1,2,3,4 \
  --start <ISO> --end <ISO>
```

Scorer outputs, Hive TSV evidence, worksheets and figures are stored under
`reports/data/` and `reports/figures/`.

## Tests

```bash
PYTHONPATH=src .venv/bin/python -m pytest tests/test_uc1_fixtures.py \
  tests/test_uc1_v2_thresholds.py tests/test_v2_features.py \
  tests/test_uc2_association.py tests/test_uc2_engine.py tests/test_uc2_matching.py \
  tests/test_uc3_profiles.py -q
# streaming job tests start a local Spark session (run them when no live job is active):
PYTHONPATH=src .venv/bin/python -m pytest tests/test_uc1_streaming_job.py \
  tests/test_uc2_streaming_job.py tests/test_uc3_streaming_job.py -q
```

## Scope and limitations

This deployment is **Dev tier only** (5 stations, dev day 2019-07-06, UC3 2017–2020
history, UC4 2010–2018 training windows, and the two fixed speed-1 hours). The full tier
(40 stations × 14 days, ~4.8 billion samples) does not fit on the 7.5 GB WSL2 laptop and
was not replayed; see Section 9 of the report for all limitations, the HDFS/container
incident, at-least-once sink semantics, and the model caveats.
