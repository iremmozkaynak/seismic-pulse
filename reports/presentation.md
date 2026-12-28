# Seismic Pulse — Track A (Apache Spark Structured Streaming)

**{{NAME_1}} · {{NAME_2}} · {{NAME_3}} · {{NAME_4}}**
High Performance Data Processing — term project, 30 December 2026
`github.com/iremmozkaynak/seismic-pulse` (branch `main`)

> Dev tier only: 5 stations, 2019-07-06 dev day, 2017–2020 UC3 history + 2019 feed,
> two speed-1 hours (M6.4, M7.1). Full tier (40 stations × 14 days) not replayed.

---

## 1. What we built

* Four streaming use cases on one Spark 4.0.1 engine, **same code live and bounded**:
  * **UC1** station triggers: per-channel event-time reorder (duplicates, too-late, gaps),
    STA/LTA with state, 30 s warm-up, minute station health.
  * **UC2** association + catalog matching: candidate lifecycle
    `PRELIMINARY → CONFIRMED → PENDING_VALIDATION → MATCHED | UNMATCHED`, revisions,
    late catalog entries; one-to-one greedy matching.
  * **UC3** 140 cells × 6 h slots: latest-version map, point-in-time features, logistic
    forecast of M≥3 in 7 days + base rate, labels only after `t + 14 d`.
  * **UC4** early magnitude from 3 s P window (`log10 Pd`, `τc`, distance), alert ≥ 4.0,
    wall-clock latency and speed-1 lead time per city.
* **Shared ML platform**: JSON models + one `score_model`, shared `training_sets`,
  `model_registry`, `model_labels`, `model_evaluations`, one delayed-label join, v2
  reprocessing (rule 4.0 → 3.5 + defaulted feature `max_log_pd`).
* Contracts: live **Avro (deflate)**, bounded **Parquet (snappy)**, external Hive tables
  over `/seismic/`, every row carries `run_id`, every job writes one `experiment_runs` row.

---

## 2. Why Track A (Spark)

* One engine for streaming **and** bounded ML training (Spark MLlib) in Python.
* Same Structured Streaming job in both modes (`Trigger.AvailableNow` + offset bound;
  Spark 4.0.1 Kafka source has no `endingOffsets`).
* Accepted trade-offs: micro-batch = second-scale latency; Python workers + HDFS sinks
  at-least-once; local mode only (no dynamic allocation); 7.5 GB laptop.
* Track B (Kafka Streams): per-record latency + EOS v2, but no bounded mode/HDFS writer,
  JVM/Scala. Track C (Flink): true event-time timers + bounded source, but heavier stack.

---

## 3. Architecture and deployment

```
waveform_producer ──► Kafka seis.waveform.chunks (12 part.)
catalog_producer  ──► Kafka seis.catalog.feed / .history (1 part.)
                         │
        ┌────────────────┼─────────────────────────────┐
        ▼                ▼                             ▼
   UC1 triggers ──► UC2 candidates ──► (scorer / Hive)   UC3 forecast (slots)
        │                │                             │
        └──────► UC4 magnitude + alert (waveform + internal UC1/UC2) ──┘
                         │
          live: Avro deflate /seismic/live/<table>/   (part: rule_version|model_name,model_version, dt)
          bounded: Parquet snappy /seismic/bounded/<table>/
          Hive 4 external tables (beeline) ◄── MSCK REPAIR TABLE
          experiment_runs ◄── every job (provenance row)
```

* Docker: Kafka 4.1 KRaft, Hadoop 3.4 (NameNode/DataNode), Hive 4.0.1 metastore +
  HiveServer2; Spark 4.0.1 on WSL2 host (`local[1|2|4]`).
* No named volumes: containers keep HDFS in the container FS; override fixes
  `ENSURE_NAMENODE_DIR`; never recreate containers without exporting HDFS.

---

## 4. Kappa mechanics: same code live and bounded

* `--mode bounded`: same query with `Trigger.AvailableNow`; snapshot of Kafka end offsets
  before the run (`--ending-offsets`) + `offset_bound_filter` on partition offsets.
* `--mode live`: pacing from producers (`--speed 1|60|max`), trigger interval 1 s,
  `--run-seconds`; wrapper snapshots end offsets after the producer ends.
* Only sink format differs by mode: Avro live, Parquet bounded.
* Watermark workaround: global watermark `D = 86 400 000 ms`; timers registered at
  `deadline − D`, core watermark `wm_spark + D`; heartbeats on sentinel key drive the
  watermark on quiet stations.
* State: UC1 per-station `ChannelState` JSON; UC2/UC3/UC4 single-key engine JSON chunked
  in `ListState`.

---

## 5. Acceptance — UC1 and UC2

* Ordering fixtures (L = 1 s and 5 s): all 10 cases match `ordering_expected.json`
  (in-order, duplicated 36 dropped, reversed all too-late and state safe, 6 s gap resets
  once, jitter 5 s: L=1 loses 52 chunks / resets 20, L=5 waits and emits clean pair).
* UC1 dev day `uc1-bounded-dev-day-a` (scorer):
  * 5,727 `TRIGGER_ON` + 5,727 `TRIGGER_OFF` (all distinct ids), 7,200 health rows
    (5 stations × 1,440 min), 0 duplicates, 0 too-late, 0 gap s.
  * precision **0.4007**, recall **0.3843** (2,295 matched of 5,972
    picks), trigger − pick median **100.0 ms**, p95 1,639.3 ms.
* UC2 dev day `uc2-bounded-dev-day-a` (scorer):
  * 1,858 candidates; DISCARDED **62.3 %**, matched rate **0.9001**,
    false candidates **70.0/day**, group agreement 0.9937.
  * REVISED example `c16b55fc…` (38456255 v1 → v2); late UNMATCHED→MATCHED example
    `81ebbe92…` (38456279, available 27 h after origin); busy hour 03–04 UTC: 77
    candidates / 27 matched / 27 distinct events (one-to-one, replay-identical).

---

## 6. Acceptance — UC3 and UC4

**UC3** `uc3-bounded-2017-2020-a` / feed runs:
* First live slot 2019-07-04 00:00: `n_30d` = 3 / 1 / 95 (Hive = independent Python).
* Revision fixtures pass (M2.9→M3.1, moving cell, duplicate publication).
* Brier skill **0.2880** (2018), **0.2885** (2019 history),
  **0.2711** (14-day feed bounded = live, 24,640 rows, 0 mismatches).
* Ridgecrest cell limitation: forecast collapses to ≈0 on 9–13 July because
  `rate_ratio_7d` has a negative coefficient (net −0.0149/event in `n_7d`).

**UC4**:
* Training `uc4-train-v1-a`: 492 events → 472 rows (440 train / 32 val), 20 excluded
  (all M2.5–3.74, none ≥4), 2018 validation MAE **0.2295**.
* Speed-1 live M7.1 `uc4-live-speed1-m71-c` and M6.4 `uc4-live-speed1-m64-a`:
  * M7.1 hour: MAE **0.5548**, hits **5**, misses 35, false alarms 4, scoring latency
    median **8.0 ms** / p95 **13.8 ms**; end-to-end median 3,662 ms / p95 4,350 ms.
  * Lead time per city (s, negative = blind zone): Ridgecrest −6.66, Trona −5.93,
    Barstow +19.49, Bakersfield +26.66, Lancaster +25.18, San Bernardino +41.26,
    Los Angeles +44.95, Las Vegas +52.34.
  * M6.4 hour `uc4-live-speed1-m64-a`: 24 predictions, MAE **0.4299**, hits **1**,
    misses 4, false alarms 0; scoring latency median **7.5 ms** / p95 11.85 ms;
    end-to-end median 3,696 ms / p95 4,083 ms; M6.4 (6.4) predicted **4.856** alerted
    14.19 s after origin; lead times Ridgecrest −8.32, Trona −9.31, Barstow +14.60,
    Bakersfield +26.47, Lancaster +22.42, San Bernardino +36.93, Los Angeles +41.82,
    Las Vegas +48.46.
  * Large events underestimated: bounded dev day 20 of 21 matched M≥4 (mean bias
    −0.55); M7.1 hour 5 of 6 matched M≥4 (mean −0.66; M7.1 7.1 → 4.77); M6.4 hour
    2 of 2 matched M≥4 (mean −0.91; M6.4 6.4 → 4.86).
  * Latency budget: 3 s window + up to 2 s chunking + L + processing: measured median
    3.7 s / p95 4.4 s end-to-end (L = 1 s); estimate for L = 5 s ≈ 7.7 s / 8.4 s.

---

## 7. ML platform and v2 reprocessing

* JSON model + `score_model` (linear/logistic, `defaults` for missing features);
  models: `forecast_m3_7d v1`, `eew_magnitude v1` (+ `v2` in experiment 3).
* Shared tables: `training_sets`, `model_registry`, `model_labels`, `model_evaluations`;
  one delayed-label join `ml-delayed-label-join-a`: **671,348 predictions from 6 runs →
  622,386 `model_labels` and 663,861 `model_evaluations`** (UC3 662,480 `label_arrived`,
  613,200 mature + 7,840 `PENDING_LABEL`; UC4 672 `label_arrived` + 709 `label_changed`
  revisions over 648 keys, e.g. 1.05 → 1.28 → 1.19 across catalog v1 → v2 → v3; final
  UC3 MSE 0.013991 vs baseline 0.018869).
* v2: `TRIGGER_ON` 4.0 → 3.5 (`rule_version=v2`) + `max_log_pd` default −4.0
  (`model_version=v2`, `feature_version=uc4_v2`); Avro schema resolution keeps v1 files
  readable (NULL `max_log_pd`) through the same Hive table; switch/rollback = point the
  job at the new rule/model file and new partition values (no rewrite of old partitions).

---

## 8. Experiments 1–6 (summary)

| # | Experiment | What we did | Headline result |
|---|---|---|---|
| 1 | Reconciliation (Kappa) | bounded vs live on canonical inputs (dev tier) | 9/9 comparisons identical on logical keys with 0 value mismatches: UC1 460/460 triggers + 300/300 health, UC2 206/206 rows (73/73 candidates; 46 DISCARDED / 25 REVISED / 2 UNMATCHED), UC4 39/39 predictions + 139/139 candidates, UC3 24,640/24,640 predictions + profiles (feed and FT live); 0 physical duplicate live rows; UC2 exact after two-batch replay fix `uc2-live-ft-m71-c` |
| 2 | Late-data sensitivity | jitter 0/5 s × L 1/5 s, UC1+UC2 | 5 s jitter + L=5 s = identical to no jitter; 5 s jitter + L=1 s drops 57,122 chunks → 259 triggers (vs 11,454), UC2 recall 0.0 (vs 0.2645) |
| 3 | Reprocessing v2 | train v2, UC1 v2, UC4 v2 bounded + live | TRIGGER_ON 4.0→3.5 + `max_log_pd` (default −4.0): UC1 triggers 5,727→6,294, recall 0.3843→0.4061, precision 0.4007→0.3853; UC4 965→1,063 predictions, hits 12 / misses 60 unchanged, FA 5→7, MAE 0.4473→0.4708; old v1 rows read as `max_log_pd = NULL` in one Hive table |
| 4 | Fault tolerance | kill/restart on M7.1 `.ft` slice, all four UCs | `kill -9` after first output, restart from checkpoint: recovery 43.6–54.5 s (UC4 43,648 · UC1 49,144 · UC2 52,231 · UC3 54,497 ms); bounded vs live identical — UC1 460/460, UC2 206/206 (73/73 candidates), UC4 39/39, UC3 24,640/24,640; 0 mismatches, 0 duplicate rows |
| 5 | Performance | local[1/2/4] dev day; latency; Avro vs Parquet | wall 230.7 / 144.4 / 127.6 s (1.60×, 1.81×; sublinear); scoring latency median 7.5–8.0 ms; same 24,640 rows: Avro deflate 674 KB vs Parquet snappy 102 KB (6.6× larger); Hive scan 11.04 s vs 9.69 s |
| 6 | Provenance | one `experiment_runs` row per run | 100 % of quoted runs traced (exceptions listed) |

![Hive evidence — experiment 4 fault tolerance, bounded vs live after kill/restart](figures/hive_exp4_fault_tolerance.png)

*Hive evidence for experiment 4: bounded vs live counts after kill/restart (all four use cases).*

---

## 9. Hardest data problems, honestly

* Two timelines: event time (2019) vs wall clock; lead time only from `--speed 1`
  windows with producer `replay_offset_ms`.
* HDFS data loss: container recreation wiped HDFS once; restored from exports; override
  fix + never recreate containers. Laptop suspend killed `uc4-live-speed1-m71-b`
  (excluded, fresh run id `-c`; powercfg stays awake).
* Spark event-time timers need advancing watermarks → 24 h shift + heartbeat sentinel;
  Kafka source has no `endingOffsets` → offset-bound filter.
* Catalog lateness/revisions: latest-version map, labels at `t + 14 d`, `PENDING_LABEL`
  never 0; `UNMATCHED → MATCHED` up to 3 days later; greedy matching ±60 s re-match.
* Two-topic replay skew (UC2 live): with `maxOffsetsPerTrigger=15000`, the 110,626-msg
  43-day catalog backlog overtook the 230-msg 1-hour trigger topic, so late triggers
  expired as single-station `DISCARDED` (172 rows / 98 candidates in `-b`). Set
  `--max-offsets-per-trigger 56000` → two event-time-aligned micro-batches; `-c` killed
  after batch 0 and resumed batch 1 → 206/206 rows, 73/73 candidates.
* Model limitations: UC3 Ridgecrest collapse; UC4 linear model trained on M2.5–4.45
  underestimates large events; at-least-once sinks can append physical duplicates on
  replay (none in the authoritative runs; `reconcile_contracts.py` counts them per key).
* Size: dev tier only; small files; no compaction.

---

## 10. Live demo plan (30 Dec)

Runbook (commands are in `reports/demo_runbook.md`; a fresh run id
`demo-<date>` is used so the demo never overwrites committed evidence):

1. `docker ps` + `hdfs dfs -ls /seismic` → show the five running containers and the
   `/seismic/live` Avro / `/seismic/bounded` Parquet contracts (`docker_up.sh` starts
   existing containers only).
2. **Replay a short window live** — snapshot end offsets of `seis.waveform.chunks`,
   then start `waveform_producer.py` for 2019-07-06 03:15–03:25 UTC (10 min around the
   M7.1, 5 dev stations, `--speed 10` ≈ 60 s wall time) and launch `uc1_job --mode live`
   on the new offsets with a fresh checkpoint and trigger topic
   `seis.uc1.triggers.demo`.
3. **Show triggers and candidates arriving** — while both jobs run, `tail -f` the
   `[uc1-sink] batch=` / `[uc2-sink] batch=` lines; launch `uc2_job --mode live` on
   `seis.uc1.triggers.demo` + `seis.catalog.feed.ft` (`--max-offsets-per-trigger
   56000`, same two-batch alignment as exp 4).
4. **Query Hive** — `MSCK REPAIR TABLE triggers_avro; MSCK REPAIR TABLE candidates_avro;`
   then `SELECT kind, COUNT(*) FROM triggers_avro WHERE run_id='demo-…' GROUP BY kind;`
   and `SELECT state, COUNT(*) FROM candidates_avro WHERE run_id='demo-…' GROUP BY state;`
   (plus `station_health_avro`).
5. Show the `experiment_runs` provenance row for the demo run, the scorer JSON of the
   canonical bounded runs, and the rendered Hive screenshots in the report (§8).
6. Fallback if the live cluster is slow: the bounded commands on the `.ft` topics
   reproduce the same tables in ~1–2 min each (`run_exp4_uc*.sh` command lines).
