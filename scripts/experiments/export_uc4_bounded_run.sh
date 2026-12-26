#!/usr/bin/env bash
set -uo pipefail
# Export one bounded UC4 run (e.g. the v2 dev-day run) for the official scorer.
# Usage: export_uc4_bounded_run.sh RUN_ID RULE_VERSION DT EXPORT_DIR [MODEL]
EXPORT_DIR=${4:?export dir}
RUN_ID=${1:?run id}
RULE_VERSION=${2:-v1}
DT=${3:-2019-07-06}
MODEL=${5:-eew_magnitude}
NN_TMP=/tmp/${RUN_ID}_export_nn
docker exec docker-namenode-1 bash -c "rm -rf ${NN_TMP} && mkdir -p ${NN_TMP}/bounded/predictions_avro ${NN_TMP}/bounded/candidates_avro ${NN_TMP}/bounded/experiment_runs" || exit 1
docker exec docker-namenode-1 hdfs dfs -get /seismic/bounded/predictions_avro/model_name=${MODEL} ${NN_TMP}/bounded/predictions_avro/ || echo "warn: predictions get failed"
docker exec docker-namenode-1 hdfs dfs -get /seismic/bounded/candidates_avro/rule_version=${RULE_VERSION}/dt=${DT} ${NN_TMP}/bounded/candidates_avro/ || echo "warn: candidates get failed"
docker exec docker-namenode-1 hdfs dfs -get /seismic/bounded/experiment_runs ${NN_TMP}/bounded/ || echo "warn: experiment_runs get failed"
rm -rf "${EXPORT_DIR}"
docker cp docker-namenode-1:${NN_TMP} "${EXPORT_DIR}" >/dev/null || exit 1
cd ~/seismic-pulse
.venv/bin/python scripts/experiments/filter_export_runs.py "${EXPORT_DIR}" "${RUN_ID}" || exit 2
echo "parquet files: $(find "${EXPORT_DIR}" -name '*.parquet' | wc -l)"
du -sh "${EXPORT_DIR}"
