#!/usr/bin/env bash
set -uo pipefail
# Export live UC4 predictions/candidates plus a single run's experiment_runs row
# for the official scorer.
EXPORT_DIR=${1:?export dir}
RUN_ID=${2:?run id}
MODEL=${3:-eew_magnitude}
NN_TMP=/tmp/${RUN_ID}_export_nn
docker exec docker-namenode-1 bash -c "rm -rf ${NN_TMP} && mkdir -p ${NN_TMP}/live/predictions_avro ${NN_TMP}/live/candidates_avro ${NN_TMP}/bounded" || exit 1
docker exec docker-namenode-1 hdfs dfs -get /seismic/live/predictions_avro/model_name=${MODEL} ${NN_TMP}/live/predictions_avro/ || echo "warn: predictions get failed"
docker exec docker-namenode-1 hdfs dfs -get /seismic/live/candidates_avro/rule_version=v1 ${NN_TMP}/live/candidates_avro/ || echo "warn: candidates get failed"
docker exec docker-namenode-1 hdfs dfs -get /seismic/bounded/experiment_runs ${NN_TMP}/bounded/ || echo "warn: experiment_runs get failed"
rm -rf "${EXPORT_DIR}"
docker cp docker-namenode-1:${NN_TMP} "${EXPORT_DIR}" >/dev/null || exit 1
cd ~/seismic-pulse
.venv/bin/python scripts/experiments/filter_export_runs.py "${EXPORT_DIR}" "${RUN_ID}" || exit 2
echo "avro files: $(find "${EXPORT_DIR}" -name '*.avro' | wc -l) parquet files: $(find "${EXPORT_DIR}" -name '*.parquet' | wc -l)"
du -sh "${EXPORT_DIR}"
