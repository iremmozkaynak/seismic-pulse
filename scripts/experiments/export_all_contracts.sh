#!/usr/bin/env bash
# Export /seismic/bounded and /seismic/live contract outputs to /tmp/contracts_export
# (bounded parquet ~25 MB, live avro few MB). Uses a temp dir inside the namenode
# container and docker cp, same pattern as score_uc4_* scripts.
set -euo pipefail
cd ~/seismic-pulse
DEST=${1:-/tmp/contracts_export}
docker exec docker-namenode-1 rm -rf /tmp/contracts_export_nn
docker exec docker-namenode-1 mkdir -p /tmp/contracts_export_nn
docker exec docker-namenode-1 hdfs dfs -get /seismic/bounded file:///tmp/contracts_export_nn/bounded >/dev/null
docker exec docker-namenode-1 hdfs dfs -get /seismic/live file:///tmp/contracts_export_nn/live >/dev/null
rm -rf "$DEST" /tmp/contracts_export_cp
docker cp docker-namenode-1:/tmp/contracts_export_nn /tmp/contracts_export_cp >/dev/null
mv /tmp/contracts_export_cp "$DEST"
echo "exported to $DEST"
du -sh "$DEST"/bounded "$DEST"/live
find "$DEST" -name "*.parquet" | wc -l
find "$DEST" -name "*.avro" | wc -l
