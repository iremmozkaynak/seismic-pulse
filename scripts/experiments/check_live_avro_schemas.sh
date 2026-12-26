#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
F1=$(docker exec docker-namenode-1 hdfs dfs -ls /seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06 2>/dev/null | grep '11:10' | awk '{print $8}' | head -1)
F2=$(docker exec docker-namenode-1 hdfs dfs -ls /seismic/live/predictions_avro/model_name=forecast_m3_7d/model_version=v1/dt=2019-07-14 2>/dev/null | awk '{print $8}' | grep avro | head -1)
echo "F1=$F1"
echo "F2=$F2"
docker exec docker-namenode-1 hdfs dfs -get -f "$F1" /tmp/one_uc4.avro
docker exec docker-namenode-1 hdfs dfs -get -f "$F2" /tmp/one_uc3.avro
docker cp docker-namenode-1:/tmp/one_uc4.avro /tmp/one_uc4.avro >/dev/null
docker cp docker-namenode-1:/tmp/one_uc3.avro /tmp/one_uc3.avro >/dev/null
.venv/bin/python - <<'EOF'
from fastavro import reader
for p in ("/tmp/one_uc4.avro", "/tmp/one_uc3.avro"):
    with open(p, "rb") as fh:
        r = reader(fh)
        fields = [fld["name"] for fld in r.writer_schema["fields"]]
        rows = list(r)
    print(p, "fields:", fields, "rows:", len(rows))
    if rows:
        print("  sample:", {k: rows[0][k] for k in ("run_id", "entity_id", "prediction", "emitted_wall_ms") if k in rows[0]})
EOF
