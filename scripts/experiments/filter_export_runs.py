"""Filter an exported experiment_runs folder to a single run_id (for the scorer)."""
import glob
import os
import shutil
import sys

import pyarrow as pa
import pyarrow.parquet as pq

export_dir, run_id = sys.argv[1], sys.argv[2]
runs_dir = None
for root, dirs, files in os.walk(export_dir):
    if os.path.basename(root) == "experiment_runs":
        runs_dir = root
        break
if runs_dir is None:
    print("no experiment_runs dir in", export_dir)
    sys.exit(1)
files = sorted(glob.glob(os.path.join(runs_dir, "**", "*.parquet"), recursive=True))
tables = []
for f in files:
    t = pq.read_table(f)
    if "run_id" in t.column_names:
        tables.append(t)
if not tables:
    print("no parquet rows in", runs_dir)
    sys.exit(1)
full = pa.concat_tables(tables, promote_options="default") if len(tables) > 1 else tables[0]
mask = pa.compute.equal(full["run_id"], pa.compute.cast(run_id, full["run_id"].type))
filtered = full.filter(mask)
print("experiment_runs rows total", full.num_rows, "matching", run_id, filtered.num_rows)
if filtered.num_rows == 0:
    sys.exit(2)
shutil.rmtree(runs_dir)
os.makedirs(runs_dir, exist_ok=True)
pq.write_table(filtered, os.path.join(runs_dir, "run.parquet"))
