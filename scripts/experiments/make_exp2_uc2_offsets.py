"""Build UC2 bounded ending offsets for an exp2 trigger topic + catalog dev day."""
import json
import sys

trigger_offsets_path, out_path = sys.argv[1], sys.argv[2]
trig = json.load(open(trigger_offsets_path, encoding="utf-8"))
topic = next(iter(trig))
combined = {topic: trig[topic], "seis.catalog.feed": {"0": 97928}}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(combined, fh, separators=(",", ":"))
print(json.dumps(combined))
