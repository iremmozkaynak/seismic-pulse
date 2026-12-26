import json, sys
mode = sys.argv[1]
if mode == 'slice':
    start = json.load(open('/tmp/uc1_devday_start_offsets.json'))
    n = int(sys.argv[2])
    out_path = sys.argv[3]
    end = {"seis.waveform.chunks": {p: int(v) + n for p, v in start["seis.waveform.chunks"].items()}}
    json.dump(end, open(out_path, 'w'), separators=(',', ':'))
    print(json.dumps(end))
elif mode == 'end':
    from confluent_kafka import Consumer, TopicPartition
    topic = sys.argv[2]
    c = Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': 'uc4-offsets-helper'})
    md = c.list_topics(topic, timeout=15)
    offs = {}
    for p in sorted(md.topics[topic].partitions):
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=15, cached=False)
        offs[str(p)] = int(hi)
    c.close()
    out = {topic: offs}
    json.dump(out, open(sys.argv[3], 'w'), separators=(',', ':'))
    print(json.dumps(out))
