#!/usr/bin/env bash
set -uo pipefail
cd ~/seismic-pulse
export PYTHONPATH=src
START=/tmp/uc4_m71c_start_offsets.json
END=/tmp/uc4_m71c_end_offsets.json
echo "== exp3/exp4 finite-slice topic prep $(date -u +%H:%M:%S)"
ls -l "$START" "$END"
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks /tmp/ft_src_now_offsets.json
echo "source now: $(cat /tmp/ft_src_now_offsets.json)"
echo "slice end : $(cat "$END")"
.venv/bin/python scripts/experiments/ft_create_topics.py || exit 1

echo "== copy M7.1-b waveform slice $(date -u +%H:%M:%S)"
.venv/bin/python scripts/experiments/copy_kafka_slice.py \
  seis.waveform.chunks seis.waveform.chunks.ft "$START" "$END" || exit 1

echo '{"seis.catalog.feed":{"0":0}}' > /tmp/ft_cat_start_offsets.json
echo '{"seis.catalog.feed":{"0":110626}}' > /tmp/ft_cat_end_offsets.json
echo "== copy catalog feed full dev slice 0..110626 $(date -u +%H:%M:%S)"
.venv/bin/python scripts/experiments/copy_kafka_slice.py \
  seis.catalog.feed seis.catalog.feed.ft /tmp/ft_cat_start_offsets.json /tmp/ft_cat_end_offsets.json || exit 1

.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.waveform.chunks.ft /tmp/ft_wave_end_offsets.json
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.catalog.feed.ft /tmp/ft_cat_ft_offsets.json
.venv/bin/python scripts/experiments/uc4_offsets_util.py end seis.uc1.triggers.ft /tmp/ft_trig_initial_offsets.json
echo "wave.ft end: $(cat /tmp/ft_wave_end_offsets.json)"
echo "cat.ft end: $(cat /tmp/ft_cat_ft_offsets.json)"
echo "trig.ft initial: $(cat /tmp/ft_trig_initial_offsets.json)"
echo "== prep done $(date -u +%H:%M:%S)"
