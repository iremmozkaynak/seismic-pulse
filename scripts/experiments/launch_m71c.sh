#!/usr/bin/env bash
# Launch the M7.1-c speed-1 live run fully detached.
cd ~/seismic-pulse
rm -f /tmp/uc4_m71c_wrapper.out
setsid nohup bash scripts/experiments/run_uc4_speed1_m71c.sh > /tmp/uc4_m71c_wrapper.out 2>&1 < /dev/null &
echo "launched wrapper pid=$!"
sleep 2
pgrep -af 'run_uc4_speed1_m71c|uc4_offsets_util|waveform_producer' | cut -c1-160
