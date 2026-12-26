#!/usr/bin/env bash
# Launch the M6.4 speed-1 live run fully detached.
cd ~/seismic-pulse
rm -f /tmp/uc4_m64_wrapper.out
setsid nohup bash scripts/experiments/run_uc4_speed1_m64.sh > /tmp/uc4_m64_wrapper.out 2>&1 < /dev/null &
echo "launched wrapper pid=$!"
sleep 3
pgrep -af 'run_uc4_speed1_m64|waveform_producer' | cut -c1-160
