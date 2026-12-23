#!/bin/bash
# Start from $FLOWSKETCH_ROOT in the replay container.
set -eu
source scripts/workspace.sh
cd sapp_run
test -f plug/business/flowsketch/flowsketch.so
capture=wiki-zh.pcap
if [[ ! -f "$capture" ]]; then capture=smoke.pcap; fi
test -f "$capture"
run_isolated gdb -q -nx -ex 'set breakpoint pending on' --args ./sapp -r "$capture"
