#!/bin/bash
# Start from $FLOWSKETCH_ROOT in the replay container.
set -eu
source scripts/workspace.sh
cd sapp_run
test -f plug/business/flowsketch/flowsketch.so
test -f wiki-zh.pcap
run_isolated gdb -q -nx -ex 'set breakpoint pending on' --args ./sapp -d -r wiki-zh.pcap
