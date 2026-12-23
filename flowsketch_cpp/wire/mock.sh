#!/bin/bash
source scripts/workspace.sh
python -B wire/check.py
g++ -std=c++11 -Wall -Wextra -I/opt/MESA/include/MESA wire/mock.cpp \
    -L/opt/MESA/lib -Wl,-rpath,/opt/MESA/lib -lrdkafka -o wire/build/mock
unshare -ni bash -ec '
    test "$(readlink /proc/self/ns/net)" != "$1"
    test "$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)" = lo
    ifconfig lo up
    exec setpriv --bounding-set=-all --no-new-privs timeout 60 wire/build/mock "$@"
' mock "$(readlink /proc/self/ns/net)" wire/run/pair-2/flowsketch.wire.*/*.wal wire/run/long-mixed-2/flowsketch.wire.*/*.wal
