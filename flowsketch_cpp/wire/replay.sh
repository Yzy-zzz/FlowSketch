#!/bin/bash
source scripts/workspace.sh
test ! -L wire
mkdir -p wire/build wire/run
test -z "$(find wire/build wire/run \( -type l -o \( -type f -links +1 \) \) -print -quit)"
cmake -S . -B wire/build -DCMAKE_INSTALL_PREFIX="$PWD/wire/run" \
    -DCMAKE_CXX_COMPILER="$(which g++)" -DCMAKE_BUILD_TYPE=RelWithDebInfo >wire/build.log 2>&1
cmake --build wire/build -j2 >>wire/build.log 2>&1
(cd wire/build && ctest --output-on-failure)
cmake --install wire/build >>wire/build.log
cd wire/run
cp -R "$SRC"/sapp_run/{sapp,etc,conf,lib,pair.pcap,wiki-zh.pcap,dns.pcap,long-mixed.pcap} .
cp "$SRC/bin/conflist.inf" plug/
mkdir -p dump crash
python -B "$SRC/wire/outputs.py" 1 0 1
python -B "$SRC/scripts/compile_plan.py"
export FLOWSKETCH_CLOCK=replay FLOWSKETCH_WIRE_OBS=lab-1
for fixture in pair-1 pair-2 long-mixed-2; do
    workers=${fixture##*-}
    name=${fixture%-*}
    export FLOWSKETCH_WIRE_NODE=sapp-$workers
    cp "$SRC/sapp_run/log/$fixture/sapp.toml" etc/sapp.toml
    if [[ -d log ]]; then mv log "$(mktemp -d old.XXXXXX)/log"; fi
    mkdir log
    run_isolated timeout -k 3 50 ./sapp -d -r "$name.pcap" </dev/null >run.log 2>&1
    collect_flowsketch_log ""
    grep 'FS windows=' log/flowsketch.log
    grep -q 'errors=0 valid=1' log/flowsketch.log
    python -B "$SRC/wire/compare_rows.py" "$SRC/sapp_run/log/$fixture/flowsketch.jsonl" log/flowsketch.jsonl
    cmp "log/flowsketch.seals.jsonl" "$SRC/sapp_run/log/$fixture/flowsketch.seals.jsonl"
    if [[ $name == pair ]]; then python -B "$SRC/tests/check.py" "$workers"
    else python -B "$SRC/tests/check_long.py" "$name" "$workers"; fi
    if [[ -d $fixture ]]; then mv "$fixture" "$(mktemp -d old.XXXXXX)/$fixture"; fi
    mv log "$fixture"
    echo "$fixture files=$(find "$fixture" -name '*.wal' | wc -l)"
done
