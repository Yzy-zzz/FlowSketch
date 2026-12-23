#!/bin/bash
# No external network. Verify local output combinations against the Sapp baseline.
source scripts/workspace.sh
root=$(realpath -e "$1")
[[ "$root" = "$SRC"/wire/direct.* && "$(dirname "$root")" = "$SRC/wire" ]]
test -z "$(find "$root" \( -type l -o \( -type f -links +1 \) \) -print -quit)"
export FLOWSKETCH_CLOCK=replay FLOWSKETCH_WIRE_NODE=sapp-2 FLOWSKETCH_WIRE_OBS=offline-test
# Explicit config 0 must win, even under a legacy launcher.
export FLOWSKETCH_KAFKA=1
unset FLOWSKETCH_BROKER_FD
for mode in 000 100 001 101 invalid; do
  (
    copy=$(mktemp -d "$root/check-$mode.XXXXXXXX")
    cmake --install "$root/build" --prefix "$copy" >/dev/null
    cd "$copy"
    cp -R "$SRC"/sapp_run/{sapp,etc,conf,lib,long-mixed.pcap} .
    cp "$SRC/bin/conflist.inf" plug/
    mkdir dump crash log
    cp "$SRC/sapp_run/log/long-mixed-2/sapp.toml" etc/sapp.toml
    conf=flowsketch_conf/flowsketch.conf
    if [[ "$mode" = invalid ]]; then
        sed -i 's/^send_kafka_flag = 0$/send_kafka_flag = 2/' "$conf"
        grep -q '^send_kafka_flag = 2$' "$conf"
    else
        python -B "$SRC/wire/outputs.py" "${mode:0:1}" 0 "${mode:2:1}"
    fi
    python -B "$SRC/scripts/compile_plan.py"
    rc=0
    run_isolated timeout -k 3 45 ./sapp -d -r long-mixed.pcap </dev/null >run.log 2>&1 || rc=$?
    collect_flowsketch_log ""
    if grep 'FS Kafka' run.log; then exit 1; fi
    test ! -e flowsketch-outbox
    if [[ $mode = invalid ]]; then
        grep -q 'send_kafka_flag must be 0 or 1' log/flowsketch.log
    else
        test "$rc" = 0
        grep -q 'windows=178 hits=4300 errors=0 valid=1' log/flowsketch.log
        if [[ $mode = 1* ]]; then
            python -B "$SRC/wire/compare_rows.py" "$SRC/sapp_run/log/long-mixed-2/flowsketch.jsonl" log/flowsketch.jsonl
            cmp log/flowsketch.seals.jsonl "$SRC/sapp_run/log/long-mixed-2/flowsketch.seals.jsonl"
        else
            test ! -e log/flowsketch.jsonl
            test ! -e log/flowsketch.seals.jsonl
        fi
        n=$(find log -name '*.wal' | wc -l)
        if [[ $mode = *1 ]]; then test "$n" = 181; else test "$n" = 0; fi
        if [[ $mode = 000 ]]; then grep -q 'spills=0 ' log/flowsketch.log; fi
    fi
    echo "PASS $mode $copy"
  )
done
