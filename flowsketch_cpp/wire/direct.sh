#!/bin/bash
# Offline replay on the isolated Sapp copy with only the dedicated Kafka connection.
source scripts/workspace.sh
unset FLOWSKETCH_KAFKA FLOWSKETCH_BROKER_FD FLOWSKETCH_WIRE_NODE FLOWSKETCH_WIRE_OBS
root=$(realpath -e "$1")
[[ "$root" = "$SRC"/wire/direct.* && "$(dirname "$root")" = "$SRC/wire" ]]
test -z "$(find "$root" \( -type l -o \( -type f -links +1 \) \) -print -quit)"
export FLOWSKETCH_CLOCK=replay FLOWSKETCH_WIRE_NODE=sapp-2
export FLOWSKETCH_WIRE_OBS="direct-$(basename "$root" | cut -d. -f2)"
case "$2" in
build)
    cmake -S . -B "$root/build" -DCMAKE_INSTALL_PREFIX="$root/run" \
          -DCMAKE_CXX_COMPILER="$(which g++)" -DCMAKE_BUILD_TYPE=RelWithDebInfo
    cmake --build "$root/build" -j2
    (cd "$root/build" && ctest --output-on-failure)
    cmake --install "$root/build"
    ;;
prepare)
    cd "$root/run"
    test ! -e sapp
    cp -R "$SRC"/sapp_run/{sapp,etc,conf,lib,long-mixed.pcap} .
    cp "$SRC/bin/conflist.inf" plug/
    mkdir dump crash log
    # With no extra arguments, keep the installed configuration unchanged.
    python -B "$SRC/wire/outputs.py" "${@:3}"
    python -B "$SRC/scripts/compile_plan.py"
    cp "$SRC/sapp_run/log/long-mixed-2/sapp.toml" etc/sapp.toml
    echo "observation=$FLOWSKETCH_WIRE_OBS node=$FLOWSKETCH_WIRE_NODE"
    ;;
send)
    cd "$root/run"
    test ! -e run.log
    switches=$(python -B "$SRC/wire/outputs.py")
    read -r logs kafka wal <<<"$switches"
    if [[ $kafka == 1 ]]; then
        "$root/build/src/wire_isolated" long-mixed.pcap </dev/null >run.log 2>&1
    else
        run_isolated timeout -k 3 75 ./sapp -d -r long-mixed.pcap </dev/null >run.log 2>&1
    fi
    collect_flowsketch_log ""
    grep "FS output_to_log=$logs send_kafka_flag=$kafka wal_enabled=$wal" log/flowsketch.log
    if [[ $kafka == 1 ]]; then
        grep 'ack=359 pending=0 failed=0' run.log
    else
        if grep 'FS Kafka' run.log; then exit 1; fi
    fi
    grep 'FS windows=' log/flowsketch.log
    grep -q 'errors=0 valid=1' log/flowsketch.log
    if [[ $logs == 1 ]]; then
        python -B "$SRC/wire/compare_rows.py" "$SRC/sapp_run/log/long-mixed-2/flowsketch.jsonl" log/flowsketch.jsonl
        cmp log/flowsketch.seals.jsonl "$SRC/sapp_run/log/long-mixed-2/flowsketch.seals.jsonl"
        python -B "$SRC/tests/check_long.py" long-mixed 2
    else
        test ! -e log/flowsketch.jsonl && test ! -e log/flowsketch.seals.jsonl || exit 1
    fi
    if [[ $wal == 0 ]]; then
        test ! -e flowsketch-outbox
        test -z "$(find log -name 'flowsketch.wire.*' -print -quit)"
    elif [[ $kafka == 1 ]]; then
        test -d "flowsketch-outbox/$FLOWSKETCH_WIRE_OBS+$FLOWSKETCH_WIRE_NODE"
        test -z "$(find flowsketch-outbox -name '*.wal' -print -quit)"
    else
        test "$(find log -name '*.wal' | wc -l)" = 181
    fi
    if [[ $logs$wal == 00 ]]; then grep -q 'spills=0 ' log/flowsketch.log; fi
    echo "PASS output switches $switches"
    ;;
*) exit 1 ;;
esac
