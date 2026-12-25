#!/bin/bash
# After replay.sh. Exercise the real platform clock using only file input.
source scripts/workspace.sh
root=$(mktemp -d "$SRC/tmp/platform.XXXXXXXX")
echo "Platform test $root"
cp -a sapp_run/{sapp,conf,tsgconf,lib,etc,plug,flowsketch_conf,long-mixed.pcap} "$root/"
cp sapp_run/log/long-mixed-2/conflist.inf "$root/plug/"
cp sapp_run/log/long-mixed-2/sapp.toml "$root/etc/"
cp build/src/flowsketch.so "$root/plug/business/flowsketch/"
cd "$root"
mkdir log dump crash
mkdir -p tsglog/app_proto_identify
conf=flowsketch_conf/flowsketch.conf
case "${1:-1}" in
    1) export PAUSE=5
       sed -i -E '/^ *"?window_s"? *[=:] *60,?[[:space:]]*$/s/60/1/' "$conf"
       grep -Eq '^ *"?window_s"? *[=:] *1,?[[:space:]]*$' "$conf" ;;
    60) export PAUSE=125
        # The FIFO pauses inside an established Wiki flow for over two minutes.
        # Keep it alive in this test copy only; a 60s idle timeout otherwise
        # removes it and Sapp rejects the remainder for lack of a fresh SYN.
        sed -i '/^    \[stream.tcp\]$/,/^    \[stream.udp\]$/s/^    timeout=60$/    timeout=300/' etc/sapp.toml
        grep -q '^    timeout=300$' etc/sapp.toml
        grep -Eq '^ *"?window_s"? *[=:] *60,?[[:space:]]*$' "$conf" ;;
    60-default) export PAUSE=125
        grep -q '^    timeout=60$' etc/sapp.toml
        grep -Eq '^ *"?window_s"? *[=:] *60,?[[:space:]]*$' "$conf" ;;
    *) echo "Expected 1, 60 or 60-default (timeout control)"; exit 2 ;;
esac
mkfifo input.pcap
export FLOWSKETCH_CLOCK=platform
run_isolated timeout -k 3 "$((PAUSE+45))" bash -euc '
    (head -c 220000 long-mixed.pcap; sleep "$PAUSE"; tail -c +220001 long-mixed.pcap) >input.pcap &
    sender=$!
    ./sapp -d -r input.pcap </dev/null >run.log 2>&1
    wait "$sender"
'
collect_flowsketch_log ""
cat log/flowsketch.log
grep -q 'process dumpfile over' run.log
grep -q 'errors=0 valid=1' log/flowsketch.log
grep -Eq 'clock=platform empty=[1-9][0-9]* before_stop=[1-9]' log/flowsketch.log
cat log/session.*/flowsketch.seals.jsonl
python -B "$SRC/tests/check_clock.py" "${1:-1}"
