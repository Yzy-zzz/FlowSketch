#!/bin/bash
# Run from $FLOWSKETCH_ROOT in the replay container.
set -eu
export FLOWSKETCH_CLOCK=replay
source scripts/workspace.sh
R=$(realpath -e "${FLOWSKETCH_SAPP_BASE:-/home/mesasoft/sapp_run}")
export FLOWSKETCH_SAPP_BASE="$R"
[[ -d "$R" && "$R" != / && "$R" != "$SRC" && "$R" != "$SRC"/* && "$SRC" != "$R"/* ]]
mkdir -p tmp sapp_run history
echo "Workspace $SRC"
if [[ -e build.log || -d sapp_run/log ]]; then
    archive=$(mktemp -d "$SRC/history/$(date -u +%Y%m%dT%H%M%SZ).XXXXXXXX")
    echo "Previous logs: $archive"
    for file in build.log sapp_run/{log,run.log,sysinfo.log,exports.txt,load_plugin_stat.log}; do
        if test -e "$file"; then mv -- "$file" "$archive/"; fi
    done
fi
trap 'echo "Failure at line $LINENO: $BASH_COMMAND"; grep -hE "error:|undefined reference|CMake Error" "$SRC/build.log" | head -10 || true; grep -E "FS |failed" run.log 2>/dev/null | tail -5 || true; tail -4 log/plugin.log 2>/dev/null || true; tail -8 log/gdb/session.log 2>/dev/null || true' ERR
gcc -std=c99 -Wall -Werror -fsyntax-only -x c -include src/flowsketch.h /dev/null
cmake -S . -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCMAKE_INSTALL_PREFIX="$PWD/sapp_run" -DCMAKE_CXX_COMPILER="$(command -v g++)" >build.log 2>&1
cmake --build build -j2 >>build.log 2>&1
echo "CMake cache inode $(stat -c %i build/CMakeCache.txt), compiled $(grep -c 'Building CXX object' build.log) objects"
(cd build && ctest --output-on-failure)
cmake --install build >>build.log 2>&1
cd sapp_run
mkdir -p log dump crash
cp -R "$R"/{etc,lib,conf,sapp} .
test -z "$(find . -type l -print -quit)"
cp "$R"/{wiki-zh.pcap,dns.pcap} .
sed -i -E '/\[profiling.log.remote\]/,/\[profiling.log.remote.field_stat2\]/s/enabled *= *1/enabled=0/;
 /\[tools.pkt_dump\]/,/\[tools.pkt_dump.threads\]/s/enabled *= *1/enabled=0/;
 s/prometheus_enabled *= *1/prometheus_enabled=0/;
 s/enable_breakpad *= *1/enable_breakpad=0/;
 s|/tmp/crashreport|./crash|; s|/dev/shm/pkt_dump|./dump|;
 s/"bond0"/"lo"/g; s/"enp5s0f0"/"lo"/g' etc/sapp.toml
cp "$SRC/bin/conflist.inf" plug/conflist.inf
python -B "$SRC/scripts/compile_plan.py"
python -B "$SRC/tests/pcap.py"
test ! -e plug/platform/flowsketch
nm -D plug/business/flowsketch/flowsketch.so | grep -E " T FLOWSKETCH_(INIT|DESTROY|TCP_ENTRY|UDP_ENTRY)$" >exports.txt
test "$(wc -l <exports.txt)" -eq 4
function replay_capture() {
    local workers="$1" capture="$2" tag="$3"
    echo "Replay $tag"
    mkdir -p "log/$tag"
    cp plug/conflist.inf "log/$tag/conflist.inf"
    mask=1
    if test "$workers" = 2; then mask=1-2; fi
    sed -i -E "s/^([[:space:]]*)worker_threads=.*/\1worker_threads=$workers/;s/^([[:space:]]*)bind_mask=.*/\1bind_mask=\"$mask\"/" etc/sapp.toml
    : >log/flowsketch.seals.jsonl
    : >log/flowsketch.jsonl
    : >log/plugin.log
    run_isolated timeout -k 3 45 ./sapp -d -r "$capture" </dev/null >run.log 2>&1
    collect_flowsketch_log "$tag"
    cp log/plugin.log log/flowsketch.log log/flowsketch.jsonl log/flowsketch.seals.jsonl run.log sysinfo.log etc/sapp.toml "log/$tag/"
    grep -Fq 'process dumpfile over' run.log
    # Keep Sapp's original log, strip ANSI colours only in the verification copy.
    sed -E 's/\x1B\[[0-9;]*m//g' log/plugin.log >log/plugin.plain.log
    grep -Fq 'plug/business/flowsketch/flowsketch.so init succ' log/plugin.plain.log
    grep -Fq 'plug/business/flowsketch/flowsketch.inf stream_register TCP_ALL entry succ' log/plugin.plain.log
    grep -Fq 'plug/business/flowsketch/flowsketch.inf stream_register UDP entry succ' log/plugin.plain.log
    grep -Eq ", INFO, .*FS ready workers=$workers " log/flowsketch.log
    grep -Eq ', INFO, .*FS windows=.*errors=0 valid=1' log/flowsketch.log
    test "$(grep -c 'FS ready workers=' log/flowsketch.log)" = 1
    test "$(grep -c 'FS windows=' log/flowsketch.log)" = 1
    if grep -Fq ', FATAL, ' log/flowsketch.log; then return 1; fi
}
# Verify that GDB resolves the source path of the dynamically loaded plugin.
mkdir -p log/gdb
run_isolated timeout -k 3 60 gdb -q -nx -batch \
    -ex 'set breakpoint pending on' -ex 'tbreak FLOWSKETCH_TCP_ENTRY' \
    -ex run -ex 'bt 1' -ex continue --args ./sapp -d -r wiki-zh.pcap \
    </dev/null >log/gdb/session.log 2>&1
grep -E 'FLOWSKETCH_TCP_ENTRY.*flowsketch\.cpp:[0-9]+' log/gdb/session.log | head -1
grep -Fq 'exited normally' log/gdb/session.log
collect_flowsketch_log gdb
cp log/plugin.log log/flowsketch.log log/flowsketch.jsonl log/flowsketch.seals.jsonl sysinfo.log log/gdb/
for workers in 1 2; do
    replay_capture "$workers" pair.pcap "pair-$workers"
    python -B "$SRC/tests/check.py" "$workers"
done
cmp log/pair-{1,2}/flowsketch.jsonl
echo "PASS: business registration and deterministic worker merge"

# Only this isolated fixture uses immediate tuple reuse. A new SYN closes
# the previous connection even at accelerated dumpfile playback speed.
(
    cp etc/sapp.toml etc/sapp.toml.pre-long
    trap 'cp etc/sapp.toml.pre-long etc/sapp.toml' EXIT
    grep -Eq '^[[:space:]]*tuple4_reuse_time_interval=30$' etc/sapp.toml
    sed -i 's/tuple4_reuse_time_interval=30/tuple4_reuse_time_interval=0/' etc/sapp.toml
    python -B "$SRC/tests/long_capture.py"
    for name in long long-mixed; do
        for workers in 1 2; do
            replay_capture "$workers" "$name.pcap" "$name-$workers"
            python -B "$SRC/tests/check_long.py" "$name" "$workers"
        done
        cmp "log/$name-1/flowsketch.jsonl" "log/$name-2/flowsketch.jsonl"
        cmp "log/$name-1/flowsketch.seals.jsonl" "log/$name-2/flowsketch.seals.jsonl"
    done
)

# Compare callback flags with two single-variable offline controls. Never
# publish these probe counts as TCP quality metrics.
export FLOWSKETCH_PROBE_TCP=1
for tag in wiki-zh tcp-repeat tcp-swap; do
    replay_capture 1 "$tag.pcap" "$tag"
    grep -E ', DEBUG, .*FS probe worker=0' log/flowsketch.log | tail -1
done
unset FLOWSKETCH_PROBE_TCP

# Add the existing Sapp platform and HTTP parsers only in this run's private copy.
mkdir -p plug/platform plug/protocol tsgconf tsglog
cp "$R/tsgconf/tsg_l7_protocol.conf" tsgconf/
cp -R "$R/plug/platform/app_proto_identify" plug/platform/
cp -R "$R/plug/protocol/http" plug/protocol/
test -z "$(find plug -type l -print -quit)"
sed -i '/^\[platform\]$/a ./plug/platform/app_proto_identify/app_proto_identify.inf
/^\[protocol\]$/a ./plug/protocol/http/http.inf' plug/conflist.inf
cp "$R/http.pcap" "$R/pcap/http_base_ipv6.pcap" "$R/merged_all.pcap" .
python -B "$SRC/tests/mixed.py"
status=0
function check_chain() {
    local name="$1" tag="$2"
    replay_capture 2 "$name.pcap" "$tag"
    grep -Fq 'app_proto_identify.so init succ' log/plugin.plain.log
    grep -Fq 'http.so init succ' log/plugin.plain.log
    python -B "$SRC/tests/check_capture.py" "$name.pcap" "$tag" || status=1
}
grep -Eq '^[[:space:]]*syn_mandatory=1$' etc/sapp.toml
cp etc/sapp.toml etc/sapp.toml.baseline
trap 'cp etc/sapp.toml.baseline etc/sapp.toml' EXIT
sed -i -E 's/^([[:space:]]*)syn_mandatory=1$/\1syn_mandatory=0/' etc/sapp.toml
for name in http mixed; do
    check_chain "$name" "$name-relaxed"
done
cp etc/sapp.toml.baseline etc/sapp.toml
trap - EXIT
for name in http http_base_ipv6 mixed; do
    check_chain "$name" "$name"
done
replay_capture 1 mixed.pcap mixed-single
python -B "$SRC/tests/check_capture.py" mixed.pcap mixed-single
cmp log/mixed-single/flowsketch.jsonl log/mixed/flowsketch.jsonl
echo "PASS: mixed per-window statistics agree across worker counts"
cat log/flowsketch.log
exit "$status"
