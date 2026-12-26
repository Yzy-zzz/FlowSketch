# Source from the root of the isolated FlowSketch workspace.
set -Eeuo pipefail
umask 077
ulimit -c 0
test -f /.dockerenv
export FLOWSKETCH_ROOT="${FLOWSKETCH_ROOT:-/home/yzy/flowsketch}"
export FLOWSKETCH_CONTAINER_HOST="${FLOWSKETCH_CONTAINER_HOST:-yzy_flowsketch}"
test "$(hostname)" = "$FLOWSKETCH_CONTAINER_HOST"
test "$FLOWSKETCH_ROOT" != /
test "$(pwd -P)" = "$FLOWSKETCH_ROOT"
test "$PWD" = "$FLOWSKETCH_ROOT"
test "$(stat -f -c %T .)" = overlayfs
test ! -L .flowsketch.lock
if [[ "$(readlink /proc/$$/fd/9 || true)" != "$PWD/.flowsketch.lock" ]]; then
    exec 9>>.flowsketch.lock
fi
flock -n 9 || { echo "FlowSketch install, replay or GDB is busy" >&2; exit 1; }
for item in tmp build build.log sapp_run history; do
    test ! -L "$item"
done
for item in tmp build build.log sapp_run; do
    if test -e "$item"; then
        unsafe=$(find "$item" \( -type l -o \( -type f -links +1 \) \) -print -quit)
        test -z "$unsafe" || { echo "Unexpected link: $unsafe" >&2; exit 1; }
    fi
done
export HOME="$PWD" TMPDIR="$PWD/tmp" LC_ALL=C
SRC="$PWD"
toolchain_bin="${FLOWSKETCH_TOOLCHAIN_BIN:-/opt/rh/devtoolset-11/root/usr/bin}"
if [[ -d "$toolchain_bin" ]]; then
    export PATH="$toolchain_bin:$PATH"
fi

function run_flowsketch_tests() {
    local build_dir="$1"
    if command -v ctest >/dev/null; then
        (cd "$build_dir" && ctest --output-on-failure)
        return
    fi
    # The minimal Sapp image ships cmake without ctest. Follow the registered
    # commands and working directories in src/ and tests/CMakeLists.txt.
    echo "ctest unavailable, running the five tests directly"
    (cd "$SRC" && python -B wire/three.py "$build_dir")
    (
        cd "$build_dir/tests"
        ./stats_test
        ./window_test
        ./config_test "$SRC/bin/flowsketch.conf" "$SRC/bin/policies.json"
        ./sni_test
    )
    echo "PASS: wire_three_nodes stats_test window_test config_test sni_test"
}

# Sapp writes a dated MESA file shared by FlowSketch and MAAT. Keep the raw file
# with this sample, then extract only FlowSketch lines for the replay checks.
function collect_flowsketch_log() {
    local sample="$1" file
    local files=(log/__log_flowsketch_log.*)
    test -f "${files[0]}" || { echo "Missing FlowSketch MESA log" >&2; return 1; }
    grep -hE ', flowsketch(\([0-9]+\))?, ' "${files[@]}" >log/flowsketch.log
    if [[ -n "$sample" ]]; then
        for file in "${files[@]}"; do
            mv -- "$file" "log/$sample/"
        done
    fi
}

# Run from the private Sapp copy. Load the L7 producer before the FlowSketch consumer.
function prepare_flowsketch_plugins() {
    local base="${FLOWSKETCH_SAPP_BASE:-/home/mesasoft/sapp_run}" protocol
    mkdir -p plug/protocol plug/platform tsglog/app_proto_identify tsgconf
    test "$(realpath -e "$base/plug/platform/app_proto_identify")" = "$base/plug/platform/app_proto_identify"
    test -z "$(find "$base/plug/platform/app_proto_identify" -type l -print -quit)"
    test -f "$base/tsgconf/tsg_l7_protocol.conf"
    test "$(realpath -e "$base/tsgconf/tsg_l7_protocol.conf")" = "$base/tsgconf/tsg_l7_protocol.conf"
    cp -R "$base/plug/platform/app_proto_identify" plug/platform/
    cp "$base/tsgconf/tsg_l7_protocol.conf" tsgconf/
    for protocol in http ssl quic; do
        test "$(realpath -e "$base/plug/protocol/$protocol")" = "$base/plug/protocol/$protocol"
        test -z "$(find "$base/plug/protocol/$protocol" -type l -print -quit)"
        cp -R "$base/plug/protocol/$protocol" plug/protocol/
    done
    cp "$SRC/bin/conflist.inf" plug/conflist.inf
    # Keep the parser's periodic statistics disabled in the isolated copy.
    sed -i 's/^stat_cycle=.*/stat_cycle=0/' conf/ssl/ssl_main.conf
    sed -i -E 's/^stat_cycle=.*/stat_cycle=0/;s/^callback_mode=.*/callback_mode=0/' conf/http/http_main.conf
    grep -qx 'callback_mode=0' conf/http/http_main.conf
    # The bundled QUIC parser misses UDP/443 with the image's 0-65535 setting.
    # Only adjust that exact default in the replay copy for the test Initial.
    if [[ -f conf/quic/main.conf ]]; then
        sed -i 's/^QUIC_PORT_LIST=0-65535;$/QUIC_PORT_LIST=443;/' conf/quic/main.conf
    fi
}

# Fail closed if network or IPC isolation is unavailable.
function run_isolated() {
    unshare -ni setpriv --bounding-set=-all,+net_raw --no-new-privs \
        bash -c 'test "$(readlink /proc/self/ns/net)" != "$1" &&
            test "$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)" = lo &&
            shift && exec "$@"' isolated "$(readlink /proc/self/ns/net)" "$@"
}
