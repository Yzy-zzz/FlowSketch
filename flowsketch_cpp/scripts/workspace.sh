# Source from the root of the isolated FlowSketch workspace.
set -Eeuo pipefail
umask 077
ulimit -c 0
test -f /.dockerenv
export FLOWSKETCH_ROOT="${FLOWSKETCH_ROOT:-/home/yzy/flowsketch}"
export FLOWSKETCH_CONTAINER_HOST="${FLOWSKETCH_CONTAINER_HOST:-yzy_tf_filter}"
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

# Fail closed if network or IPC isolation is unavailable.
function run_isolated() {
    unshare -ni setpriv --bounding-set=-all,+net_raw --no-new-privs \
        bash -c 'test "$(readlink /proc/self/ns/net)" != "$1" &&
            test "$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)" = lo &&
            shift && exec "$@"' isolated "$(readlink /proc/self/ns/net)" "$@"
}
