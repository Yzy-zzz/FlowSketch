#!/bin/bash
source scripts/workspace.sh
unset FLOWSKETCH_KAFKA FLOWSKETCH_BROKER_FD FLOWSKETCH_WIRE_NODE FLOWSKETCH_WIRE_OBS
root=$(realpath -e "$1")
[[ "$root" = "$SRC"/wire/* && -x "$root/src/wire_sender" ]]
d=$(mktemp -d "$root/sender.XXXXXXXX")
cd "$d"
"$root/src/wire_fixture" .
unshare -ni bash -ec '
    test "$(readlink /proc/self/ns/net)" != "$1"
    test "$(tail -n+3 /proc/net/dev | cut -d: -f1 | xargs)" = lo
    ifconfig lo up
    exec setpriv --bounding-set=-all --no-new-privs timeout 35 "$2" "$1" many.wire.*/*.wal
' mock "$(readlink /proc/self/ns/net)" "$root/src/wire_sender"
