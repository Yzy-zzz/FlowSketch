#!/bin/bash
# Isolated Sapp regression. Use a fresh wire/direct.* build, never the live plugin.
source scripts/workspace.sh
root=$(realpath -e "$1")
[[ "$root" = "$SRC"/wire/direct.* && "$(dirname "$root")" = "$SRC/wire" ]]
test -z "$(find "$root" \( -type l -o \( -type f -links +1 \) \) -print -quit)"
unset FLOWSKETCH_KAFKA FLOWSKETCH_BROKER_FD
export FLOWSKETCH_WIRE_OBS=lab-1
suite=$(mktemp -d "$root/close.XXXXXXXX")
echo "$suite"
for fixture in syn-1 syn-2 platform-1 pair-1 pair-2 long-mixed-1 long-mixed-2; do
    (
        workers=${fixture##*-}
        name=${fixture%-*}
        export FLOWSKETCH_WIRE_NODE=sapp-$workers FLOWSKETCH_CLOCK=replay
        src=pair-$workers
        if [[ $name == long-mixed ]]; then src=$fixture; fi
        cmake --install "$root/build" --prefix "$suite/$fixture" >/dev/null
        cd "$suite/$fixture"
        cp -R "$SRC"/sapp_run/{sapp,etc,conf,lib,long-mixed.pcap} .
        cp "$SRC/bin/conflist.inf" plug/
        cp "$SRC/sapp_run/log/$src/sapp.toml" etc/sapp.toml
        mkdir dump crash log
        python -B "$SRC/wire/outputs.py" 1 0 1
        python -B "$SRC/scripts/compile_plan.py"
        case "$name" in
        syn|platform)
            # A single SYN without a reply reproduces TCP_ALL CLOSE with opstate still PENDING.
            python -B - <<'PY'
import struct
with open('long-mixed.pcap','rb') as f, open('syn.pcap','wb') as out:
    out.write(f.read(24))
    while True:
        header = f.read(16)
        n = struct.unpack('<IIII',header)[2]
        p = bytearray(f.read(n))
        if p[23]==6 and p[47]&18==2 and struct.unpack_from('!H',p,34)[0]==20000:
            out.write(header)
            out.write(p)
            break
PY
            input=syn.pcap
            if [[ $name == platform ]]; then export FLOWSKETCH_CLOCK=platform; fi
            ;;
        pair)
            cp "$SRC"/sapp_run/{pair,wiki-zh,dns}.pcap .
            input=pair.pcap
            ;;
        long-mixed)
            input=long-mixed.pcap
            ;;
        esac
        run_isolated timeout -k 3 60 ./sapp -d -r "$input" </dev/null >run.log 2>&1
        collect_flowsketch_log ""
        grep 'FS time worker=' log/flowsketch.log
        grep -q 'errors=0 valid=1' log/flowsketch.log
        case "$name" in
            pair) python -B "$SRC/tests/check.py" "$workers" ;;
            long-mixed) python -B "$SRC/tests/check_long.py" "$name" "$workers" ;;
            *) python -B - "$name" <<'PY'
import glob, json, os, sys
replay = sys.argv[1]=='syn'
path, = glob.glob('log/flowsketch.jsonl' if replay else 'log/session.*/flowsketch.jsonl')
log = open('log/flowsketch.log').read()
assert 'reason_missing=1 estimated_worker=%d time_missing=0 dumpfile=0'%replay in log
r, = [row for row in map(json.loads,open(path)) if row['id']==0]
assert r['complete'] and r['flows']==r['packets']==1 and r['bytes']==os.path.getsize('syn.pcap')-40
assert r['window_flags']==(320 if replay else 64)
assert all(v is None for k,v in r.items() if k.startswith('avg_'))
PY
        esac
        echo "PASS $fixture"
    )
    if [[ $fixture != platform-* ]]; then
        python -B -c 'import sys; sys.path.insert(0,"wire"); import check; check.check(*sys.argv[1:])' "$suite/$fixture/log" "${fixture##*-}"
    fi
done
cmp "$suite/pair-1/log/flowsketch.jsonl" "$suite/pair-2/log/flowsketch.jsonl"
cmp "$suite/syn-1/log/flowsketch.jsonl" "$suite/syn-2/log/flowsketch.jsonl"
cmp "$suite/long-mixed-1/log/flowsketch.jsonl" "$suite/long-mixed-2/log/flowsketch.jsonl"
cmp "$suite/long-mixed-1/log/flowsketch.seals.jsonl" "$suite/long-mixed-2/log/flowsketch.seals.jsonl"
