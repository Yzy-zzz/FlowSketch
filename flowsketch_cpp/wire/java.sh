#!/bin/bash
# Place offline JDK 11+, protoc and Java runtime jars under wire/deps/.
source scripts/workspace.sh
test "$(readlink -f wire)" = "$PWD/wire"
deps="$PWD/wire/deps"
for tool in "$deps/jdk/bin/java" "$deps/jdk/bin/javac" "$deps/bin/protoc"; do
    if [[ ! -x $tool ]]; then echo "Missing offline executable: $tool" >&2; exit 2; fi
done
test -d "$deps/lib"
stage=$(mktemp -d "$PWD/wire/build/java.XXXXXXXX")
export JAVA_TOOL_OPTIONS="-XX:-UsePerfData -Djava.io.tmpdir=$TMPDIR -Duser.home=$HOME"
run_isolated "$deps/bin/protoc" -Iwire --java_out="$stage" wire/flowsketch_v1.proto
run_isolated "$deps/jdk/bin/javac" -encoding UTF-8 -cp "$deps/lib/*" -d "$stage" \
    "$stage/flowsketch/v1/Wire.java" wire/java/*.java
run_isolated wire/build/src/wire_fixture "$stage"
run_isolated "$deps/jdk/bin/java" -cp "$stage:$deps/lib/*" MergeCheck wire/states.tsv \
    "$stage"/node-*.wire.*/0.wal
