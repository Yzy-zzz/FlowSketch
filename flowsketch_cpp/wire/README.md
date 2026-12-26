# FlowSketch METRICS V1

Run these commands from `$FLOWSKETCH_ROOT` (default `/home/yzy/flowsketch`) in the
[replay container](../README.md#构建和注册) `yzy_flowsketch` on `10.26.22.70`.
The original `/home/mesasoft/sapp_run` is read-only. The scripts check the configured
hostname, take `.flowsketch.lock` and reuse the isolated `sapp_run` baseline
created by `bash scripts/replay.sh`. The MESA SDK is required.
On an image without the historical captures, `bash scripts/replay.sh --smoke`
checks the build and synthetic TLS/QUIC/DNS/HTTP replay. It does not generate the
long-capture fixtures required by the full wire suite below.

Revision 8 sends state 25 (`top_host_bytes`, FI_UTF8, lg 10). Weights count
observed HTTP/1.x message bytes in the reassembled request and response
streams, including headers and transfer framing. The collector omits
unattributed bytes and reports `attribution=http_message_bytes`. Readers
support historical state 22 separately and reject mixing it with state 25.

Revision 7 adds state 24 (`top_host_requests`, FI_UTF8, lg 10). Each valid
request adds one to the normalized Host's weight, including repeated requests
on the same TCP connection. Merge independently of state 22. Weights and
error bounds are in requests. Older configurations omit state 24.

Revision 6 adds HTTP Host state 34 (HLL_4, lgK 12) and state 22 (FI_UTF8,
lg 10). Each request contributes its first valid Host. At TCP close the
collector apportions both directions' bytes by valid request count. It rounds
cumulative shares to the nearest byte in lexicographic Host order, with ties
rounded up. The FI bounds describe sketch error on those assigned weights.
The local and Flink rankings expose `attribution=estimated_by_request_count`.

Revision 5 adds state 12 (`l7_protocol_packets`) alongside revision 4 state 11
(`l7_protocol_bytes`). Both use `GROUP_SUM` with the first raw uint16 protocol ID
at CLOSE and one uint64 count per group. State 11 sums bytes and state 12 sums
packets, each across both directions. Code 0 includes flows without a label.
An explicit empty Groups payload means the enabled metric has no counts.
A disabled metric is omitted. Large tables use
multiple entries with disjoint sets of IDs, each within the V1 frame limit.
Keep the upstream ID dictionary consistent across nodes for each revision.

Revision 3 adds SNI state 35 (HLL_4, lgK 12) and state 23 (FI_UTF8, lg 10).
TLS and QUIC share a normalized key and each closed flow contributes its
bidirectional byte count once. State 23 carries domain strings. The smoke
suite validates a two-worker Sapp WAL against the local report, checks
three synthetic nodes, and splits two full 768-key SNI sketches between
frames without splitting any Entry. The Flink tests read the exported
synthetic samples offline. Update the consumer before enabling these states.

## Offline tests

Run after `bash scripts/replay.sh`. These checks use private network and IPC
namespaces. The mock broker uses loopback only.

    d=$(mktemp -d "$PWD/wire/direct.XXXXXXXX")
    bash wire/direct.sh "$d" build
    bash wire/sender_test.sh "$d/build"
    bash wire/outputs_test.sh "$d"

## Direct Kafka test

Only for authorized online runs. Skip both prepare and send for offline tests.

    bash wire/direct.sh "$d" prepare 0 1 0

Start the Flink stream with the printed observation and node sapp-2. After
the source is running, execute the following once for this fresh directory.

    bash wire/direct.sh "$d" send


The isolated launcher keeps Sapp inside unshare -ni. Only the producer can
request a connected TCP socket via a private socketpair. The launcher connects
only to 10.26.22.71:9092. The plugin validates the peer and writes V1 records
itself using librdkafka. The replay topic is `flowmind.metrics.test.v1`. This is the only
authorized topic on the shared broker.
Never launch Sapp directly on the host network. Do not replay a completed
capture with the same observation, node and overlapping event time.

## Output switches

The plugin reads three numeric 0/1 switches at startup from the [KAFKA]
section in ./flowsketch_conf/flowsketch.conf. The template defaults are 1 0 0.
The prepare command accepts them in this order for the isolated copy only.
Omit all three arguments to keep the installed configuration.

1. output_to_log writes the statistics and Seal JSONL files.
2. send_kafka_flag enables the Kafka producer.
3. wal_enabled writes FMW1 files. With Kafka off, these are offline exports.
   With Kafka on, the producer uses a durable outbox and replays pending files.

With send_kafka_flag=1, set kafka_brokers (comma-separated host:port entries)
and kafka_topic in [KAFKA]. Both are required in the INI profile and logged
at startup. Replay and the isolated launcher accept only the test destination
above. Only legacy JSON with both fields absent retains that old destination.
Drain pending WALs before changing the destination for an observation and node.

The launch script sets FLOWSKETCH_WIRE_NODE and FLOWSKETCH_WIRE_OBS for wire output.
Only the legacy single-file JSON format can omit all three switches and
select output modes via the environment. An explicit
send_kafka_flag=0 takes precedence over FLOWSKETCH_KAFKA. When logs and WAL are
off, replay skew stays in memory (64 MiB per worker) and the plugin retains
normal Sapp diagnostics. Memory-only Kafka delivery has a 64 MiB payload and
1,024 batch limit and no recovery after process exit. It leaves old WALs alone.
Use 1 1 1 to repeat the original durable test and inspect the two JSONL files.
With 0 1 0, the three-hour fixture received 359 ACKs and Flink returned 218 windows.

## MAAT

Before starting Sapp, scripts/compile_plan.py converts the filters from
flowsketch_conf/policies.json into flowsketch_conf/rules.json. Old JSON profiles
still supply their own filters. tableinfo.conf declares IP_PORT as ip_plus.
The FLOWSKETCH instance uses MAAT_OPT_JSON_FILE_PATH. It does not read the
full/incremental directories. Regenerate rules after editing filters.

## Delivery and recovery with WAL enabled

The reducer commits one FMW1 file per minute, including empty panes. Direct
mode uses ./flowsketch-outbox/<observation>+<node>/ relative to the Sapp copy.
File numbers order commits across epochs. The directory is exclusively locked.
A separate thread checks the header, CRC32C, identity, sequence, Part indexes
and Seal count before sending. It waits for each delivery report, then removes
the file only after the Seal ACK. A crash can duplicate frames. Keep the same
working directory and identities to recover the original frame bytes. Flink
deduplicates on observation, node, epoch and sequence. Do not regenerate old
panes in a new epoch to recover a pending file.

Pending files persist after the 15 s drain deadline. A nonempty queue at
shutdown marks the run invalid. The queue limit is 10,000 committed files and
1 GiB per identity. A full queue fails the reducer. Incomplete .tmp files are
retained and counted toward bytes. A corrupt committed file stops delivery for
that identity. Check run.log and the outbox before attempting recovery.

The offline baseline uses bash wire/replay.sh and bash wire/mock.sh.
See the [Flink job](../../flink/README.md) for consumer settings and reference
results. Keep [the protocol](flowsketch_v1.proto) byte-identical to the
[shared definition](../../proto/flowsketch_v1.proto).

## Offline close-time checks

The close_test.sh suite uses private replay copies with Kafka off. It checks
a single unanswered SYN in replay and platform clock modes, the TCP/UDP pair,
and the three-hour fixture. It compares JSONL with decoded WAL frames and
compares single-worker and two-worker results. Seal flag 256 marks an estimated
close time. Counts survive, but a nonzero window_flags suppresses rates and
means. Flag 64 marks partial time coverage and can coexist with 256.
The synthetic quality.wire.*/0.wal produced by wire_fixture also serves as the
Java test resource samples/quality-0.wal. It contains no capture data.
