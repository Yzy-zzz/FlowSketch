"""Reconcile the pcap, Sapp's own IP transport totals, and FlowSketch separately."""
from __future__ import print_function
import json
import re
import struct
import sys

pcap = sys.argv[1]
packets = size = skipped = 0
with open(pcap, "rb") as src:
    head = src.read(24)
    assert head[:4] == b'\xd4\xc3\xb2\xa1' and struct.unpack_from("<I", head, 20)[0] == 1
    while True:
        h = src.read(16)
        if not h:
            break
        _, _, cap, orig = struct.unpack("<4I", h)
        p = bytearray(src.read(cap))
        assert len(p) == cap
        pos = 14
        eth = (p[12]<<8) + p[13]
        while eth in (0x8100, 0x88a8):
            eth = (p[pos+2]<<8) + p[pos+3]
            pos += 4
        if eth == 0x0800 and p[pos+9] in (6,17) or eth == 0x86dd and p[pos+6] in (6,17):
            packets += 1
            size += orig
        else:
            skipped += 1
with open("log/flowsketch.jsonl") as f:
    rows = [json.loads(s) for s in f]
system = [r for r in rows if r["id"] == 0]

# Reducer scheduling may split consecutive empty windows into different runs.
# Compare their coverage, without expanding the sparse fixture into millions of rows.
def coverage(path):
    spans = []
    data = []
    with open(path) as seals:
        for line in seals:
            seal = json.loads(line)
            assert seal["kind"] in ("data", "empty") and seal["flags"] in (0, 64)
            start = seal["start_ms"]
            count = seal["count"]
            assert count > 0 and seal["window_s"] == 60 and seal["revision"] == 8
            assert not spans or spans[-1][1] == start
            if seal["kind"] == "data":
                assert count == 1
                data.append(start)
            end = start + count * 60000
            tag = (seal["kind"], seal["flags"])
            if spans and tag == ("empty", 0) and spans[-1][2] == tag:
                spans[-1][1] = end
            else:
                spans.append([start, end, tag])
    assert data == [r["start_ms"] for r in system]
    return spans

spans = coverage("log/flowsketch.seals.jsonl")
if sys.argv[2] == "mixed-single":
    assert spans == coverage("log/mixed/flowsketch.seals.jsonl")
    print("PASS mixed window coverage and flags across worker counts")

for r in system:
    assert sum(r["network_protocol_packets"].values()) == r["packets"]
    assert sum(r["network_protocol_bytes"].values()) == r["bytes"]
    assert sum(r["l7_protocol_bytes"].values()) == r["bytes"]
    assert sum(r["l7_protocol_packets"].values()) == r["packets"]
    if r["window_flags"]:
        assert all(v is None for k,v in r.items() if k.startswith("avg_"))
    else:
        assert abs(r["avg_bps"]-8.0*r["bytes"]/r["window_s"])<1e-8
        assert abs(r["avg_pps"]-float(r["packets"])/r["window_s"])<1e-8
    for key in ("distinct_src_ip","distinct_dst_ip"):
        assert abs(r[key]-r[key+"_v4"]-r[key+"_v6"])<1e-8
    for key in ("duration_hist","bytes_per_flow_hist","packets_per_flow_hist"):
        assert len(r[key]["buckets"])==65
        assert sum(r[key]["buckets"])==r[key]["samples"]==r["flows"]
    if sys.argv[2]=="http_base_ipv6":
        assert r["network_protocol_packets"]=={"1542":13}
        assert r["network_protocol_bytes"]=={"1542":4391}
        for key in ("distinct_src_ip","distinct_dst_ip"):
            assert r[key+"_v4"]==0 and abs(r[key+"_v6"]-1)<0.01
observed = sum(x["packets"] for x in system)
raw = sum(x["bytes"] for x in system)
flows = sum(x["flows"] for x in system)
log = open("log/flowsketch.log").read()
closes = re.findall(r"tcp_close=(\d+) udp_close=(\d+)", log)
assert len(closes) == (1 if sys.argv[2]=="mixed-single" else 2)
assert flows == sum(int(t)+int(u) for t,u in closes)
assert system and all(x["complete"] for x in rows)
assert "errors=0 valid=1" in log and ", FATAL, " not in log
with open("sysinfo.log") as f:
    stats = f.read()
    summary = stats.split("SND-PKT")[0]
def layer(name):
    m = re.search(r"^" + name + r"\s+(\d+)\s+(\d+)", summary, re.M)
    assert m, name
    return tuple(map(int, m.groups()))
accepted = layer("TCP")[0] + layer("UDP")[0]
drop = layer("Sapp_Drop")[0]
# TCP/UDP recognition happens before stream creation. A capture starting
# mid-connection can contribute to TCP totals without producing a CLOSE.
streams = re.findall(r"^(?:TCP|UDP)_(?:DOU|C2S|S2C)\s+(\d+)\s+\S+\s+(\d+)", stats, re.M)[:6]
assert len(streams) == 6
stream_flows = sum(int(n) for n, _ in streams)
stream_packets = sum(int(n) for _, n in streams)
tag = sys.argv[2]
msg = ("%s flows=%d pcap=%d transport=%d dropped=%d stream=%d flowsketch=%d bytes=%d/%d" %
       (tag, flows, packets, accepted, drop, stream_packets, observed, raw, size))
print(msg)
with open("log/" + tag + "/coverage.log", "w") as out:
    out.write(msg + "\n")
assert not skipped and layer("Raw") == (packets, size)
assert accepted + drop == packets and accepted >= stream_packets
assert stream_packets == observed and stream_flows == flows, "FlowSketch differs from Sapp streams"
# Keep the fixture-specific upstream gaps visible and fail on any change.
# Distinguish Sapp_Drop, TCP/UDP without a stream and missing frame bytes.
expected = {"http": (0, 7, 4119), "mixed": (25, 0, 1650), "mixed-relaxed": (25, 0, 1650),
            "mixed-single": (25, 0, 1650)}
assert (drop, accepted-stream_packets, size-raw) == expected.get(tag, (0, 0, 0)), "coverage changed"
if drop:
    details = stats.split("Drop_by_sapp", 1)[-1].splitlines()[1:15]
    for line in details:
        if not line.strip() or line.startswith("*"):
            break
        if re.search(r"\s25\s", line):
            print("Sapp drop detail:", line.strip()[:88])
