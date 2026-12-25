from __future__ import print_function
import json, os, sys, struct
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))
from flowsketch_config import read_profile, read_policies, system_metrics
with open("log/flowsketch.log") as f:
    log = f.read()
assert "FS ready workers=%s revision=5" % sys.argv[1] in log
assert "FS windows=1 hits=4 errors=0 valid=1" in log
reports = [json.loads(line) for line in open("log/flowsketch.jsonl")]
assert len(reports) == 4
assert all(x["complete"] and x["start_ms"]==1727671020000 for x in reports)
rows = {r["id"]:r for r in reports}
# Expand the two grouped switches. Quality flags are metadata, not metrics.
profile = read_profile()
plan = read_policies(profile)
groups = {"totals": ["flows", "packets", "bytes"],
          "directions": ["c2s_packets", "s2c_packets", "c2s_bytes", "s2c_bytes"]}
for spec in [system_metrics(profile)] + plan["policies"]:
    fields = set()
    for name in spec["metrics"]:
        fields.update(groups.get(name, [name]))
    if spec["id"] == 0:
        assert len(spec["metrics"]) == 27 and len(fields) == 32
    metadata = set(["revision", "start_ms", "window_s", "offline", "id", "complete", "window_flags"])
    if fields.intersection(["avg_bps", "avg_pps"]):
        metadata.add("rate_status")
    actual = set(rows[spec["id"]])
    assert actual == fields | metadata, (spec["id"], actual ^ (fields | metadata))
print("PASS 27 switches, 32 system metrics and exact per-policy field sets")
for key, flows, packets, size in [(0,2,686,613855),(1001,1,684,613578),(1002,2,686,613855),(1003,0,0,0)]:
    r = rows[key]
    assert (r["flows"],r["packets"],r["bytes"]) == (flows,packets,size), r
s = rows[0]
assert (s["c2s_packets"],s["s2c_packets"],s["c2s_bytes"],s["s2c_bytes"]) == (239,447,19103,594752)
assert s["duration_us"] == 6426434
assert all(r["window_flags"]==64 for r in reports)
assert all(v is None for r in reports for k,v in r.items() if k.startswith("avg_"))
assert abs(s["distinct_src_ip"]-2)<0.01 and abs(s["distinct_dst_ip"]-2)<0.01
assert s["distinct_src_port"]==s["distinct_dst_port"]==2
assert s["top_src_ip_bytes"]["items"][0] == dict(key="4:c0a86bd4",estimate=613578,lower=613578,upper=613578)
assert s["top_dst_ip_bytes"]["items"][0]["key"]=="4:0a1c084e"
assert rows[1001]["top_src_ip_bytes"]["items"] == s["top_src_ip_bytes"]["items"][:1]
for plan_id in (0, 1001):
    assert abs(rows[plan_id]["distinct_domain_tls"] - 1) < 0.01
    assert rows[plan_id]["top_sni_bytes"]["items"] == [
        dict(key="zh.wikipedia.org",estimate=613578,lower=613578,upper=613578)]
assert "avg_packet_length" not in rows[1001] and "top_src_ip_bytes" not in rows[1002]
assert rows[1002]["avg_packet_length"]==s["avg_packet_length"] and rows[1003]["avg_packet_length"] is None
def check_hist(h, unit, values):
    bins = [0]*65
    for n in values:
        bins[n.bit_length()] += 1
    assert h["schema"]=="H1" and h["unit"]==unit and h["samples"]==len(values)
    assert h["buckets"]==bins, (unit, bins, h)
    for q in (50,90,95,99):
        interval = None
        if values:
            v = sorted(values)[(len(values)*q+99)//100-1]
            interval = [1 << (v.bit_length()-1), (1 << v.bit_length())-1] if v else [0,0]
        assert h["p%d" % q]==interval

def duration_ms(name):
    with open(name+".pcap","rb") as f:
        f.read(24)
        stamps = []
        while True:
            header = f.read(16)
            if not header:
                break
            sec, us, cap, _ = struct.unpack("<4I",header)
            stamps.append(sec*1000000+us)
            f.read(cap)
    return (stamps[-1]-stamps[0])//1000

assert all(r["revision"]==5 for r in reports)
assert all(sum(r["l7_protocol_bytes"].values()) == r["bytes"] for r in reports if "l7_protocol_bytes" in r)
assert all(sum(r["l7_protocol_packets"].values()) == r["packets"] for r in reports if "l7_protocol_packets" in r)
assert s["rate_status"]=="partial_window"
assert s["avg_bps"] is None and s["avg_pps"] is None
assert s["network_protocol_bytes"]=={"1030":613578,"1041":277}
assert s["network_protocol_packets"]=={"1030":684,"1041":2}
for key in ("distinct_src_ip","distinct_dst_ip"):
    assert abs(s[key+"_v4"]-2)<0.01 and s[key+"_v6"]==0
check_hist(s["duration_hist"],"ms",[duration_ms("wiki-zh"),duration_ms("dns")])
check_hist(s["bytes_per_flow_hist"],"B",[613578,277])
check_hist(s["packets_per_flow_hist"],"packets",[684,2])
assert "network_protocol_bytes" not in rows[1001] and "avg_pps" not in rows[1001]
assert rows[1001]["network_protocol_packets"]=={"1030":684}
assert abs(rows[1001]["distinct_src_ip_v4"]-1)<0.01
check_hist(rows[1001]["bytes_per_flow_hist"],"B",[613578])
assert rows[1002]["duration_hist"]==s["duration_hist"] and rows[1002]["avg_bps"]==s["avg_bps"]
check_hist(rows[1003]["packets_per_flow_hist"],"packets",[])
assert rows[1003]["avg_pps"] is None
print("PASS partial rates and means, v4/v6 protocol histograms and policy selection")
print("PASS workers=%s flows=2 packets=686 bytes=613855 MAAT=4 FI=613578 HLL=2" % sys.argv[1])
