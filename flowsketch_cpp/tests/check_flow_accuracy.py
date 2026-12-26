"""Check full revision 3/4/5/6/7/8 reports against enable_accuracy output. No address or name output."""
from __future__ import division, print_function
import collections
import json
import math
import sys
import time
from check_sni_accuracy import read

EXACT = ("flows", "packets", "bytes", "c2s_packets", "s2c_packets", "c2s_bytes", "s2c_bytes",
         "duration_us", "distinct_src_port", "distinct_dst_port",
         "network_protocol_bytes", "network_protocol_packets", "l7_protocol_bytes", "l7_protocol_packets")
RATIOS = ("avg_packet_length", "avg_bytes_per_flow", "avg_packets_per_flow", "avg_bps", "avg_pps")
HLL = ("distinct_src_ip", "distinct_dst_ip", "distinct_src_ip_v4", "distinct_src_ip_v6",
       "distinct_dst_ip_v4", "distinct_dst_ip_v6", "distinct_domain_tls", "distinct_domain_http")
TOP = ("top_src_ip_bytes", "top_dst_ip_bytes", "top_sni_bytes", "top_host_bytes", "top_host_requests")
HIST = ("duration_hist", "bytes_per_flow_hist", "packets_per_flow_hist")
METRICS = EXACT + RATIOS + HLL + TOP + HIST


def require(valid, message):
    if not valid:
        raise ValueError(message)


def rate(num, den):
    return None if not den else num / den


def percent(num, den):
    return "%.7f%%" % (100 * num / den) if den else "NA"


def compare_top(data, ref, name):
    field = "exact_requests" if name == "top_host_requests" else "exact_bytes"
    items = data["items"]
    require(len(items) == len(ref["reported"]) == len(set(i["key"] for i in items)), "rank keys")
    require(items == sorted(items, key=lambda x: (-x["estimate"], x["key"])), "rank order")
    result = collections.Counter(expected=ref["top_count"], returned=len(items),
                                 certain=int(data["boundary_certain"]), windows=1)
    for i, (item, truth) in enumerate(zip(items, ref["reported"])):
        n, rank = truth[field], truth["rank_in_exact_top"]
        result["hit"] += int(rank > 0)
        result["ordered"] += int(rank == i + 1)
        result["absolute_error"] += abs(item["estimate"] - n)
        result["weight"] += n
        result["outside"] += int(not item["lower"] <= n <= item["upper"])
    return result


def compare_hist(data, ref, truth, unit):
    require(data["unit"] == unit and data["schema"] == "H1", "histogram definition")
    require(data["samples"] == ref["samples"] == truth, "sample count")
    require(data["buckets"] == ref["buckets"] and sum(data["buckets"]) == truth, "histogram bins")
    covered = 0
    for p in ("p50", "p90", "p95", "p99"):
        value, bounds = ref[p], data[p]
        if not truth:
            require(value is None and bounds is None, "empty quantile")
            continue
        bits = value.bit_length()
        expected = [1 << (bits-1) if bits else 0, (1 << bits) - 1]
        require(bounds == expected and bounds[0] <= value <= bounds[1], "quantile interval " + p)
        covered += 1
    return covered


def compare(path):
    rows = read(path)
    refs = read(path + ".reference.jsonl")
    require(rows and set(rows) == set(refs), "window or plan coverage")
    ids = set(i for _, i in rows)
    require(0 in ids and len(rows) == len(ids) * len(set(t for t, _ in rows)), "missing plan row")
    counts = collections.defaultdict(collections.Counter)
    tops = collections.defaultdict(collections.Counter)
    errors = collections.defaultdict(list)
    included = collections.Counter()
    partial = collections.Counter()
    observed = collections.defaultdict(set)
    for key in sorted(rows):
        stamp, plan = key
        r, ref = rows[key], refs[key]
        require(r["complete"] and r["window_flags"] in (0,64), "invalid data %r" % (key,))
        if not plan:
            required = set(METRICS)
            if r["revision"] < 4:
                required.remove("l7_protocol_bytes")
            if r["revision"] < 5:
                required.remove("l7_protocol_packets")
            if r["revision"] < 6:
                required.difference_update(("distinct_domain_http", "top_host_bytes"))
            if r["revision"] < 7:
                required.remove("top_host_requests")
            require(required <= set(r), "system requires all metrics")
        if "l7_protocol_bytes" in r:
            require(sum(r["l7_protocol_bytes"].values()) == ref["bytes"], "L7 byte coverage")
        if "l7_protocol_packets" in r:
            require(sum(r["l7_protocol_packets"].values()) == ref["packets"], "L7 packet coverage")
        fields = set(r).intersection(METRICS)
        for name in fields.intersection(EXACT):
            require(r[name] == ref[name], "%s mismatch %r" % (name, key))
        if r["window_flags"]:
            require(all(r[name] is None for name in fields.intersection(RATIOS)), "partial average")
            partial[plan] += 1
            continue
        included[plan] += 1
        observed[plan].update(fields)
        count = counts[plan]
        count["exact"] += len(fields.intersection(EXACT))
        count["flows"] += ref["flows"]
        count["bytes"] += ref["bytes"]
        count["packets"] += ref["packets"]
        b, p, f, w = ref["bytes"], ref["packets"], ref["flows"], r["window_s"]
        derived = (rate(b,p), rate(b,f), rate(p,f), rate(8*b,w), rate(p,w))
        for name, value in zip(RATIOS, derived):
            if name not in fields:
                continue
            actual = r[name]
            if value is None:
                require(actual is None, "empty average")
                continue
            require(actual is not None and abs(actual-value) <= 1e-12 * max(1,abs(value)), name)
            errors[plan, name].append(abs(actual-value) / value if value else 0)
            count["derived"] += 1
        for name in fields.intersection(HLL):
            target = ref["distinct"] if name == "distinct_domain_tls" else ref[name]
            actual = r[name]
            require(actual >= 0 and not math.isinf(actual), "bad HLL estimate")
            if target:
                errors[plan, name].append(abs(actual-target) / target)
            else:
                require(actual == 0, "HLL for empty set")
                count[name + "_empty"] += 1
        for name in fields.intersection(TOP):
            truth = ref if name == "top_sni_bytes" else ref[name]
            tops[plan, name].update(compare_top(r[name], truth, name))
        for name, unit in zip(HIST, ("ms","B","packets")):
            if name in fields:
                count["covered"] += compare_hist(r[name], ref[name], f, unit)
                count["bins"] += 65
        if plan == 0:
            print("UTC", time.strftime("%Y-%m-%dT%H:%M",time.gmtime(stamp//1000)),
                  "flows", f, "bytes", b, "packets", p, "src/dst ports", ref["distinct_src_port"],
                  ref["distinct_dst_port"], "protocol packets", json.dumps(ref["network_protocol_packets"]))
            print("  exact/estimated", " ".join("%s=%d/%.4f" % (
                name,ref["distinct"] if name=="distinct_domain_tls" else ref[name],r[name]) for name in HLL if name in fields))
            print("  p95", " ".join("%s=%s in %s" % (name,ref[name]["p95"],r[name]["p95"]) for name in HIST))
    require(included[0] > 0, "no complete windows")
    for plan in sorted(ids):
        print("plan",plan,"complete windows",included[plan],"partial excluded",partial[plan],
              "metrics",len(observed[plan]),"checks",json.dumps(dict(counts[plan]), sort_keys=True))
        for name in RATIOS + HLL:
            if name not in observed[plan]:
                continue
            e = errors[plan,name]
            print(" ",name,"nonempty",len(e),"MAPE",percent(sum(e),len(e)),
                  "max_relative",("%.6g%%" % (100 * max(e))) if e else "NA")
        for name in TOP:
            if name not in observed[plan]:
                continue
            t = tops[plan,name]
            print(" ",name,"hits %d/%d returned %d same_rank %d WAPE %s outside %d certain %d/%d" %
                  (t["hit"],t["expected"],t["returned"],t["ordered"],percent(t["absolute_error"],t["weight"]),
                   t["outside"],t["certain"],t["windows"]))


if __name__ == "__main__":
    compare(sys.argv[1])
