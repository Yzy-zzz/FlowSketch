"""Compare one short reference run. Python 2.7/3. Never print domain names."""
from __future__ import print_function
import json
import sys
import time
from collections import defaultdict


def read(path):
    rows = {}
    with open(path) as f:
        for line in f:
            row = json.loads(line)
            key = row["start_ms"], row["id"]
            if key in rows:
                raise ValueError("duplicate window/plan")
            rows[key] = row
    return rows


def compare(report):
    rows = read(report)
    exact = read(report + ".reference.jsonl")
    expected = {k for k, r in rows.items() if "distinct_domain_tls" in r or "top_sni_bytes" in r}
    if not expected or set(exact) not in (expected, set(rows)):
        raise ValueError("reference coverage mismatch")
    summary = defaultdict(list)
    for key in sorted(expected):
        r, ref = rows[key], exact[key]
        if not r["complete"] or r["window_flags"] & ~64:
            raise ValueError("invalid window " + str(key))
        for field in ("flows", "bytes"):
            if field in r and r[field] != ref[field]:
                raise ValueError("input mismatch " + field)
        if r["window_flags"]:
            continue
        n = ref["distinct"]
        h = r.get("distinct_domain_tls")
        if n == 0 and h not in (None, 0):
            raise ValueError("nonzero HLL for empty stream")
        err = abs(float(h) - n) / n if n and h is not None else None
        rank_data = r.get("top_sni_bytes", {})
        items = rank_data.get("items", [])
        if len(items) != len(ref["reported"]) or len(set(x["key"] for x in items)) != len(items):
            raise ValueError("bad ranking")
        hits = ordered = exact_bytes = absolute = maximum = outside = 0
        for i, (item, truth) in enumerate(zip(items, ref["reported"])):
            rank, value = truth["rank_in_exact_top"], truth["exact_bytes"]
            hits += int(rank > 0)
            ordered += int(rank == i + 1)
            exact_bytes += value
            diff = abs(item["estimate"] - value)
            absolute += diff
            maximum = max(maximum, diff)
            outside += int(not item["lower"] <= value <= item["upper"])
        count = ref["top_count"]
        print("UTC=%s plan=%d tls=%d quic=%d exact=%d HLL=%s ARE=%s certain=%s "
              "hits=%d/%d returned=%d same_rank=%d abs_bytes=%d max_abs_B=%d "
              "max_error_bound=%d outside=%d top1_B=%s" % (
                  time.strftime("%Y-%m-%dT%H:%M", time.gmtime(key[0] // 1000)), key[1],
                  ref["tls"], ref["quic"], n, "%.9f" % h if h is not None else "NA",
                  "%.9f%%" % (100 * err) if err is not None else "NA",
                  rank_data.get("boundary_certain", "NA"),
                  hits, count, len(items), ordered, absolute, maximum,
                  rank_data.get("max_error", 0), outside, items[0]["estimate"] if items else "-"))
        summary[key[1]].append((err, count, len(items), hits, ordered, absolute, exact_bytes, outside))
    if not summary:
        raise ValueError("no complete window")
    for plan in sorted(summary):
        errors, count, returned, hits, ordered, absolute, weights, outside = zip(*summary[plan])
        values = [x for x in errors if x is not None]
        print("plan=%d windows=%d nonempty=%d HLL_MAPE=%s HLL_max_ARE=%s hits=%d/%d returned=%d same_rank=%d "
              "returned_bytes_WAPE=%s outside=%d" % (
                  plan, len(errors), len(values),
                  "%.9f%%" % (100 * sum(values) / len(values)) if values else "NA",
                  "%.9f%%" % (100 * max(values)) if values else "NA",
                  sum(hits), sum(count), sum(returned), sum(ordered),
                  "%.9f%%" % (100.0 * sum(absolute) / sum(weights)) if sum(weights) else "NA",
                  sum(outside)))


if __name__ == "__main__":
    compare(sys.argv[1])
