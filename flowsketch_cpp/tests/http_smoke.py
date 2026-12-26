"""Synthetic HTTP/1.1 keep-alive, split headers and controls. Python 2.7 / 3."""
from __future__ import print_function
import json
import re
import sys
from synthetic import tcp, write_pcap


def request(host, method=b"GET", target=b"/", extra=b""):
    header = b"" if host is None else b"hOsT: " + host + b"\r\n"
    return method + b" " + target + b" HTTP/1.1\r\n" + header + extra + b"\r\n"


def response(size):
    return b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % size + b"x" * size


def connection(n, messages):
    def segment(seq, ack, flags, data=b"", reverse=False):
        return tcp(seq, ack, flags, data, reverse, client=0xc0a86bd4 if not n else 0xc0000200+n,
                   sport=42000+n, port=80)
    packets = [segment(100, 0, 2), segment(200, 101, 18, reverse=True), segment(101, 201, 16)]
    c, s = 101, 201
    for chunks, reply in messages:
        for data in chunks:
            packets.append(segment(c, s, 24, data))
            c += len(data)
        if reply:
            packets.append(segment(s, c, 24, reply, True))
            s += len(reply)
    return packets


def size(packets):
    return sum(map(len, packets))


# Use actual Ethernet lengths. Only the middle response has a large body.
def aba():
    first = request(b"A.Example.:80")
    middle = request(b"b.example")
    last = request(b"a.example")
    replies = (response(1), response(120), response(1))
    pad = 900 - 9 * 54 - sum(map(len, (first, middle, last) + replies))
    assert pad >= 5
    first = first[:-2] + b"X: " + b"x" * (pad-5) + b"\r\n\r\n"
    packets = connection(0, [([first], replies[0]), ([middle], replies[1]), ([last], replies[2])])
    assert size(packets) == 900
    return packets


def cases():
    base = aba()
    yield "http-aba", base, {"a.example": 219, "b.example": 195}, {"a.example": 2, "b.example": 1}, (3, 3, 0, 0, 1, 1)
    # Split one Host value between two TCP segments. Duplicate Host in the same
    # request must not count as two requests. Different messages share one key.
    split = request(b"A.EXAMPLE:8080", b"POST", extra=b"Content-Length: 0\r\n")
    pos = split.index(b"EXAMPLE") + 2
    second = connection(3, [([split[:pos], split[pos:]], response(3)),
                            ([request(b"c.example", extra=b"Host: ignored.example\r\n")], response(4))])
    missing = connection(2, [([request(None, target=b"http://no-header.example/path")],
                              b"HTTP/1.1 200 OK\r\nHost: response.example\r\nContent-Length: 0\r\n\r\n")])
    invalid = connection(1, [([request(b"192.0.2.8:80")], response(0)),
                             ([request(b"bad.example:65536")], response(0))])
    proxy = connection(4, [([request(b"tunnel.example:443", b"CONNECT", b"tunnel.example:443")], None)])
    # One large response puts B first by bytes but A remains first by requests.
    large = connection(5, [([request(b"B.Example:80")], response(900))])
    def payload(pkts):
        return sum(len(packet) - 54 for packet in pkts)
    expected = {"a.example": 219 + len(split) + len(response(3)), "b.example": 195 + payload(large),
                "c.example": payload(second[-2:]), "tunnel.example": payload(proxy)}
    requests = {"a.example": 3, "b.example": 2, "c.example": 1, "tunnel.example": 1}
    yield "http-mixed", base + second + missing + invalid + proxy + large, expected, requests, (10, 7, 2, 1, 4, 2)


def check(tag, packets, expected, requests, callbacks):
    with open("log/flowsketch.log") as f:
        log = f.read()
    counts = re.findall(r"FS http worker=\d+ entries=(\d+) fields=(\d+) valid=(\d+) invalid=(\d+) "
                        r"duplicates=(\d+) closes=(\d+) multi=(\d+) store_errors=(\d+)", log)
    sums = tuple(sum(map(int, col)) for col in zip(*counts))
    with open("log/flowsketch.jsonl") as f:
        rows = {row["id"]: row for row in map(json.loads, f)}
    row = rows[0]
    items = row["top_host_bytes"]["items"]
    assert row["top_host_bytes"]["attribution"] == "http_message_bytes"
    weights = {i["key"]: i["estimate"] for i in items}
    top = row["top_host_requests"]
    assert "attribution" not in top and top["max_error"] == 0
    assert top["items"] == [dict(key=k, estimate=n, lower=n, upper=n)
                            for k, n in sorted(requests.items(), key=lambda kv: (-kv[1], kv[0]))]
    assert sum(requests.values()) == sums[2]
    print(tag, "entries/fields/valid/invalid/duplicates/closes/multi/errors", sums,
          "flows/packets/bytes", (row["flows"], row["packets"], row["bytes"]),
          "directions", (row["c2s_bytes"], row["s2c_bytes"]), "bytes", weights, "requests", requests)
    assert sums[1:] == callbacks + (0,) and sums[0] >= sums[1], counts
    if tag == "http-aba":
        assert sums[0] == 21, counts  # Host, two lines and four state changes per transaction
    else:
        assert items[0]["key"] == "b.example" and top["items"][0]["key"] == "a.example"
        if len(counts) == 2:
            assert sorted(int(c[6]) for c in counts) == [1, 1], counts  # a.example on both workers
    assert row["complete"] and row["revision"] == 8 and row["window_flags"] == 64
    assert row["flows"] == (1 if tag == "http-aba" else 6)
    assert row["bytes"] == size(packets) and row["packets"] == len(packets)
    assert abs(row["distinct_domain_http"] - len(expected)) < .01
    assert weights == expected and sum(weights.values()) <= row["bytes"], expected
    billing = re.findall(r"assigned_bytes=(\d+) unassigned_bytes=(\d+) missed_boundaries=(\d+)", log)
    billed, unknown, missed = [sum(map(int, col)) for col in zip(*billing)]
    assert billed == sum(weights.values()) and not missed and billed + unknown == size(packets) - 54*len(packets)
    assert all(i["lower"] == i["upper"] == i["estimate"] for i in items)
    assert rows[1001]["flows"] == 1 and rows[1001]["bytes"] == 900
    assert abs(rows[1001]["distinct_domain_http"] - 2) < .01
    assert rows[1001]["top_host_bytes"]["items"] == [dict(key="a.example", lower=219, upper=219, estimate=219)]
    assert rows[1001]["top_host_requests"]["items"] == [dict(key="a.example", lower=2, upper=2, estimate=2)]
    assert not row["distinct_domain_tls"] and not row["top_sni_bytes"]["items"]
    for p in (1002, 1003):
        assert "distinct_domain_http" not in rows[p] and "top_host_bytes" not in rows[p]
        assert "top_host_requests" not in rows[p]
    if "accuracy" in sys.argv:
        with open("log/flowsketch.jsonl.reference.jsonl") as f:
            refs = {r["id"]: r for r in map(json.loads, f)}
        assert refs[0]["distinct_domain_http"] == len(expected)
        assert [i["exact_bytes"] for i in refs[0]["top_host_bytes"]["reported"]] == sorted(expected.values(), reverse=True)
        from check_flow_accuracy import compare_top
        result = compare_top(top, refs[0]["top_host_requests"], "top_host_requests")
        assert result["ordered"] == len(requests) and result["absolute_error"] == result["outside"] == 0
    print("PASS", tag, "HTTP Host, policy and byte conservation")


if __name__ == "__main__":
    selected = list(cases())
    if sys.argv[1] == "check" and sys.argv[2] not in [c[0] for c in selected]:
        raise ValueError("unknown HTTP fixture")
    for case in selected:
        if sys.argv[1] == "generate":
            write_pcap(case[0]+".pcap", case[1])
        elif sys.argv[1:3] == ["check", case[0]]:
            check(*case)
