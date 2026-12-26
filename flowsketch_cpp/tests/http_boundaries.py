"""Original HTTP/1.1 GDB fixtures. Compute the oracle before segmenting the messages."""
from __future__ import print_function
import gzip
import io
import json
import re
import sys
from collections import Counter
from http_smoke import aba, request, response, tcp, write_pcap

packets = aba()
weights = Counter({"a.example": 219, "b.example": 195})
requests = Counter({"a.example": 2, "b.example": 1})
missing = 0


def req(n, method=b"GET", extra=b""):
    return request(b"n%d.example" % n, method, extra=extra)


def case(n, pairs, segments=None, fin=False):
    """pairs are complete request/response bytes. segments specify TCP delivery order."""
    global missing
    for q, r in pairs:
        field = re.search(b"(?i)\r\nhost: ([^:\r]+)", q)
        if field:
            key = field.group(1).decode("ascii").lower()
            weights[key] += len(q) + len(r)
            requests[key] += 1
        else:
            missing += len(q) + len(r)
    if segments is None:
        segments = [(d, msg) for pair in pairs for d, msg in enumerate(pair, 1) if msg]
    for d in (1, 2):
        assert b"".join(x for direction, x in segments if direction == d) == b"".join(pair[d-1] for pair in pairs)

    def add(seq, ack, flags, data=b"", reverse=False):
        packets.append(tcp(seq, ack, flags, data, reverse, client=0xc0000200+n, sport=42000+n, port=80))
    a, b = 101, 201
    add(100, 0, 2)
    add(200, 101, 18, b"", True)
    add(a, b, 16)
    for direction, piece in segments:
        if direction == 1:
            add(a, b, 24, piece)
            a += len(piece)
        else:
            add(b, a, 24, piece, True)
            b += len(piece)
    if fin:
        add(b, a, 17, b"", True)
        add(a, b+1, 17)
        add(b+1, a+1, 16, b"", True)


q = req(1, b"POST", b"Content-Length: 11\r\n") + b"hello world"
r = response(29)
case(1, [(q,r)], [(1,q[:-7]), (1,q[-7:]), (2,r[:-27]), (2,r[-27:-19]), (2,r[-19:])])
q, r = req(2), response(9)
case(2, [(q,r)], [(1,q[:24]), (1,q[24:]), (2,r[:25]), (2,r[25:])])
h = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
c = b"3\r\nabc\r\n5\r\n12345\r\n0\r\n\r\n"
case(3, [(req(3),h+c)])
case(4, [(req(4),h+c)], [(1,req(4)), (2,h+c[:5]), (2,c[5:14]), (2,c[14:])])
case(5, [(req(5),response(3)), (req(55),response(17))],
     [(1,req(5)+req(55)), (2,response(3)+response(17))])
case(6, [(req(6,b"HEAD"),b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\n\r\n")])
case(7, [(req(7),response(100)[:-93])], fin=True)
r = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nhello"
case(8, [(req(8),r+b"world")], [(1,req(8)), (2,r), (2,b"world")], fin=True)
case(9, [(req(9), b"")])
f = io.BytesIO()
with gzip.GzipFile(fileobj=f, mode="wb", mtime=0) as z:
    z.write(b"z"*400)
gz = f.getvalue()
case(10, [(req(10),b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n" % len(gz)+gz)])
case(11, [(req(11),b"HTTP/1.1 204 No Content\r\n\r\n")])
q = req(12, b"POST", b"Content-Length: 5\r\nExpect: 100-continue\r\n")
r = b"HTTP/1.1 100 Continue\r\n\r\n"
case(12, [(q+b"12345",r+response(4))], [(1,q), (2,r), (1,b"12345"), (2,response(4))])
case(13, [(req(13,b"POST",b"Content-Length: 4\r\n")+b"abcd",response(11))])
case(14, [(req(14),response(7))], [(1,req(14)[:-1]), (1,b"\n"), (2,response(7))])
case(15, [(req(15),response(12)[:-12]+b"b"*12)], [(1,req(15)), (2,b"HTTP/1.1 200 OK\r\n"),
                                    (2,b"Content-Length: 12\r\n"), (2,b"\r\n"+b"b"*12)])

r1, r2 = response(3), response(27)
q1, q3 = req(16), req(76)
q2 = req(66,b"POST",b"Content-Length: 5\r\n")+b"abcde"
case(16, [(q1,h+c), (q2,r2), (q3,r1)], [(1,q1), (2,h+c[:5]), (2,c[5:]), (1,q2[:-2]),
                                        (1,q2[-2:]), (2,r2[:42]), (2,r2[42:]), (1,q3), (2,r1)])
pair = [(q1,r1), (q3,r2)]
case(17, pair, [(1,q1), (2,r1), (1,q3[:10]), (1,q3[10:]), (2,r2)])
case(18, pair, [(1,q1), (2,r1), (1,q3), (2,r2[:12]), (2,r2[12:])])
case(19, [(q1,h+c), (q3,r2)], [(1,q1+q3), (2,h+c+r2)])
case(20, [(q1,r1), (request(None),r2), (q3,response(4))])
case(21, pair, [(1,q1+q3[:10]), (1,q3[10:]), (2,r1+r2[:11]), (2,r2[11:])])
case(22, pair, [(1,q1+q3[:26]), (1,q3[26:]), (2,r1+r2[:25]), (2,r2[25:])])
case(23, [(req(23,b"POST",b"Transfer-Encoding: chunked\r\n")+c,response(21)), (q3,r1)])
case(24, [(q1,response(600)), (q3,r1), (q3,r1)])
case(25, pair)
packets.insert(-2, packets[-3])  # Retransmit without adding weight to the HTTP oracle.

if sys.argv[1] == "generate":
    write_pcap("http-boundaries.pcap", packets)
elif sys.argv[1] == "check":
    with open("log/flowsketch.jsonl") as f:
        row = next(x for x in map(json.loads, f) if x["id"] == 0)
    assert (row["flows"], row["packets"], row["bytes"]) == (26, len(packets), sum(map(len, packets)))
    for name, expected in (("top_host_bytes", weights), ("top_host_requests", requests)):
        rank = row[name]
        actual = {i["key"]: i["estimate"] for i in rank["items"]}
        assert rank["max_error"] == 0 and actual == expected, (name, actual, expected)
    with open("log/flowsketch.log") as f:
        counts = re.findall(r"assigned_bytes=(\d+) unassigned_bytes=(\d+) missed_boundaries=(\d+)", f.read())
    assert [sum(map(int, col)) for col in zip(*counts)] == [sum(weights.values()), missing, 0]
    print("PASS HTTP boundaries: 26 flows, 22 hosts, assigned", sum(weights.values()), "unassigned", missing)
