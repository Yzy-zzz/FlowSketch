"""Small offline Sapp fixture for containers without historical captures."""
from __future__ import print_function
import json
import re
import struct
import sys
from quic_initial import frame as quic_frame


def checksum(data):
    data += b"\0" * (len(data) % 2)
    value = sum(struct.unpack("!%dH" % (len(data) // 2), data))
    while value >> 16:
        value = (value >> 16) + (value & 65535)
    return 65535 - value


def ipv4(src, dst, protocol, data):
    mac1, mac2 = b"\x02\0\0\0\0\x01", b"\x02\0\0\0\0\x02"
    eth = (mac2 + mac1 if src == client else mac1 + mac2) + b"\x08\x00"
    ip = struct.pack("!BBHHHBBHII", 0x45, 0, len(data) + 20, 1, 0, 64, protocol, 0, src, dst)
    return eth + ip[:10] + struct.pack("!H", checksum(ip)) + ip[12:] + data


def tcp(seq, ack, flags, data=b"", reverse=False):
    src, dst, sport, dport = (server, client, 443, 41000) if reverse else (client, server, 41000, 443)
    seg = struct.pack("!HHIIBBHHH", sport, dport, seq, ack, 0x50, flags, 8192, 0, 0) + data
    pseudo = struct.pack("!IIHH", src, dst, 6, len(seg))
    return ipv4(src, dst, 6, seg[:16] + struct.pack("!H", checksum(pseudo + seg)) + seg[18:])


def vector(data):
    return struct.pack("!H", len(data)) + data


def client_hello(name):
    # TLS 1.2 ClientHello with a single host_name extension.
    sni = b"\0\0" + vector(vector(b"\0" + vector(name)))
    hello = b"\x03\x03" + b"R" * 32 + b"\0" + vector(b"\0\x2f") + b"\x01\0" + vector(sni)
    handshake = b"\x01" + struct.pack("!I", len(hello))[1:] + hello
    return b"\x16\x03\x01" + vector(handshake)


# Use a different address pair from quic_frame() so Sapp can split the workers.
client, server = 0xc0000201, 0xc6336403
dns = struct.pack("!6H", 1, 0x0100, 1, 0, 0, 0) + b"\x07example\x03org\0\0\x01\0\x01"
shared = sys.argv[2:] == ["shared"]
tls_name = b"EXAMPLE.COM." if shared else b"Flowsketch.Example"
packets = [
    tcp(100, 0, 2), tcp(200, 101, 18, reverse=True), tcp(101, 201, 16),
    tcp(101, 201, 24, client_hello(tls_name)), quic_frame(),
    ipv4(client, server, 17, struct.pack("!4H", 43000, 53, 8 + len(dns), 0) + dns),
]

if sys.argv[1] == "generate":
    with open("shared-sni.pcap" if shared else "smoke.pcap", "wb") as f:
        f.write(struct.pack("<IHHIIII", 0xa1b2c3d4, 2, 4, 0, 0, 65535, 1))
        for index, packet in enumerate(packets):
            f.write(struct.pack("<4I", 1727671020, index * 1000, len(packet), len(packet)) + packet)
elif sys.argv[1] == "check":
    with open("log/flowsketch.log") as f:
        log = f.read()
    counts = re.findall(r"tls_close=(\d+) quic_close=(\d+) store_errors=(\d+)", log)
    assert [sum(map(int, column)) for column in zip(*counts)] == [1, 1, 0], counts
    if shared:
        assert sorted(counts) == [("0", "1", "0"), ("1", "0", "0")], counts
    with open("log/flowsketch.jsonl") as f:
        rows = {r["id"]: r for r in map(json.loads, f)}
    row = rows[0]
    totals = row["flows"], row["packets"], row["bytes"]
    assert row["complete"] and totals == (3, len(packets), sum(map(len, packets))), totals
    # Raw IDs for the replay image. The collector never maps them to names.
    l7 = {"68": sum(map(len, packets[:4])), "2521": len(packets[4])}
    assert rows[1001]["l7_protocol_bytes"] == l7, rows[1001]["l7_protocol_bytes"]
    l7["32"] = len(packets[5])
    assert row["l7_protocol_bytes"] == l7, row["l7_protocol_bytes"]
    assert rows[1001]["l7_protocol_packets"] == {"68":4, "2521":1}
    assert row["l7_protocol_packets"] == {"68":4, "2521":1, "32":1}
    sizes = ([("example.com", sum(map(len, packets[:5])))] if shared else
             [("example.com", len(packets[4])), ("flowsketch.example", sum(map(len, packets[:4])))])
    expected = [dict(key=key, estimate=size, lower=size, upper=size) for key, size in sizes]
    for plan, limit in [(0, 10), (1001, 1)]:
        assert rows[plan]["revision"] == 5 and abs(rows[plan]["distinct_domain_tls"] - len(sizes)) < 0.01
        assert sum(rows[plan]["l7_protocol_bytes"].values()) == rows[plan]["bytes"]
        assert sum(rows[plan]["l7_protocol_packets"].values()) == rows[plan]["packets"]
        assert rows[plan]["top_sni_bytes"] == dict(items=expected[:limit], max_error=0,
                                                  boundary_certain=True), rows[plan]["top_sni_bytes"]
    for plan in (1002, 1003):
        assert "l7_protocol_bytes" not in rows[plan] and "l7_protocol_packets" not in rows[plan]
        assert "distinct_domain_tls" not in rows[plan] and "top_sni_bytes" not in rows[plan]
    for metric in ("l7_protocol_bytes", "l7_protocol_packets"):
        print(metric, "system and policy 1001", row[metric], rows[1001][metric])
    print("PASS: TLS and QUIC SNI, DNS control, flows/packets/bytes", totals, expected)
else:
    raise ValueError("expected generate or check")
