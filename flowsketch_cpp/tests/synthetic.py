"""Ethernet, IPv4 and TCP helpers for the isolated synthetic Sapp replays."""
import struct


def checksum(data):
    data += b"\0" * (len(data) % 2)
    value = sum(struct.unpack("!%dH" % (len(data) // 2), data))
    while value >> 16:
        value = (value >> 16) + (value & 65535)
    return 65535 - value


def ipv4(src, dst, protocol, data, reverse=False):
    mac1, mac2 = b"\x02\0\0\0\0\x01", b"\x02\0\0\0\0\x02"
    eth = (mac2 + mac1 if not reverse else mac1 + mac2) + b"\x08\x00"
    ip = struct.pack("!BBHHHBBHII", 0x45, 0, len(data) + 20, 1, 0, 64, protocol, 0, src, dst)
    return eth + ip[:10] + struct.pack("!H", checksum(ip)) + ip[12:] + data


def tcp(seq, ack, flags, data=b"", reverse=False, client=0xc0000201, server=0xc6336403,
        sport=41000, port=443):
    src, dst, sport, dport = (server, client, port, sport) if reverse else (client, server, sport, port)
    seg = struct.pack("!HHIIBBHHH", sport, dport, seq, ack, 0x50, flags, 8192, 0, 0) + data
    pseudo = struct.pack("!IIHH", src, dst, 6, len(seg))
    return ipv4(src, dst, 6, seg[:16] + struct.pack("!H", checksum(pseudo + seg)) + seg[18:], reverse)


def write_pcap(path, packets):
    with open(path, "wb") as f:
        f.write(struct.pack("<IHHIIII", 0xa1b2c3d4, 2, 4, 0, 0, 65535, 1))
        for index, packet in enumerate(packets):
            f.write(struct.pack("<4I", 1727671020, index * 1000, len(packet), len(packet)) + packet)
