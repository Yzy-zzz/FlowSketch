"""Convert the lab's multi-interface Ethernet pcapng to classic pcap for Sapp."""
from __future__ import print_function
import struct


def frames(data):
    pos = 0
    resolutions = []
    while pos < len(data):
        kind, length = struct.unpack_from("<II", data, pos)
        assert length >= 12 and length % 4 == 0
        block = data[pos:pos+length]
        assert len(block) == length and struct.unpack_from("<I", block, length-4)[0] == length
        pos += length
        if kind == 0x0a0d0d0a:
            assert struct.unpack_from("<I", block, 8)[0] == 0x1a2b3c4d
            resolutions = []
        elif kind == 1:
            assert struct.unpack_from("<H", block, 8)[0] == 1, "expected Ethernet"
            scale = 1000000
            off = 16
            while off < length-4:
                code, size = struct.unpack_from("<HH", block, off)
                off += 4
                if code == 0:
                    break
                if code == 9:
                    r = struct.unpack_from("B", block, off)[0]
                    scale = (2 if r & 128 else 10) ** (r & 127)
                if code == 14:
                    assert struct.unpack_from("<q", block, off)[0] == 0
                off += (size + 3) & ~3
            resolutions.append(scale)
        elif kind == 6:
            idx, high, low, cap, wire = struct.unpack_from("<5I", block, 8)
            assert cap <= wire and cap <= 262144 and 28+cap <= length-4
            stamp = ((high << 32) + low)*1000000 // resolutions[idx]
            yield stamp, block[28:28+cap], wire
        elif kind in (2, 3):
            raise ValueError("Unsupported packet block")


with open("merged_all.pcap", "rb") as src, open("mixed.pcap", "wb") as dst:
    dst.write(struct.pack("<IHHIIII", 0xa1b2c3d4, 2, 4, 0, 0, 262144, 1))
    count = 0
    for ts, frame, orig in frames(src.read()):
        dst.write(struct.pack("<4I", ts//1000000, ts%1000000, len(frame), orig))
        dst.write(frame)
        count += 1
    assert count
    print("Ethernet pcapng converted: %d frames" % count)
