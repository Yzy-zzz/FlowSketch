"""Generate a deterministic TCP and UDP replay in the isolated Sapp root."""
import struct
import quic_initial


def records(data):
    if data[:4] != b'\xd4\xc3\xb2\xa1' or struct.unpack_from('<I', data, 20)[0] != 1:
        raise ValueError("Expected a little-endian Ethernet pcap")
    offset = 24
    while offset < len(data):
        sec, us, captured, original = struct.unpack_from('<4I', data, offset)
        end = offset + 16 + captured
        if end > len(data) or captured != original:
            raise ValueError("Truncated frame")
        yield sec * 1000000 + us, data[offset+8:end]
        offset = end


with open("wiki-zh.pcap", "rb") as f:
    wiki = f.read()
with open("dns.pcap", "rb") as f:
    dns = list(records(f.read()))
tcp = list(records(wiki))
if len(tcp) != 684 or len(dns) != 2:
    raise ValueError("Unexpected fixture sizes")
# Put DNS just after the TCP flow. Preserve DNS request/response spacing.
with open("pair.pcap", "wb") as f:
    f.write(wiki)
    for stamp, rest in dns:
        shifted = tcp[-1][0] + 1000000 + (stamp - dns[0][0])
        f.write(struct.pack('<II', *divmod(shifted, 1000000)) + rest)

# Two offline controls for SDK callback flags. Only reorder or repeat whole
# existing frames. Leave the sequence numbers and all wire bytes untouched.
def payload(frame):
    p = bytearray(frame[8:])
    off = 14
    while p[off-2:off] in (b'\x81\x00', b'\x88\xa8'):
        off += 4
    if p[off]>>4 != 4 or p[off+9]!=6:
        return None
    ihl = (p[off]&15)*4
    tcp_start = off+ihl
    size = (p[off+2]*256+p[off+3])-ihl-(p[tcp_start+12]>>4)*4
    if size <= 0:
        return None
    seq = struct.unpack_from(">I",p,tcp_start+4)[0]
    return p[off+12:off+20],seq,size

def fixture(name, rows):
    with open(name+".pcap", "wb") as f:
        f.write(wiki[:24])
        for stamp, rest in rows:
            f.write(struct.pack("<II", *divmod(stamp,1000000))+rest)

# Add a QUIC flow to the TLS + DNS control. Keep pair.pcap unchanged for wire tests.
quic = quic_initial.frame()
with open("pair.pcap", "rb") as f:
    pair = list(records(f.read()))
fixture("sni", pair + [(pair[-1][0] + 1000, struct.pack("<II", len(quic), len(quic)) + quic)])

for i in range(1,len(tcp)-1):
    a,b = payload(tcp[i][1]),payload(tcp[i+1][1])
    if a and b and a[0]==b[0] and a[1]+a[2]==b[1]:
        fixture("tcp-repeat",tcp[:i+1]+tcp[i:])
        swap = [(tcp[i][0],tcp[i+1][1]),(tcp[i+1][0],tcp[i][1])]
        fixture("tcp-swap",tcp[:i]+swap+tcp[i+2:])
        break
else:
    raise ValueError("No adjacent TCP payload frames found")
