"""Build the isolated MAAT table from the same snapshot read by the plugin."""
import json
import socket
import struct
from flowsketch_config import read_profile, read_policies

def network(cidr):
    ip, prefix = cidr.split('/')
    n = int(prefix)
    if not 0 <= n <= 32:
        raise ValueError(cidr)
    mask = (0xffffffff << (32 - n)) & 0xffffffff
    value = struct.unpack('!I', socket.inet_pton(socket.AF_INET, ip))[0]
    if value & ~mask:
        raise ValueError("Host bits set: " + cidr)
    return ip, socket.inet_ntoa(struct.pack('!I', mask))

def ports(span):
    lo, hi = span
    if not (isinstance(lo, int) and isinstance(hi, int) and 0 <= lo <= hi <= 65535):
        raise ValueError(span)
    return str(lo), str(hi)

plan = read_policies(read_profile())
rules = []
for spec in plan["filters"]:
    if set(spec) - set(["id","policies","src_cidr","dst_cidr","src_port","dst_port"]):
        raise ValueError("Unsupported filter field")
    cid = spec["id"]
    src, smask = network(spec.get("src_cidr", "0.0.0.0/0"))
    dst, dmask = network(spec.get("dst_cidr", "0.0.0.0/0"))
    s1, s2 = ports(spec.get("src_port", [0,65535]))
    d1, d2 = ports(spec.get("dst_port", [0,65535]))
    content = dict(addr_type="ipv4", saddr_format="mask", src_ip1=src, src_ip2=smask,
                   sport_format="range", src_port1=s1, src_port2=s2,
                   daddr_format="mask", dst_ip1=dst, dst_ip2=dmask,
                   dport_format="range", dst_port1=d1, dst_port2=d2,
                   protocol=0, direction="double")
    region = dict(table_name="IP_PORT", table_type="ip_plus", table_content=content)
    group = dict(group_name="group_%d" % cid, not_flag=0, virtual_table="null",
                 regions=[region])
    rules.append(dict(compile_id=cid, service=501, action=2, do_blacklist=0,
                      do_log=0, effective_rage=0, user_region="{}", is_valid="yes",
                      evalustion_order="0", groups=[group]))
with open("flowsketch_conf/rules.json", "w") as f:
    json.dump(dict(compile_table="CONFIG_COMPILE", group_table="CONFIG_GROUP",
                   rules=rules), f)
