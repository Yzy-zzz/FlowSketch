# Independent offline check, Python 2.7/3. Decode only the V1 metrics wire types.
from __future__ import print_function
import binascii, glob, hashlib, json, os, struct, sys
from collections import defaultdict

def crc(buf):
    c = 0xffffffff
    for b in bytearray(buf):
        c ^= b
        for k in range(8):
            c = (c >> 1) ^ (0x82f63b78 if c & 1 else 0)
    return c ^ 0xffffffff

def var(buf, i):
    n = 0
    for shift in range(0,70,7):
        b = bytearray(buf[i:i+1])[0]
        i += 1
        n |= (b & 127) << shift
        if b < 128:
            assert n < 1 << 64
            return n, i
    raise ValueError('varint')

def fields(buf):
    out = defaultdict(list)
    i = 0
    while i < len(buf):
        tag,i = var(buf,i)
        x,i = var(buf,i)
        assert tag>>3 and (tag&7) in (0,2)
        if tag&7:
            assert i+x <= len(buf)
            x,i = buf[i:i+x],i+x
        out[tag>>3].append(x)
    return out

def one(f,k):
    v, = f[k]
    return v

def counters(buf):
    return unpack_values(one(fields(buf),1))

def unpack_values(b):
    i = 0
    out = []
    while i < len(b):
        n,i = var(b,i)
        out.append(n)
    return out

def frames(buf, revision=2):
    assert buf[:4] == b'FMW1'
    lane,ts,width = struct.unpack('>IQI',buf[4:20])
    assert lane == 1 and width == 60000
    i = 20
    while i < len(buf):
        size,checksum = struct.unpack('>II',buf[i:i+8])
        i += 8
        raw = buf[i:i+size]
        assert 0 < size <= 262144 and len(raw)==size and crc(raw)==checksum
        f = fields(raw)
        assert [one(f,k) for k in (1,6,7,8,9)] == [1,revision,1,ts,width]
        assert (10 in f) != (11 in f)
        yield raw,f
        i += size

registry = {}
for line in open('wire/states.tsv','rb'):
    sid,codec,_ = line.split()
    spec = b'v1:tcp-udp-close:raw:ds5.3.1:' + line.strip()
    registry[int(sid)] = int(codec),hashlib.sha256(spec).digest()[:16]

def entry(buf, rows, seen, l7):
    e = fields(buf)
    p,k = one(e,2),one(e,4)
    assert one(e,1)==(2 if p else 1) and one(e,3)==rows[p]['revision'] and one(e,8)==1
    assert k in (11,12) or (p,k) not in seen
    seen.add((p,k))
    codec = one(e,7)
    assert registry[k] == (codec,one(e,5))
    row = rows[p]
    names = {1:'bytes',2:'packets',3:'flows',4:'c2s_bytes',5:'s2c_bytes',
             101:'c2s_packets',102:'s2c_packets',103:'duration_us'}
    if k in names:
        assert counters(one(e,10)) == [row[names[k]]]
    elif k in (6,7):
        assert counters(one(e,10)) == [row['bytes' if k==6 else 'packets'],row['flows']]
    elif k in (50,51,52):
        name = ['duration_hist','bytes_per_flow_hist','packets_per_flow_hist'][k-50]
        assert counters(one(e,10)) == row[name]['buckets']
    elif k == 10:
        for raw in fields(one(e,11))[1]:
            g = fields(raw)
            code = str(one(g,1))
            for i,s in enumerate(['bytes','packets']):
                name = 'network_protocol_'+s
                if name in row: assert unpack_values(one(g,2))[i] == row[name][code]
    elif k in (11,12):
        groups = l7.setdefault((p,k), {})
        for raw in fields(one(e,11))[1]:
            group = fields(raw)
            code = one(group,1)
            assert 0 <= code <= 65535 and str(code) not in groups
            groups[str(code)], = unpack_values(one(group,2))
    elif k in (40,41):
        b = one(e,12)
        name = 'distinct_src_port' if k==40 else 'distinct_dst_port'
        assert len(b)==8192 and sum(bin(x).count('1') for x in bytearray(b))==row[name]
    else:
        assert codec in (4,5) and len(one(e,12))>=8

def check(path, workers=None):
    workers = workers or path[-1]
    rows = defaultdict(dict)
    seals = {}
    for line in open(path+'/flowsketch.jsonl'):
        r = json.loads(line)
        rows[r['start_ms']][r['id']] = r
    for line in open(path+'/flowsketch.seals.jsonl'):
        s = json.loads(line)
        for i in range(s['count']): seals[s['start_ms']+60000*i] = s
    files = sorted(glob.glob(path+'/flowsketch.wire.*/*.wal'))
    assert len(files)==len(seals)>0
    seq = 0
    entries = 0
    epoch = None
    for file in files:
        data = open(file,'rb').read()
        ts = int(os.path.basename(file).split('.')[0])
        seal = seals.pop(ts)
        seen = set()
        l7 = {}
        for index,(raw,f) in enumerate(frames(data,seal['revision'])):
            seq += 1
            assert one(f,2)==b'lab-1' and one(f,3)==('sapp-'+workers).encode()
            if not epoch: epoch = one(f,4)
            assert len(epoch)==16 and one(f,4)==epoch and one(f,5)==seq and one(f,8)==ts
            if 10 in f:
                part = fields(one(f,10))
                assert one(part,1)==index
                for e in part[2]: entry(e,rows[ts],seen,l7)
            else:
                end = fields(one(f,11))
                assert one(end,1)==index and one(end,2)==seal['flags']
                assert (index>0)==(seal['kind']=='data') and 3 not in end
        assert 11 in f
        if ts in rows:
            l7_names = {11:'l7_protocol_bytes', 12:'l7_protocol_packets'}
            assert l7 == {(p,k):r[name] for p,r in rows[ts].items()
                          for k,name in l7_names.items() if name in r}
            for p in rows[ts]:
                assert all((p,k) in seen for k in [1,2,3])
                assert rows[ts][p]['window_flags']==seal['flags']
                for k,name in enumerate(('duration_hist','bytes_per_flow_hist','packets_per_flow_hist'),50):
                    assert ((p,k) in seen)==(name in rows[ts][p])
                assert sum((p,k) in seen for k in (22,25)) == int('top_host_bytes' in rows[ts][p])
                if 'top_host_bytes' in rows[ts][p]:
                    kind = rows[ts][p]['top_host_bytes']['attribution']
                    assert (p,25 if kind == 'http_message_bytes' else 22) in seen
                for k,name in [(24,'top_host_requests'),(34,'distinct_domain_http'),
                               (23,'top_sni_bytes'),(35,'distinct_domain_tls')]:
                    assert ((p,k) in seen)==(name in rows[ts][p])
            if 'pair-' in path or path.endswith('/shared-sni'):
                expected = set(registry)
                for k,name in l7_names.items():
                    if name not in rows[ts][0]: expected.remove(k)
                expected.discard(22)
                if 'top_host_bytes' not in rows[ts][0]: expected.discard(25)
                elif rows[ts][0]['top_host_bytes']['attribution'] != 'http_message_bytes':
                    expected.remove(25)
                    expected.add(22)
                if 'top_host_requests' not in rows[ts][0]: expected.remove(24)
                if 'distinct_domain_http' not in rows[ts][0]: expected.remove(34)
                if 'top_sni_bytes' not in rows[ts][0]: expected.remove(23)
                if 'distinct_domain_tls' not in rows[ts][0]: expected.remove(35)
                assert set(k for p,k in seen if p==0)==expected
        entries += len(seen)
    assert not seals
    try: list(frames(data[:-1],seal['revision']))
    except (AssertionError,struct.error): pass
    else: raise AssertionError('truncated frame accepted')
    print('PASS',path,'windows',len(files),'frames',seq,'entries',entries)
    return epoch

if __name__=='__main__':
    assert crc(b'123456789')==0xe3069283
    assert len(set(check('wire/run/'+s) for s in ['pair-1','pair-2','long-mixed-2']))==3
