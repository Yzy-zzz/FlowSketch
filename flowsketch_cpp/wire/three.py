from __future__ import print_function
import glob, os, subprocess, tempfile, sys
from check import frames, one, fields, counters, registry, unpack_values

build = sys.argv[1] if len(sys.argv)>1 else 'wire/build'
root = tempfile.mkdtemp(dir=build,prefix='three.')
subprocess.check_call([os.path.join(build,'src/wire_fixture'),root])
def read(file):
    return list(frames(open(file,'rb').read()))
def entries(part):
    return [fields(x) for x in fields(one(part,10))[2]]

for name in ('sni-0','sni-1','sni-2','long-sni'):
    path, = glob.glob(root+'/'+name+'.wire.*/0.wal')
    parts = list(frames(open(path,'rb').read(),3))
    count = 2 if name=='long-sni' else 1
    assert len(parts)==count+1 and one(fields(one(parts[-1][1],11)),1)==count
    states = {}
    for i,(_,part) in enumerate(parts[:-1]):
        assert one(fields(one(part,10)),1)==i
        for e in entries(part):
            p,k = one(e,2),one(e,4)
            assert one(e,3)==3 and registry[k]==(one(e,7),one(e,5))
            assert (p,k) not in states
            states[p,k] = e
    for p in (0,1001,1003):
        for k in (23,35):
            assert len(one(states[p,k],12))>=8 and (1002,k) not in states
    if name=='long-sni':
        assert all(len(one(states[p,23],12))==32+768*(253+12) for p in (0,1001))
    else:
        assert counters(one(states[0,1],10))==[960]
        assert b'shared.example' in one(states[1001,23],12)
print('PASS SNI rev3, 3 nodes, empty and disabled policies, 768 max-length keys per FI')

l7, = glob.glob(root+'/l7-v5.wire.*')
for minute in (0,1):
    parts = list(frames(open(l7+'/%d.wal' % (minute*60000),'rb').read(),5))
    assert one(fields(one(parts[-1][1],11)),1) == len(parts)-1
    assert len(parts) > 2 if minute else len(parts) == 2
    groups = {}
    for i,(raw,part) in enumerate(parts[:-1]):
        assert len(raw)<=256*1024 and one(fields(one(part,10)),1)==i
        for e in entries(part):
            k = one(e,4)
            if k not in (11,12): continue
            assert registry[k] == (one(e,7),one(e,5))
            by_id = groups.setdefault((one(e,2),k),{})
            for value in fields(one(e,11))[1]:
                g = fields(value)
                code = one(g,1)
                assert code not in by_id
                by_id[code], = unpack_values(one(g,2))
    if minute:
        assert groups == {(0,11):dict.fromkeys(range(65536),50),(0,12):dict.fromkeys(range(65536),4),
                          (1001,11):{},(1003,11):{},(1003,12):{},(1004,12):{}}
    else:
        assert groups == {(0,11):{0:50,65535:60},(0,12):{0:4,65535:5},
                          (1001,11):{65535:60},(1003,11):{},(1003,12):{},(1004,12):{65535:5}}
print('PASS L7 rev5 bytes and packets, independent policies, 65536 IDs across Parts')

quality, = glob.glob(root+'/quality.wire.*')
for ts,flag in [(0,256),(60000,8)]:
    (_,part),(_,seal) = read(quality+'/'+str(ts)+'.wal')
    end = fields(one(seal,11))
    assert one(end,1)==1 and one(end,2)==flag
    states = {(one(e,2),one(e,4)):e for e in entries(part)}
    assert counters(one(states[0,1],10))==[60]
    assert (0,52) not in states
    for k in (50,51,52): assert counters(one(states[1003,k],10))==[0]*65
    assert one(states[1003,41],12)==b'\0'*8192
    assert all(len(one(states[1003,k],12))>=8 for k in (20,30,31))
    if ts:
        assert (1004,52) not in states and one(fields(one(end,3)),2)==1004
    else:
        assert counters(one(states[1004,52],10))==[0]*65 and 3 not in end

large, = glob.glob(root+'/many.wire.*/*.wal')
segments = read(large)
assert len(segments)==3 and one(fields(one(segments[-1][1],11)),1)==2
ids = []
for i,(_,f) in enumerate(segments[:-1]):
    assert one(fields(one(f,10)),1)==i
    for e in entries(f):
        p = one(e,2)
        bits = bytearray(one(e,12))
        assert one(e,4)==41 and len(bits)==8192 and bits[p//8]==1<<(p%8)
        ids.append(p)
assert ids==list(range(40))
parts = []
for node in sorted(glob.glob(root+'/node-*.wire.*')):
    parts.extend(read(node+'/0.wal'))
    for ts,flag in [(60000,0),(120000,32)]:
        (_,f), = read(node+'/'+str(ts)+'.wal')
        end = fields(one(f,11))
        assert one(end,1)==0 and one(end,2)==flag
seen, nodes, ports = {},set(),set()
totals = [0,0,0]
hist = [0]*65
for raw,f in reversed(parts+parts[:2]):
    key = tuple(one(f,k) for k in (2,3,4,5))
    if key in seen:
        assert raw==seen[key]
        continue
    seen[key]=raw
    if 11 in f:
        assert one(fields(one(f,11)),1)==1
        nodes.add(one(f,3))
        continue
    for e in entries(f):
        k=one(e,4)
        assert registry[k]==(one(e,7),one(e,5))
        if k<=3: totals[k-1]+=counters(one(e,10))[0]
        if k in (20,30):
            name = one(f,3).decode('ascii')+'.'+str(k)
            with open(os.path.join(root,name),'wb') as out: out.write(one(e,12))
        if k==41:
            for i,b in enumerate(bytearray(one(e,12))):
                if b: ports.update(8*i+j for j in range(8) if b&(1<<j))
        if k==51: hist=[x+y for x,y in zip(hist,counters(one(e,10)))]
assert len(seen)==6 and len(nodes)==3 and totals==[480,6,6]
assert ports=={0,80,81,65535} and hist[6:8]==[3,3] and sum(hist)==6
subprocess.check_call([os.path.join(build,'src/wire_merge')]+sorted(glob.glob(root+'/node-?.??')))
print('PASS 3 nodes, reorder, duplicate, 4 ports, H1, multipart, empty and missing',root)
