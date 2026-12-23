"""Recount raw frames. Derive expected per-minute flows from successive
SYNs for each connection and from the last capture time for outstanding flows.
"""
from __future__ import print_function
from collections import defaultdict
import json, re, struct, sys

name=sys.argv[1]
mixed=name=='long-mixed'
width=60000000
origin=1727671020*1000000
pending={}
panes=defaultdict(list)
frames=size=0
end=0
with open(name+'.pcap','rb') as f:
    assert f.read(24)[:4]==b'\xd4\xc3\xb2\xa1'
    while True:
        h=f.read(16)
        if not h: break
        sec,us,n,m=struct.unpack('<4I',h)
        stamp=sec*1000000+us
        assert stamp>=end and n==m
        end=stamp
        p=bytearray(f.read(n))
        assert len(p)==n and p[14]==69
        frames+=1
        size+=n
        tcp=p[23]==6
        assert tcp or p[23]==17
        a,b=struct.unpack_from('!II',p,26)
        x,y=struct.unpack_from('!HH',p,34)
        key=(tcp,tuple(sorted([(a,x),(b,y)])))
        if tcp and (p[47]&18)==2 and key in pending:
            panes[stamp//width].append(pending.pop(key))
        v=pending.setdefault(key,[tcp,stamp,stamp,0,0,a,b,x,y])
        v[2]=stamp
        v[3]+=1
        v[4]+=m
for v in pending.values():
    panes[end//width].append(v)

def lines(ext):
    with open('log/flowsketch'+ext+'.jsonl') as f:
        return [json.loads(x) for x in f]
seals=lines('.seals')
rows=lines('')
assert len(panes)==178 and len(seals)==181 and len(rows)==4*len(panes)
expected=(1434,6414,957535) if mixed else (716,2864,171840)
assert (sum(map(len,panes.values())),frames,size)==expected
actual=[0,0,0]
for i,s in enumerate(seals):
    key=origin//width+i
    assert s['start_ms']==key*60000 and s['count']==1
    assert s['kind']==('empty' if i in (0,60,120) else 'data')
    assert s['flags']==(64 if i==180 or (not mixed and i==0) else 0)
    assert (key in panes)==(s['kind']=='data')
for index,key in enumerate(sorted(panes)):
    batch=rows[index*4:index*4+4]
    assert [r['id'] for r in batch]==[0,1001,1002,1003]
    for r in batch:
        assert r['complete'] and r['start_ms']==key*60000 and r['offline']
        assert r['window_flags']==(64 if key==end//width else 0)
        if r['window_flags']:
            assert all(v is None for k,v in r.items() if k.startswith('avg_'))
        group=[v for v in panes[key] if r['id']!=1003 and (r['id']!=1001 or v[0])]
        stats=(len(group),sum(v[3] for v in group),sum(v[4] for v in group))
        assert (r['flows'],r['packets'],r['bytes'])==stats,(key,r['id'],stats)
        if not r['id']:
            actual=[a+b for a,b in zip(actual,stats)]
            assert r['duration_us']==sum(v[2]-v[1] for v in group)
            for field,pos in [('src_ip',5),('dst_ip',6),('src_port',7),('dst_port',8)]:
                assert abs(r['distinct_'+field]-len(set(v[pos] for v in group)))<0.01
            for field,pos,scale in [('duration_hist',None,1000),('bytes_per_flow_hist',4,1),
                                    ('packets_per_flow_hist',3,1)]:
                bins=[0]*65
                for v in group:
                    n=v[pos] if pos else (v[2]-v[1])//scale
                    bins[n.bit_length()]+=1
                assert r[field]['buckets']==bins and r[field]['samples']==stats[0]
            for field,pos in [('src',5),('dst',6)]:
                weights=defaultdict(int)
                for v in group:
                    weights['4:%08x'%v[pos]]+=v[4]
                top=r['top_'+field+'_ip_bytes']
                assert top['max_error']==0
                assert {v['key']:v['estimate'] for v in top['items']}==dict(weights)
            assert r['rate_status']==('partial_window' if key==end//width else 'observed_window')
            if not r['window_flags']:
                assert abs(r['avg_bps']-stats[2]*8./60)<1e-8
                assert abs(r['avg_packet_length']-float(stats[2])/stats[1])<1e-8
assert tuple(actual)==expected
if mixed:
    assert [v[2]-v[1] for v in pending.values() if v[3]==684]==[180*width]
    assert rows[-4]['network_protocol_packets']=={'1030':748,'1041':2}
    assert rows[-4]['duration_hist']['buckets'][(10800000).bit_length()]==1
with open('log/flowsketch.log') as f:
    log=f.read()
assert 'late=0 rejected=0' in log and 'errors=0 valid=1' in log
if sys.argv[2]=='1':
    assert int(re.search(r'before_stop=(\d+)',log).group(1))>0
if mixed and sys.argv[2]=='2':
    assert len(re.findall(r'tcp_close=[1-9]\d*',log))==2
with open('sysinfo.log') as f:
    info=f.read()
assert re.search(r'^Sapp_Drop\s+0\s',info,re.M)
raw=re.search(r'^Raw\s+(\d+)\s+(\d+)',info,re.M)
assert tuple(map(int,raw.groups()))==(frames,size)
print('PASS',name,'workers',sys.argv[2],'minutes',len(seals),'data',len(panes),
      'empty',len(seals)-len(panes),'flows/packets/bytes',actual)
