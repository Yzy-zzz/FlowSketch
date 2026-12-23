"""Reconcile the split-stream platform test, including the timeout control."""
from __future__ import print_function
import glob, json, struct, sys

def read(suffix):
    paths=glob.glob('log/session.*/flowsketch'+suffix+'.jsonl')
    assert len(paths)==1
    return [json.loads(row) for row in open(paths[0])]

mode=sys.argv[1]
seals=read('.seals')
rows=[v for v in read('') if v['id']==0]
assert len(rows)>=2 and not any(v['offline'] for v in rows)
assert any(s['kind']=='empty' and s['flags']==0 for s in seals)
assert all(s['flags'] in (0,64) for s in seals)
assert all(v['complete'] for v in rows)
assert all(s['window_s']==(1 if mode=='1' else 60) for s in seals)
assert all(b['start_ms']==a['start_ms']+a['window_s']*1000*a['count'] for a,b in zip(seals,seals[1:]))
got=[sum(v[k] for v in rows) for k in ('flows','packets','bytes')]
expected=[1434,6414,957535]
print('Platform totals',got,'full capture',expected)
if mode=='60-default':
    # The first burst ends in an established flow. After idle expiry the
    # second burst has no new SYN for that flow. Validate the missing suffix
    # with PCAP frame lengths and the duration of the accepted prefix.
    prefix=[]
    tail=[]
    with open('long-mixed.pcap','rb') as f:
        f.read(24)
        while True:
            h=f.read(16)
            if not h: break
            t,u,n,m=struct.unpack('<4I',h)
            packet=f.read(n)
            if 59806 in struct.unpack_from('!HH',packet,34):
                if f.tell()<=220000: prefix.append(t*1000000+u)
                else: tail.append(m)
    assert (len(prefix),len(tail),sum(tail))==(152,532,494283)
    assert got==[expected[0],expected[1]-len(tail),expected[2]-sum(tail)]
    assert sum(r['duration_us'] for r in rows)==1432*3000+100000+prefix[-1]-prefix[0]
    print('CONFIRMED upstream coverage loss after TCP idle timeout',len(tail),sum(tail))
else:
    assert got==expected
    print('PASS platform timer, empty window and full totals')
