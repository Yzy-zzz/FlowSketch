from __future__ import print_function
import json,hashlib,sys
root=sys.argv[1]
plans={}
for line in open(root+'/flowsketch.jsonl'):
    r=json.loads(line)
    plans.setdefault(r['start_ms'],[]).append([r['id']]+[r.get(k) for k in ('flows','packets','bytes')])
rows=[]
for line in open(root+'/flowsketch.seals.jsonl'):
    r=json.loads(line)
    for i in range(r['count']):
        t=r['start_ms']+60000*i
        rows.append([t,r['flags'],sorted(plans.get(t,[]))])
print(len(rows),hashlib.sha256(json.dumps(sorted(rows),separators=(',',':')).encode('ascii')).hexdigest())
print('first data',rows[1],'last',rows[-1])
