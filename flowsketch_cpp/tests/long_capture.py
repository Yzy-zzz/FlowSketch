"""Generate two offline-only three-hour fixtures; no sockets or live traffic.
The isolated Sapp copy sets tuple4_reuse_time_interval=0 for these only.
Each next SYN closes its predecessor. The last incarnation closes at EOF.
"""
from __future__ import print_function
import struct
def read(name):
    packets=[]
    with open(name+'.pcap','rb') as f:
        head=f.read(24)
        while True:
            h=f.read(16)
            if not h: break
            a,b,n,m=struct.unpack('<IIII',h)
            assert n==m
            packets.append(f.read(n))
    return head,packets
head,wiki=read('wiki-zh')
def csum(b):
    if len(b)%2: b+=b'\0'
    n=sum(struct.unpack('!%dH'%(len(b)//2),b))
    while n>>16: n=(n>>16)+(n&65535)
    return 65535-n
def frame(idx,port,delta,lane):
    p=bytearray(wiki[min(idx,2)])
    assert p[14]==69 and p[23]==6
    struct.pack_into('!H',p,36 if idx==1 else 34,port)
    p[29 if idx==1 else 33]+=lane
    off=42 if idx==1 else 38
    struct.pack_into("!I",p,off,(struct.unpack_from("!I",p,off)[0]+delta)&0xffffffff)
    if idx==3: p[47]=20
    p[24:26]=b'\0\0'
    struct.pack_into('!H',p,24,csum(p[14:34]))
    p[50:52]=b'\0\0'
    struct.pack_into('!H',p,50,csum(p[26:34]+struct.pack('!HH',6,len(p)-34)+p[34:]))
    return p
origin=1727671020*1000000
def write_pcap(name,rows):
    with open(name,'wb') as f:
        f.write(head)
        for t,p in sorted(rows,key=lambda pair:pair[0]):
            s,u=divmod(origin+t,1000000)
            f.write(struct.pack('<IIII',s,u,len(p),len(p)))
            f.write(p)
minute=60000000
for split in (False,True):
    rows=[]
    for i in range(181):
        if i in (60,120):
            continue
        for j in range(8 if split else 4):
            # One triggering SYN just before a boundary, others on the boundary.
            base=i*minute+1000*(j*5+(0 if split else 10))
            if split and i==30 and j==0:
                base-=1000
            for k in range(4):
                rows.append((base+k*1000,frame(k,20000+j,i*100000,j if split else 0)))
    if split:
        # One three-hour TCP conversation and one UDP request/response.
        # Keep the original frame contents and stretch TCP timestamps only.
        assert len(wiki)==684
        for i,p in enumerate(wiki):
            rows.append((i*180*minute//(len(wiki)-1),p))
        dns=read('dns')[1]
        assert len(dns)==2
        rows.extend([(minute*2+100000,dns[0]),(minute*2+200000,dns[1])])
    name='long-mixed.pcap' if split else 'long.pcap'
    write_pcap(name,rows)
    print(name,'frames',len(rows),'bytes',sum(len(p) for t,p in rows))
