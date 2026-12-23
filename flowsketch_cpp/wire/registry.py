# Build one register of canonical state specs for both consumers.
from __future__ import print_function
import hashlib, sys
seen = set()
with open(sys.argv[2], 'w') as out:
    for line in open(sys.argv[1]):
        sid, codec, desc = line.split()
        assert int(sid) not in seen
        seen.add(int(sid))
        spec = 'v1:tcp-udp-close:raw:ds5.3.1:' + line.strip()
        digest = hashlib.sha256(spec.encode('ascii')).hexdigest()[:32]
        print('case %s: return {%s, "%s"};' % (sid, codec, digest), file=out)
