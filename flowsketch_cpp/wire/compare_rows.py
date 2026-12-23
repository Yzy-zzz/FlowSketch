"""Compare replay rows with either the original or current Sapp baseline."""
import json
import sys

def read(path):
    with open(path) as src:
        return [json.loads(line) for line in src]

expected, actual = map(read, sys.argv[1:3])
assert len(expected) == len(actual) and actual
flags = {}
for seal in read(sys.argv[1].replace('flowsketch.jsonl', 'flowsketch.seals.jsonl')):
    if seal['kind'] == 'data':
        flags[seal['start_ms']] = seal['flags']
for old, new in zip(expected, actual):
    if 'window_flags' not in old:
        old['window_flags'] = flags[old['start_ms']]
        if old['window_flags']:
            for name in old:
                if name.startswith('avg_'):
                    old[name] = None
    assert old == new, (old['start_ms'], old['id'])
