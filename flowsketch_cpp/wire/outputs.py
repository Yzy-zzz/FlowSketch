"""Configure the isolated replay copy only, in log / Kafka / WAL order."""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))
from flowsketch_config import PROFILE, read_profile

keys = ('output_to_log', 'send_kafka_flag', 'wal_enabled')
config = read_profile()
legacy = isinstance(config, dict)
if len(sys.argv) != 1:
    if len(sys.argv)!=4 or not all(x in ('0','1') for x in sys.argv[1:]):
        raise ValueError('expected 0/1 for log, Kafka and WAL')
    for key,value in zip(keys,sys.argv[1:]):
        if legacy:
            config[key] = int(value)
        else:
            config.set('KAFKA', key, value)
    with open(PROFILE,'w') as f:
        if legacy:
            json.dump(config,f,indent=2)
        else:
            config.write(f)
values = []
for key in keys:
    value = config[key] if legacy else config.get('KAFKA',key).split('#')[0].strip()
    if legacy:
        if type(value) is not int:
            raise ValueError(key)
        value = str(value)
    if value not in ('0','1'):
        raise ValueError(key)
    values.append(value)
print(' '.join(values))
