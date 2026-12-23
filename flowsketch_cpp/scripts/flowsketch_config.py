"""Read the installed configuration for the MAAT compiler and replay checks."""
import json
try:
    from configparser import RawConfigParser
except ImportError:  # Python 2.7 in the Sapp container
    from ConfigParser import RawConfigParser

PROFILE = 'flowsketch_conf/flowsketch.conf'
POLICIES = 'flowsketch_conf/policies.json'


def read_profile():
    with open(PROFILE) as src:
        data = src.read()
    if data.lstrip().startswith('{'):
        return json.loads(data)
    config = RawConfigParser()
    if not config.read(PROFILE):
        raise IOError(PROFILE)
    return config


def read_policies(profile):
    if isinstance(profile, dict):
        return profile
    with open(POLICIES) as src:
        return json.load(src)


def system_metrics(profile):
    if isinstance(profile, dict):
        return profile['system']
    metrics = [name[len('enable_'):] for name, value in profile.items('SYSTEM')
               if name.startswith('enable_') and value.split('#')[0].strip() == '1']
    return {'id': 0, 'metrics': metrics}
