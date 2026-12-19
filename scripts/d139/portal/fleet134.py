"""Independent, read-only, fixed-host telemetry for the desktop dashboard."""
from pathlib import Path
import ctypes
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time

import controller as api


ROOT = Path(__file__).resolve().parent
CACHE = api.S / 'portal-nodes134.json'
ORDER = ('pc', 'aws', 'sy2', 'azure', 'gcp')
ROLES = {'pc': ('consumer',), 'aws': ('consumer','timer'), 'sy2': ('consumer','bridge'),
         'azure': ('forward','fleet'), 'gcp': ('consumer','hub','evidence','settlement')}
# Resolve only these operator-managed aliases. Never accept a target from metrics.
SSH = [str(Path(os.environ['SystemRoot']) / 'System32/OpenSSH/ssh.exe'), '-T',
       '-o','BatchMode=yes','-o','IdentitiesOnly=yes','-o','StrictHostKeyChecking=yes',
       '-o','ConnectTimeout=10','-o','ClearAllForwardings=yes']
COMMANDS = {node: SSH + ['creeperman-' + node] for node in ORDER[1:]}


def windows():
    def cpu():
        counters = (ctypes.c_ulonglong*3)()
        if not api.K.GetSystemTimes(*(ctypes.byref(counters,i*8) for i in range(3))):
            raise OSError('processor sample')
        return tuple(counters)

    first = cpu()
    root = api.G/'work/local-edge-node/source-d125'
    pulse = api.read(root/'heartbeat.json')
    now = int(time.time())
    fresh = bool(pulse.get('ready') is True and -10 <= now-pulse.get('at',0) < 75
                 and api.process(pulse.get('pid')))
    time.sleep(1.5)
    idle, kernel, user = (b-a for a,b in zip(first, cpu()))
    memory = api.budget62.describe(api.S)
    return dict(at=now, node='pc', flags={'consumer':fresh}, io=None,
                cpu=round(100*(1-idle/(kernel+user)),1),
                mem=memory['free']>>20, total=memory['total']>>20,
                inflight=pulse.get('inflight') if fresh else None,
                disk=shutil.disk_usage(api.G).free>>20)


def checked(node, value):
    if node not in ORDER or not isinstance(value, dict) or value.get('node')!=node:
        raise ValueError('unexpected node')
    out = {'node':node}
    for key in ('at','mem','total','disk','cpu','io','inflight','budget'):
        number = value.get(key)
        if number is None and (key in ('budget','inflight') or key=='io' and node=='pc'):
            continue
        if key in ('cpu','io'):
            ok = type(number) in (int,float) and 0 <= number <= 100
        else:
            ok = type(number) is int and 0 <= number < 2**60
        if not ok:
            raise ValueError('invalid counter')
        out[key] = number
    if not -60 <= time.time()-out['at'] < 86400 or out['mem']>out['total'] or not out['total']:
        raise ValueError('invalid snapshot')
    flags = value.get('flags')
    if not isinstance(flags,dict) or any(type(flags.get(k)) is not bool for k in ROLES[node]):
        raise ValueError('invalid role')
    out['flags'] = {k:flags[k] for k in ROLES[node]}
    for key, keys in [('commits',('pc','aws','sy2','gcp')), ('wait',('aws','azure'))]:
        obj=value.get(key)
        if not isinstance(obj,dict):
            continue
        out[key]={k:obj[k] for k in keys if type(obj.get(k)) in ((int,) if key=='commits' else (int,float))
                  and 0<=obj[k]<10**9}
    return out


def fetch(node):
    if node=='pc':
        return checked(node,windows())
    command = 'cd ~/Creeperman/work/'+node+'-edge && venv/bin/python -IB -'
    p = subprocess.run(COMMANDS[node]+[command], input=(ROOT/'probe134.py').read_bytes(),
                       capture_output=True, timeout=24, check=True, creationflags=subprocess.CREATE_NO_WINDOW)
    if len(p.stdout)>8192:
        raise ValueError('unexpected response')
    return checked(node,json.loads(p.stdout))


def cached():
    result = {}
    try:
        raw = json.loads(CACHE.read_bytes())
        for k in ORDER:
            try:
                result[k] = checked(k,raw[k])
            except (ValueError,KeyError,TypeError):
                continue
    except (ValueError,OSError):
        pass
    return result


def save(data):
    path=None
    try:
        with tempfile.NamedTemporaryFile('w',dir=CACHE.parent,delete=False) as f:
            path=Path(f.name)
            json.dump(data,f,allow_nan=False)
        os.replace(path,CACHE)
    except OSError:
        if path:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass


def launch(node,queue):
    def run():
        try:
            value=fetch(node)
        except Exception:
            value=None
        queue.put((node,value))
    threading.Thread(target=run,daemon=True,name='portal-metrics-'+node).start()
