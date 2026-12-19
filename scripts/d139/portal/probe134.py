"""Read a fixed set of counters. No URLs, paths, credentials or task IDs leave the node."""
from pathlib import Path
from contextlib import closing
import json
import os
import shutil
import sqlite3
import subprocess
import time

AUTHORITY = Path.home()/'Creeperman/work'

def system():
    return list(map(int, Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))


def heartbeat(root, role):
    info = json.loads((root / (role + '.process.json')).read_bytes())
    pid = int(info['pid'])
    os.kill(pid, 0)
    path = Path(info['log'] + '.heartbeat.json')
    value = json.loads(path.read_bytes())
    if value.get('pid') != pid or not -10 <= time.time() - path.stat().st_mtime < 75:
        raise ValueError('stale')
    return value


def role(root, name):
    try:
        return heartbeat(root, name).get('ready') is True
    except (KeyError, ValueError, TypeError, OSError):
        return False


def active(unit):
    return not subprocess.run(['systemctl', 'is-active', '--quiet', unit],
                              timeout=3, capture_output=True).returncode


def counts(root, node, now):
    if node == 'gcp':
        path = AUTHORITY / 'azure-edge/source-hub/queue.sqlite3'
    elif node == 'azure':
        path = root / 'fleet56/registry.sqlite3'
    else:
        return {}
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        stop = time.monotonic() + 2
        db.set_progress_handler(lambda: int(time.monotonic() >= stop), 500)
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        if node == 'gcp':
            # Never walk the jobs or receipts tables on a display refresh.
            ids = {'windows-local': 'pc', 'cp-aws': 'aws', 'cp-awssy2': 'sy2', 'cp-gcp-usw': 'gcp'}
            results = {k: 0 for k in ids.values()}
            for worker, n in db.execute("""SELECT worker, count(*) FROM source_leases
                   INDEXED BY source_leases_completed
                   WHERE status='committed' AND ended>? AND ended<=? GROUP BY worker""", (now-3600, now)):
                if worker in ids:
                    results[ids[worker]] = n
            return {'commits': results}
        # Recurring reports contain coordinator times for the two distinct locks.
        ids = {'aws61-a': 'aws', 'az56-a': 'azure'}
        rows = db.execute('SELECT node,at,report FROM rounds ORDER BY rowid DESC')
        moments = {k: [] for k in ids.values()}
        for worker, at, raw in rows:
            if at <= now-3600:
                break
            if worker in ids and at <= now:
                p = json.loads(raw).get('pipeline85', {})
                if all(type(p.get(k)) in (int, float) for k in ('released','granted','claimed')):
                    if p['claimed'] <= p['granted'] <= p['released']:
                        moments[ids[worker]].append(p['granted'] - p['claimed'])
        return {'wait': {k: round(sum(v)/len(v), 1) for k,v in moments.items() if v}}


def sample(root):
    node = root.name.removesuffix('-edge')
    if node not in ('gcp','azure','aws','sy2'):
        raise ValueError('unexpected node')
    start = system()
    began = time.monotonic()
    now = int(time.time())
    flags = {}
    result = dict(node=node, at=now, flags=flags)
    if node != 'azure':
        try:
            hb = heartbeat(root, 'source-consumer')
            flags['consumer'] = hb.get('ready') is True
            result['inflight'] = hb.get('inflight')
            result['budget'] = (hb.get('last_claim_storage') or {}).get('available_bytes')
        except (KeyError, TypeError, OSError, ValueError):
            flags['consumer'] = False
    if node == 'gcp':
        manager = AUTHORITY / 'd124-authority-manager'
        for key in ('hub', 'evidence', 'settlement'):
            flags[key] = role(manager, 'source-' + key)
    if node == 'sy2':
        flags['bridge'] = active('creeperman-bridge.service')
    elif node == 'azure':
        flags['forward'] = active('creeperman-hub-forward.service')
        flags['fleet'] = active('creeperman-fleet61.service')
    elif node == 'aws':
        flags['timer'] = active('creeperman-aws-fleet61.timer')
    try:
        result.update(counts(root, node, now))
    except (sqlite3.Error, OSError, KeyError, TypeError, ValueError):
        pass
    time.sleep(max(0, 1.5 - (time.monotonic()-began)))
    delta = [y-x for x,y in zip(start, system())]
    mem = {row.split(':')[0]: int(row.split()[1])//1024 for row in
           Path('/proc/meminfo').read_text().splitlines() if row.startswith(('MemTotal:', 'MemAvailable:'))}
    result.update(cpu=round(100*sum(delta[:3]+delta[5:7])/sum(delta), 1),
                  io=round(100*delta[4]/sum(delta), 1),
                  mem=mem['MemAvailable'], total=mem['MemTotal'], disk=shutil.disk_usage(root).free>>20)
    return result


if __name__ == '__main__':
    print(json.dumps(sample(Path.cwd()), allow_nan=False))
