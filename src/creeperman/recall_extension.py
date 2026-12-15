"""Run a sealed, disjoint OCR plan extension against the existing receipts."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import time


def checked(path, expected):
    if path.is_symlink() or path.resolve(strict=True) != path or not path.is_file():
        raise ValueError('unsafe plan path')
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != expected:
        raise ValueError('changed plan input')
    return raw


def load(root, extra, seal):
    manifest = json.loads(checked(extra / 'release.json', seal))
    base = json.loads(checked(root / 'checks.json', manifest['base']))
    if set(base) != {'catalogue.json','plan.jsonl','plan.sha256','labels',
                     'creeperman/__init__.py','creeperman/recall_offline.py',
                     'creeperman/recall_editions.py','creeperman/recall_crosscheck.py'}:
        raise ValueError('unexpected base inputs')
    inputs = {name:checked(root/name, digest) for name, digest in base.items()}
    if inputs['plan.sha256'].decode().strip() != base['plan.jsonl']:
        raise ValueError('base plan digest')
    sources=[(inputs['plan.jsonl'], inputs['catalogue.json'])]
    for k,item in manifest['append'].items():
        if len(k)!=64 or k!=item['plan'] or any(c not in '0123456789abcdef' for c in k):
            raise ValueError('invalid extension digest')
        sources.append((checked(extra/(k+'.jsonl'),k),checked(extra/(k+'.json'),item['note'])))
    seen, plan = set(), []
    for raw, note in sources:
        info = json.loads(note)
        lines = raw.splitlines()
        if not lines or info['sha256'] != sha256(raw).hexdigest() or len(lines) != info['rows']:
            raise ValueError('unbound catalogue')
        for line in lines:
            row = json.loads(line)
            key = row['id'].casefold()
            if key in seen or not key:
                raise ValueError('duplicate assignment')
            if not 0 <= row['doc_index'] < info['sources'][row['query_sha256']]['docs']:
                raise ValueError('catalogue position')
            seen.add(key)
            plan.append(row)
    if len(plan) != manifest['rows'] or not manifest['append']:
        raise ValueError('incomplete plan')
    return plan, set(inputs['labels'].split())


def ready(db, plan, now):
    if db.execute('SELECT 1 FROM done WHERE body IS NOT NULL LIMIT 1').fetchone():
        return True
    if db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
        return False
    known = {r[0] for r in db.execute('SELECT id FROM done')}
    known.update(r[0] for r in db.execute('SELECT id FROM retry WHERE after_at>?',(now,)))
    return any(row['id'] not in known for row in plan)


def main():
    import fcntl
    ap = argparse.ArgumentParser()
    ap.add_argument('seal')
    ap.add_argument('--check', action='store_true')
    ap.add_argument('--verify', action='store_true')
    args = ap.parse_args()
    root = Path.cwd().resolve()
    extra = Path(__file__).resolve().parent
    plan, labels = load(root, extra, args.seal)
    if args.verify:
        print('verified rows',len(plan))
        return 0
    if (root/'pause').exists() or shutil.disk_usage(root).free < 4*1024**3:
        return 1 if args.check else 0
    free = next(line for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable:'))
    if int(free.split()[1]) < 166*1024:
        return 1 if args.check else 0
    path = root/'state.sqlite3'
    if not path.is_file() or path.is_symlink():
        raise ValueError('missing previous receipts')
    if args.check:
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
            return 0 if ready(db, plan, time.time()) else 1
    sys.path.insert(0,str(root))
    from creeperman import recall_offline as lane
    if Path(lane.__file__).resolve() != root/'creeperman/recall_offline.py':
        raise ValueError('unexpected OCR worker')
    inbox = root.parent/'recall/inbox'
    if inbox.resolve(strict=True)!=inbox or not inbox.is_dir():
        raise ValueError('unsafe inbox')
    with (root/'lock').open('a+b') as handle:
        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with closing(sqlite3.connect(path)) as db:
            result=lane.run(db,inbox,plan,labels,24,215)
        result.update(plan_rows=len(plan),plan_seal=args.seal)
        tmp=root/'last.tmp'
        tmp.write_bytes(lane.encode(result))
        os.replace(tmp,root/'last.json')
        print(json.dumps(result),flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
