"""Populate a persistent exact-key support pool. No network and no annual export."""
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from creeperman.recall_buffer import EvidencePool
from creeperman.recall_crosscheck import witness
from corroborate_recall import stream, extra_files

G = ROOT/'work/periodical-collector-20261212'
PATH = G/'discovery/corroboration.sqlite3'


def observations(f):
    fam = dict(software_homepage_evidence='software_homepage',sec='sec_filing',
               anchors='linux_periodicals',consultants='consultants').get(f.stem)
    for r in stream(f):
        if f.stem=='host-year':
            a=r['best_capture']
            yield witness(dict(a,year=r['year'],capture_status=a['raw_fields'][2],
                               capture_mime=a['mimetype'],capture_timestamp=a['raw_fields'][0]), 'retained_cdx_json')
            continue
        family = fam
        if f.stem=='secondary':
            family='loc_sept11' if r['role'].startswith('loc_') else 'LSM'
        if f.stem=='all_observations' and not r.get('source_family'):
            family='LSM' if 'linux-software-map' in r.get('source_url','') else None
        yield witness(r, family)


def seed(pool, w, version):
    audit = json.loads((w/'guardrail'/version/'audit.json').read_bytes())
    label='snapshot:'+audit['snapshot']
    if pool.seen(label):
        return
    from creeperman.recall_streaming import get_header, iter_rows
    snapshot=w/'cloud'/(version+'.json.gz')
    header=get_header(snapshot)
    if header['snapshot']!=audit['snapshot'] or header['baseline']!='merge261121-3':
        raise ValueError('unbound source snapshot')
    def sources():
        for x in iter_rows(snapshot):
            if x['year']:
                yield witness(dict(x['first'],year=x['year'],hostname=x['hostname']))
        yield from observations(w/'submit/batch/inputs/locators.jsonl')
    print('seed',pool.put(label,sources()), flush=True)


def sync_live(pool):
    f=G/'source-ledger.sqlite3'
    db=sqlite3.connect(f.as_uri()+'?mode=ro',uri=True,timeout=15)
    try:
        return pool.sync_ocr(db)
    finally:
        db.close()


def key_digest(keys):
    """Bind historical selection to the exact host/year set, irrespective of order."""
    digest = hashlib.sha256()
    for year, hostname in sorted(keys):
        digest.update(f'{year}\t{hostname}\n'.encode())
    return digest.hexdigest()


def ingest(pool, f, keys=None, sha=None, *, key_version=None):
    with f.open('rb') as fp:
        digest=hashlib.file_digest(fp,'sha256').hexdigest()
    if sha is not None and sha!=digest:
        raise ValueError('changed source batch')
    scope = 'old:' if keys is not None else 'intake:'
    label=scope+f.stem+':'+digest
    if keys is not None:
        label+=':keys:'+(key_version or key_digest(keys))
    if pool.seen(label):
        return 0
    def selected():
        for r in observations(f):
            if r and (keys is None or (r['year'],r['hostname']) in keys):
                yield r
    return pool.put(label,selected())['added']


def historical(pool,w,version):
    keys={(r['year'],r['hostname']) for r in stream(w/'guardrail'/version/'decisions.jsonl.gz') if r['year']}
    keys.update(pool.db.execute('SELECT year,hostname FROM stream_keys'))
    version_digest=key_digest(keys)
    added=0
    for f in [*extra_files(w), w/'guardrail/cross/captures/host-year.jsonl']:
        if f.exists():
            added+=ingest(pool,f,keys,key_version=version_digest)
    return added


def feed(pool,w):
    folder=w/'guardrail/cross/feed'
    manifest=folder/'manifest.jsonl'
    n=0
    if manifest.is_file():
        for batch in stream(manifest):
            if not batch.get('count'):
                continue
            digest=batch['batch_sha256']
            if pool.seen('intake:'+digest+':'+digest):
                continue
            f=(folder/batch['file']).resolve(strict=True)
            if not f.is_relative_to(folder.resolve()):
                raise ValueError('file outside feed')
            n+=ingest(pool,f,sha=batch['batch_sha256'])
    return n


def main():
    w=Path(sys.argv[1]).resolve()
    mode=sys.argv[2]
    with EvidencePool(PATH) as pool:
        if mode=='bootstrap':
            seed(pool,w,sys.argv[3])
            print('ocr',sync_live(pool),flush=True)
            print('other',historical(pool,w,sys.argv[3]),flush=True)
            print('mail',feed(pool,w),flush=True)
        elif mode=='intake':
            for f in sys.argv[3:]:
                print('new receipts',ingest(pool,Path(f)))
        elif mode=='feed':
            print('mail',feed(pool,w))
        elif mode=='sync':
            print('ocr',sync_live(pool))
        elif mode!='status':
            raise ValueError('bootstrap, intake, feed, sync or status')
        print(json.dumps(pool.summary()))


if __name__=='__main__':
    main()
