"""Rebuild a compact cross-source index from the local audit and source ledger."""
from pathlib import Path
from collections import Counter, defaultdict
import csv, gzip, hashlib, json, os, sqlite3, sys, time, zlib

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
from creeperman.recall_crosscheck import witness, group_witnesses
from creeperman.recall_evidence import integrity


def stream(path):
    with (gzip.open(path) if path.suffix == '.gz' else path.open('rb')) as fp:
        for row in fp:
            if row.strip():
                yield json.loads(row)


def live_rows(db, high):
    for rowid, name, n, sha in db.execute(
            'select rowid,id,n,sha from issues where rowid<=? order by rowid', (high,)):
        checksum = hashlib.sha256()
        rows = []
        for seq, blob in db.execute('select seq,data from observations where id=? order by seq', (name,)):
            checksum.update(blob)
            r = json.loads(zlib.decompress(blob))
            if r['edition'] != name or seq != len(rows):
                raise ValueError('misbound OCR observation')
            rows.append(r)
        if len(rows) != n or checksum.hexdigest() != sha:
            raise ValueError('modified OCR receipt')
        yield from rows


def extra_files(w):
    for p in ('submit/batch/inputs/locators', 'submit/batch/evidence/annual',
              'submit/priority/software_homepage_evidence', 'submit/batch/inputs/consultants',
              'guardrail/legacy/priority', 'guardrail/cross/local/anchors', 'guardrail/cross/local/secondary',
              'guardrail/cross/local/sec', 'guardrail/cross/mail/new', 'source/evidence/all_observations',
              'guardrail/cross/mail/domain_only', 'guardrail/cross/mail/recovered',
              'continuation/fi-outside', 'scale/eu/icann_receipts', 'scale/eu/icann_extra_receipts'):
        f = w / (p+'.jsonl')
        if f.exists():
            yield f
    for d in sorted(w.iterdir()):
        if d.is_dir() and d.name.startswith(('discovery', 'newresearch', 'continuation')):
            for f in sorted(d.rglob('*.jsonl')):
                if 'receipts' in f.stem or f.stem in ('observations', 'extra', 'resumed'):
                    yield f


def main(w, version):
    out = w/'guardrail/cross'
    out.mkdir(exist_ok=True, parents=True)
    audit = out.parent/version
    snap = json.loads((audit/'audit.json').read_bytes())
    tlds = {s.lower().strip() for s in (ROOT/'config/iana_tlds_2026-12-02.txt').read_text().splitlines()}
    index = {}
    counts = Counter()
    for r in stream(audit/'decisions.jsonl.gz'):
        if r['year']:
            index[r['year'], r['hostname']] = r['reason']
    published = len(index)
    links = defaultdict(list)
    paths = {}

    covered = None
    if '--pool' in sys.argv[3:]:
        from recall_buffer import PATH, EvidencePool, sync_live, feed, historical, seed
        with EvidencePool(PATH) as pool:
            if not pool.db.execute('SELECT 1 FROM batches WHERE source LIKE "snapshot:%" LIMIT 1').fetchone():
                seed(pool,w,version)
            sync_live(pool)
            historical(pool,w,version)
            feed(pool,w)
            pool.db.execute('BEGIN')
            high = pool.cursor('ocr')[0]
            for key in pool.db.execute('SELECT year,hostname FROM stream_keys'):
                index.setdefault(key,'stream_only')
            # Include only keys from the audited year ledger or the verified OCR source.
            covered = sum(k in index for k in pool.db.execute('SELECT DISTINCT year,hostname FROM receipts'))
            if covered != len(index):
                pool.db.rollback()
                seed(pool,w,version)
                covered = sum(k in index for k in pool.db.execute('SELECT DISTINCT year,hostname FROM receipts'))
                if covered != len(index):
                    raise ValueError('unbound keys in primary ledger')
                pool.db.execute('BEGIN')
            for k in pool.db.execute('SELECT year,hostname FROM state'):
                if k in index:
                    links[k] = pool.rows(*k)
            paths['pool']=pool.summary()
            dbfile=ROOT/'work/periodical-collector-20261212/source-ledger.sqlite3'
            db=sqlite3.connect(dbfile.as_uri()+'?mode=ro',uri=True)
            for n,meta in db.execute('SELECT n,meta FROM issues WHERE rowid<=?',(high,)):
                counts['stream_receipts']+=n
                counts['support_receipts']+=json.loads(meta).get('support_count',0)
            db.close()
    else:
        def add(r, fam=None, live=False):
            h = r.get('hostname')
            if not isinstance(h, str):
                return
            k = r.get('year'), h.lower()
            if k not in index:
                if not live:
                    return
                if r.get('support_only'):
                    raise ValueError('orphan support, check source snapshot')
                index[k] = 'stream_only'
            a = witness(r, fam)
            if not a:
                counts['unbound_rows_skipped'] += 1
                return
            links[k].append(a)

        with gzip.open(w/'cloud'/(version+'.json.gz')) as fp:
            data = json.load(fp)
        if data['snapshot']['snapshot'] != snap['snapshot'] or data['snapshot']['baseline'] != 'merge261121-3':
            raise ValueError('wrong snapshot')
        for row in data['rows']:
            if row['year']:
                base = row['first']
                add(dict(base, year=row['year'], hostname=row['hostname']))
        del data
        print('cloud keys', published, 'first receipts', len(links), flush=True)
        dbfile = ROOT/'work/periodical-collector-20261212/source-ledger.sqlite3'
        db = sqlite3.connect(dbfile.as_uri()+'?mode=ro', uri=True)
        high, = db.execute('select max(rowid) from issues').fetchone()
        for r in live_rows(db, high):
            add(r, live=True)
            counts['stream_receipts'] += 1
            counts['support_receipts'] += int(bool(r.get('support_only')))
        db.close()
        for f in extra_files(w):
            i = 0
            for i, r in enumerate(stream(f), 1):
                fam = None
                if f.stem == 'software_homepage_evidence':
                    fam = 'software_homepage'
                if f.stem == 'sec':
                    fam = 'sec_filing'
                if f.stem == 'anchors':
                    fam = 'linux_periodicals'
                if f.stem == 'secondary':
                    fam = 'loc_sept11' if r['role'].startswith('loc_') else 'LSM'
                if f.stem == 'all_observations' and not r.get('source_family'):
                    fam = 'LSM' if 'linux-software-map' in r.get('source_url','') else None
                if f.stem == 'consultants':
                    fam = 'consultants'
                add(r, fam)
            paths[f.relative_to(w).as_posix()] = i
        capture = out/'captures/host-year.jsonl'
        if capture.exists():
            for r in stream(capture):
                a = r['best_capture']
                add(dict(a,year=r['year'],capture_status=a['raw_fields'][2],
                         capture_mime=a['mimetype'], capture_timestamp=a['raw_fields'][0]), 'retained_cdx_json')
    print('inputs',len(paths),'live high', high, 'keys',len(index),flush=True)
    counts.update(dict(index=len(index), cloud_with_history=published, stream_only=len(index)-published,
                       with_receipt=len(links) if covered is None else covered))
    matches = []
    by_pair = Counter()
    for k, rows in links.items():
        if len(rows) < 2:
            continue
        if len({r['source'] for r in rows}) == 1 or len({r['sha256'] for r in rows}) == 1:
            continue
        result = group_witnesses(rows)
        if result['artifacts'] < 2:
            continue
        y, h = k
        shape = integrity(h, tlds)
        types = result['channels']
        cross, url = result['cross'], bool(result['urls'])
        linked = len(result['url_channels']) >= 2
        support = any(r.get('support_only') for r in rows)
        direct = any(r['kind']=='capture' and str(r.get('capture_status'))=='200' and r['url'] for r in rows)
        risk = bool(shape) or index[k] in ('semantic_review','prior_exclusion','hostname_quarantine')
        identical = bool(result['same_url_cross'])
        repeated_title = bool(result['same_url_publications'])
        rank = (0 if direct and cross else 1 if identical else 2 if linked else
                3 if repeated_title else 4 if cross and url else 5 if url else 6 if cross else 7)
        if risk:
            rank += 8
        result.update(year=y,hostname=h,reason=index[k],shape=shape,priority=rank,
                      live_support=support,direct_200=direct)
        matches.append(result)
        for label, active in dict(multiple=True,cross=cross,any_url=url,cross_url=cross and url,
                                  same_url_cross=identical,same_url_publications=repeated_title,
                                  both_url=linked,cross_200=cross and direct,
                                  explicit_prefix_only=bool(result['prefixes']) and not url).items():
            if active:
                counts[label] += 1
                if not shape:
                    counts['structured_'+label] += 1
                if not risk:
                    counts['priority_'+label] += 1
                if support:
                    counts['live_'+label] += 1
                if index[k] != 'stream_only':
                    counts['published_key_'+label] += 1
        if cross:
            by_pair['+'.join(types)] += 1
    matches.sort(key=lambda r:(r['priority'],-len(r['channels']),-r['artifacts'],r['year'],r['hostname']))
    with gzip.open(out/'evidence.tmp', 'wt', encoding='utf8') as jf, (out/'matches.tmp').open(
            'w', encoding='utf-8-sig', newline='') as fp:
        writer = csv.writer(fp)
        writer.writerow(['年份','完整主机名','不同材料数','来源类别','含原网址的类别','跨类逐字相同网址','跨刊同网址','观测网址','仅协议与主机',
                         '状态200','流式新增佐证','原线索分类','结构提示','证据行号'])
        for i, item in enumerate(matches,1):
            jf.write(json.dumps(item,ensure_ascii=False)+'\n')
            writer.writerow([item['year'],item['hostname'],item['artifacts'],'+'.join(item['channels']),
                             '+'.join(item['url_channels']),' | '.join(item['same_url_cross']),
                             ' | '.join(item['same_url_publications']),' | '.join(item['urls'][:5]),
                             ' | '.join(item['prefixes'][:2]),int(item['direct_200']),int(item['live_support']),
                             item['reason'],','.join(item['shape']),i])
    os.replace(out/'evidence.tmp',out/'evidence.jsonl.gz')
    os.replace(out/'matches.tmp',out/'matches.csv')
    hashes = {name:hashlib.sha256((out/name).read_bytes()).hexdigest()
              for name in ('matches.csv', 'evidence.jsonl.gz')}
    summary = dict(schema=1,at=int(time.time()),snapshot=snap['snapshot'],version=version,issue_cursor=high,
                   sha256=hashes,
                   counts=counts, combinations=by_pair, inputs=paths, extra_credit=0,
                   semantics='Distinct materials and channels for the same exact host-year. Authorship may overlap.')
    (out/'summary.tmp').write_text(json.dumps(summary,indent=2,sort_keys=True), encoding='utf8')
    os.replace(out/'summary.tmp',out/'summary.json')
    print(dict(counts),by_pair.most_common(8))


if __name__ == '__main__':
    main(Path(sys.argv[1]).resolve(),sys.argv[2])
