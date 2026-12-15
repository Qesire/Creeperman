"""Incremental, non-scoring evidence pool. Receipts and cursor advance together."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
import sqlite3
import time
import zlib

from .recall_checkpoint import anchor
from .recall_editions import outside_period
from .recall_crosscheck import witness, group_witnesses, clean_witnesses
from .recall_file_filter import VERSION as FILE_RULE


def pack(row):
    return json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()


def unpack(blob, identity):
    raw = zlib.decompress(blob)
    if hashlib.sha256(raw).digest() != identity:
        raise ValueError('receipt checksum mismatch')
    return json.loads(raw)


class EvidencePool:
    """Single and corroborated observations share storage, never a credit counter."""
    def __init__(self, path, *, timeout=120, readonly=False):
        self._readonly = readonly
        self._preparing = False
        if readonly:
            uri = Path(path).resolve(strict=True).as_uri() + '?mode=ro'
            self.db = sqlite3.connect(uri, uri=True, timeout=timeout)
            self.db.execute('PRAGMA query_only=ON')
            self.db.execute('PRAGMA cache_size=-4096')
            return
        self.db = sqlite3.connect(path, timeout=timeout)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('PRAGMA cache_size=-98304')
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS receipts(
                year INTEGER NOT NULL CHECK(year BETWEEN 1996 AND 2001),
                hostname TEXT NOT NULL, identity BLOB NOT NULL, data BLOB NOT NULL,
                PRIMARY KEY(year,hostname,identity)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS state(
                year INTEGER NOT NULL, hostname TEXT NOT NULL, artifacts INTEGER NOT NULL,
                channels INTEGER NOT NULL, urls INTEGER NOT NULL, identical INTEGER NOT NULL,
                priority INTEGER NOT NULL, version INTEGER NOT NULL,
                PRIMARY KEY(year,hostname)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS recent ON state(version,priority);
            CREATE INDEX IF NOT EXISTS queue ON state(priority,version);
            CREATE TABLE IF NOT EXISTS progress(
                source TEXT PRIMARY KEY, cursor INTEGER NOT NULL, anchor TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS batches(
                version INTEGER PRIMARY KEY, source TEXT NOT NULL UNIQUE, added INTEGER NOT NULL,
                changed INTEGER NOT NULL, at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS stream_keys(
                year INTEGER, hostname TEXT, PRIMARY KEY(year,hostname)) WITHOUT ROWID;
            CREATE TEMP TABLE IF NOT EXISTS touched(
                year INTEGER, hostname TEXT, PRIMARY KEY(year,hostname)) WITHOUT ROWID;
            CREATE TEMP TABLE IF NOT EXISTS incoming(
                year INTEGER, hostname TEXT, identity BLOB, data BLOB);
        """)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.db.close()

    def cursor(self, source):
        return self.db.execute('SELECT cursor,anchor FROM progress WHERE source=?',
                               (source,)).fetchone() or (0, '')

    def seen(self, source):
        return self.db.execute('SELECT version FROM batches WHERE source=?', (source,)).fetchone()

    def rows(self, year, host, *, include_files=False):
        out = []
        for key, blob in self.db.execute(
                'SELECT identity,data FROM receipts WHERE year=? AND hostname=? ORDER BY identity',
                (year, host)):
            r = unpack(blob, key)
            if (r['year'],r['hostname']) != (year,host):
                raise ValueError('receipt key mismatch')
            if not outside_period(r):
                out.append(r)
        return out if include_files else clean_witnesses(out)

    def recheck_dates(self, keys, *, _namespace='date-review'):
        """Recompute the materialized groups. All original receipts remain available."""
        ordered = sorted(set(keys))
        source = _namespace + ':' + hashlib.sha256(pack(ordered)).hexdigest()
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            if self.seen(source):
                return 0
            version = self.db.execute('INSERT INTO batches(source,added,changed,at) VALUES(?,0,0,?)',
                                      (source,int(time.time()))).lastrowid
            self.db.execute('DELETE FROM touched')
            self.db.executemany('INSERT INTO touched VALUES(?,?)', ordered)
            changed = self._refresh(version)
            self.db.execute('UPDATE batches SET changed=? WHERE version=?',(changed,version))
            return len(ordered)

    def recheck_files(self, keys):
        """Refresh only impacted cross-source entries. Retain the original receipts."""
        return self.recheck_dates(keys, _namespace=FILE_RULE+'-position-v4')

    def projected_state(self, year, hostname):
        """Recreate the exact materialized values, including previously dropped groups."""
        records = self.rows(year, hostname, include_files=True)
        if len(records) < 2:
            return None
        # Removing disallowed positions can never turn one shared origin into two.
        for key in ('sha256', 'source'):
            first = records[0].get(key)
            if first and all(r.get(key) == first for r in records):
                return None
        # group_witnesses already filters the original set, including linked copies.
        result = group_witnesses(records)
        n = result['artifacts']
        if n < 2:
            return None
        def captured(rows):
            return any(r.get('url') and r['kind'] == 'capture' and
                       str(r.get('capture_status')) == '200' for r in rows)
        direct = captured(records)
        if direct and sum(g['linked'] for g in result['evidence']) < len(records):
            direct = captured(clean_witnesses(records))
        u, x = len(result['urls']), len(result['channels'])
        same = len(result['same_url_cross'])
        priority = (0 if same or (direct and x >= 2) else 1 if u and x >= 2 else
                    2 if result['same_url_publications'] else 3 if u else 4 if x >= 2 else 5)
        return n, x, u, same, priority

    def _refresh(self, version):
        changed = 0
        for y,h in self.db.execute("""
            SELECT t.year,t.hostname FROM touched t WHERE EXISTS(
            SELECT 1 FROM receipts r WHERE r.year=t.year AND r.hostname=t.hostname LIMIT 1 OFFSET 1)
            OR EXISTS(SELECT 1 FROM state s WHERE s.year=t.year AND s.hostname=t.hostname)
        """):
            state = self.projected_state(y, h)
            if state is None:
                # Identical sources can be linked transitively by a later receipt.
                self.db.execute('DELETE FROM state WHERE year=? AND hostname=?',(y,h))
                continue
            self.db.execute('INSERT OR REPLACE INTO state VALUES(?,?,?,?,?,?,?,?)',
                            (y,h,*state,version))
            changed += 1
        return changed

    def _prepare(self, records, stream):
        """Batch temp writes only. Never hold a pool write lock while consuming the source."""
        def fresh(page):
            for y,h,identity,raw in page:
                if self.db.execute('SELECT 1 FROM receipts WHERE year=? AND hostname=? AND identity=?',
                                   (y,h,identity)).fetchone():
                    # Receipts are append-only. Existing rows can still introduce stream keys.
                    if stream:
                        yield y,h,None,None
                else:
                    yield y,h,identity,zlib.compress(raw,1)

        def stage(page):
            with self.db:
                self.db.executemany('INSERT INTO incoming VALUES(?,?,?,?)', fresh(page))

        page = []
        for r in records:
            if not r or type(r['year']) is not int or not r['hostname'] or not all(
                    r.get(f) for f in ('source','sha256','locator','kind')):
                raise ValueError('unbound receipt')
            raw = pack(r)
            page.append((r['year'],r['hostname'],hashlib.sha256(raw).digest(),raw))
            if len(page) == 256:
                stage(page)
                page.clear()
        if page:
            stage(page)

    def _check_input(self, source, position):
        existing = self.seen(source)
        if not existing and position is not None:
            name, old, end, signature = position
            if self.cursor(name) != old or end <= old[0] or not signature:
                # The same publisher may have committed between both lookups.
                existing = self.seen(source)
                if not existing:
                    raise ValueError('stale cursor')
        if existing:
            return dict(version=existing[0], added=0, changed=0, replay=True)

    def put(self, source, records, *, position=None, stream=False):
        """One content-addressed input, already minimized by witness()."""
        if not isinstance(source,str) or not source:
            raise ValueError('missing input identity')
        if self._readonly:
            raise sqlite3.OperationalError('attempt to write a readonly database')
        if self._preparing or self.db.in_transaction:
            raise sqlite3.OperationalError('cannot start a transaction within a transaction')
        existing = self._check_input(source, position)
        if existing:
            return existing
        self._preparing = True
        try:
            self._prepare(records, stream)
            with self.db:
                self.db.execute('BEGIN IMMEDIATE')
                existing = self._check_input(source, position)
                if existing:
                    return existing
                version = self.db.execute('INSERT INTO batches(source,added,changed,at) VALUES(?,0,0,?)',
                                          (source,int(time.time()))).lastrowid
                self.db.execute('DELETE FROM touched')
                if stream:
                    self.db.execute('INSERT OR IGNORE INTO stream_keys SELECT year,hostname FROM incoming')
                # A competing publisher may have inserted identical receipts during preparation.
                self.db.execute("""INSERT OR IGNORE INTO touched SELECT year,hostname FROM incoming t
                    WHERE data IS NOT NULL AND NOT EXISTS (SELECT 1 FROM receipts r
                    WHERE r.year=t.year AND r.hostname=t.hostname AND r.identity=t.identity)""")
                added = self.db.execute("""INSERT INTO receipts SELECT * FROM incoming WHERE data IS NOT NULL
                    ON CONFLICT(year,hostname,identity) DO NOTHING""").rowcount
                changed = self._refresh(version)
                if position is not None:
                    name, old, end, signature = position
                    self.db.execute('INSERT OR REPLACE INTO progress VALUES(?,?,?)',(name,end,signature))
                self.db.execute('UPDATE batches SET added=?,changed=? WHERE version=?',(added,changed,version))
            return dict(version=version, added=added, changed=changed, replay=False)
        finally:
            self._preparing = False
            with self.db:
                self.db.execute('DELETE FROM incoming')

    def sync_ocr(self, db, chunk=250):
        """Read completed issues only. Verify every issue, including support-only ones."""
        start = self.cursor('ocr')
        if start[0] and anchor(db,start[0]) != start[1]:
            raise ValueError('source ledger changed')
        high, = db.execute('SELECT coalesce(max(rowid),0) FROM issues').fetchone()
        if start[0] > high or not isinstance(chunk,int) or chunk<=0:
            raise ValueError('invalid cursor or batch size')
        added = changed = 0
        while start[0] < high:
            end = min(high,start[0]+chunk)
            sig = anchor(db,end)
            def verified():
                for item,n,sha in db.execute(
                        'SELECT id,n,sha FROM issues WHERE rowid>? AND rowid<=? ORDER BY rowid',
                        (start[0],end)):
                    check = hashlib.sha256()
                    count = 0
                    for seq,blob in db.execute(
                            'SELECT seq,data FROM observations WHERE id=? ORDER BY seq',(item,)):
                        row = json.loads(zlib.decompress(blob))
                        if seq!=count or row['edition']!=item:
                            raise ValueError('wrong issue or sequence')
                        count += 1
                        check.update(blob)
                        yield witness(row)
                    if count!=n or check.hexdigest()!=sha:
                        raise ValueError('damaged source issue')
            info = self.put(f'ocr:{start[0]}:{end}:{sig}',verified(),
                            position=('ocr',start,end,sig),stream=True)
            added += info['added']
            changed += info['changed']
            start = self.cursor('ocr')
        return dict(cursor=start[0], added=added, changed=changed)

    def summary(self):
        row = self.db.execute('''SELECT count(*),coalesce(sum(channels>1),0),
            coalesce(sum(channels>1 AND urls>0),0),coalesce(sum(identical>0),0) FROM state''').fetchone()
        return dict(zip(('multiple','cross','cross_url','same_url_cross'),row),
                    version=self.db.execute('SELECT coalesce(max(version),0) FROM batches').fetchone()[0],
                    receipts=self.db.execute('SELECT coalesce(sum(added),0) FROM batches').fetchone()[0],
                    cursor=self.cursor('ocr')[0])

