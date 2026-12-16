"""Incremental unadjudicated collection. Never modifies the Hub or the annual master."""
from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import Counter
from contextlib import closing, contextmanager
from decimal import Decimal
import errno
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import tempfile
import time
import uuid
import zlib

from .core import ALL, YEARS, audit_binding, bit, canonical, host, sha, weights
from .baseline_index import BaselineIndex
from .year_masks import accepted_masks, accepted_revision, baseline_masks
from .recall_retained import iter_payload, read_manifest

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches(digest TEXT PRIMARY KEY, n INTEGER, size INTEGER, at INTEGER);
CREATE TABLE IF NOT EXISTS origins(digest TEXT, origin TEXT, PRIMARY KEY(digest,origin)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS sightings(digest TEXT, seq INTEGER, h TEXT, y INTEGER, payload BLOB,
 PRIMARY KEY(digest,seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS names(h TEXT PRIMARY KEY, bmask INTEGER, amask INTEGER, revision INTEGER);
CREATE INDEX IF NOT EXISTS sighting_year_host ON sightings(y,h);
CREATE INDEX IF NOT EXISTS recall_missing_baseline ON names(h) WHERE bmask IS NULL;
CREATE INDEX IF NOT EXISTS recall_missing_review ON names(h) WHERE amask IS NULL;
CREATE INDEX IF NOT EXISTS recall_revision_host ON names(revision,h);
CREATE INDEX IF NOT EXISTS recall_host_masks ON names(h,bmask,amask);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT);
CREATE TABLE IF NOT EXISTS failures(origin TEXT PRIMARY KEY, error TEXT, retry INTEGER);
"""

PENDING_BASELINE = "SELECT h FROM names WHERE bmask IS NULL ORDER BY h LIMIT 8192"
PENDING_REVIEW = "SELECT h FROM names WHERE revision IS NULL AND h>? ORDER BY h LIMIT 4096"
CHANGED_REVIEW = "SELECT h FROM names WHERE h>? AND revision IS NOT ? ORDER BY h LIMIT 4096"
STALE_REVISION = """SELECT 1 FROM names WHERE revision<?
                    UNION ALL SELECT 1 FROM names WHERE revision>?"""
MISSING_MASK = """SELECT 1 FROM names WHERE bmask IS NULL
                  UNION ALL SELECT 1 FROM names WHERE amask IS NULL"""
# collect maps every year outside YEARS to 0. Use the (y,h) index for
# each possible year. Malformed names do not participate in the names join.
MALFORMED_COUNT = ("SELECT count(*) FROM sightings WHERE h='' AND y IN (0,"
                   + ",".join("?" for _ in YEARS) + ")")
PUBLISHED_ROWS = """SELECT s.h,s.y,n.bmask,n.amask,count(*) FROM sightings s
                    JOIN names n INDEXED BY recall_host_masks ON s.h=n.h
                    GROUP BY s.y,s.h ORDER BY s.y,s.h"""


def _different_revision(db, revision):
    """Two bounded seeks. A non-NULL stale revision requires the ordinary full refresh."""
    return db.execute(STALE_REVISION + ' LIMIT 1', (revision, revision)).fetchone() is not None


def incomplete_membership(db, revision):
    """Independent index seeks within a single SQLite read snapshot, preserving IS NOT semantics."""
    if revision is None:
        bad = "SELECT 1 FROM names WHERE revision IS NOT NULL"
        args = ()
    else:
        bad = "SELECT 1 FROM names WHERE revision IS NULL UNION ALL " + STALE_REVISION
        args = (revision, revision)
    return db.execute(MISSING_MASK + " UNION ALL " + bad + " LIMIT 1", args).fetchone() is not None


def membership_query(db, query):
    """Allow old standalone readers before the collector has installed the covering index."""
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='recall_host_masks'").fetchone():
        return query
    return query.replace(" INDEXED BY recall_host_masks", "")


def readonly(f):
    return sqlite3.connect(Path(f).resolve().as_uri() + "?mode=ro", uri=True, timeout=4)


LARGE_INGRESS_BYTES = 64 << 20
_STAGE_NAME = re.compile(r'\.recall-stage-[0-9a-f]{32}')
_STAGE_FILES = {'prepared.sqlite3', 'prepared.sqlite3-journal', 'prepared.sqlite3-wal', 'prepared.sqlite3-shm'}


def _remove_stage(path):
    """Never walk a subtree or follow a link. Called with the collection owner lock."""
    def plain(info):
        return not (getattr(info, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)

    if not _STAGE_NAME.fullmatch(path.name):
        return
    fd = None
    try:
        root = path.lstat()
        if not stat.S_ISDIR(root.st_mode) or not plain(root):
            return
        if os.name == 'posix':
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            if not os.path.samestat(root, os.fstat(fd)):
                return
        names = set(os.listdir(fd if fd is not None else path))
        if not names <= _STAGE_FILES:
            return
        files = {}
        for name in names:
            info = os.stat(name, dir_fd=fd, follow_symlinks=False) if fd is not None else (path/name).lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not plain(info):
                return
            files[name] = info
        for name, info in files.items():
            if fd is not None:
                if not os.path.samestat(info, os.stat(name, dir_fd=fd, follow_symlinks=False)):
                    return
                os.unlink(name, dir_fd=fd)
            else:
                if not os.path.samestat(root, path.lstat()) or not os.path.samestat(info, (path/name).lstat()):
                    return
                (path/name).unlink()
        if os.path.samestat(root, path.lstat()):
            path.rmdir()
    except OSError:
        # Leave a busy or changed entry for inspection. Never mask a committed receipt.
        return
    finally:
        if fd is not None:
            os.close(fd)


@contextmanager
def _stage_directory(state):
    directory = state / ('.recall-stage-' + uuid.uuid4().hex)
    directory.mkdir(mode=0o700)
    try:
        yield directory
    finally:
        _remove_stage(directory)


def _observation(row):
    raw = row.get('hostname')
    try:
        name = host(raw.removesuffix('.'), candidate=False) if isinstance(raw, str) else ''
    except ValueError:
        name = ''
    year = row.get('year')
    if type(year) is not int or year not in YEARS:
        year = 0
    return name, year, zlib.compress(canonical(row), 1)


def _begin_batch(db, digest, origin):
    db.execute("BEGIN IMMEDIATE")
    return _new_origin(db, digest, origin)


def _new_origin(db, digest, origin):
    db.execute("INSERT OR IGNORE INTO origins VALUES(?,?)", (digest, origin))
    db.execute("DELETE FROM failures WHERE origin=?", (origin,))
    return db.execute("SELECT 1 FROM batches WHERE digest=?", (digest,)).fetchone() is None


def collect(db, digest, origin, size, records):
    """The last iteration may fail: data and completion receipt commit together."""
    if not re.fullmatch('[0-9a-f]{64}', digest):
        raise ValueError("bad digest")
    with db:
        if not _begin_batch(db, digest, origin):
            return None
        count = 0
        for count, row in enumerate(records, 1):
            name, year, payload = _observation(row)
            if name:
                db.execute("INSERT OR IGNORE INTO names(h) VALUES(?)", (name,))
            db.execute("INSERT INTO sightings VALUES(?,?,?,?,?)", (digest, count, name, year, payload))
        db.execute("INSERT INTO batches VALUES(?,?,?,?)", (digest, count, size, int(time.time())))
        return count


class _StageSpaceWait(Exception):
    """Retry under the ordinary disk floor without marking valid evidence as bad."""


def _stage_budget(state, floor, size, staged):
    # The incoming size may describe a compressed inbox. Reserve at least the
    # original allowance for the live import, and more if the stage expands.
    free = shutil.disk_usage(state).free
    if free < floor + 2 * max(size, staged):
        raise _StageSpaceWait
    return free - floor - 2 * size


def _prepare_large(path, state, size, records, floor):
    """No connection or transaction on recall.sqlite3 during the slow iterator."""
    with closing(sqlite3.connect(path)) as stage:
        page = stage.execute("PRAGMA page_size").fetchone()[0]
        limit = min(2**31-1, _stage_budget(state, floor, size, 0) // page)
        if limit < 3:
            raise _StageSpaceWait
        stage.execute(f"PRAGMA max_page_count={limit}")
        stage.execute("PRAGMA cache_size=-4096")
        stage.executescript("""
            CREATE TABLE rows(seq INTEGER PRIMARY KEY, h TEXT, y INTEGER, payload BLOB);
            CREATE TABLE hosts(h TEXT PRIMARY KEY) WITHOUT ROWID;
        """)
        count = 0
        with stage:
            for count, row in enumerate(records, 1):
                name, year, payload = _observation(row)
                if name:
                    stage.execute("INSERT OR IGNORE INTO hosts VALUES(?)", (name,))
                stage.execute("INSERT INTO rows VALUES(?,?,?,?)", (count, name, year, payload))
                if count % 2048 == 0:
                    used = page * stage.execute("PRAGMA page_count").fetchone()[0]
                    _stage_budget(state, floor, size, used)
            # iter_payload and inbox_rows verify hashes and counters at EOF.
    return count


def _collect_large(db, state, digest, origin, size, records, floor):
    """Attach a verified scratch database only for the atomic bulk insert."""
    if not re.fullmatch('[0-9a-f]{64}', digest):
        raise ValueError("bad digest")
    if db.execute("SELECT 1 FROM batches WHERE digest=?", (digest,)).fetchone():
        return collect(db, digest, origin, size, records)
    with _stage_directory(state) as directory:
        path = directory / 'prepared.sqlite3'
        try:
            try:
                count = _prepare_large(path, state, size, records, floor)
            finally:
                # sync retains its candidate generators until the end of the run.
                # Release a partially read payload on disk pressure or bad input.
                if hasattr(records, 'close'):
                    records.close()
            _stage_budget(state, floor, size, path.stat().st_size)
            db.execute("ATTACH DATABASE ? AS prepared_ingest", (str(path),))
            try:
                with db:
                    if not _begin_batch(db, digest, origin):
                        return None
                    db.execute("INSERT OR IGNORE INTO main.names(h) SELECT h FROM prepared_ingest.hosts")
                    inserted = db.execute("""INSERT INTO main.sightings(digest,seq,h,y,payload)
                        SELECT ?,seq,h,y,payload FROM prepared_ingest.rows ORDER BY seq""", (digest,))
                    if inserted.rowcount != count:
                        raise ValueError("staged observation count mismatch")
                    if shutil.disk_usage(state).free < floor:
                        raise _StageSpaceWait
                    db.execute("INSERT INTO main.batches VALUES(?,?,?,?)",
                               (digest, count, size, int(time.time())))
                return count
            finally:
                db.execute("DETACH DATABASE prepared_ingest")
        except sqlite3.Error as exc:
            if getattr(exc, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                raise _StageSpaceWait from exc
            raise


def inbox_rows(path, digest):
    hasher = hashlib.sha256()
    with gzip.open(path, 'rb') as fd:
        for n, raw in enumerate(fd, 1):
            hasher.update(raw)
            row = json.loads(raw)
            if not isinstance(row, dict) or not all(row.get(k) for k in ('source_url','sha256','locator','hostname')):
                raise ValueError(f'incomplete provenance line {n}')
            if not re.fullmatch('[0-9a-f]{64}',row['sha256']):
                raise ValueError(f'invalid artifact id line {n}')
            yield row
    if hasher.hexdigest() != digest:
        raise ValueError('input batch SHA-256 mismatch')


_RECEIPT_NAME = 'recall_parsed_receipts_v1'
# IS and = agree on the non-null literal. Keep this partial index out of
# existing full-manifest plans, which have a different projection.
_RECEIPT_WHERE = "state IS 'parsed' AND result_sha IS NOT NULL"
_RECEIPT_INDEX = (f"CREATE INDEX {_RECEIPT_NAME} ON source_jobs(state,created,id,result_sha) "
                  f"WHERE {_RECEIPT_WHERE}")
_RECEIPT_QUERY = ("SELECT id,result_sha FROM source_jobs "
                  "WHERE state='parsed' AND result_sha IS NOT NULL ORDER BY created DESC")
_RECEIPT_FAST = (f"SELECT id,result_sha FROM source_jobs INDEXED BY {_RECEIPT_NAME} "
                 f"WHERE {_RECEIPT_WHERE} ORDER BY created DESC,rowid DESC")


def _receipt_index(src):
    return src.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
                       (_RECEIPT_NAME,)).fetchone()


def _receipt_plans(src, sql):
    return [row[3] for row in src.execute('EXPLAIN QUERY PLAN ' + sql)]


def _receipt_legacy_order(src):
    plan = _receipt_plans(src, _RECEIPT_QUERY)
    return (len(plan) == 1 and 'INDEX source_jobs_oldest ' in plan[0] and
            [(r[2], r[3]) for r in src.execute("PRAGMA index_xinfo('source_jobs_oldest')") if r[5]]
            == [('state', 0), ('created', 0)])


_P_TABLE = 'recall_receipt_map_v1'
_P_META = 'recall_receipt_meta_v1'
_P_INSERT = 'recall_receipt_insert_v1'
_P_UPDATE = 'recall_receipt_update_v1'
_P_DELETE = 'recall_receipt_delete_v1'

# The current source_jobs membership remains authoritative. A NULL result_sha
# must overwrite a prior value, so it has its own row and is filtered at read.
_P_DDL = {
    _P_TABLE: f'CREATE TABLE {_P_TABLE}(job TEXT PRIMARY KEY, digest TEXT) WITHOUT ROWID',
    _P_META: (f'CREATE TABLE {_P_META}(k INTEGER PRIMARY KEY CHECK(k=1), generation TEXT NOT NULL, '
              'ready INTEGER NOT NULL CHECK(ready IN(0,1)), epoch INTEGER NOT NULL) WITHOUT ROWID'),
    _P_INSERT: f"""CREATE TRIGGER {_P_INSERT} AFTER INSERT ON source_jobs
        WHEN NEW.state='parsed' AND NEW.id IS NOT NULL BEGIN
        DELETE FROM {_P_TABLE} WHERE job=NEW.id;
        INSERT INTO {_P_TABLE} VALUES(NEW.id,NEW.result_sha);
        END""",
    _P_UPDATE: f"""CREATE TRIGGER {_P_UPDATE} AFTER UPDATE OF state,id,result_sha ON source_jobs
        WHEN NEW.state='parsed' OR OLD.state='parsed'
        BEGIN
        DELETE FROM {_P_TABLE} WHERE job=OLD.id OR job=NEW.id;
        INSERT INTO {_P_TABLE} SELECT NEW.id,NEW.result_sha WHERE NEW.state='parsed' AND NEW.id IS NOT NULL;
        END""",
    _P_DELETE: f"""CREATE TRIGGER {_P_DELETE} AFTER DELETE ON source_jobs
        WHEN OLD.state='parsed' BEGIN
        DELETE FROM {_P_TABLE} WHERE job=OLD.id;
        END""",
}
_P_KEYS = f"""SELECT j.id,p.job,p.digest FROM source_jobs AS j INDEXED BY source_jobs_priority
              LEFT JOIN {_P_TABLE} AS p ON p.job=j.id
              WHERE j.state='parsed' ORDER BY j.created DESC,j.rowid DESC"""
_P_ORIGINAL = ("SELECT id,result_sha FROM source_jobs "
               "WHERE state='parsed' AND result_sha IS NOT NULL ORDER BY created DESC")


def _p_schema(src):
    names = ','.join('?' for _ in _P_DDL)
    return dict(src.execute(f"SELECT name,sql FROM sqlite_master WHERE name IN ({names})",
                            tuple(_P_DDL)))


def _p_token(src):
    return src.execute(f'SELECT generation,ready,epoch FROM {_P_META} WHERE k=1').fetchone()


def _p_epoch(src):
    return src.execute('PRAGMA main.schema_version').fetchone()[0]


def _p_plan(src, sql):
    return [r[3] for r in src.execute('EXPLAIN QUERY PLAN ' + sql)]


def _p_supported(src):
    if not src.execute("SELECT 1 FROM sqlite_master WHERE type='index' "
                       "AND name='source_jobs_priority' AND tbl_name='source_jobs'").fetchone():
        return False
    plan = _p_plan(src, _P_ORIGINAL)
    if not (len(plan) == 1 and 'INDEX source_jobs_oldest ' in plan[0] and
            [(r[2],r[3]) for r in src.execute("PRAGMA index_xinfo('source_jobs_oldest')") if r[5]]
            == [('state',0), ('created',0)]):
        return False
    try:
        keys = _p_plan(src, _P_KEYS)
    except sqlite3.OperationalError as exc:
        if 'no query solution' in str(exc):
            return False
        raise
    return (any('COVERING INDEX source_jobs_priority ' in s for s in keys)
            and any('USING PRIMARY KEY ' in s for s in keys))


def _p_rows(src, *, verifying=False):
    # Caller holds a read transaction through manifest lookup. Staging,
    # unknown definitions, missing keys and unrecognized plans use legacy SQL.
    if _p_schema(src) != _P_DDL:
        return None
    state = _p_token(src)
    if (not state or state[2] != _p_epoch(src) or (not state[1] and not verifying)
            or not _p_supported(src)):
        return None
    rows = []
    for job, found, digest in src.execute(_P_KEYS):
        if found is None or found != job:
            return None
        if digest is not None:
            rows.append((job,digest))
    return rows


def _receipt_rows(src, detail):
    projection = _p_rows(src)
    if detail is not None:
        detail['projection'] = projection is not None
    if projection is not None:
        if detail is not None:
            detail['covered'] = True
        return projection
    # The same transaction also reads any missing manifests. A migration,
    # schema drift or a planner without partial-index support may not hide work.
    covered = False
    if _receipt_index(src) == (_RECEIPT_INDEX,) and _receipt_legacy_order(src):
        try:
            plan = _receipt_plans(src, _RECEIPT_FAST)
            covered = any('COVERING INDEX ' + _RECEIPT_NAME in p for p in plan)
        except sqlite3.OperationalError as exc:
            if 'no query solution' not in str(exc):
                raise
    if detail is not None:
        detail['covered'] = covered
    return src.execute(_RECEIPT_FAST if covered else _RECEIPT_QUERY).fetchall()


def _hub_inventory(hub, reuse, detail=None):
    """Read all current identities, and only missing manifests, in one short snapshot."""
    with closing(readonly(hub / 'queue.sqlite3')) as src:
        if reuse is None:
            rows = src.execute("""SELECT id,result_sha,manifest FROM source_jobs
                WHERE state='parsed' AND result_sha IS NOT NULL ORDER BY created DESC""").fetchall()
            return rows
        src.execute('BEGIN')
        started = time.monotonic()
        rows = _receipt_rows(src, detail)
        if detail is not None:
            detail['receipt_seconds'] = round(time.monotonic() - started, 4)
        missing = [jid for jid, digest in rows if (digest, 'hub/' + jid) not in reuse]
        bodies = {}
        for start in range(0, len(missing), 400):
            ids = missing[start:start+400]
            sql = ("SELECT id,result_sha,manifest FROM source_jobs WHERE id IN ("
                   + ','.join('?' for _ in ids) + ") AND state='parsed' AND result_sha IS NOT NULL")
            for jid, digest, body in src.execute(sql, ids):
                bodies[jid, digest] = body
        src.rollback()
    # A missing row must never be mistaken for an old receipt. Ellipsis is
    # internal only; a real NULL manifest is still a failed validation.
    return [(jid, d, ... if (d, 'hub/' + jid) in reuse else bodies[jid, d]) for jid, d in rows]


def candidates(state, hub=None, jobs=None, *, known_hub=None, detail=None):
    started = time.monotonic()
    for path in sorted((state/'inbox').glob('*.jsonl.gz')):
        digest = path.name.split('.')[0]
        yield digest, 'inbox/'+path.name, path.stat().st_size, inbox_rows(path, digest)
    if hub:
        # Detach all descriptors before opening any large payload, so no
        # read transaction pins the live writer's WAL while we parse.
        listed = time.monotonic()
        inventory = _hub_inventory(hub, known_hub, detail)
        if detail is not None:
            detail.update(inbox_seconds=round(listed-started, 4),
                          hub_seconds=round(time.monotonic()-listed, 4))
        for jid, digest, body in inventory:
            if body is ...:
                # Only sync supplies this set, intersected with committed origins.
                yield digest, 'hub/'+jid, 0, ()
                continue
            m = json.loads(body)
            if not re.fullmatch('[0-9a-f]{64}', digest) or m['result']['sha256'] != digest:
                raise ValueError('bad hub manifest binding')
            yield digest, 'hub/'+jid, m['result']['bytes'], iter_payload(hub/'results'/(digest+'.jsonl'),m)
    if jobs:
        for f in sorted(jobs.glob('*/result.manifest.json')):
            if not (f.parent/'result.jsonl').is_file():
                continue
            m = read_manifest(f.parent)
            yield m['result_sha256'], 'worker/'+f.parent.name, m['result_bytes'], iter_payload(f.parent/'result.jsonl',m)


_HUB_CHECK = 'hub-manifests-v1'


def _group_inbox(db, state, ordered, done, stats, byte_budget, floor, metrics):
    """Validate a bounded prefix outside the writer lock, then share one commit.

    A corrupt, unexpectedly large or capacity-limited input and the remaining
    suffix use the ordinary path with their original, still unopened iterators.
    """
    count = groups = 0
    while count + 1 < len(ordered):
        group = []
        n = packed = incoming = 0
        for key, origin, size, _ in ordered[count:count + 16]:
            if (size > 128*1024 or size >= LARGE_INGRESS_BYTES or key in done
                    or not re.fullmatch('[0-9a-f]{64}', key)
                    or origin != 'inbox/' + key + '.jsonl.gz'
                    or stats['input_bytes'] + incoming + size > byte_budget):
                break
            prepared = []
            try:
                with closing(inbox_rows(state/origin, key)) as rows:
                    for row in rows:
                        item = _observation(row)
                        n += 1
                        packed += len(item[2])
                        if n > 2048 or packed > 2*1024**2:
                            break
                        prepared.append(item)
                    else:
                        # Only the exhausted generator has verified the full body.
                        group.append((key, origin, size, prepared))
                        incoming += size
                        continue
            except (OSError, ValueError, KeyError, TypeError, EOFError, zlib.error):
                pass
            break
        if len(group) < 2 or shutil.disk_usage(state).free < floor + 8*1024**2 + 2*incoming:
            break
        added = []
        with db:
            db.execute('BEGIN IMMEDIATE')
            for key, origin, size, items in group:
                if not _new_origin(db, key, origin):
                    added.append((key, size, None))
                    continue
                db.executemany('INSERT OR IGNORE INTO names(h) VALUES(?)',
                               ((h,) for h, _, _ in items if h))
                db.executemany('INSERT INTO sightings VALUES(?,?,?,?,?)',
                               ((key, i, *v) for i, v in enumerate(items, 1)))
                db.execute('INSERT INTO batches VALUES(?,?,?,?)', (key,len(items),size,int(time.time())))
                added.append((key, size, len(items)))
        for key, size, length in added:
            done.add(key)
            if length is None:
                stats['content_reused'] += 1
                stats['bytes_avoided'] += size
            else:
                stats['new_payloads'] += 1
                stats['observations'] += length
                stats['input_bytes'] += size
        groups += 1
        count += len(group)
    if metrics is not None:
        metrics['inbox_groups'] = dict(commits=groups, payloads=count)
    return ordered[count:]


def _reuse_inventory(db, hub, known, interval, force):
    path = (hub / 'queue.sqlite3').resolve()
    st = path.stat()
    identity = [hashlib.sha256(os.fsencode(path)).hexdigest(), st.st_dev, st.st_ino]
    row = db.execute('SELECT v FROM meta WHERE k=?', (_HUB_CHECK,)).fetchone()
    if row and not force:
        try:
            saved = json.loads(row[0])
            checked = saved['checked_at']
            if (saved['identity'] == identity and type(checked) is int
                    and 0 <= int(time.time()) - checked < min(interval, 1200)):
                # A removed job must have its manifest checked on reappearance,
                # even if its old (digest, origin) still exists in the ledger.
                previous = {(d, origin) for d, origin in saved['present']}
                return identity, checked, known & previous, row[0]
        except (ValueError, TypeError, KeyError):
            pass
    return identity, None, None, None


def sync(db, state, hub, jobs, *, byte_budget, floor, publish_interval=0, force=False, metrics=None):
    started = time.monotonic()
    stats = Counter()
    done = {r[0] for r in db.execute('SELECT digest FROM batches')}
    known = set(db.execute('SELECT digest,origin FROM origins'))
    held = {k for k, in db.execute('SELECT origin FROM failures WHERE retry>?',(time.time(),))}
    pending, present = [], []
    track = bool(hub and publish_interval)
    reuse = None
    if track:
        identity, checked, reuse, previous_inventory = _reuse_inventory(
            db, hub, known, publish_interval, force or os.path.lexists(state / 'force-publish'))
    detail = None
    if reuse is not None and metrics is not None:
        metrics['enumeration'] = detail = dict(lookup_seconds=round(time.monotonic()-started, 4))
    stream = (candidates(state, hub, jobs, known_hub=reuse, detail=detail) if reuse is not None
              else candidates(state, hub, jobs))
    for key, origin, size, records in stream:
        if track and origin.startswith('hub/'):
            present.append((key, origin))
        if (key, origin) in known:
            stats['already_indexed'] += 1
        elif origin in held:
            stats['cooldown'] += 1
        else:
            pending.append((key,origin,size,records))
    if track:
        saving = time.monotonic()
        # Only complete enumeration certifies this generation. Failed or deferred
        # payloads cannot be reused until collect has committed their origins.
        if reuse is None:
            checked = int(time.time())
        saved = canonical(dict(identity=identity, checked_at=checked, present=present)).decode()
        if saved != previous_inventory:
            with db:
                db.execute("INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)", (_HUB_CHECK, saved))
        if metrics is not None:
            metrics['hub_manifests'] = dict(mode='full' if reuse is None else 'incremental',
                checked_at=checked, parsed=len(present),
                fetched=len(present) if reuse is None else sum(p not in reuse for p in present))
    enumerated = time.monotonic()
    if detail is not None:
        detail['save_seconds'] = round(enumerated-saving, 4)
    # Process small new items first. A single item may exceed a run's soft
    # payload budget, otherwise oversized files could never make progress.
    ordered = sorted(pending, key=lambda x:(not x[1].startswith('inbox/'),x[2]))
    if publish_interval:
        ordered = _group_inbox(db, state, ordered, done, stats, byte_budget, floor, metrics)
    for key,origin,size,records in ordered:
        if key not in done:
            if stats['input_bytes'] >= byte_budget:
                stats['queued'] += 1
                continue
            if shutil.disk_usage(state).free < floor + 2*size:
                stats['space_wait'] += 1
                continue
        try:
            if size >= LARGE_INGRESS_BYTES and key not in done:
                n = _collect_large(db,state,key,origin,size,records,floor)
            else:
                n = collect(db,key,origin,size,records)
        except _StageSpaceWait:
            stats['space_wait'] += 1
            continue
        except (OSError, ValueError, KeyError, TypeError, EOFError, zlib.error) as e:
            if (size >= LARGE_INGRESS_BYTES and key not in done and isinstance(e, OSError)
                    and e.errno in (errno.ENOSPC, getattr(errno, 'EDQUOT', -1))):
                stats['space_wait'] += 1
                continue
            with db:
                db.execute('INSERT OR REPLACE INTO failures VALUES(?,?,?)',
                           (origin, type(e).__name__+': '+str(e)[:180],int(time.time())+3600))
            stats['failed'] += 1
            continue
        if n is None:
            stats['content_reused'] += 1
            stats['bytes_avoided'] += size
        else:
            done.add(key)
            stats['new_payloads'] += 1
            stats['observations'] += n
            stats['input_bytes'] += size
    if metrics is not None:
        metrics['phase_seconds'] = dict(enumerate=round(enumerated-started, 4),
                                        collect=round(time.monotonic()-enumerated, 4))
    return dict(stats)


def refresh(db, index, source, binding):
    """Probe each distinct name once per frozen B. Recheck A on revision change."""
    with db:
        old = db.execute("SELECT v FROM meta WHERE k='baseline'").fetchone()
        if old != (binding['id'],):
            db.execute('UPDATE names SET bmask=NULL, revision=NULL')
            db.execute("INSERT OR REPLACE INTO meta VALUES('baseline',?)",(binding['id'],))
    probes = 0
    while True:
        names = [x[0] for x in db.execute(PENDING_BASELINE)]
        if not names:
            break
        masks = baseline_masks(index,names)
        index.verify_sources()
        with db:
            db.executemany('UPDATE names SET bmask=? WHERE h=?',((mask,h) for h,mask in masks.items()))
        probes += len(names)
    # No B file reads during the short A snapshot. Only publish when all
    # A masks refer to that transaction's revision.
    source.execute('BEGIN')
    try:
        rev = accepted_revision(source)
        with db:
            stale = _different_revision(db, rev)
            last = ''
            while True:
                pending = (db.execute(CHANGED_REVIEW, (last, rev)) if stale
                           else db.execute(PENDING_REVIEW, (last,)))
                names = [r[0] for r in pending]
                if not names:
                    break
                a = accepted_masks(source,names)
                db.executemany('UPDATE names SET amask=?,revision=? WHERE h=?',
                               ((mask,rev,h) for h,mask in a.items()))
                last = names[-1]
    finally:
        source.rollback()
    return rev,probes


def _identity(binding, rev, model, batches):
    total = sum(n for _, n in batches)
    digests = sorted(d for d, _ in batches)
    model_hash = hashlib.sha256(canonical(sorted((k, str(v)) for k, v in model.items()))).hexdigest()
    signature = hashlib.sha256(canonical([binding['id'], rev, digests, total, 'recall-v2', model_hash])).hexdigest()
    return dict(snapshot=signature, weights_sha256=model_hash, baseline=binding['baseline_id'],
                baseline_binding=binding['id'], reviewed_revision=rev, observations=total, payloads=len(digests))


def _batches(db):
    return db.execute("SELECT digest,n FROM batches ORDER BY rowid").fetchall()


def _complete_inventory(report):
    return (type(report.get('generated_at')) is int
            and type(report.get('unique_hosts')) is int
            and type(report.get('malformed_observations')) is int
            and isinstance(report.get('counts'), dict)
            and isinstance(report.get('conditional_eed_by_year'), dict))


def _inventory_line(h, y, b, a, n, w):
    return canonical(dict(scope='unreviewed_year' if y else 'undated_or_other_year',
                          hostname=h, year=y or None, observations=n, baseline_mask=b,
                          reviewed_mask=a, weight_if_approved=str(w) if y else None))


def _line_key(line):
    # Canonical JSONL contains normalized ASCII hostnames and no embedded quotes
    # in the hostname. Only decode the two sort fields at binary-search probes.
    start = line.index(b'"hostname":"') + len(b'"hostname":"')
    h = line[start:line.index(b'"', start)]
    year = line[line.rindex(b'"year":') + len(b'"year":'):-2]
    return (0 if year == b'null' else int(year), h)


def _merge_inventory(source, output, changes, expected_rows, block=512 * 1024):
    """Copy unchanged spans verbatim. Each replacement must match its exact old row."""
    changes = iter(changes)
    edit = next(changes, None)
    copied = 0
    while chunk := source.read(block):
        if not chunk.endswith(b'\n'):
            chunk += source.readline()
        if not chunk.endswith(b'\n'):
            raise ValueError('truncated inventory')
        lines = chunk.splitlines(keepends=True)
        copied += len(lines)
        if edit is None or _line_key(lines[-1]) < edit[0]:
            output.write(chunk)
            continue
        end, pos = _line_key(lines[-1]), 0
        while edit is not None and edit[0] <= end:
            key, old, new = edit
            idx = bisect_left(lines, key, pos, key=_line_key)
            if old is not None:
                if idx == len(lines) or lines[idx] != old:
                    raise ValueError('changed row not in inventory')
            elif idx < len(lines) and _line_key(lines[idx]) == key:
                raise ValueError('unexpected existing row')
            output.write(b''.join(lines[pos:idx]))
            output.write(new)
            pos = idx + int(old is not None)
            edit = next(changes, None)
        output.write(b''.join(lines[pos:]))
    while edit is not None:
        if edit[1] is not None:
            raise ValueError('missing prior inventory row')
        output.write(edit[2])
        edit = next(changes, None)
    if copied != expected_rows:
        raise ValueError('inventory count mismatch')


def _inventory_changes(db, offset, model, counts, masses):
    # Cursor is an ordinal, not a rowid. Only the immutable appended batches
    # contribute to delta. Look up exact multiplicity via the covering index.
    start = db.execute('SELECT rowid FROM batches ORDER BY rowid LIMIT 1 OFFSET ?',
                       (offset,)).fetchone()
    if start is None:
        return
    sql = """WITH changed AS (
        SELECT s.h,s.y,count(*) added FROM batches b
        CROSS JOIN sightings s ON s.digest=b.digest
        WHERE b.rowid>=? AND s.h<>'' GROUP BY s.y,s.h)
        SELECT c.h,c.y,c.added,n.bmask,n.amask,
               (SELECT count(*) FROM sightings t WHERE t.y=c.y AND t.h=c.h)
        FROM changed c CROSS JOIN names n INDEXED BY recall_host_masks ON n.h=c.h
        ORDER BY c.y,c.h"""
    for h, y, added, b, a, n in db.execute(membership_query(db, sql), start):
        if n < added:
            raise ValueError('invalid receipt multiplicity')
        if (b | a) & (bit(y) if y else ALL):
            if n == added:
                counts['known_keys'] += 1
            continue
        w = model.get(h.rsplit('.', 1)[-1], 0)
        old = None
        if n == added:
            counts['unreviewed_year' if y else 'undated_or_other_year'] += 1
            if y:
                masses[y] += w
        else:
            old = _inventory_line(h, y, b, a, n-added, w)
        yield (y, h.encode('ascii')), old, _inventory_line(h, y, b, a, n, w)


def _write_inventory(db, state, model, parent, output):
    if parent is not None:
        counts = Counter(parent['counts'])
        expected = counts['unreviewed_year'] + counts['undated_or_other_year']
        masses = Counter({int(k): Decimal(v) for k, v in parent['conditional_eed_by_year'].items()})
        edits = _inventory_changes(db, parent['payloads'], model, counts, masses)
        with gzip.open(state/parent['file'], 'rb') as previous:
            _merge_inventory(previous, output, edits, expected)
        return counts, masses
    counts, masses = Counter(), Counter()
    for h, y, b, a, n in db.execute(membership_query(db, PUBLISHED_ROWS)):
        if (b | a) & (bit(y) if y else ALL):
            counts['known_keys'] += 1
            continue
        counts['unreviewed_year' if y else 'undated_or_other_year'] += 1
        w = model.get(h.rsplit('.', 1)[-1], 0)
        if y:
            masses[y] += w
        output.write(_inventory_line(h, y, b, a, n, w))
    return counts, masses


def publish(db, state, binding, rev, model, *, staged=False, _parent=None, _stats=None):
    if incomplete_membership(db, rev):
        raise ValueError('incomplete membership snapshot')
    identity = _identity(binding, rev, model, _batches(db))
    signature = identity['snapshot']
    current = state/'latest.json'
    if current.is_file():
        try:
            prior = json.loads(current.read_bytes())
        except (UnicodeError, json.JSONDecodeError):
            prior = None
        target = state/(signature+'.jsonl.gz')
        if (isinstance(prior,dict) and _complete_inventory(prior)
                and all(prior.get(k)==v for k,v in identity.items())
                and prior.get('file')==target.name
                and target.is_file() and not target.is_symlink() and sha(target)==prior.get('sha256')):
            return prior
    with tempfile.NamedTemporaryFile(dir=state,delete=False) as tmp:
        tmpname=Path(tmp.name)
    try:
        try:
            with (gzip.open(tmpname, 'wb', compresslevel=3) as compressed,
                  io.BufferedWriter(compressed, 128 * 1024) as output):
                counts, masses = _write_inventory(db, state, model, _parent, output)
        except (ValueError, TypeError, KeyError, ArithmeticError, EOFError, gzip.BadGzipFile, zlib.error):
            if _parent is None:
                raise
            return publish(db, state, binding, rev, model, staged=staged, _stats=_stats)
        if _stats is not None:
            _stats['inventory_reused_batches'] = 0 if _parent is None else _parent['payloads']
        name=signature+'.jsonl.gz'
        os.replace(tmpname,state/name)
        report=dict(**identity,file=name,sha256=sha(state/name),
                    unique_hosts=db.execute('SELECT count(*) FROM names').fetchone()[0],
                    malformed_observations=db.execute(MALFORMED_COUNT, YEARS).fetchone()[0],
                    counts=dict(counts),conditional_eed_by_year={str(k):str(v) for k,v in masses.items()},
                    qualified_eed=None,generated_at=int(time.time()))
        if not staged:
            atomic_report(current,report)
            _prune(state, name)
        return report
    finally:
        tmpname.unlink(missing_ok=True)


def _prune(state, name):
    for old in sorted(state.glob('*.jsonl.gz'),key=lambda f:f.stat().st_mtime,reverse=True)[3:]:
        if re.fullmatch(r'[0-9a-f]{64}\.jsonl\.gz',old.name) and old.name!=name:
            old.unlink()


def _atomic_bytes(path, raw):
    t = tempfile.NamedTemporaryFile(dir=path.parent,delete=False)
    try:
        with t:
            t.write(raw)
            t.flush()
            os.fsync(t.fileno())
        os.replace(t.name,path)
    finally:
        Path(t.name).unlink(missing_ok=True)


def atomic_report(path,data):
    _atomic_bytes(path, canonical(data))


def _beijing_day(at):
    # The pace ledger uses a fixed UTC+8 day, regardless of the host timezone.
    return (at + 28800) // 86400 * 86400 - 28800


def _previous(state, binding, rev, model, batches, target, now, interval, *, same_day=False):
    """Only defer an intact, recent publication of an exact prefix of this ledger."""
    try:
        latest, pace, run = (json.loads((state / name).read_bytes())
                             for name in ('latest.json', 'pace.json', 'run.json'))
        n = latest['payloads']
        if type(n) is not int or not 0 <= n <= len(batches):
            return None
        parent = _identity(binding, rev, model, batches[:n])
        path = state / (parent['snapshot'] + '.jsonl.gz')
        if (any(latest[k] != v for k, v in parent.items())
                or run['inventory'] != latest or latest['file'] != path.name
                or any(pace[k] != parent[k] for k in ('snapshot', 'baseline', 'reviewed_revision'))
                or pace['daily_target'] != target
                or run['candidate_weight_24h'] != pace['last_24h']['conditional_eed']
                or not _complete_inventory(latest) or not isinstance(run['run'], dict)
                or not all(isinstance(pace[window]['conditional_eed'], str)
                           for window in ('last_hour', 'today', 'last_24h'))
                or type(pace['generated_at']) is not int
                or (same_day and (pace.get('today_start') != _beijing_day(now)
                                  or pace['generated_at'] < pace['today_start']))
                or not now - interval < latest['generated_at'] <= pace['generated_at'] <= now
                or path.is_symlink() or not path.is_file() or sha(path) != latest['sha256']):
            return None
        return latest
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _since_publication(db, published, model):
    """Count distinct dated additions only. Same-second first-digest changes are not additions."""
    counts, amount = Counter(), Decimal(0)
    # Use a rowid cursor, not the assumption that the rowids have no gaps.
    row = db.execute('SELECT rowid FROM batches ORDER BY rowid LIMIT 1 OFFSET ?', (published,)).fetchone()
    if row is not None:
        sql = """WITH delta AS (
            SELECT DISTINCT s.h, s.y FROM batches b CROSS JOIN sightings s ON s.digest=b.digest
            WHERE b.rowid>=? AND s.y BETWEEN 1996 AND 2001 AND s.h<>'')
            SELECT d.h,d.y,n.bmask,n.amask FROM delta d
            CROSS JOIN names n INDEXED BY recall_host_masks ON n.h=d.h
            WHERE NOT EXISTS (SELECT 1 FROM sightings old JOIN batches prior ON prior.digest=old.digest
                WHERE old.y=d.y AND old.h=d.h AND prior.rowid<?)"""
        for h, y, b, a in db.execute(sql, (row[0], row[0])):
            if b & bit(y):
                counts['baseline'] += 1
            elif a & bit(y):
                counts['reviewed'] += 1
            else:
                counts['unreviewed'] += 1
                amount += Decimal(str(model.get(h.rsplit('.', 1)[-1], 0)))
    return dict(first_seen=sum(counts.values()), in_baseline=counts['baseline'],
                in_reviewed_excluding_baseline=counts['reviewed'], unreviewed=counts['unreviewed'],
                conditional_eed=str(amount))



def _delta_seal(previous, identity, batches, counts):
    # The published signature sorts digests, so also bind their arrival order
    # and individual row counts, not merely the total number of observations.
    data = ['since-published-v1', previous['snapshot'], previous['payloads'],
            previous['generated_at'], identity, batches, counts]
    return hashlib.sha256(canonical(data)).hexdigest()


def _delta_resume(state, previous, binding, rev, model, batches):
    """A cache miss is always safe. Never trust a partial or different prefix."""
    try:
        path = state / 'ingress.json'
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
            return None
        with path.open('rb') as f:
            saved = json.loads(f.read(65537))
        n = saved['payloads']
        if (saved['mode'] != 'ingress' or type(n) is not int
                or not previous['payloads'] < n <= len(batches)
                or saved['published_snapshot'] != previous['snapshot']
                or saved['published_payloads'] != previous['payloads']
                or saved['published_observations'] != previous['observations']):
            return None
        prefix = batches[:n]
        identity = _identity(binding, rev, model, prefix)
        if any(saved[k] != v for k, v in identity.items()):
            return None
        counts = saved['since_publication']
        if saved['since_cursor_sha256'] != _delta_seal(previous, identity, prefix, counts):
            return None
        return n, counts
    except (ValueError, KeyError, TypeError, OSError, RecursionError):
        return None


def _delta_increment(db, state, previous, binding, rev, model, batches):
    # Each distinct (host, year) belongs to exactly one interval, determined
    # by the first batch containing it. Do not use wall time or pace_first:
    # an earlier or equal timestamp can legitimately change that digest.
    start = previous['payloads']
    cached = None
    if start < len(batches):
        cached = _delta_resume(state, previous, binding, rev, model, batches)
    if cached is None:
        return _since_publication(db, start, model), len(batches)-start
    offset, counts = cached
    if offset == len(batches):
        return counts, 0
    delta = _since_publication(db, offset, model)
    merged = {key: counts[key] + delta[key] for key in
              ('first_seen', 'in_baseline', 'in_reviewed_excluding_baseline', 'unreviewed')}
    merged['conditional_eed'] = str(Decimal(counts['conditional_eed']) + Decimal(delta['conditional_eed']))
    return merged, len(batches)-offset


def _commit_reports(state, reports):
    # Readers already compare snapshot IDs across reports. A process crash between
    # replacements forces a fresh full pass. Roll back ordinary write failures.
    prior = {}
    for name in reports:
        try:
            prior[name] = (state / name).read_bytes()
        except FileNotFoundError:
            prior[name] = None
    changed = []
    try:
        for name, value in reports.items():
            atomic_report(state / name, value)
            changed.append(name)
    except BaseException:
        for name in reversed(changed):
            if prior[name] is None:
                (state / name).unlink(missing_ok=True)
            else:
                _atomic_bytes(state / name, prior[name])
        raise


def _layered(db, state, binding, rev, model, target, interval, force, report, then):
    """Called only under the collection lock after sync and membership refresh."""
    from .recall_pace import index_first, measure
    started = time.monotonic()
    if incomplete_membership(db, rev):
        raise ValueError('incomplete membership snapshot')
    batches = _batches(db)
    current = _identity(binding, rev, model, batches)
    previous = None
    # A level-triggered request belongs to the caller, who removes it after
    # verifying their batch. No collector can accidentally clear a newer request.
    if not force and not os.path.lexists(state / 'force-publish'):
        checked_at = int(time.time())
        previous = _previous(state, binding, rev, model, batches, target, checked_at, interval,
                             same_day=True)
        if previous and (os.path.lexists(state / 'force-publish')
                         or int(time.time()) - previous['generated_at'] >= interval):
            previous = None
    checked = time.monotonic()
    if previous is None:
        # Expiry requires a fresh complete file. A verified append-only prefix
        # can still supply unchanged rows. A forced publication always rescans.
        parent = None
        if (interval and not force and not os.path.lexists(state / 'force-publish')
                and all(type(w) in (int, Decimal) for w in model.values())):
            now = int(time.time())
            parent = _previous(state, binding, rev, model, batches, target, now, now+1)
        previous = publish(db, state, binding, rev, model, staged=True, _parent=parent, _stats=report)
        published = time.monotonic()
        pace = measure(db, previous, model, int(time.time()), target)
        newly_indexed = pace['newly_indexed_batches']
    else:
        published = checked
        newly_indexed = index_first(db)
        pace = None
    indexed = time.monotonic()
    added, scanned = _delta_increment(db, state, previous, binding, rev, model, batches)
    seal = _delta_seal(previous, current, batches, added)
    # Midnight can also fall inside prefix verification, indexing or publication.
    # Never commit an ingress timestamp outside its matching daily report.
    generated_at = int(time.time())
    if pace is None and _beijing_day(checked_at) != _beijing_day(generated_at):
        # Re-enter once under the existing lock. A forced pass cannot recurse.
        return _layered(db, state, binding, rev, model, target, interval, True, report, then)
    if pace is not None and pace['today_start'] != _beijing_day(generated_at):
        pace = measure(db, previous, model, generated_at, target)
        pace['newly_indexed_batches'] = newly_indexed
    if 'phase_seconds' in report:
        report['phase_seconds'].update(publication_check=round(checked-started, 4),
            publish=round(published-checked, 4), pace=round(indexed-published, 4),
            since_publication=round(time.monotonic()-indexed, 4))
    ingress = dict(**report, **current, mode='published' if pace else 'ingress',
                   published_snapshot=previous['snapshot'], published_payloads=previous['payloads'],
                   published_observations=previous['observations'], newly_indexed_batches=newly_indexed,
                   since_publication=added, since_scanned_payloads=scanned, since_cursor_sha256=seal,
                   generated_at=generated_at, confirmed_eed=None,
                   seconds=round(time.monotonic()-then, 3))
    if pace is None:
        atomic_report(state / 'ingress.json', ingress)
        return ingress
    full = dict(**report, inventory=previous, candidate_weight_24h=pace['last_24h']['conditional_eed'],
                seconds=ingress['seconds'])
    _commit_reports(state, {'latest.json': previous, 'pace.json': pace,
                            'run.json': full, 'ingress.json': ingress})
    _prune(state, previous['file'])
    return full


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state',required=True,type=Path)
    parser.add_argument('--node',type=Path,help='Controller node.json; uses read-only B and A')
    parser.add_argument('--jobs',type=Path,help='Worker jobs directory')
    parser.add_argument('--max-mib',type=int,default=256)
    parser.add_argument('--reserve-mib',type=int,default=2048)
    parser.add_argument('--inbox-only',action='store_true')
    parser.add_argument('--daily-target', type=int, help='also publish first-seen unreviewed weights')
    parser.add_argument('--publish-interval-seconds', type=int, default=0,
                        help='defer full publication while a verified snapshot is fresh; default 0 always publishes')
    parser.add_argument('--force-publish', action='store_true',
                        help='force full publication this run; a persistent STATE/force-publish does the same')
    args=parser.parse_args(argv)
    if args.daily_target is not None and (not args.node or args.daily_target <= 0):
        parser.error('--daily-target requires --node and a positive value')
    if args.publish_interval_seconds < 0 or ((args.publish_interval_seconds or args.force_publish)
                                             and not args.daily_target):
        parser.error('layered publication requires --node, --daily-target and a nonnegative interval')
    if args.max_mib<=0 or args.reserve_mib<0:
        parser.error('invalid size')
    state=args.state.resolve()
    state.mkdir(parents=True,exist_ok=True)
    root=args.node.resolve().parent if args.node else None
    opts=json.loads(args.node.read_bytes()) if args.node else {}
    hub=root/opts.get('source_hub',{}).get('state','source-hub') if root and not args.inbox_only else None
    then=time.monotonic()
    from .locking import collector_lock
    with collector_lock(state/'collection'), closing(sqlite3.connect(state/'recall.sqlite3')) as db:
        # Only this owner can stage an ingress. A valid leftover is from an interrupted run.
        for candidate in state.glob('.recall-stage-*'):
            _remove_stage(candidate)
        # Per-connection KiB budget. Leave the source, Hub and durability settings alone.
        db.execute('PRAGMA main.cache_size=-24576')
        db.executescript(SCHEMA)
        metrics = {} if args.publish_interval_seconds else None
        stats=sync(db,state,hub,args.jobs,byte_budget=args.max_mib<<20,floor=args.reserve_mib<<20,
                   publish_interval=args.publish_interval_seconds, force=args.force_publish, metrics=metrics)
        report={'run':stats,'pending_errors':db.execute('SELECT count(*) FROM failures').fetchone()[0], **(metrics or {})}
        if root:
            opening = time.monotonic()
            opt={**opts,**opts.get('source_settlement',{})}
            model=root/opt['model']
            binding,annual=audit_binding(root/opt['audit'],model)
            idx=root/opt.get('baseline_index',str(Path(opts['state'])/'baseline-index'))
            with BaselineIndex(root/opt['baseline'],annual,idx,build_if_missing=False) as index, closing(readonly(root/opts['source_db'])) as source:
                opened = time.monotonic()
                rev,probes=refresh(db,index,source,binding)
                if metrics is not None:
                    report['baseline_io'] = dict(getattr(index, 'metrics', {}))
            model_weights = weights(model)
            if metrics is not None:
                report['phase_seconds'].update(open_baseline=round(opened-opening, 4),
                                               refresh=round(time.monotonic()-opened, 4))
            if args.publish_interval_seconds or args.force_publish:
                report['new_host_probes'] = probes
                result = _layered(db, state, binding, rev, model_weights, args.daily_target,
                                  args.publish_interval_seconds, args.force_publish, report, then)
                print(json.dumps(result, sort_keys=True))
                return
            report.update(new_host_probes=probes,inventory=publish(db,state,binding,rev,model_weights))
            if args.daily_target:
                from .recall_pace import measure
                pace = measure(db, report['inventory'], model_weights, int(time.time()), args.daily_target)
                atomic_report(state/'pace.json', pace)
                report['candidate_weight_24h'] = pace['last_24h']['conditional_eed']
        report['seconds']=round(time.monotonic()-then,3)
        atomic_report(state/'run.json',report)
        print(json.dumps(report,sort_keys=True))

if __name__=='__main__':
    main()

