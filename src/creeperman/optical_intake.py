"""Ingest local optical directory leads and retained listing bytes without network access."""
import hashlib
import json
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import re
import stat
import time
from urllib.parse import unquote, urlsplit

from . import optical_catalog
from .source_frontier import MAX_BYTES

LINE_BYTES = 65536
HOLDS_DDL = """
CREATE TABLE IF NOT EXISTS optical_snapshot_holds(id TEXT PRIMARY KEY, path TEXT NOT NULL, url TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS optical_snapshot_hold_url ON optical_snapshot_holds(url);
CREATE INDEX IF NOT EXISTS optical_snapshot_hold_path ON optical_snapshot_holds(path);
"""
DDL = HOLDS_DDL + """
CREATE TABLE IF NOT EXISTS optical_intake_files(path TEXT PRIMARY KEY, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS optical_intake_issues(
    id TEXT PRIMARY KEY, path TEXT NOT NULL, position INTEGER NOT NULL, record TEXT NOT NULL,
    state TEXT NOT NULL, reason TEXT NOT NULL, attempt INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS optical_intake_wait ON optical_intake_issues(path,state,attempt);
CREATE TABLE IF NOT EXISTS optical_intake_witnesses(
    id TEXT PRIMARY KEY, path TEXT NOT NULL, position INTEGER NOT NULL, url TEXT NOT NULL, record TEXT NOT NULL);
"""


class MissingSnapshot(Exception):
    def __init__(self, url, reason):
        super().__init__(reason)
        self.url = url


def _snapshot_path(parent, value):
    if not isinstance(value, str) or not value.strip() or '\0' in value:
        raise ValueError('invalid snapshot path')
    win = PureWindowsPath(value)
    relative = Path(*win.parts)
    if win.drive or win.root or relative.is_absolute() or '..' in relative.parts:
        raise ValueError('snapshot must be relative to the manifest directory')
    try:
        resolved = (parent / relative).resolve()
    except (OSError, RuntimeError) as exc:
        raise ValueError("invalid snapshot path") from exc
    if resolved == parent or not resolved.is_relative_to(parent):
        raise ValueError('snapshot escapes manifest directory')
    return resolved


def _stored_body(db, sha, url):
    if sha is None:
        versions = db.execute("""SELECT DISTINCT sha FROM documents WHERE source_url IN (?,?)
            AND format IN ('html','optical-snapshot') LIMIT 2""", (url, url.rstrip('/'))).fetchall()
        if len(versions) != 1:
            return None
        sha = versions[0][0]
    row = db.execute('SELECT bytes FROM bodies WHERE sha=? AND length(bytes)<=?', (sha, MAX_BYTES)).fetchone()
    if not row:
        return None
    if hashlib.sha256(row[0]).hexdigest() != sha:
        raise ValueError('stored listing digest mismatch')
    return row[0]


def directory_url(f, value):
    url, root = optical_catalog.ensure_in_scope(f, value, directory=True)
    original_path = unquote(urlsplit(value).path)
    if url != root and not original_path.endswith('/') and PurePosixPath(original_path).suffix.lower() in {
            '.html', '.htm', '.txt', '.pdf', '.warc', '.cdxj', '.iso', '.zip', '.lha', '.exe', '.gz'}:
        raise ValueError('expected a directory lead, received a member URL')
    return url


def _process(f, parent, record):
    if isinstance(record, str):
        record = {'url': record}
    if not isinstance(record, dict) or not isinstance(record.get('url'), str):
        raise ValueError('expected a directory URL or an object with url')
    url = directory_url(f, record['url'])
    sha = record.get('body_sha256')
    if sha is not None and (not isinstance(sha, str) or not re.fullmatch('[0-9a-fA-F]{64}', sha)):
        raise ValueError('invalid body_sha256')
    sha = sha.lower() if sha else None
    body = None
    if 'snapshot' in record:
        path = _snapshot_path(parent, record['snapshot'])
        try:
            if not stat.S_ISREG(path.stat().st_mode):
                raise ValueError('snapshot must be a regular file')
            with path.open('rb') as fp:
                body = fp.read(MAX_BYTES + 1)
        except OSError as exc:
            # Only identical bytes can replace an explicitly declared local snapshot.
            body = _stored_body(f.db, sha, url) if sha else None
            if body is None:
                raise MissingSnapshot(url, f'snapshot unavailable: {exc}') from exc
        if len(body) > MAX_BYTES:
            raise ValueError('snapshot exceeds byte limit')
        if sha and hashlib.sha256(body).hexdigest() != sha:
            raise MissingSnapshot(url, 'snapshot does not match body_sha256')
    else:
        body = _stored_body(f.db, sha, url)
    optical_catalog.register_lead(f, url, snapshot=body)
    return url, ('snapshots' if body is not None else 'leads')


def _apply(f, manifest, pos, record, info, *, issue_id=None, problem=None):
    db = f.db
    data = json.dumps(record, ensure_ascii=True, sort_keys=True)
    if not issue_id:
        identity = json.dumps([str(manifest), pos, data])
        row_id = hashlib.sha256(identity.encode()).hexdigest()
    else:
        row_id = issue_id
    db.execute('SAVEPOINT optical_intake_row')
    try:
        if problem:
            raise ValueError(problem)
        url, kind = _process(f, manifest.parent, record)
    except (ValueError, MissingSnapshot) as exc:
        db.execute('ROLLBACK TO optical_intake_row')
        state = 'waiting' if isinstance(exc, MissingSnapshot) else 'invalid'
        prior = db.execute("SELECT coalesce(max(attempt),0)+1 FROM optical_intake_issues WHERE path=? AND state='waiting'",
                           (str(manifest),)).fetchone()[0]
        db.execute("""INSERT INTO optical_intake_issues VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET state=excluded.state, reason=excluded.reason, attempt=excluded.attempt""",
            (row_id, str(manifest), pos, data, state, str(exc), prior))
        if state == 'waiting':
            db.execute('INSERT OR REPLACE INTO optical_snapshot_holds VALUES(?,?,?)',
                       (row_id, str(manifest), exc.url))
        else:
            db.execute('DELETE FROM optical_snapshot_holds WHERE id=?', (row_id,))
            info['errors_this_tick'] += 1
    else:
        db.execute('INSERT OR IGNORE INTO optical_intake_witnesses VALUES(?,?,?,?,?)',
                   (row_id, str(manifest), pos, url, data))
        info[kind] += 1
        db.execute('DELETE FROM optical_snapshot_holds WHERE id=?', (row_id,))
        db.execute('DELETE FROM optical_intake_issues WHERE id=?', (row_id,))
        if issue_id:
            info['recovered'] += 1
    finally:
        db.execute('RELEASE optical_intake_row')


def _format(path, fp):
    if path.suffix.lower() == '.json':
        return 'json'
    if path.suffix.lower() in ('.jsonl', '.ndjson'):
        return 'lines'
    prefix = fp.read(4096).decode('utf-8-sig', errors='replace').lstrip()
    fp.seek(0)
    if prefix.startswith('[') or re.match(r'^\{(?:[ \t]*[\r\n]|\s*"roots"\s*:)', prefix):
        return 'json'
    return 'lines'


def _decode_line(raw):
    line = raw.decode('utf-8-sig').strip()
    if not line or line.startswith('#'):
        return None
    return json.loads(line) if line.startswith(('{','[','"')) else line


def _read_lines(f, path, fp, st, info, limit, deadline):
    fp.seek(st['pos'])
    for index in range(limit):
        if index and deadline is not None and time.monotonic() >= deadline:
            break
        pos = fp.tell()
        raw = fp.readline(min(LINE_BYTES + 1, st['size'] - pos))
        if not raw:
            break
        unterminated = not raw.endswith(b'\n')
        if unterminated and not st.get('discarding') and len(raw) <= LINE_BYTES:
            st['tail'] = pos
        if st.get('discarding') or len(raw) > LINE_BYTES:
            if not st.get('discarding'):
                _apply(f, path, pos, '<oversize line>', info, problem='manifest line exceeds byte limit')
            st['discarding'] = not raw.endswith(b'\n')
        else:
            try:
                record = _decode_line(raw)
            except (ValueError, RecursionError) as exc:
                if unterminated:
                    st['partial_error'] = str(exc)
                else:
                    _apply(f, path, pos, raw[:256].decode(errors='replace'), info, problem=str(exc))
            else:
                if record is not None:
                    _apply(f, path, pos, record, info)
        st['pos'] = fp.tell()
        info['processed'] += 1
    st['complete'] = st['pos'] == st['size']


def _read_json(f, path, fp, st, info, limit, deadline):
    try:
        if st['size'] > MAX_BYTES:
            raise ValueError('JSON manifest exceeds byte limit; use JSONL')
        data = json.loads(fp.read(st['size']).decode('utf-8-sig'))
        rows = data.get('roots', [data]) if isinstance(data, dict) else data
        if not isinstance(rows, list):
            raise ValueError('expected JSON array or roots array')
    except (ValueError, RecursionError) as exc:
        _apply(f, path, 0, '<JSON document>', info, problem=str(exc))
        st['complete'] = True
        return
    start = st['pos']
    for i in range(start, min(start + limit, len(rows))):
        if i != start and deadline is not None and time.monotonic() >= deadline:
            break
        _apply(f, path, i, rows[i], info)
        st['pos'] = i + 1
        info['processed'] += 1
    st['complete'] = st['pos'] == len(rows)


def _finish_replacement(db, path):
    # Old holds survive until the replacement has been read, including beyond
    # the per-tick intake budget. Reobserved records re-established their holds.
    db.execute("""DELETE FROM optical_snapshot_holds WHERE path=? AND id IN
            (SELECT id FROM optical_intake_issues WHERE path=? AND state='checking')""", (path, path))
    db.execute("UPDATE optical_intake_issues SET state='superseded' WHERE path=? AND state='checking'", (path,))


def _retire(db, path):
    db.execute("UPDATE optical_intake_issues SET state='superseded' WHERE path=? AND state IN ('waiting','checking')", (path,))
    db.execute('DELETE FROM optical_snapshot_holds WHERE path=?', (path,))
    db.execute('DELETE FROM optical_intake_files WHERE path=?', (path,))


def retire_inputs(f, paths):
    """Release inactive manifest holds when opening the owner's current configuration."""
    active = {str(Path(path).resolve()) for path in paths}
    db = f.db
    db.executescript(DDL)
    with db:
        for path, in db.execute('SELECT path FROM optical_intake_files').fetchall():
            if path not in active:
                _retire(db, path)


def ingest(f, path, *, limit=100, deadline=None):
    """Consume up to limit manifest records/chunks and retry one earlier snapshot."""
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('optical intake limit must be 1..1000')
    path = Path(path).resolve()
    db = f.db
    db.executescript(DDL)
    info = dict(processed=0, snapshots=0, leads=0, recovered=0, errors_this_tick=0, complete=False)
    saved = db.execute('SELECT state FROM optical_intake_files WHERE path=?', (str(path),)).fetchone()
    st = json.loads(saved[0]) if saved else {}
    with db:
        wait = db.execute("""SELECT id,position,record FROM optical_intake_issues WHERE path=? AND state='waiting'
            ORDER BY attempt,id LIMIT 1""", (str(path),)).fetchone()
        try:
            fp = path.open('rb')
        except OSError as exc:
            info['unavailable'] = str(exc)
            if isinstance(exc, FileNotFoundError):
                _retire(db, str(path))
        else:
            with fp:
                s = os.fstat(fp.fileno())
                identity = [s.st_dev, s.st_ino]
                changed = st.get('mtime') != s.st_mtime_ns or st.get('size') != s.st_size
                if st.get('identity') != identity or (changed and not (
                        st.get('format') == 'lines' and 0 < st.get('size', 0) < s.st_size)):
                    if st:
                        db.execute("UPDATE optical_intake_issues SET state='checking' WHERE path=? AND state='waiting'", (str(path),))
                    wait = None
                    st = dict(identity=identity, format=_format(path, fp), pos=0, complete=False)
                elif changed:
                    tail = st.pop('tail', None)
                    had_partial = st.pop('partial_error', None)
                    if tail is not None:
                        fp.seek(st['size'])
                        if had_partial or fp.read(1) != b'\n':
                            st['pos'] = tail
                            db.execute("UPDATE optical_intake_issues SET state='checking' WHERE path=? AND position>=? AND state='waiting'",
                                       (str(path), tail))
                            if wait and wait['position'] >= tail:
                                wait = None
                    st['complete'] = False
                st.update(size=s.st_size, mtime=s.st_mtime_ns)
                reading = not st['complete']
                if reading:
                    if st['format'] == 'json':
                        _read_json(f, path, fp, st, info, limit, deadline)
                    else:
                        _read_lines(f, path, fp, st, info, limit, deadline)
                if reading and st['complete']:
                    _finish_replacement(db, str(path))
                if wait:
                    _apply(f, path, wait['position'], json.loads(wait['record']), info, issue_id=wait['id'])
                info['complete'] = st['complete']
                if 'partial_error' in st:
                    info['partial_line'] = {'offset': st['tail'], 'reason': st['partial_error']}
                encoded = json.dumps(st)
                if not saved or encoded != saved[0]:
                    db.execute('INSERT OR REPLACE INTO optical_intake_files VALUES(?,?)', (str(path), encoded))
    counts = dict(db.execute('SELECT state,count(*) FROM optical_intake_issues WHERE path=? GROUP BY state', (str(path),)))
    info.update(pending_snapshots=counts.get('waiting',0) + counts.get('checking',0),
                superseded=counts.get('superseded',0), errors=counts.get('invalid',0))
    return info
