"""Read-only, bounded feedback from published Azure periodical receipts.

attempts includes terminal failures, success includes zero-output OCR successes.
urls counts first active literal host-years. url_units is the corresponding sum
of integer weights (10,000 per conditional EED). seconds estimates occupied time
from nearby completions on the same worker, including waits, not network time.
No observations, URLs or statistics are persisted here.
"""
from collections import defaultdict
from contextlib import ExitStack, closing
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
from time import monotonic
import zlib

BASE = Path('/home/azureuser/Creeperman/work/azure-edge')
ART = 'cb4c2bc9472c2062bbb7038d85535c24bf6e6def2609a3c25083105f639d1c99'
SHARD = '823a9783170eacac2a84836a369c8fac5bb8d4fd7849f7ceee4e16d7afc5c443'
HEX = re.compile('[a-f0-9]{64}')
EMPTY = sha256(b'').hexdigest()
UNAVAILABLE = (OSError, sqlite3.Error, ValueError, TypeError, KeyError, IndexError,
               AttributeError, RecursionError, zlib.error, OverflowError)


def require(test):
    if not test:
        raise ValueError('unverifiable receipt')


def check_time(end):
    if monotonic() >= end:
        raise TimeoutError('feedback budget')


def checked(path):
    require(path.resolve(strict=True) == path and path.is_file())
    return path


def read(path, cap):
    with checked(path).open('rb') as stream:
        data = stream.read(cap + 1)
    require(len(data) <= cap)
    return data


def ro(stack, path, end):
    check_time(end)
    require(not any(Path(str(path) + suffix).is_symlink()
                    for suffix in ('-journal', '-wal', '-shm')))
    db = stack.enter_context(closing(sqlite3.connect(
        checked(path).as_uri() + '?mode=ro', uri=True, timeout=0.05)))
    db.set_progress_handler(lambda: int(monotonic() >= end), 1000)
    db.execute('pragma query_only=on')
    db.execute('pragma trusted_schema=off')
    db.execute('pragma cache_size=-768')
    return db


def published(index, side):
    # V2 only appends batches. Check the published count and connection-local
    # change counter at both ends instead of holding a WAL snapshot while decoding.
    version = index.execute('pragma data_version').fetchone()
    stamp = json.loads(read(side/'status.json', 131072))
    require((stamp['artifact'], stamp['baseline'], stamp['version']) ==
            (ART, 'merge261121-3', 'filename-exclusion-2'))
    require(type(stamp['through']) is int and HEX.fullmatch(stamp['snapshot']))
    require(index.execute('select count(*) from batches').fetchone() ==
            (stamp['batches'],) and stamp['batches'] > 0)
    return stamp['through'], stamp['snapshot'], version


def plans(stack, root, end):
    path = root/'plan.jsonl'
    initial = {}
    if path.is_file():
        data = read(path, 1024 * 1024)
        require(sha256(data).hexdigest() == SHARD)
        for line in data.splitlines():
            item = json.loads(line)
            initial[item['id']] = (item['series'], item['query_sha256'], item['doc_index'])
    path = root/'autosupply61/queue.sqlite3'
    queue = ro(stack, path, end) if path.is_file() else None

    def matches(key, ref):
        if key in initial:
            return initial[key] == ref
        if queue is None:
            return False
        row = queue.execute('''select seq,id,series,query_sha256,doc_index
            from editions where id=?''', (key,)).fetchone()
        return row and row[0] > 0 and row[1] == key and row[2:] == ref
    return matches


def recent(state, fleet, limit, end):
    # Finalize each SELECT before inspecting metadata. The source may use
    # rollback journalling. Never select the potentially large body column.
    tail = 2**63 - 1
    fields = 'j.node,j.allocated,j.ack' if fleet else "'local',null,null"
    join = 'join jobs j on j.id=d.id' if fleet else ''
    sql = f'''select d.rowid,d.id,d.at,d.outcome,d.n,d.urls,d.receipt,d.batch,
        case when length(d.meta)<=16384 then d.meta end,{fields}
        from done d {join} where d.rowid<? order by d.rowid desc limit ?'''
    rows = []
    while len(rows) < limit:
        check_time(end)
        page = state.execute(sql, (tail, min(24, limit-len(rows)))).fetchall()
        if not page:
            break
        tail = page[-1][0]
        rows.extend(page)
    return rows


def decode(blob):
    dec = zlib.decompressobj()
    line = dec.decompress(blob, 32769)
    require(len(line) <= 32768 and dec.eof and not dec.unused_data)
    return line if line.endswith(b'\n') else line + b'\n'


def measure(raw, index, digest, total, wanted, end):
    # A single publication can span multiple editions. Verify both the whole
    # batch and each selected edition, including an incomplete window boundary.
    stats = {key: [sha256(), 0, 0, 0, 0] for key in wanted}
    signature = sha256()
    pos = 0
    while pos < total:
        check_time(end)
        page = raw.execute('''select seq,h,y,
            case when length(payload)<=32768 then payload end
            from sightings where digest=? and seq>? order by seq limit 24''',
            (digest, pos)).fetchall()
        require(page)
        for seq, host, year, blob in page:
            require(seq == pos + 1 and seq <= total)
            pos = seq
            line = decode(blob)
            signature.update(line)
            obs = json.loads(line)
            key = obs['edition']
            if key not in stats:
                continue
            result = stats[key]
            result[0].update(line)
            result[1] += 1
            if not obs.get('literal_url'):
                continue
            result[2] += 1
            if not host or not 1996 <= year <= 2001:
                continue
            require(obs['hostname'] == host and obs['year'] == year)
            owner = index.execute('''select units from seen where h=? and y=?
                and known=0 and first is not null and shape=0 and units>=0
                and d=? and seq=?''', (host, year, digest, seq)).fetchone()
            if owner:
                result[3] += 1
                result[4] += owner[0]
    require(signature.hexdigest() == digest)
    for key, (sig, n, urls, _, _) in stats.items():
        require((sig.hexdigest(), n, urls) == wanted[key])
    return stats


def sample(path, fleet, limit, max_rows, raw, index, through, end):
    batches = defaultdict(dict)
    rows = []
    previous = {}
    with ExitStack() as stack:
        state = ro(stack, path, end)
        matching = plans(stack, path.parent, end) if fleet else None
        for rid, key, at, outcome, n, urls, receipt, digest, data, node, start, ack in reversed(
                recent(state, fleet, limit, end)):
            check_time(end)
            prev = previous.get(node)
            previous[node] = at
            if at > through or (fleet and not HEX.fullmatch(ack or '')):
                continue
            if fleet and (prev is None or prev < start):
                prev = start
            # Avoid charging long gaps between restarts to the next document.
            seconds = float(at-prev) if prev and 1 <= at-prev <= 120 else 10.0
            meta = json.loads(data)
            ok = outcome == 'ok'
            k, q, i = (('edition', 'catalogue_sha256', 'catalogue_row') if ok else
                       ('id', 'query_sha256', 'doc_index'))
            ref = (meta['series'], meta[q], meta[i])
            require(meta[k] == key and HEX.fullmatch(ref[1]) and type(ref[2]) is int
                    and ref[2] >= 0 and ref[0].strip() and len(ref[0].encode()) <= 1024)
            if matching and not matching(key, ref):
                continue
            require(0 <= urls <= n)
            if n:
                require(ok and HEX.fullmatch(receipt))
                batches[digest][key] = (receipt, n, urls)
            else:
                require(receipt == (EMPTY if ok else None))
            rows.append((key, ref[0], ok, seconds, (digest or '') if n else None))

    # Do not count zero-output completions ahead of the publication frontier.
    ready = {}
    for digest in batches:
        check_time(end)
        if not digest:
            break
        item = index.execute('select n,t from batches where d=?', (digest,)).fetchone()
        if not item or item[1] > through:
            break
        require(item == raw.execute('select n,at from batches where digest=?',
                                    (digest,)).fetchone())
        ready[digest] = item[0]
    completed = []
    for row in rows:
        if row[-1] is not None and row[-1] not in ready:
            break
        completed.append(row)
    results = {}
    for digest, total in reversed(list(ready.items())):
        if total > max_rows:
            break
        try:
            results.update(measure(raw, index, digest, total, batches[digest], end))
        except TimeoutError:
            break
        max_rows -= total
    selected = {}
    for key, series, ok, seconds, digest in reversed(completed):
        if digest is not None and key not in results:
            break
        urls, units = results[key][3:] if digest is not None else (0, 0)
        selected[key] = (series, ok, seconds, urls, units)
    return selected


def collect():
    """Return recent verified counts by series, or {} if publication is unstable."""
    end = monotonic() + 4.0
    side = BASE/('filefilter-' + ART[:12])
    try:
        require(sha256(read(side/'active.pyz', 2**20)).hexdigest() == ART)
        with ExitStack() as stack:
            index = ro(stack, side/'index.sqlite3', end)
            raw = ro(stack, BASE/'recall/recall.sqlite3', end)
            marker = published(index, side)
            editions = {}
            for name, limit, cap in (('fleet56/registry.sqlite3', 160, 8192),
                                     ('periodicals/state.sqlite3', 128, 6144),
                                     ('offline46/ia/state.sqlite3', 64, 3072)):
                if monotonic() >= end - 0.6:
                    break
                try:
                    items = sample(BASE/name, name.startswith('fleet56/'), limit, cap,
                                   raw, index, marker[0], end - 0.35)
                except UNAVAILABLE:
                    continue
                for key, item in items.items():
                    editions.setdefault(key.casefold(), item)
            require(published(index, side) == marker)
            out = {}
            for series, ok, seconds, urls, units in editions.values():
                bucket = out.setdefault(series, dict(success=0, attempts=0, urls=0,
                                                     url_units=0, seconds=0.0))
                bucket['success'] += int(ok)
                bucket['attempts'] += 1
                bucket['urls'] += urls
                bucket['url_units'] += units
                bucket['seconds'] += seconds
            return out
    except UNAVAILABLE:
        return {}
