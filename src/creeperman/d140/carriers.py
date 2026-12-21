"""Bounded directory discovery from frozen, queued IA originals. No archive extraction."""
import io
import sqlite3
import threading
import traceback
from contextlib import ExitStack, contextmanager
import re
import stat
import time
import zipfile
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from ..media_reader import ISOReader
from ..source_intake import candidate_admission
from . import catalog, gate, member_ranges, native, portfolio, supply
from .acquire import Acquisition, Stop
from .common import MIB, database, decode, fingerprint, integer, require, save, uid, wire

DDL = """
CREATE TABLE IF NOT EXISTS carrier_scan(
 job TEXT PRIMARY KEY, kind TEXT NOT NULL, available REAL, priority INTEGER, state TEXT,
 attempt_id TEXT, issued REAL, grant_info BLOB, cost BLOB, result BLOB);
CREATE INDEX IF NOT EXISTS carrier_ready ON carrier_scan(state,priority DESC,job);
CREATE INDEX IF NOT EXISTS carrier_buffer ON tasks(state)
 WHERE state IN ('READY','LEASED','DEFERRED') AND json_extract(description,'$.contract')='member-range-v1';
CREATE TABLE IF NOT EXISTS carrier_pages(
 job TEXT REFERENCES carrier_scan, format TEXT, etag TEXT NOT NULL,
 cursor INTEGER NOT NULL, total INTEGER NOT NULL, updated REAL NOT NULL, PRIMARY KEY(job,format));
CREATE TABLE IF NOT EXISTS carrier_members(
 job TEXT, format TEXT, ordinal INTEGER, path TEXT NOT NULL, bytes INTEGER NOT NULL, queued REAL,
 receipt BLOB, PRIMARY KEY(job,format,ordinal), FOREIGN KEY(job,format) REFERENCES carrier_pages);
CREATE INDEX IF NOT EXISTS available_members ON carrier_members(job,format,ordinal,bytes) WHERE queued IS NULL;
CREATE INDEX IF NOT EXISTS carrier_tail ON carrier_pages(format,updated) WHERE cursor<total;
"""
MAX_PROBE = 4 * MIB


def rank(path):
    return (not re.search(r"readme|index|catalog|www|^00_|url|web|home|links", path, re.I),
            path.count("/"), path.lower(), path)


SITES = re.compile(r"(?:^|[/_. -])(?:www|web(?:sites?)?|bookmarks?|homepages?|links?|internet|"
                   r"guide|urls?|favorites|members?|directory|directoryofsites|isp|netguide|"
                   r"annuaire|sites|adresse[n]?|katalog|verzeichnis|l[äa]nkar|网址|黄页|網頁)(?:[/_. -]|$)", re.I)
SYSTEM = re.compile(r"(?:^|[/_. -])(?:drivers?|setup|installer|autorun|directx|system32|win95|activex)"
                    r"(?:[/_. -]|$)", re.I)


def preferred(path):
    return (not bool(SITES.search(path)), bool(SYSTEM.search(path)), *rank(path))


def files(reader, kind, *, focused=False, traversal=None):
    """Limit traversal before handing a member to the ordinary verifying worker."""
    possible = []
    if kind == "iso9660":
        iso = ISOReader(reader)
        todo = ["/"]
        visited = set()
        # A README in the root used to mask all nested site directories.
        # The owner's actual range allowance still caps every remote read.
        while todo and (focused or len(visited) < 8):
            base = todo.pop(0)
            if base in visited:
                continue
            if focused and base != "/":
                tx = getattr(reader, "transfer", None)
                if tx is not None and hasattr(tx, "grant") and hasattr(tx, "cost"):
                    space = tx.grant["bytes_max"] - tx.cost["bytes"]
                    if tx.cost["requests"] >= tx.grant["requests_max"] or space < 2048:
                        todo.insert(0, base)
                        break
                if len(visited) >= 256:  # matches the Range reader's extent table
                    todo.insert(0, base)
                    break
            visited.add(base)
            for record in iso.list_dir(base):
                path = record["member_path"]
                if record["is_dir"]:
                    if len(path) <= 1024 and path not in visited:
                        todo.append(path)
                else:
                    possible.append((path, record["bytes"]))
            todo.sort(key=preferred if focused else rank)
            if any(not rank(p)[0] and suffix(p) for p, _ in possible):
                if not focused or not todo or not SITES.search(todo[0]):
                    break
        if traversal is not None:
            traversal.update(visited=sorted(visited), deferred=len(todo), recommended=[
                p for p in todo if SITES.search(p)][:32])
        require(not iso.issues, "unsupported_iso_view")
    else:
        require(kind == "archive-zip", "bad carrier")
        end = zipfile._EndRecData(reader)
        require(end and end[zipfile._ECD_SIZE] <= MAX_PROBE
                and end[zipfile._ECD_ENTRIES_TOTAL] <= 25000, "large_directory")
        with zipfile.ZipFile(reader) as zf:
            seen = set()
            for f in zf.infolist():
                require(f.orig_filename not in seen, "duplicate_name")
                seen.add(f.orig_filename)
                if (not f.is_dir() and f.filename == f.orig_filename and not f.flag_bits & 1
                        and not stat.S_ISLNK(f.external_attr >> 16) and f.compress_size <= 2 * MIB
                        and f.compress_type in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                    possible.append((f.filename, f.file_size))
    return sorted(((p, n) for p, n in possible if suffix(p) and 0 < n <= 2 * MIB
                   and p.isprintable() and len(p) <= 1024 and "\\" not in p
                   and (kind == "iso9660") == p.startswith("/")
                   and all(k not in ("", ".", "..") for k in p.removeprefix("/").split("/"))),
                  key=lambda v: (preferred if focused else rank)(v[0]))


def suffix(path):
    return member_ranges.TEXT.get(PurePosixPath(re.sub(r";\d+$", "", path)).suffix.lower())


def declaration(task, path, size, tag):
    parent = task["candidate_id"]
    entry = {"format": task["format"], "bytes": task["expected_bytes"], "path": path}
    source = dict(parent_carrier=parent, source_locator="candidate:" + parent,
                  source_id="member:" + fingerprint([parent, path]), etag=tag,
                  origin_family=task["origin_family"], source_url=task["source_url"],
                  format=suffix(path), acquisition_qualifiers={"container": entry}, expected_bytes=size)
    tier = portfolio.classify(task["source_url"])
    priority = (28 if SITES.search(path) else 19 if not rank(path)[0] else 5) if tier else 5
    return dict(source=source, transport="https", contract="member-range-v1", provider="ia",
                requests_max=32, bytes_max=28*MIB, output_max_bytes=16*MIB, priority=priority)


def inventory(frontier, queue, checksum):
    """A resumable projection keyed by the unchanged old job. No paused or terminal rows."""
    with database(frontier.path, schema=DDL) as db:
        row = db.execute("SELECT value FROM identity WHERE name='legacy-queue'").fetchone()
        require(row and row[0] == checksum, "unbound queue")
        if db.execute("SELECT 1 FROM identity WHERE name='carrier-v1'").fetchone():
            return
    rows = []
    for job, raw, available, priority in queue.execute(
            "SELECT id,task,available,priority FROM source_jobs WHERE state='queued'"):
        t = decode(raw)
        if t["format"] in ("iso9660", "archive-zip") and t.get("candidate_id") and not t.get("operation_id"):
            if t["source_url"].startswith("https://archive.org/download/"):
                rows.append((job, t["format"], available, priority))
    with database(frontier.path, write=True) as db:
        db.executemany("""INSERT OR IGNORE INTO carrier_scan(job,kind,available,priority,state)
                          VALUES(?,?,?,?,'pending')""", rows)
        db.execute("INSERT OR IGNORE INTO identity VALUES('carrier-v1',?)", (checksum,))


def current(queue, source, job):
    row = queue.execute("""SELECT j.task,i.version FROM source_jobs j LEFT JOIN source_inspections i
        ON i.job=j.id WHERE j.id=? AND j.state='queued'""", (job,)).fetchone()
    require(row, "no_longer_queued")
    t = decode(row[0])
    decision = candidate_admission(source, t["candidate_id"])
    descriptor = catalog._source(decision, "recorded", source, set())
    require(all(t.get(k) == descriptor.get(k) for k in
                ("source_url", "format", "expected_bytes", "candidate_id", "acquisition_key"))
            and not decision["task"].get("operation_id"), "candidate_changed")
    integer(t["expected_bytes"], 2049)
    url = urlsplit(t["source_url"])
    require(url.netloc == "archive.org" and url.scheme == "https" and not url.query
            and url.path.startswith("/download/"), "invalid_carrier_url")
    previous = decode(row[1]) if row[1] else {}
    require(not previous or previous["size"] == t["expected_bytes"], "prior_size_changed")
    prior_tag = previous.get("etag") or (t.get("source_scope_probe") or {}).get("etag")
    if prior_tag:
        native._strong_tag(prior_tag)
    return t, prior_tag


def scan(t, tag, transfer, *, room=None, formats=None, slots=None):
    url, size = t["source_url"], t["expected_bytes"]
    # Obtain the validator from a real directory range, never from a timestamp.
    start = 32768 if t["format"] == "iso9660" else max(0, size-65557)
    end = min(start + 2048, size) if t["format"] == "iso9660" else size
    if start == 0:
        start = max(1, size-22)
    require(start < end, "short_carrier")
    transfer.authorize(url)
    stream = io.BytesIO()
    status, headers = transfer.get(url, stream, end-start, byte_range=(start, end, size),
                                   validators={"If-Match": tag} if tag else None)
    require(status == 206 and len(stream.getvalue()) == end-start, "range_not_honored")
    tag = native._strong_tag(headers.get("etag"))
    with member_ranges.Ranges(transfer, url, size, tag) as reader:
        reader.cache.append((start, stream.getvalue()))
        reader.total = end-start
        tier = portfolio.classify(url)
        routing = {"direction": tier}
        selected = files(reader, t["format"], focused=bool(tier), traversal=routing)
        chosen, pending = [], {}
        available = None if slots is None else dict(slots)
        for pair in selected:
            fmt = suffix(pair[0])
            if ((room is None or len(chosen) < room) and (formats is None or fmt in formats)
                    and (available is None or allocate(available, fmt, pair[1]))):
                chosen.append(pair)
            else:
                pending.setdefault(fmt, []).append(pair)
        proof = {"etag": tag, "routing": routing, "selected": chosen, "seen": len(selected), "pending": pending,
                 "spans": [[pos, len(data), fingerprint_bytes(data)] for pos, data in reader.cache]}
        return [declaration(t, path, length, tag) for path, length in chosen], proof


def fingerprint_bytes(value):
    import hashlib
    return hashlib.sha256(value).hexdigest()


def allocate(slots, fmt, size, owner=None):
    """Fit the most constrained reader first. Only the eventual claim can authorize a transfer."""
    fit = [(len(caps), space, node) for node, (caps, space) in slots.items()
           if fmt in caps and size <= space and owner in (None, node[0] if isinstance(node, tuple) else node)]
    if not fit:
        return False
    del slots[min(fit)[2]]
    return True


def _slots(frontier, online, rooms, base, output, now):
    """Publish for each active compatible slot. A publication reserves no RAM or provider grant."""
    slots = {}
    since = now - (frontier.discovery or {}).get("online_s", 600)
    for node, active in online.items():
        room = rooms[node]
        space = min(room["scratch"], room["volume"]-output)-base
        if not frontier.publisher:
            slots[node] = active, space
            continue
        groups = decode(room["caps"]).get("slots", ())
        if not groups:
            slots[(node, -1)] = active, space
            continue
        for group in groups:
            formats = {fmt for fmt in active.intersection(group["caps"])
                       if native.version(fmt) in group["versions"]}
            if formats:
                for key, seen in group["seen"].items():
                    if seen >= since:
                        slots[(node, int(key))] = formats, space
    return slots


def demand(frontier, db, now, *, buffered=False):
    """Count compatible members against individual, live readers, even if the provider is busy."""
    caps = set(member_ranges.TEXT.values())
    base = frontier.limits.uncompressed
    output = 16 * MIB
    online, rooms = gate.online(frontier, db, now, caps=caps, provider="ia", contract="member-range-v1",
                                output=output, scratch=base+1)
    slots = _slots(frontier, online, rooms, base, output, now)
    if buffered and slots and frontier.publisher:
        # A queue position is not a RAM reservation. Cover acquisition
        # latency with a prepared successor for each reader, expanding
        # further only when measured stock turnover calls for it.
        from .publication import cover, room
        target = len(slots)*2
        if frontier.discovery and "high" in frontier.discovery:
            _, high = cover(frontier, db, now, online, "carrier")
            target = max(target, high*len(online))
        target = min(room(frontier), target)
        originals = sorted(slots.items())
        slots = {(n[0], k): value for k in range(target)
                 for n, value in [originals[k % len(originals)]]}
    maximum = gate.pending_limit(frontier, len(online))
    if slots:
        for row in db.execute("""SELECT json_extract(t.description,'$.format') AS format,
                json_extract(t.description,'$.input.bytes') AS size, t.parser_version,
                coalesce(a.node_id,t.node) AS owner FROM tasks t
                LEFT JOIN attempts a ON a.attempt_id=t.attempt_id
                WHERE t.state IN ('READY','LEASED','DEFERRED')
                AND json_extract(t.description,'$.contract')='member-range-v1' AND t.provider='ia'
                AND (t.state='LEASED' AND ?=0 OR t.state IN ('READY','DEFERRED') AND coalesce(t.not_before,0)<=?)
                ORDER BY t.priority DESC,t.enqueued,t.rowid""", (int(bool(frontier.publisher)), now)):
            if row["format"] in caps and row["parser_version"] == native.version(row["format"]):
                allocate(slots, row["format"], row["size"], row["owner"])
                if not slots:
                    break
    need = len(slots)
    if frontier.publisher and need:
        from .publication import room
        return min(need, frontier.limits.window, room(frontier)), slots
    if maximum and need:
        pending = db.execute("""SELECT count(*) FROM (SELECT 1 FROM tasks
            WHERE state IN ('READY','DEFERRED') LIMIT ?)""", (maximum,)).fetchone()[0]
        need = min(need, maximum-pending)
    return need, slots


def keep_pages(db, job, proof, now):
    """Index the unscheduled tail once. Keep exact original paths, lengths and the validator."""
    groups = proof.pop("pending", {})
    proof["deferred"] = {fmt: len(rows) for fmt, rows in groups.items()}
    for fmt, rows in groups.items():
        db.execute("INSERT INTO carrier_pages VALUES(?,?,?,0,?,?)", (job, fmt, proof["etag"], len(rows), now))
        db.executemany("INSERT INTO carrier_members(job,format,ordinal,path,bytes) VALUES(?,?,?,?,?)",
                       ((job, fmt, i, path, size) for i,(path,size) in enumerate(rows)))


def next_page(db, slots):
    sizes = {}
    for formats, space in slots.values():
        for fmt in formats:
            sizes[fmt] = max(sizes.get(fmt,0), space)
    return db.execute("""SELECT p.* FROM carrier_pages p JOIN carrier_scan s USING(job)
        JOIN json_each(?) allowed ON allowed.key=p.format
        WHERE p.cursor<p.total AND s.state='mapped'
        AND EXISTS(SELECT 1 FROM carrier_members m WHERE m.job=p.job AND m.format=p.format
                   AND m.queued IS NULL AND m.bytes<=allowed.value)
        ORDER BY s.priority DESC,p.updated,p.job,p.format LIMIT 1""", (wire(sizes).decode(),)).fetchone()


def resume_page(frontier, queue, source, page, room, slots, now):
    job, fmt, start = page["job"], page["format"], page["cursor"]
    task, tag = current(queue, source, job)
    require(not tag or tag == page["etag"], "changed carrier candidate")
    available = {n: value for n, value in slots.items() if fmt in value[0]}
    prepared = []
    with database(frontier.path) as db:
        check = db.execute("SELECT cursor,etag FROM carrier_pages WHERE job=? AND format=?", (job, fmt)).fetchone()
        require(check and tuple(check) == (start,page["etag"]), "carrier page race")
        for ordinal,path,size in db.execute("""SELECT ordinal,path,bytes FROM carrier_members
                WHERE job=? AND format=? AND queued IS NULL ORDER BY ordinal""", (job, fmt)):
            if not allocate(available, fmt, size):
                continue
            require(suffix(path) == fmt, "changed member binding")
            values = declaration(task, path, size, page["etag"])
            prepared.append((ordinal, supply.prepare(frontier,values,"old_provider_paused",queue,source)))
            if len(prepared) == room or not available:
                break
    require(prepared and start+len(prepared) <= page["total"], "invalid carrier cursor")
    with database(frontier.path, write=True) as db:
        require(db.execute("""UPDATE carrier_pages SET cursor=cursor+?,updated=?
            WHERE job=? AND format=? AND cursor=? AND etag=?""",
            (len(prepared),now,job,fmt,start,page["etag"])).rowcount == 1, "carrier page race")
        for ordinal,entry in prepared:
            receipt = frontier.register(db,entry)
            require(db.execute("""UPDATE carrier_members SET queued=?,receipt=?
                WHERE job=? AND format=? AND ordinal=? AND queued IS NULL""",
                (now,wire(receipt),job,fmt,ordinal)).rowcount == 1, "carrier page race")
    return len(prepared)


def runway(frontier, db, now):
    """A finite, already dispatched portfolio may discover directories ahead
    of member consumption. It cannot start a member fetch or bypass a grant.
    """
    if not frontier.publisher:
        return None
    from .publication import room
    if not room(frontier) or not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='portfolio_dispatch'").fetchone():
        return None
    online, _ = gate.online(frontier, db, now, caps=set(member_ranges.TEXT.values()),
                            provider="ia", contract="member-range-v1", output=16*MIB,
                            scratch=frontier.limits.uncompressed+1)
    if not online:
        return None
    return db.execute("""SELECT s.job FROM portfolio_dispatch x CROSS JOIN carrier_scan s ON s.job=x.job
        WHERE x.restored IS NULL AND s.state='pending' AND s.available<=?
        ORDER BY s.priority DESC,s.job LIMIT 1""", (now,)).fetchone()


@contextmanager
def _write(frontier):
    """A retry may wait to enter the DB, never repeat the callback or the grant."""
    until = time.monotonic() + getattr(frontier, "lease_seconds", 60)
    with ExitStack() as stack:
        while True:
            try:
                db = stack.enter_context(database(frontier.path, write=True))
                break
            except sqlite3.OperationalError as exc:
                if (getattr(exc, "sqlite_errorcode", 0) & 255) != sqlite3.SQLITE_BUSY or time.monotonic() >= until:
                    raise
                time.sleep(.05)
        yield db


def tick(frontier, queue, source, agent, *, lane="both"):
    require(lane in ("scan", "resume", "both"), "unknown member lane")
    from .registry import allowed_here
    if not allowed_here(frontier, "ia"):
        return frontier.idle_seconds
    now = time.time()
    with database(frontier.path) as db:
        require(frontier.kind == "recorded" and frontier.require_history, "recorded handoff required")
        room, slots = demand(frontier, db, now, buffered=True)
        if room:
            page = next_page(db, slots) if lane != "scan" else None
            row = None if lane == "resume" else db.execute("""SELECT job FROM carrier_scan WHERE state='pending' AND available<=?
                                ORDER BY priority DESC, job LIMIT 1""", (now,)).fetchone()
        else:
            page, row = None, None if lane == "resume" else runway(frontier, db, now)
            if not row:
                return frontier.idle_seconds
        if not row and not page:
            return frontier.idle_seconds if lane != "both" else 600
        # Alternate new directories with retained tails so a large disc cannot monopolize discovery.
        last = db.execute("SELECT value FROM identity WHERE name='carrier-last-lane'").fetchone()
        use_page = page and (not row or not last or last[0] != b"resume")
    if use_page:
        try:
            resume_page(frontier, queue, source, page, room, slots, now)
        except (ValueError,KeyError,TypeError) as exc:
            with _write(frontier) as db:
                db.execute("""UPDATE carrier_scan SET state='review_tail',result=json_set(
                    cast(result as text),'$.tail_error',?) WHERE job=? AND state='mapped'""",
                    (str(exc)[:128],page["job"]))
        with _write(frontier) as db:
            db.execute("INSERT OR REPLACE INTO identity VALUES('carrier-last-lane',?)",(b"resume",))
        return 0
    job = row[0]
    try:
        t, tag = current(queue, source, job)
    except (ValueError, KeyError, TypeError) as exc:
        with _write(frontier) as db:
            db.execute("UPDATE carrier_scan SET state='unresolved',result=? WHERE job=? AND state='pending'",
                       (wire({"reason": str(exc)[:128]}), job))
        return 2
    attempt = uid()
    with _write(frontier) as db:
        now = time.time()
        reserve = dict(provider="ia", reuse=None, requests_max=20, bytes_max=MAX_PROBE)
        grant_pair = frontier._reserve(db, reserve, now, attempt)
        if not grant_pair:
            if page:
                # A retained directory needs no new HTTP grant. Prefer it on the next turn.
                db.execute("INSERT OR REPLACE INTO identity VALUES('carrier-last-lane',?)",(b"scan",))
                return 0
            if "adaptive" in frontier.providers["ia"]:
                due, duration, delay = db.execute("""SELECT p.next_epoch,f.duration,f.delay
                    FROM providers p JOIN provider_feedback f USING(provider) WHERE p.provider='ia'""").fetchone()
                if due > now:
                    return min(frontier.idle_seconds, due-now)
                if duration:
                    return min(frontier.idle_seconds, max(delay, duration/2))
            return 41
        window, grant = grant_pair
        grant.update(source_url=t["source_url"], hosts=["archive.org"],
                     ia_item_servers=frontier.providers["ia"]["ia_item_servers"])
        require(db.execute("""UPDATE carrier_scan SET attempt_id=?,issued=?,grant_info=?,state='reserved'
                WHERE job=? AND state='pending'""", (attempt, now, wire(grant), job)).rowcount == 1, "scan conflict")
    cost = {"requests": 0, "bytes": 0, "unknown": False}
    def persist(value):
        with _write(frontier) as db:
            require(db.execute("UPDATE carrier_scan SET cost=? WHERE job=? AND attempt_id=? AND state='reserved'",
                               (wire(value), job, attempt)).rowcount == 1, "stale scan")
    tx = Acquisition({"grant": grant}, cost, persist, agent=agent, timeout=frontier.limits.timeout)
    prepared, proof, state = [], {}, "unresolved"
    try:
        # In split mode all paths land in the durable directory cursor.
        # The publisher consumes them without reacquiring the carrier.
        rows, proof = scan(t, tag, tx, room=0 if lane == "scan" else room, slots=slots)
        for values in rows:
            prepared.append(supply.prepare(frontier, values, "old_provider_paused", queue, source))
        state = "mapped" if prepared or proof["pending"] else "no_selected_member"
    except (Stop, ValueError, OSError, KeyError, TypeError, EOFError, zipfile.BadZipFile, RuntimeError) as exc:
        prepared.clear()
        proof["error"] = str(getattr(exc, "reason", type(exc).__name__))[:128]
    cost["elapsed_ms"] = round(1000*(time.time()-now))
    budget = dict(window=window, attempt_id=attempt, **reserve)
    with _write(frontier) as db:
        db.execute("INSERT OR REPLACE INTO identity VALUES('carrier-last-lane',?)",(b"scan",))
        keep_pages(db, job, proof, time.time())
        proof["tasks"] = [frontier.register(db, entry) for entry in prepared]
        require(db.execute("""UPDATE carrier_scan SET cost=?,result=?,state=?
                WHERE job=? AND attempt_id=? AND state='reserved'""",
                (wire(cost), wire(proof), state, job, attempt)).rowcount == 1, "stale scan")
        gate.reconcile(db, budget, cost, time.time(), "ia", reason=proof.get("error"))
    if "adaptive" in frontier.providers["ia"]:
        # A published source already has an adaptive global service clock.
        # Continue with saved member names while a new directory is cooling.
        if frontier.publisher:
            return 0
        return max(cost["elapsed_ms"]/1000, cost.get("interval_s", 0), cost.get("retry_after_s", 0))
    return 240


def recover_interrupted(db, now):
    """Run only after acquiring the carrier owner lock. Retain the full
    provider reservation and recorded costs, including uncertain outcomes.
    A half-read directory is neither a negative result nor a new grant.
    """
    marker = wire(dict(error="interrupted_directory_scan", noticed=now,
                       reason="owner_restarted", cost_preserved=True))
    return db.execute("""UPDATE carrier_scan SET state='unresolved',result=?
                      WHERE state='reserved' AND result IS NULL AND issued<=?
                      AND attempt_id IS NOT NULL""", (marker, now)).rowcount


def _guarded(frontier, lane, work):
    """Keep the exception type and code location, never URLs, payloads or credentials."""
    try:
        return work()
    except Exception as exc:
        frames = traceback.extract_tb(exc.__traceback__)
        result = dict(at=time.time(), lane=lane, error=type(exc).__name__,
                      sqlite=getattr(exc, "sqlite_errorname", None),
                      frames=[[Path(f.filename).name, f.name, f.lineno] for f in frames[-8:]])
        try:
            save(Path(frontier.path).parent / ("carrier-failure-" + lane + ".json"), result, replace=True)
        except OSError:
            pass
        raise


def overlap(node, frontier, directory, checksum, scanner):
    """One provider owner. The other lane never issues a network grant."""
    from concurrent.futures import ThreadPoolExecutor
    from .history import inventory_databases
    stop = threading.Event()
    wake = {name: threading.Event() for name in ("scan", "resume")}

    def loop(name, other, perform):
        try:
            while not stop.is_set() and not (node.base/"STOP-carriers").exists():
                wake[name].clear()
                paused = (node.base/"PAUSE-carriers").exists()
                delay = 1 if paused else perform()
                if not delay:
                    wake[other].set()
                else:
                    # Back off on an empty queue. Newly available paths
                    # interrupt the wait immediately, including during IA cooldown.
                    wake[name].wait(min(frontier.idle_seconds, delay))
        finally:
            stop.set()
            wake[other].set()

    def resume():
        try:
            with inventory_databases(directory, kind=node.kind, cache=node.root/"verified-history") as (s, q, proof):
                require(proof == checksum, "different replay inventory")
                loop("resume", "scan", lambda: tick(frontier, q, s, None, lane="resume"))
        finally:
            stop.set()
            wake["scan"].set()

    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="d140-members") as pool:
        worker = pool.submit(_guarded, frontier, "resume", resume)
        _guarded(frontier, "scan", lambda: loop("scan", "resume", scanner))
        worker.result()


def run(path):
    from .cli import Node
    from .history import inventory_databases
    from ..locking import collector_lock
    node = Node(path)
    frontier = node.frontier()
    directory = node.path(node.values["supply"]["history"])
    agent = Node(node.path("discovery.json")).values["agent"]
    with collector_lock(node.root/"carrier"), inventory_databases(
            directory, kind=node.kind, cache=node.root / "verified-history" if frontier.publisher else None
    ) as (s, q, checksum):
        inventory(frontier, q, checksum)
        from . import portfolio_runtime
        portfolio_runtime.refresh(frontier, q, s, checksum)
        with _write(frontier) as db:
            recover_interrupted(db, time.time())
        if frontier.publisher:
            return overlap(node, frontier, directory, checksum,
                           lambda: tick(frontier, q, s, agent, lane="scan"))
        while not (node.base/"STOP-carriers").exists():
            delay = 30 if (node.base/"PAUSE-carriers").exists() else tick(frontier, q, s, agent)
            time.sleep(delay)
