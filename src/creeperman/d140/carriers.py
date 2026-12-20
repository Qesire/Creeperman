"""Bounded directory discovery from frozen, queued IA originals. No archive extraction."""
import io
import re
import stat
import time
import zipfile
from pathlib import PurePosixPath
from urllib.parse import urlsplit

from ..media_reader import ISOReader
from ..source_intake import candidate_admission
from . import catalog, gate, member_ranges, native, supply
from .acquire import Acquisition, Stop
from .common import MIB, database, decode, fingerprint, integer, require, uid, wire

DDL = """
CREATE TABLE IF NOT EXISTS carrier_scan(
 job TEXT PRIMARY KEY, kind TEXT NOT NULL, available REAL, priority INTEGER, state TEXT,
 attempt_id TEXT, issued REAL, grant_info BLOB, cost BLOB, result BLOB);
CREATE INDEX IF NOT EXISTS carrier_ready ON carrier_scan(state,priority DESC,job);
"""
MAX_PROBE = 4 * MIB


def rank(path):
    return (not re.search(r"readme|index|catalog|www|^00_|url|web|home|links", path, re.I),
            path.count("/"), path.lower(), path)


def files(reader, kind):
    """Limit traversal before handing a member to the ordinary verifying worker."""
    possible = []
    if kind == "iso9660":
        iso = ISOReader(reader)
        todo = ["/"]
        for _ in range(8):
            if not todo:
                break
            for record in iso.list_dir(todo.pop(0)):
                path = record["member_path"]
                if record["is_dir"]:
                    todo.append(path)
                else:
                    possible.append((path, record["bytes"]))
            todo.sort(key=rank)
            if any(not rank(p)[0] and suffix(p) for p, _ in possible):
                break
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
                  key=lambda v: rank(v[0]))


def suffix(path):
    return member_ranges.TEXT.get(PurePosixPath(re.sub(r";\d+$", "", path)).suffix.lower())


def declaration(task, path, size, tag):
    parent = task["candidate_id"]
    entry = {"format": task["format"], "bytes": task["expected_bytes"], "path": path}
    source = dict(parent_carrier=parent, source_locator="candidate:" + parent,
                  source_id="member:" + fingerprint([parent, path]), etag=tag,
                  origin_family=task["origin_family"], source_url=task["source_url"],
                  format=suffix(path), acquisition_qualifiers={"container": entry}, expected_bytes=size)
    return dict(source=source, transport="https", contract="member-range-v1", provider="ia",
                requests_max=32, bytes_max=28*MIB, output_max_bytes=16*MIB, priority=5)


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


def scan(t, tag, transfer):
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
        selected = files(reader, t["format"])
        proof = {"etag": tag, "selected": selected[:3], "seen": len(selected),
                 "spans": [[pos, len(data), fingerprint_bytes(data)] for pos, data in reader.cache]}
        return [declaration(t, path, length, tag) for path, length in selected[:3]], proof


def fingerprint_bytes(value):
    import hashlib
    return hashlib.sha256(value).hexdigest()


def tick(frontier, queue, source, agent):
    from .registry import allowed_here
    if not allowed_here(frontier, "ia"):
        return frontier.idle_seconds
    now = time.time()
    with database(frontier.path) as db:
        require(frontier.kind == "recorded" and frontier.require_history, "recorded handoff required")
        online, _ = gate.online(frontier, db, now, caps={"text", "html"}, output=16*MIB, scratch=32*MIB)
        if not online or db.execute("""SELECT count(*) FROM tasks WHERE state IN ('READY','LEASED','DEFERRED')
                AND json_extract(description,'$.contract')='member-range-v1'""").fetchone()[0] >= 3:
            return 90
        if db.execute("SELECT count(*) FROM tasks WHERE state IN ('READY','DEFERRED')").fetchone()[0] > 124:
            return 90
        row = db.execute("""SELECT job FROM carrier_scan WHERE state='pending' AND available<=?
                            ORDER BY priority DESC, job LIMIT 1""", (now,)).fetchone()
        if not row:
            return 600
        job = row[0]
    try:
        t, tag = current(queue, source, job)
    except (ValueError, KeyError, TypeError) as exc:
        with database(frontier.path, write=True) as db:
            db.execute("UPDATE carrier_scan SET state='unresolved',result=? WHERE job=? AND state='pending'",
                       (wire({"reason": str(exc)[:128]}), job))
        return 2
    attempt = uid()
    with database(frontier.path, write=True) as db:
        now = time.time()
        reserve = dict(provider="ia", reuse=None, requests_max=20, bytes_max=MAX_PROBE)
        grant_pair = frontier._reserve(db, reserve, now, attempt)
        if not grant_pair:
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
        with database(frontier.path, write=True) as db:
            require(db.execute("UPDATE carrier_scan SET cost=? WHERE job=? AND attempt_id=? AND state='reserved'",
                               (wire(value), job, attempt)).rowcount == 1, "stale scan")
    tx = Acquisition({"grant": grant}, cost, persist, agent=agent, timeout=frontier.limits.timeout)
    prepared, proof, state = [], {}, "unresolved"
    try:
        rows, proof = scan(t, tag, tx)
        for values in rows:
            prepared.append(supply.prepare(frontier, values, "old_provider_paused", queue, source))
        state = "mapped" if prepared else "no_selected_member"
    except (Stop, ValueError, OSError, KeyError, TypeError, EOFError, zipfile.BadZipFile, RuntimeError) as exc:
        prepared.clear()
        proof["error"] = str(getattr(exc, "reason", type(exc).__name__))[:128]
    cost["elapsed_ms"] = round(1000*(time.time()-now))
    budget = dict(window=window, attempt_id=attempt, **reserve)
    with database(frontier.path, write=True) as db:
        proof["tasks"] = [frontier.register(db, entry) for entry in prepared]
        require(db.execute("""UPDATE carrier_scan SET cost=?,result=?,state=?
                WHERE job=? AND attempt_id=? AND state='reserved'""",
                (wire(cost), wire(proof), state, job, attempt)).rowcount == 1, "stale scan")
        gate.reconcile(db, budget, cost, time.time(), "ia")
    if "adaptive" in frontier.providers["ia"]:
        return max(cost["elapsed_ms"]/1000, cost.get("interval_s", 0), cost.get("retry_after_s", 0))
    return 240


def run(path):
    from .cli import Node
    from .history import inventory_databases
    from ..locking import collector_lock
    node = Node(path)
    frontier = node.frontier()
    directory = node.path(node.values["supply"]["history"])
    agent = Node(node.path("discovery.json")).values["agent"]
    with collector_lock(node.root/"carrier"), inventory_databases(directory, kind=node.kind) as (s, q, checksum):
        inventory(frontier, q, checksum)
        while not (node.base/"STOP-carriers").exists():
            delay = 30 if (node.base/"PAUSE-carriers").exists() else tick(frontier, q, s, agent)
            time.sleep(delay)
