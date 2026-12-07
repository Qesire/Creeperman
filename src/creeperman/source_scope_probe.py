"""Bounded original-content inspection before full source consumption.

Discovery may inspect a relevant original whose only missing fact is its time
scope. Native capture dates or explicit directory edition text supply a scoped
acquisition witness; no probe record is a reviewed website or net contribution.
HTTP authorization and pacing remain with NetworkGate. ISO/PDF seek through the
existing RangeReader; finished probes retain receipts, never the range bodies.
"""
from __future__ import annotations

from datetime import datetime
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import time
from urllib.parse import urljoin, urlsplit
import zlib

from .core import canonical, url_host
from . import source_semantics
from .media_reader import ISOReader, MediaError, RangeReader, http_transport
from .sqlite_runtime import initialize_schema

REVISION = "source-scope-probe-v1"
# Reader fixes invalidate only the affected probe attempts. Qualified scopes
# and unrelated negative results retain their acquisition identities.
ADAPTER_REVISIONS = {"pdf": "pdf-integer-seek-v2", "iso9660": "iso-directory-sectors-v2"}
BYTE_LIMIT = 8 * 1024 * 1024
REQUEST_LIMIT = 32
FORMATS = frozenset(("cdx", "cdxj", "warc", "arc", "iso9660", "pdf"))
DDL = """
CREATE TABLE IF NOT EXISTS source_scope_probes(
 id TEXT PRIMARY KEY,candidate_id TEXT NOT NULL,acquisition_key TEXT NOT NULL,
 task TEXT NOT NULL,state TEXT NOT NULL,available REAL NOT NULL,
 receipt TEXT,created REAL NOT NULL,updated REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_scope_probe_ready ON source_scope_probes(state,available,created);
CREATE INDEX IF NOT EXISTS source_scope_probe_binding ON source_scope_probes(candidate_id,acquisition_key,state);
CREATE TABLE IF NOT EXISTS source_scope_probe_requests(
 id INTEGER PRIMARY KEY,probe_id TEXT NOT NULL,url TEXT NOT NULL,range_header TEXT NOT NULL,
 status INTEGER,headers TEXT NOT NULL,bytes INTEGER NOT NULL,sha256 TEXT,error TEXT,at REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_scope_probe_request_job ON source_scope_probe_requests(probe_id,id);
"""


class ProbeWait(Exception):
    def __init__(self, reason, until):
        self.reason, self.until = reason, until
        super().__init__(reason)


class ProbeStop(Exception):
    pass


def initialize(db):
    initialize_schema(db, REVISION, DDL)


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _adapter(task):
    return ADAPTER_REVISIONS.get(task["format"], REVISION)


def _identity(task):
    return _digest([_adapter(task), task["acquisition_key"]])


def bind_scope(db, task):
    """Bind a completed probe to this exact pre-probe acquisition identity."""
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_scope_probes'").fetchone():
        return task
    row = db.execute("""SELECT receipt FROM source_scope_probes
        WHERE candidate_id=? AND acquisition_key=? AND state='qualified' ORDER BY updated DESC LIMIT 1""",
        (task["candidate_id"], task["acquisition_key"])).fetchone()
    if row is None:
        return task
    receipt = json.loads(row[0])
    scope = receipt.get("source_semantics")
    etag, final = receipt.get("etag"), receipt.get("validator_url")
    if not scope or not etag or not final:
        return task
    from .source_identity import acquisition_identity
    from .source_relevance import combine
    qualifiers = {**task["acquisition_qualifiers"], "scope_probe_etag": etag}
    return {**task, "acquisition_qualifiers": qualifiers,
            "acquisition_key": acquisition_identity(task["url"], task["expected_bytes"], task["checksums"], qualifiers),
            "source_semantics": combine([task["source_semantics"], scope]),
            "source_scope_probe": {"etag": etag, "validator_url": final,
                                   "receipt_sha256": _digest(receipt), "evidence": receipt["evidence"]}}


def retire_automatic(frontier, cache_root, *, now=None):
    """Retire the old discovery-owned work, keeping its actual receipts.

    The source consumer now owns content inspection. A catalog service restart
    must not leave its former waiting range bodies behind indefinitely. Only
    this helper's named cache root and database-bound probe directories belong
    to the old service; no original or consumer cache is traversed.
    """
    db, now = frontier.db, time.time() if now is None else now
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_scope_probes'").fetchone():
        return {"superseded": 0, "released_bytes": 0}
    with db:
        superseded = db.execute("""UPDATE source_scope_probes SET state='superseded',updated=?
            WHERE state IN ('queued','waiting')""", (now,)).rowcount
    released, failures = 0, []
    root = Path(cache_root)
    if root.is_dir() and not root.is_symlink():
        for directory in root.iterdir():
            if (not re.fullmatch(r"[0-9a-f]{64}", directory.name) or not directory.is_dir()
                    or directory.is_symlink() or not db.execute(
                        "SELECT 1 FROM source_scope_probes WHERE id=?", (directory.name,)).fetchone()):
                continue
            try:
                size = sum(path.stat().st_size for path in directory.rglob("*")
                           if path.is_file() and not path.is_symlink())
                shutil.rmtree(directory)
            except OSError as exc:
                failures.append({"probe_id": directory.name, "error": type(exc).__name__})
            else:
                released += size
    result = {"superseded": superseded, "released_bytes": released, "release_failures": failures,
              "replacement": "source_consumer_content_inspection"}
    with db:
        db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)",
                   ("source-scope-probe-retirement", canonical({**result, "at": now}).decode()))
    return result


def plan(frontier, *, limit=256, now=None, families=None):
    from .source_intake import candidate_admission, change_batch
    db, now = frontier.db, time.time() if now is None else now
    initialize(db)
    key = REVISION + ":files:" + _digest([ADAPTER_REVISIONS, sorted(families) if families is not None else None])
    row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    saved = json.loads(row[0]) if row else {}
    batch = change_batch(frontier, generation=saved.get("generation"), after=saved.get("after", 0), limit=limit)
    added, unsupported = 0, 0
    with db:
        for candidate in batch["candidate_ids"]:
            decision = candidate_admission(db, candidate)
            task = decision.get("task")
            if decision["reason"] != "target_coverage_unknown" or not task:
                continue
            if families is not None and task["origin_family"] not in families:
                continue
            identity = _identity(task)
            state = "queued" if task["format"] in FORMATS else "unsupported"
            receipt = None if state == "queued" else canonical({"reason": "probe_adapter_unavailable",
                "format": task["format"], "content_inspected": False, "qualified_new_eed": None}).decode()
            inserted = db.execute("INSERT OR IGNORE INTO source_scope_probes VALUES(?,?,?,?,?,?,?,?,?)",
                (identity, candidate, task["acquisition_key"], canonical(task).decode(), state, now, receipt, now, now)).rowcount
            added += inserted if state == "queued" else 0
            unsupported += inserted if state == "unsupported" else 0
            if state == "unsupported" and not inserted:
                prior = db.execute("""SELECT receipt FROM source_scope_probes WHERE id=? AND state='unresolved'
                    AND json_extract(receipt,'$.reason')='probe_format_requires_declared_temporal_schema'
                    AND NOT EXISTS(SELECT 1 FROM source_scope_probe_requests WHERE probe_id=?)""",
                    (identity, identity)).fetchone()
                if prior:
                    # v1 classified unsupported formats without reading them.
                    # Correct that label, preserving the decision and identity;
                    # never rewrite a receipt backed by an actual HTTP probe.
                    previous = json.loads(prior[0])
                    receipt = canonical({**previous, **json.loads(receipt), "previous_reason": previous["reason"]}).decode()
                    db.execute("UPDATE source_scope_probes SET state='unsupported',receipt=?,updated=? WHERE id=?",
                               (receipt, now, identity))
                    unsupported += 1
        if batch["available"]:
            db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, canonical({
                "generation": batch["generation"], "after": batch["through"]}).decode()))
    return {"planned": added, "unsupported": unsupported, "more": batch["more"]}


class GatedRanges:
    """Acquire one permitted range; a blocked host never sleeps this lane."""
    def __init__(self, frontier, gate, row, transport, byte_limit, request_limit, clock,
                 request_allowance=None, budget_reset_epoch=None):
        self.frontier, self.gate, self.row, self.fetch = frontier, gate, row, transport
        self.byte_limit, self.request_limit, self.clock = byte_limit, request_limit, clock
        self.prepared, self.reader, self.chain = None, None, None
        self.wait = None
        self.worker = "source-scope-probe:" + row["id"]
        self.initial_requests = self.http_totals()[0]
        self.request_allowance, self.budget_reset_epoch = request_allowance, budget_reset_epoch
        self.previous_guard = gate.request_guard
        gate.request_guard = self.guard

    def close(self):
        self.gate.request_guard = self.previous_guard

    def http_totals(self):
        return self.frontier.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM source_network_permits WHERE worker=?",
                                       (self.worker,)).fetchone()

    def guard(self, url, kind, token, worker):
        if self.previous_guard is not None:
            denied = self.previous_guard(url, kind, token, worker)
            if denied is not None:
                return denied
        if worker != self.worker:
            return None
        requests = self.http_totals()[0]
        if requests >= self.request_limit:
            return self.gate._deny("probe_request_budget_exhausted", retryable=False)
        if self.request_allowance is not None and requests - self.initial_requests >= self.request_allowance:
            return self.gate._deny("configured_request_budget", (self.budget_reset_epoch or self.clock() + 86400) - self.clock())
        return None

    def totals(self):
        return self.frontier.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM source_scope_probe_requests WHERE probe_id=?",
                                       (self.row["id"],)).fetchone()

    def prepare(self, url, headers, cap):
        requests, used = self.totals()
        if requests >= self.request_limit or used >= self.byte_limit:
            raise ProbeStop("probe_budget_exhausted")
        range_header = headers["Range"]
        if not self.chain or self.chain[0] != range_header:
            token = _digest([self.row["id"], range_header, requests])
            self.chain = range_header, token
            self.gate.bind_source(token, self.worker, url)
        token = self.chain[1]
        permit = self.gate.permit(url, token=token, worker=self.worker,
                                 request_id=_digest([token, url]))
        if not permit.get("allowed"):
            if permit.get("retryable", True):
                raise ProbeWait(permit["reason"], self.clock() + max(.05, permit.get("wait_seconds", 1)))
            raise ProbeStop(permit.get("reason", "probe_request_denied"))
        self.prepared = url, token, permit

    def __call__(self, url, headers, cap):
        if not self.prepared or self.prepared[0] != url:
            self.prepare(url, headers, cap)
        _, token, permit = self.prepared
        self.prepared = None
        _, used = self.totals()
        cap = min(cap, self.byte_limit - used)
        status, hs, raw, error = None, {}, b"", None
        try:
            status, hs, raw = self.fetch(url, headers, cap)
            hs = {k.lower(): v for k, v in hs.items()}
            if len(raw) > cap:
                raise ValueError("probe transport exceeded its byte budget")
        except (OSError, ValueError) as exc:
            status = getattr(exc, "status", status)
            hs = getattr(exc, "headers", hs)
            raw = getattr(exc, "raw", raw)
            error = str(exc)
        sha = hashlib.sha256(raw).hexdigest()
        self.gate.record(permit["permit_id"], self.worker, token, status, hs, len(raw), sha, error)
        with self.frontier.db:
            self.frontier.db.execute("INSERT INTO source_scope_probe_requests VALUES(NULL,?,?,?,?,?,?,?,?,?)",
                (self.row["id"], url, headers["Range"], status, canonical(hs).decode(), len(raw), sha, error, self.clock()))
        if error:
            self.chain = None
            self.wait = error, self.clock() + 60
            # RangeReader records the completed failed attempt before raising.
            # Raising ProbeWait here would strand its in-flight receipt.
            raise OSError(error)
        if status in (301, 302, 303, 307, 308) and hs.get("location"):
            target = urljoin(url, hs["location"])
            if self.reader is not None:
                self.reader.hosts = tuple(set(self.reader.hosts) | {urlsplit(target).hostname})
        else:
            self.chain = None
        if status in (408, 425, 429) or status is not None and status >= 500:
            self.wait = "probe_http_" + str(status), self.clock() + 60
        return status, hs, raw


def _decoded(raw):
    if raw[:2] != b"\x1f\x8b":
        return raw
    output = bytearray()
    try:
        while raw and len(output) < BYTE_LIMIT:
            decoder = zlib.decompressobj(31)
            output.extend(decoder.decompress(raw, BYTE_LIMIT - len(output)))
            if not decoder.eof:
                break
            raw = decoder.unused_data
    except zlib.error as exc:
        raise ValueError("invalid gzip prefix") from exc
    return bytes(output)


def _capture_evidence(raw, fmt):
    if fmt in ("cdx", "cdxj"):
        data = _decoded(raw)
        from .sources import parse_cdx_line, parse_cdxj_line
        columns = None
        for line_number, line in enumerate(data.splitlines(keepends=True), 1):
            if not line.endswith((b"\n", b"\r")):
                break  # a bounded prefix may end in the middle of an index row
            try:
                text = line.decode("utf-8").strip()
                if not text:
                    continue
                if fmt == "cdx" and text.startswith("CDX "):
                    columns = text.split()[1:]
                    continue
                record = parse_cdxj_line(text, line_number) if fmt == "cdxj" else parse_cdx_line(text, line_number, columns)
                year = record["observed_year"]
                if 1996 <= year <= 2001:
                    return {"year": year, "kind": "native_capture_timestamp", "locator": "decoded-line:" + str(line_number),
                            "capture_timestamp": record["capture_timestamp"], "original_url": record["original_url"],
                            "excerpt": text[:1024]}
            except (ValueError, TypeError, KeyError, UnicodeError):
                continue
        return None
    from warcio.archiveiterator import ArchiveIterator
    from warcio.exceptions import ArchiveLoadFailed
    # Decode concatenated gzip members under an output bound, then let warcio
    # interpret native record roles and ARC conversion. A compressed warcinfo
    # member alone must not prevent inspection of the following capture.
    iterator = ArchiveIterator(io.BytesIO(_decoded(raw)), arc2warc=True)
    try:
        for record in iterator:
            if record.rec_type not in ("response", "resource", "revisit"):
                continue
            target = record.rec_headers.get_header("WARC-Target-URI")
            stamp = record.rec_headers.get_header("WARC-Date")
            try:
                url_host(target)
                year = datetime.fromisoformat(stamp.replace("Z", "+00:00")).year
            except (ValueError, TypeError, AttributeError):
                continue
            if 1996 <= year <= 2001:
                return {"year": year, "kind": "native_capture_timestamp", "locator": "warc-record-offset:" + str(iterator.offset),
                        "offset_basis": "decompressed_byte_stream" if raw[:2] == b"\x1f\x8b" else "input_byte_stream",
                        "capture_timestamp": stamp, "original_url": target, "record_type": record.rec_type}
    except (OSError, EOFError, ValueError, ArchiveLoadFailed):
        pass  # truncation is an unresolved prefix, never an outside-period verdict
    return None


_DIRECTORY = re.compile(r"\b(?:internet|web|www)\s+(?:directory|yellow pages)|world wide web.*yellow pages", re.I)
_EDITION = re.compile(r"\b(?:edition\s+(?:of\s+)?(?:19\d\d|20\d\d)|(?:19\d\d|20\d\d)\s+edition)\b", re.I)


def _edition_evidence(text, locator):
    # Internal software versions, copyright and carrier creation timestamps do
    # not identify the directory edition. Require an explicit directory context.
    for match in _EDITION.finditer(text):
        excerpt = text[max(0, match.start() - 160):match.end() + 160]
        if not _DIRECTORY.search(excerpt):
            continue
        year = int(re.search(r"(?:19|20)\d\d", match[0])[0])
        semantics = source_semantics.describe({"kind": "file_descriptor", "url": "https://scope.invalid/original",
                                               "description": excerpt})
        explicit = any(claim["time_role"] == "edition" and claim["verification_state"] == "publisher_claim"
                       and claim["start_year"] == claim["end_year"] == year for claim in semantics["assertions"])
        if 1996 <= year <= 2001 and explicit:
            return {"year": year, "kind": "explicit_directory_edition", "locator": locator,
                    "excerpt": excerpt, "date_semantics": "directory_edition_text"}
    return None


def _frontmatter_text(raw, name):
    if name.endswith(".wri"):
        # Windows 3.1 SDK, Write File Format: text begins at byte 128;
        # fcMac (little-endian DWORD at 14) excludes formatting and stale tail.
        if (len(raw) < 128 or raw[:2] not in (b"\x31\xbe", b"\x32\xbe")
                or raw[2:6] != b"\x00\x00\x00\xab"):
            return None
        end = int.from_bytes(raw[14:18], "little")
        if not 128 <= end <= len(raw):
            return None
        return raw[128:end].decode("cp1252", "replace")
    return raw.decode("utf-8", "replace")


def _inspect(reader, task, byte_limit, diagnostics=None):
    diagnostics = diagnostics if diagnostics is not None else {}
    fmt = task["format"]
    if fmt in ("cdx", "cdxj", "warc", "arc"):
        raw = bytearray()
        reader.seek(0)
        while len(raw) < min(reader.size, byte_limit):
            # Geometric prefixes keep cumulative parsing below twice the
            # final inspected prefix while stopping early on native scope.
            raw.extend(reader.read(min(max(64 * 1024, len(raw)), min(reader.size, byte_limit) - len(raw))))
            evidence = _capture_evidence(bytes(raw), fmt)
            if evidence:
                return evidence
        return None
    if fmt == "pdf":
        from pypdf import PdfReader
        pdf = PdfReader(reader, strict=False)
        diagnostics["pdf_pages"] = len(pdf.pages)
        for page in range(len(pdf.pages)):
            diagnostics["pdf_pages_inspected"] = page + 1
            result = _edition_evidence(pdf.pages[page].extract_text() or "", "pdf-page:" + str(page + 1))
            if result:
                return result
        return None
    iso = ISOReader(reader)
    diagnostics["iso_issues"] = getattr(iso, "issues", [])
    roots = iso.list_dir("/")
    members = list(roots)
    for row in roots:
        if row["is_dir"] and row["member_path"].split("/")[-1].casefold() in ("catalog", "directory", "docs"):
            members.extend(iso.list_dir(row["member_path"]))
    for row in members:
        name = row["member_path"].split("/")[-1].split(";")[0].casefold()
        if row["is_dir"] or row["bytes"] > 128 * 1024 or not name.startswith(("readme", "edition", "catalog", "intro")):
            continue
        if not name.endswith((".txt", ".htm", ".html", ".wri")):
            continue
        raw = iso.read_file(row["member_path"], max_bytes=128 * 1024)
        text = _frontmatter_text(raw, name)
        diagnostics.setdefault("frontmatter_members", []).append({"member_path": row["member_path"],
            "bytes": len(raw), "text_decoded": text is not None})
        if text is None:
            continue
        result = _edition_evidence(text, "iso-member:" + row["member_path"])
        if result:
            start, length = iso._extent(iso.records[row["member_path"]], 128 * 1024)
            return {**result, "member_offset": start, "member_bytes": length}
    return None


def tick(frontier, *, gate, cache_root, transport=http_transport, byte_limit=BYTE_LIMIT,
         request_limit=REQUEST_LIMIT, clock=time.time, limit=256, families=None,
         request_allowance=None, budget_reset_epoch=None):
    from .source_intake import candidate_admission
    db, now = frontier.db, clock()
    planned = plan(frontier, limit=limit, now=now, families=families)
    family_clause = " AND json_extract(task,'$.origin_family') IN (" + ",".join("?" for _ in families) + ")" if families is not None else ""
    rows = db.execute("SELECT * FROM source_scope_probes WHERE state IN ('queued','waiting') AND available<=?" +
        family_clause + " ORDER BY available,created LIMIT ?", (now, *(families or ()), limit)).fetchall()
    result = {**planned, "attempted": 0, "http_attempted": 0, "qualified": 0, "finished": 0, "waits": [], "state": "queue_empty"}
    for row in rows:
        decision = candidate_admission(db, row["candidate_id"])
        task = decision.get("task")
        if (decision["reason"] != "target_coverage_unknown" or not task
                or task["acquisition_key"] != row["acquisition_key"] or row["id"] != _identity(task)):
            with db:
                db.execute("UPDATE source_scope_probes SET state='superseded',updated=? WHERE id=?", (now, row["id"]))
            shutil.rmtree(Path(cache_root) / row["id"], ignore_errors=True)
            continue
        if families is not None and task["origin_family"] not in families:
            continue
        directory = Path(cache_root) / row["id"]
        ranges = GatedRanges(frontier, gate, row, transport, byte_limit, request_limit, clock,
                             request_allowance, budget_reset_epoch)
        before = ranges.totals()[0]
        http_before = ranges.http_totals()[0]
        size, initial_identity = task.get("expected_bytes"), None
        receipt, state, reader = None, "unresolved", None
        diagnostics = {}
        try:
            if type(size) is not int or size < 1:
                # An unknown-sized object first needs a bounded HTTP range
                # header. No HEAD/whole-body fallback is used.
                size_file = directory / "size.json"
                if size_file.is_file():
                    initial_identity = json.loads(size_file.read_text())
                    size = initial_identity["size"]
            if type(size) is not int or size < 1:
                headers = {"Range": "bytes=0-2047", "Accept-Encoding": "identity", "User-Agent": gate.user_agent}
                url = task["url"]
                for _ in range(5):
                    ranges.prepare(url, headers, 2048)
                    code, hs, raw = ranges(url, headers, 2048)
                    if code in (301, 302, 303, 307, 308) and hs.get("location"):
                        url = urljoin(url, hs["location"])
                        continue
                    break
                match = re.fullmatch(r"bytes 0-(\d+)/(\d+)", hs.get("content-range", ""))
                if (code != 206 or not match or int(match[1]) != min(2047, int(match[2]) - 1)
                        or len(raw) != int(match[1]) + 1
                        or not re.fullmatch(r'"[^"\r\n]+"', hs.get("etag", ""))):
                    raise ProbeStop("probe_size_unresolved_or_range_unsupported")
                size = int(match[2])
                initial_identity = {"size": size, "etag": hs["etag"], "validator_url": url}
                directory.mkdir(parents=True, exist_ok=True)
                size_file.write_text(json.dumps(initial_identity))
            # A paused seek can resume at the exact mirror already observed in
            # this probe. RangeReader still pins its strong ETag and final URI;
            # NetworkGate checks robots and the shared clock for every GET.
            hosts = {urlsplit(task["url"]).hostname}
            hosts.update(urlsplit(prior[0]).hostname for prior in db.execute(
                "SELECT DISTINCT url FROM source_scope_probe_requests WHERE probe_id=? AND status=206 AND error IS NULL",
                (row["id"],)))
            reader = RangeReader(task["url"], size, directory / "range.sqlite", block_size=64 * 1024,
                max_requests=request_limit, max_bytes=byte_limit, transport=ranges, interval=0,
                user_agent=gate.user_agent, allowed_hosts=tuple(hosts))
            ranges.reader = reader
            if initial_identity:
                with reader.db:
                    for key, value in (("etag", initial_identity["etag"]), ("validator_url", initial_identity["validator_url"]),
                                       ("final_url", initial_identity["validator_url"])):
                        reader.db.execute("INSERT OR IGNORE INTO media_meta VALUES(?,?)", (key, value))
            try:
                evidence = _inspect(reader, task, byte_limit, diagnostics)
            except (ProbeWait, ProbeStop, MediaError, OSError):
                raise
            except Exception as exc:
                # A malformed PDF/ISO/WARC is local to this source; parser
                # exceptions must not terminate the discovery service.
                raise ProbeStop("probe_parser_error:" + type(exc).__name__ + ":" + str(exc)[:240]) from exc
            identity = reader.report()
            receipt = {"schema": REVISION, "candidate_id": row["candidate_id"],
                "acquisition_key": row["acquisition_key"], "source_url": task["url"],
                "etag": reader.meta("etag"), "validator_url": reader.meta("validator_url"),
                "evidence": evidence, "range_receipt": identity,
                "reason": "target_scope_observed" if evidence else "bounded_inspection_inconclusive",
                "qualified_new_eed": None}
            if evidence:
                source_record = {"kind": "file_descriptor", "identity": task["url"], "url": task["url"],
                    "temporalCoverage": str(evidence["year"]), "metadata_locator": "scope-probe:" + row["id"] + ":" + evidence["locator"]}
                receipt["source_semantics"] = source_semantics.describe(source_record)
                state = "qualified"
        except ProbeWait as exc:
            state = "waiting"
            receipt = {"reason": exc.reason, "next_epoch": exc.until, "qualified_new_eed": None}
            result["waits"].append(receipt)
        except (ProbeStop, MediaError, ValueError, OSError, EOFError, ImportError, KeyError) as exc:
            state = "failed"
            receipt = {"reason": str(exc) or type(exc).__name__, "qualified_new_eed": None}
            if "budget" in str(exc):
                state = "unresolved"
                receipt["inspection_incomplete"] = True
            until = float(reader.meta("cooldown_until", "0")) if reader is not None else 0
            if ranges.wait or str(exc) == "provider cooldown active":
                reason, deadline = ranges.wait or ("provider_cooldown", until)
                state = "waiting"
                receipt = {"reason": reason, "next_epoch": max(deadline, until), "qualified_new_eed": None}
                result["waits"].append(receipt)
        finally:
            if reader is not None:
                reader.close()
            ranges.close()
        after = ranges.totals()[0]
        http_after = ranges.http_totals()[0]
        receipt.update(adapter_revision=_adapter(task), diagnostics=diagnostics,
                       content_inspected=bool(reader is not None and reader.touched))
        result["attempted"] += after - before
        result["http_attempted"] += http_after - http_before
        with db:
            db.execute("UPDATE source_scope_probes SET state=?,available=?,receipt=?,updated=? WHERE id=?",
                (state, receipt.get("next_epoch", now), canonical(receipt).decode(), clock(), row["id"]))
            if state == "qualified":
                db.execute("DELETE FROM source_file_changes WHERE candidate_id=?", (row["candidate_id"],))
                db.execute("INSERT INTO source_file_changes(candidate_id) VALUES(?)", (row["candidate_id"],))
                result["qualified"] += 1
        if state != "waiting":
            shutil.rmtree(directory, ignore_errors=True)
            result["finished"] += 1
        if http_after > http_before or state != "waiting":
            break  # bounded scheduling quantum; subsequent ticks keep advancing
    pending = db.execute("SELECT min(available) FROM source_scope_probes WHERE state IN ('queued','waiting')" +
                         family_clause, tuple(families or ())).fetchone()[0]
    result["next_epoch"] = pending
    result["more"] |= pending is not None and pending <= clock()
    result["state"] = "progress" if result["http_attempted"] or result["finished"] else "waiting" if pending is not None else "queue_empty"
    return result
