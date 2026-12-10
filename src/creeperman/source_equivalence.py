"""Reuse an observed reference view without merging source/year evidence.

Container hashes identify acquisitions; this projection identifies the multiset
of (exact hostname, original URL, literal reference). It deliberately excludes
carrier positions and dates. Equality therefore never transfers a review rule,
a member locator, an observed year, or settled contribution to another source.

Signatures are accumulated in the existing parser pass, with constant memory.
The coordinator remembers bindings to exact file bytes and the parser view. A
later equivalent acquisition can point to an available donor parser result;
neither its original nor a fabricated parser completion is retained.
"""
from __future__ import annotations

from functools import lru_cache
import hashlib
from importlib import metadata, resources
import json

from .core import canonical
from .sqlite_runtime import initialize_schema

SCHEMA = "source-reference-content-v1"
_MODULUS = 1 << 512
_ADAPTERS = ("source_text.py", "source_hfs.py", "source_execution.py", "source_formats.py", "sources.py", "extract.py",
             "source_stream_parser.py", "source_packages.py", "source_media.py",
             "source_media_dates.py", "source_native_iso.py", "source_pdf.py", "source_csv.py", "source_help.py",
             "source_installshield.py", "source_document_metadata.py", "iso_directory.py",
             "source_stream_io.py", "core.py", "parser_factory/text_rules.py", "parser_factory/text_qa.py")
_DEPENDENCIES = ("warcio", "ijson", "pycdlib", "pypdf", "pyarrow", "dclimplode", "google-re2")
_PARSE_OPTIONS = ("charset", "media_profile", "pdf_first_page_only", "member_name",
                  "text_rule", "text_rule_release", "record_locator")


@lru_cache(maxsize=1)
def parser_code():
    """One small code fingerprint per process, never per row/member.

    The existing intake binding revision remains part of this identity. The
    listed adapter modules and installed parser versions distinguish added
    decoding paths even if a binding revision was accidentally left unchanged.
    Missing optional modules are explicit; no recursive tree scan is used.
    """
    from .source_intake import PARSER_BINDING_REVISION
    from .source_formats import FORMATS

    root = resources.files("creeperman")
    digest = hashlib.sha256()
    for name in _ADAPTERS:
        path = root.joinpath(name)
        digest.update(canonical(name))
        digest.update(path.read_bytes().replace(b"\r\n", b"\n") if path.is_file() else b"missing")
    return hashlib.sha256(canonical({"binding_revision": PARSER_BINDING_REVISION,
        "adapters_sha256": digest.hexdigest(), "formats": sorted(FORMATS)})).hexdigest()


@lru_cache(maxsize=1)
def parser_view():
    """Runtime libraries may differ between workers and a lightweight Hub."""
    from .source_native_iso import xorriso_version

    versions = {"xorriso": xorriso_version()}
    try:
        from .source_hfs import reader_identity
    except ImportError:
        versions["classic_hfs"] = {"available": False}
    else:
        versions["classic_hfs"] = reader_identity()
    for name in _DEPENDENCIES:
        try:
            versions[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            versions[name] = None
    return hashlib.sha256(canonical({"parser_code": parser_code(), "dependencies": versions})).hexdigest()


class ReferenceSignature:
    """Order-independent cryptographic multiset fingerprint, retaining repeats.

Adding 512-bit row digests and retaining the row count avoids an in-memory set,
sorting spool, or a second read of either originals or parser results. This is
reference-content identity only, not identity of complete historical evidence.
    """
    def __init__(self):
        self.observations = 0
        self._sum = 0

    def add(self, record):
        value = canonical([record.get("hostname"), record.get("original_url"), record.get("raw_reference")])
        self._sum = (self._sum + int.from_bytes(hashlib.sha512(value).digest(), "big")) % _MODULUS
        self.observations += 1

    def report(self):
        return {"schema": SCHEMA, "observations": self.observations,
                "multiset_sha256": hashlib.sha256(canonical([SCHEMA, self.observations, f"{self._sum:0128x}"])).hexdigest()}


DDL = """
CREATE TABLE IF NOT EXISTS source_reference_groups(
 group_key TEXT PRIMARY KEY,parser_view TEXT NOT NULL,observations INTEGER NOT NULL,basis TEXT NOT NULL,receipt TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_reference_bindings(
 binding TEXT NOT NULL,group_key TEXT NOT NULL,PRIMARY KEY(binding,group_key));
CREATE TABLE IF NOT EXISTS source_reference_job_bindings(
 job TEXT NOT NULL,binding TEXT NOT NULL,PRIMARY KEY(job,binding));
CREATE INDEX IF NOT EXISTS source_reference_job_bindings_lookup ON source_reference_job_bindings(binding,job);
CREATE TABLE IF NOT EXISTS source_reference_members(
 job TEXT NOT NULL,group_key TEXT NOT NULL,PRIMARY KEY(job,group_key));
CREATE INDEX IF NOT EXISTS source_reference_members_group ON source_reference_members(group_key,job);
CREATE TABLE IF NOT EXISTS source_reference_content(
 job TEXT PRIMARY KEY,result_sha TEXT NOT NULL,parser_view TEXT,observations INTEGER NOT NULL,signature TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS source_reference_content_signature ON source_reference_content(parser_view,signature,job);
CREATE TABLE IF NOT EXISTS source_reference_reuses(
 job TEXT NOT NULL,donor TEXT NOT NULL,parser_view TEXT NOT NULL,declared_bytes INTEGER NOT NULL,
 receipt TEXT NOT NULL,parser_code TEXT,active INTEGER NOT NULL DEFAULT 1,PRIMARY KEY(job,parser_view));
CREATE INDEX IF NOT EXISTS source_reference_reuses_active ON source_reference_reuses(parser_view,job) WHERE active=1;
CREATE TABLE IF NOT EXISTS source_reference_required_code(job TEXT PRIMARY KEY,parser_code TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_parser_required_formats(job TEXT NOT NULL,format TEXT NOT NULL,PRIMARY KEY(job,format));
CREATE TABLE IF NOT EXISTS source_reference_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),profiled_sources INTEGER NOT NULL,reuse_decisions INTEGER NOT NULL,
 declared_original_bytes_avoided INTEGER NOT NULL,equal_reference_results INTEGER NOT NULL);
INSERT OR IGNORE INTO source_reference_totals VALUES(1,0,0,0,0);
CREATE TRIGGER IF NOT EXISTS source_reference_content_insert AFTER INSERT ON source_reference_content BEGIN
 UPDATE source_reference_totals SET profiled_sources=profiled_sources+1 WHERE singleton=1; END;
CREATE TRIGGER IF NOT EXISTS source_reference_reuse_insert AFTER INSERT ON source_reference_reuses BEGIN
 UPDATE source_reference_totals SET reuse_decisions=reuse_decisions+1,
 declared_original_bytes_avoided=declared_original_bytes_avoided+NEW.declared_bytes WHERE singleton=1; END;
"""


@lru_cache(maxsize=1)
def adopted_relations():
    """Reported comparisons are scoped receipts, never an inferred file match."""
    body = resources.files("creeperman").joinpath("source_equivalence_specs", "reported_2026_12_06.json")
    return tuple(json.loads(body.read_text(encoding="utf-8"))["relations"])


def _parse_options(task):
    options = {key: task[key] for key in _PARSE_OPTIONS if key in task}
    if task.get("text_rule") is not None:
        # Source-limited rules can select different records from identical bytes.
        from .parser_factory.text_qa import member_path
        options["text_rule_context"] = {"origin_family": task.get("origin_family"),
                                        "member_path": member_path(task)}
    return options


def _bindings(task, manifest=None):
    """Exact locator, format, byte length and each available declared digest.

Retain every algorithm as its own lookup key. A later catalog may omit MD5 but
keep SHA-1; mixing all hints into one key would miss the same immutable file.
An actual SHA-256 is also retained after completion, without reopening bytes.
    """
    size = task.get("expected_bytes")
    checks = dict(task.get("checksums") or {})
    original = (manifest or {}).get("input") or task.get("input")
    if original:
        size = original["bytes"]
        checks["sha256"] = original["sha256"]
    if size is None:
        return ()
    options = _parse_options(task)
    return tuple(hashlib.sha256(canonical([task["source_url"], task["format"], size, key, value, options])).hexdigest()
                 for key, value in sorted(checks.items()))


def _relation(db, body):
    db.execute("INSERT OR IGNORE INTO source_reference_groups VALUES(?,?,?,?,?)",
               (body["id"], body["parser_view"], body["observations"], body["basis"], canonical(body).decode()))
    for member in body["members"]:
        for binding in _bindings(member):
            db.execute("INSERT OR IGNORE INTO source_reference_bindings VALUES(?,?)", (binding, body["id"]))


def register_task(db, job, task, manifest=None):
    for fmt in task.get("required_formats") or ():
        db.execute("INSERT OR IGNORE INTO source_parser_required_formats VALUES(?,?)", (job, fmt))
    for binding in _bindings(task, manifest):
        db.execute("INSERT OR IGNORE INTO source_reference_job_bindings VALUES(?,?)", (job, binding))
        db.execute("""INSERT OR IGNORE INTO source_reference_members
            SELECT ?,group_key FROM source_reference_bindings WHERE binding=?""", (job, binding))
    # A new edition/scope witness can reopen an unacquired alias, without
    # rewriting the old donor or inventing another parser completion.
    reused = db.execute("""SELECT r.parser_view,j.task,j.manifest FROM source_reference_reuses r
        JOIN source_jobs j ON j.id=r.donor WHERE r.job=? AND r.active=1""", (job,)).fetchone()
    if reused and _distinct_evidence_scope(task, json.loads(reused["task"]), json.loads(reused["manifest"])):
        db.execute("UPDATE source_jobs SET state='queued' WHERE id=? AND state='reference_reused'", (job,))
        db.execute("UPDATE source_reference_reuses SET active=0 WHERE job=?", (job,))


def register_result(db, job, task, manifest, profile=None):
    """Register only a completed result. Equal references keep separate jobs."""
    db.execute("DELETE FROM source_reference_required_code WHERE job=?", (job,))
    profile = profile or manifest.get("reference_content")
    if not isinstance(profile, dict) or profile.get("schema") != SCHEMA:
        return
    if profile.get("observations") != manifest["stats"]["observations"]:
        return
    signature = profile.get("multiset_sha256")
    if not isinstance(signature, str) or len(signature) != 64:
        return
    view = manifest.get("parser_view")
    duplicate = bool(profile["observations"] and db.execute(
        "SELECT 1 FROM source_reference_content WHERE parser_view=? AND signature=? AND job<>? LIMIT 1",
        (view, signature, job)).fetchone())
    inserted = db.execute("INSERT OR IGNORE INTO source_reference_content VALUES(?,?,?,?,?)",
               (job, manifest["result"]["sha256"], view, profile["observations"], signature)).rowcount
    if inserted and duplicate:
        db.execute("UPDATE source_reference_totals SET equal_reference_results=equal_reference_results+1 WHERE singleton=1")
    if not view or not profile["observations"]:
        return  # Empty/legacy outputs cannot suppress an original acquisition.
    group = "observed:" + view + ":" + signature
    body = {"id": group, "parser_view": view, "observations": profile["observations"],
            "basis": "parsed_reference_multiset", "reference_content": profile,
            "scope": "equal extracted references; independent locators, dates and review rules", "members": []}
    _relation(db, body)
    for binding in _bindings(task, manifest):
        db.execute("INSERT OR IGNORE INTO source_reference_bindings VALUES(?,?)", (binding, group))
        db.execute("""INSERT OR IGNORE INTO source_reference_members
            SELECT job,? FROM source_reference_job_bindings WHERE binding=?""", (group, binding))
    db.execute("INSERT OR IGNORE INTO source_reference_members VALUES(?,?)", (job, group))


def initialize(db):
    def seed(connection):
        for relation in adopted_relations():
            _relation(connection, relation)
        after = 0
        while True:
            rows = connection.execute("SELECT rowid AS seq,id,task,manifest FROM source_jobs WHERE rowid>? ORDER BY rowid LIMIT 256",
                                      (after,)).fetchall()
            if not rows:
                break
            for row in rows:
                task = json.loads(row["task"])
                manifest = json.loads(row["manifest"]) if row["manifest"] else None
                register_task(connection, row["id"], task, manifest)
                if manifest:
                    register_result(connection, row["id"], task, manifest)
            after = rows[-1]["seq"]
    initialize_schema(db, "source-reference-equivalence", DDL, version="1", migrate=seed)


def _donor_available(db, donor, result_path):
    """Use the durable parser result, never availability of its old original."""
    manifest = json.loads(donor["manifest"])
    ref = manifest["result"]
    path = result_path(ref["sha256"])
    try:
        return path.is_file() and path.stat().st_size == ref["bytes"]
    except OSError:
        return False


def _distinct_evidence_scope(target, donor, manifest, target_years=None):
    """New dates/editions must not disappear behind an equal reference list."""
    if _parse_options(target) != _parse_options(donor):
        return True
    if set(_bindings(target)).intersection(_bindings(donor, manifest)):
        return False  # Same exact original; its complete retained evidence exists.
    profile = manifest.get("observation_profile") or {}
    if profile.get("with_observed_year") != 0:
        return True
    from .source_relevance import _summarize
    scopes = [_summarize(value.get("source_semantics"), value["source_url"]) for value in (target, donor)]
    if any(scope is None for scope in scopes):
        return True
    years = scopes[0]["target_years"] if target_years is None else target_years
    if years != scopes[1]["target_years"]:
        return True
    return bool(target.get("version") and donor.get("version") and target["version"] != donor["version"])


def before_claim(db, job, view, result_path, now, *, target_years=None, worker_code=None):
    """Resolve known equivalent views before any lease/HTTP request.

Missing capability identity, changed views, absent donor results, and different
files remain ordinary work. An in-flight equivalent view waits for its donor;
failure automatically permits the alternative on the next ordinary claim.
    """
    required = db.execute("SELECT parser_code FROM source_reference_required_code WHERE job=?", (job,)).fetchone()
    if required and required[0] != worker_code:
        return {"state": "parser_code_required", "parser_code": required[0]}
    if not isinstance(view, str) or not view:
        return None
    row = None
    groups = db.execute("""SELECT g.* FROM source_reference_members m JOIN source_reference_groups g
        ON g.group_key=m.group_key WHERE m.job=? AND g.parser_view=?""", (job, view)).fetchall()
    for group in groups:
        donors = db.execute("""SELECT j.* FROM source_reference_members m JOIN source_jobs j ON j.id=m.job
            WHERE m.group_key=? AND m.job<>? AND j.state IN ('parsed','leased')
            ORDER BY j.state='parsed' DESC,j.created,j.id""", (group["group_key"], job)).fetchall()
        for donor in donors:
            row = row or db.execute("SELECT task,state,attempts FROM source_jobs WHERE id=?", (job,)).fetchone()
            if row["state"] != "queued" or row["attempts"]:
                continue  # Existing partial downloads/retries retain their ownership.
            task, donor_task = json.loads(row["task"]), json.loads(donor["task"])
            # Adoption can update an unclaimed job after it joined an old
            # equivalence group. Recheck the live contract before even waiting
            # for a leased donor; an old index never authorizes rule reuse.
            if _parse_options(task) != _parse_options(donor_task):
                continue
            if donor["state"] == "leased":
                lease_view = db.execute("SELECT value FROM source_queue_settings WHERE key=?", ("parser-view:" + donor["token"],)).fetchone()
                if lease_view and lease_view[0] == view and donor["lease_until"] > now:
                    return {"state": "equivalent_view_in_flight", "donor": donor["id"]}
                continue
            manifest = json.loads(donor["manifest"])
            donor_view = manifest.get("parser_view")
            # A user-reported legacy comparison identifies its historical view,
            # not the newly installed extraction capability.
            if donor_view is None and group["basis"] == "user_reported":
                donor_view = group["parser_view"]
            if (donor_view != view or manifest["stats"]["observations"] != group["observations"]
                    or not _donor_available(db, donor, result_path)):
                continue
            if _distinct_evidence_scope(task, donor_task, manifest, target_years):
                continue
            from .source_cache import has_copy
            avoided = (task.get("expected_bytes") or 0) if task.get("acquisition") != "retained" and not has_copy(db, job) else 0
            receipt = {"schema": "source-reference-reuse-v1", "job": job, "donor": donor["id"],
                "relation": group["group_key"], "basis": group["basis"], "parser_view": view,
                "parser_code": manifest.get("parser_code"),
                "parser_result": manifest["result"], "observations": group["observations"],
                "source_url": task["source_url"], "donor_source_url": donor_task["source_url"],
                "original_acquired": False, "independent_evidence_review_required": True,
                "declared_original_bytes_avoided": avoided,
                "inherited_year_keys": 0, "qualified_new_eed": None, "at": now}
            db.execute("INSERT OR IGNORE INTO source_reference_reuses(job,donor,parser_view,declared_bytes,receipt,parser_code) VALUES(?,?,?,?,?,?)",
                       (job, donor["id"], view, avoided, canonical(receipt).decode(), manifest.get("parser_code")))
            db.execute("UPDATE source_reference_reuses SET active=1 WHERE job=? AND parser_view=?", (job, view))
            db.execute("UPDATE source_jobs SET state='reference_reused' WHERE id=? AND state='queued' AND attempts=0", (job,))
            return {"state": "reference_reused", "donor": donor["id"]}
    return None


def restore_changed_code(db, code):
    """New decoding capability may revisit an unacquired reference-only alias."""
    saved = db.execute("SELECT value FROM source_queue_settings WHERE key='reference_reuse_code'").fetchone()
    if saved and saved[0] == code:
        return
    rows = db.execute("SELECT job FROM source_reference_reuses WHERE (parser_code<>? OR parser_code IS NULL) AND active=1", (code,)).fetchall()
    for row in rows:
        db.execute("UPDATE source_jobs SET state='queued' WHERE id=? AND state='reference_reused'", (row["job"],))
        db.execute("UPDATE source_reference_reuses SET active=0 WHERE job=?", (row["job"],))
        db.execute("INSERT OR REPLACE INTO source_reference_required_code VALUES(?,?)", (row["job"], code))
    # A second code upgrade can occur while a restored alias is still waiting.
    db.execute("""UPDATE source_reference_required_code SET parser_code=? WHERE job IN
        (SELECT r.job FROM source_reference_required_code r JOIN source_jobs j ON j.id=r.job
         WHERE j.state IN ('queued','relevance_blocked'))""", (code,))
    db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES('reference_reuse_code',?)", (code,))


def capability_wait(db, formats, worker_code):
    """Explain an empty claim using the small indexed upgrade requirements."""
    names = canonical(formats).decode()
    # Drive both queries from the compact requirements. The state index on
    # jobs otherwise puts all queued task payloads ahead of these sparse keys.
    return bool(db.execute("""SELECT 1 FROM source_reference_required_code r CROSS JOIN source_jobs j ON j.id=r.job
        WHERE j.state='queued' AND r.parser_code IS NOT ?
        AND json_extract(j.task,'$.format') IN (SELECT value FROM json_each(?)) LIMIT 1""", (worker_code, names)).fetchone()
        or db.execute("""SELECT 1 FROM source_parser_required_formats r CROSS JOIN source_jobs j ON j.id=r.job
        WHERE j.state='queued' AND r.format NOT IN (SELECT value FROM json_each(?))
        AND json_extract(j.task,'$.format') IN (SELECT value FROM json_each(?)) LIMIT 1""", (names, names)).fetchone())


def summary(db):
    totals = dict(db.execute("SELECT * FROM source_reference_totals WHERE singleton=1").fetchone())
    totals.pop("singleton")
    reported = [dict(row) for row in db.execute("""SELECT g.group_key,g.observations,g.parser_view,count(m.job) AS matched_jobs
        FROM source_reference_groups g LEFT JOIN source_reference_members m ON m.group_key=g.group_key
        WHERE g.basis='user_reported' GROUP BY g.group_key ORDER BY g.group_key""")]
    return {"schema": "source-reference-equivalence-status-v1", **totals, "reported_relations": reported,
            "scope": "reference content only; parsed sources, independent years and net EED are unchanged"}
