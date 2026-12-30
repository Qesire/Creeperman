"""Confirm node-local adjudication against the shared current reviewed ledger.

Workers do source parsing, semantic checks and B/A screening. This consumer reads
their unique-key sidecars, accepts only the configured evidence policy, and uses
the existing exact global award ledger. No original is downloaded a second time.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack, closing
from functools import lru_cache
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import threading
import time

from .core import YEARS, audit_binding, canonical, host, jsonl, sha, weights
from .discovery_policy import fingerprint
from .local_transfer import current_snapshot
from .locking import collector_lock
from .source_frontier import Frontier
from .source_queue import SourceQueue
from .source_review import ReviewContext

PUBLICATION_DDL = """
CREATE TABLE IF NOT EXISTS source_reviewed_publications(
 revision INTEGER PRIMARY KEY,sha256 TEXT NOT NULL,ledger TEXT NOT NULL,
 host_years INTEGER NOT NULL,owned INTEGER NOT NULL,created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_reviewed_owned ON source_reviewed_publications(revision DESC) WHERE owned=1;
CREATE TABLE IF NOT EXISTS source_reviewed_publication_batches(
 batch_id TEXT PRIMARY KEY,revision INTEGER NOT NULL);
"""


def _station_stamp(path):
    info = path.stat()
    program = path.with_name("program.json")
    pin = sha(program) if program.is_file() and not program.is_symlink() else None
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, pin]


def audit_due(root):
    """A changed local audit is work for the existing writer, even with no new awards."""
    path = Path.cwd() / "private/cloud/search-factory/frozen-audit.json"
    if (root.resolve() != Path.cwd()/"state/consumer" or not (root/"WRITER").is_file()
            or not path.is_file() or path.is_symlink()):
        return False
    ledger = root/"authority/ledger.sqlite"
    with closing(sqlite3.connect(ledger.resolve().as_uri()+"?mode=ro", uri=True, timeout=3)) as db:
        db.execute("BEGIN")
        row = db.execute("SELECT value FROM discovery_policy_meta WHERE key='source_settlement:station_audit'").fetchone()
        if not row or json.loads(row[0]).get("stamp", [])[:-1] != _station_stamp(path):
            return True
        # Interrupted after marking evidence dirty or before pointer turnover.
        if db.execute("SELECT 1 FROM discovery_evidence_pending LIMIT 1").fetchone():
            return True
        meta = dict(db.execute("""SELECT key,value FROM discovery_policy_meta WHERE key IN
                  ('source_settlement:published_revision','reviewed_revision','source_settlement:pending_publication')"""))
        return ("source_settlement:pending_publication" in meta or
                int(meta.get("reviewed_revision", 0)) > int(meta.get("source_settlement:published_revision", 0)))


def _has_table(db, name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()


def _selected_records(db, revision=None):
    """Project one receipt per key as of the specified publication, including pre-upgrade A."""
    as_of = "" if revision is None else """JOIN source_reviewed_publication_batches p
        ON p.batch_id=s.first_batch AND p.revision<=:revision"""
    params = {"revision": revision}
    choice, batch, evidence = "", "s.first_batch", ""
    if _has_table(db, "discovery_evidence_events"):
        choice = """LEFT JOIN discovery_evidence_events e ON e.hostname=s.hostname AND e.year=s.year
            AND e.revision=(SELECT max(v.revision) FROM discovery_evidence_events v
                WHERE v.hostname=s.hostname AND v.year=s.year AND (:revision IS NULL OR v.revision<=:revision))"""
        batch = "coalesce(e.batch_id,s.first_batch)"
        evidence = "AND (e.batch_id IS NULL OR r.evidence_id=e.evidence_id)"
    return db.execute(f"""SELECT min(r.record),s.hostname,s.year FROM discovery_seen s
        {as_of} {choice} JOIN discovery_reviewed_records r
        ON r.batch_id={batch} AND r.hostname=s.hostname AND r.year=s.year {evidence}
        GROUP BY s.hostname,s.year ORDER BY s.hostname,s.year""", params)


@lru_cache(maxsize=1)
def _review_build():
    """One immutable runtime per writer process."""
    from . import competition_export, source_review
    from .d140 import directory_pattern
    return fingerprint([sha(Path(path)) for path in
                        (__file__, source_review.__file__, competition_export.__file__, directory_pattern.__file__)])


def _evidence_issue(row, context, authority=None):
    from .competition_export import _classify
    from .d140.directory_pattern import predates_delegation
    if not row.get("review_policy_sha256"):
        return "review_policy_fingerprint_required"
    # Even an older writer classifier must not treat a manifest ID as
    # replayed bytes. The independent export verifier owns those assets.
    if row.get("evidence_type") == "archive_replay":
        return "archive_replay_assets_required"
    if context is not None:
        authority = authority or (context.binding or {}).get("id") or row.get("authority")
        lane, why = _classify(row, authority, context, policy_sha256=context.policy_sha256)
        if lane != "main":
            return why or "outside_core_year"
        if context.rule_version and row.get("rule_version") != context.rule_version:
            return "review_rule_version_mismatch"
    if predates_delegation(row["hostname"], row["year"]):
        return "predates_tld_delegation"
    if not (row.get("record_locator") and row.get("date_semantics") and row.get("source_sha256")):
        return "missing_qualified_evidence_locator"
    ref = row.get("source_ref")
    if ref is not None and (not isinstance(ref, dict) or ref.get("sha256") != row["source_sha256"]):
        return "original_reference_mismatch"
    if row.get("source_path"):
        try:
            path = Path(row["source_path"])
            if not path.is_absolute() or not path.is_file() or sha(path) != row["source_sha256"]:
                return "original_material_unverified"
        except (OSError, ValueError, TypeError):
            return "original_material_unverified"
    if not (ref or row.get("source_path") or row.get("source_url") or row.get("original_location")):
        return "original_reference_required"
    return None


def reviewed_holds(db, *, context=None, revision=None):
    """Read-only exact host/year repair targets. Does not change A or imply a new award."""
    if not _has_table(db, "discovery_seen"):
        return set()
    if not _has_table(db, "discovery_reviewed_records"):
        return {tuple(r) for r in db.execute("SELECT hostname,year FROM discovery_seen")}
    held = set()
    if _has_table(db, "discovery_evidence_holds"):
        held = {tuple(r) for r in db.execute(
            """SELECT hostname,year,record_sha256 FROM discovery_evidence_holds
                WHERE ? IS NULL OR revision<=?""", (revision, revision))}
    if revision is not None and _has_table(db, "discovery_evidence_changes"):
        # Replay only keys that have changed. Releasing a proof today does
        # not retroactively certify it for a previous publication.
        for host, year, digest, reasons in db.execute("""SELECT hostname,year,record_sha256,reasons
                FROM discovery_evidence_changes WHERE revision<=? ORDER BY generation""", (revision,)):
            key = host, year, digest
            if json.loads(reasons):
                held.add(key)
            else:
                held.discard(key)
    keys = """SELECT s.hostname,s.year FROM discovery_seen s"""
    if revision is not None:
        keys += " JOIN source_reviewed_publication_batches p ON p.batch_id=s.first_batch AND p.revision<=:revision"
    pending = {tuple(r) for r in db.execute(keys, {"revision": revision})}
    for raw, hostname, year in _selected_records(db, revision):
        if (not _evidence_issue(json.loads(raw), context) and
                (hostname, year, hashlib.sha256(raw.encode()).hexdigest()) not in held):
            pending.discard((hostname, year))
    return pending


def _configuration(config):
    if isinstance(config, (str, Path)):
        path = Path(config).resolve()
        return json.loads(path.read_bytes()), path.parent
    return dict(config), Path.cwd()


def _ledger_paths(config, root, source_db=None, queue_state=None):
    options = config.get("source_settlement") or {}
    if not isinstance(options, dict):
        raise ValueError("source_settlement must be an object")
    state = (root / config["state"]).resolve()
    source = (Path(source_db).resolve() if source_db else
              (root / config.get("source_db", str(state / "source-frontier.sqlite"))).resolve())
    queue = (Path(queue_state).resolve() if queue_state else
             (root / options.get("queue_state", (config.get("source_hub") or {}).get(
                 "state", str(state / "source-hub")))).resolve())
    return source, queue


_STOPPED = object()


def _wait_for_stop(stop_file, seconds):
    """Wait outside transactions, checking the service stop file promptly."""
    deadline = time.monotonic() + seconds
    while not (stop_file and stop_file.exists()):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(.25, remaining))
    return True


def _retry_sqlite_busy(action, *, heartbeat, stop_file=None, runner=None,
                       enabled=True, phase="settling"):
    """Replay a service operation after BUSY, never an individual SQL write.

    A tick may already have committed an award before a queue ACK or pointer
    update is blocked. Roll back only unfinished transactions; the existing
    receipt identities and publication intent make replay safe. Other SQLite
    failures, and all one-shot command failures, remain explicit exceptions.
    """
    attempts, delay = 0, .25
    while True:
        try:
            if attempts and runner is not None:
                # A pointer rename can precede the final metadata commit. Do
                # not reject the next accepted review against that old metadata.
                runner._recover_publication()
            result = action()
            if attempts:
                heartbeat.update(sqlite_busy=None)
            return result
        except sqlite3.Error as exc:
            code = getattr(exc, "sqlite_errorcode", None)
            if not enabled or code is None or code & 0xff != sqlite3.SQLITE_BUSY:
                raise
            if runner is not None:
                for component in (runner.queue, runner.f):
                    if component.db.in_transaction:
                        component.db.rollback()
            attempts += 1
            heartbeat.update(state="waiting_for_sqlite", ready=False, work_active=False, job=None,
                sqlite_busy={"phase": phase, "attempts": attempts, "code": code,
                             "name": getattr(exc, "sqlite_errorname", None), "error": str(exc),
                             "retry_seconds": delay}, last_sqlite_busy_at=time.time())
            if _wait_for_stop(stop_file, delay):
                # The committed ledger and any pending publication intent stay
                # intact. Shutdown must not wait indefinitely for another writer.
                return _STOPPED
            delay = min(5, delay * 2)


def _sync_directory(path):
    if os.name != "nt":
        descriptor = os.open(path, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _atomic(path, body):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix="." + path.name, dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(canonical(body)); stream.flush(); os.fsync(stream.fileno())
        os.replace(name, path)
        _sync_directory(path.parent)
    finally:
        Path(name).unlink(missing_ok=True)


class _Heartbeat:
    """Keep long settlements visibly alive without touching either database."""
    def __init__(self, path):
        self.path = path
        self.body = {"schema": "source-settlement-heartbeat-v1", "pid": os.getpid(),
                     "state": "initializing", "phase": "source_settlement", "ready": False,
                     "work_active": False, "last_progress_at": None,
                     "heartbeat_write_errors": 0, "last_heartbeat_write_error": None}
        self.lock, self.stop = threading.Lock(), threading.Event()
        self.wake = threading.Event()
        self.thread = threading.Thread(target=self._run, name="settlement-heartbeat", daemon=True)
        if self.path:
            self.thread.start()

    def update(self, **fields):
        with self.lock:
            readiness_changed = fields.get("ready", self.body["ready"]) != self.body["ready"]
            self.body.update(fields)
        # Publish readiness transitions promptly without doing file I/O in the
        # settlement thread or waking once per reviewed record/job.
        if readiness_changed:
            self.wake.set()

    def _publish(self, **fields):
        with self.lock:
            body = {**self.body, **fields, "at": time.time()}
        try:
            _atomic(self.path, body)
        except OSError as exc:
            # A status reader can transiently block Windows replacement. This
            # disposable snapshot must not fail durable awards/publications.
            # Keep the last complete heartbeat and report the fault next time.
            with self.lock:
                self.body["heartbeat_write_errors"] += 1
                self.body["last_heartbeat_write_error"] = {
                    "type": type(exc).__name__, "errno": exc.errno,
                    "winerror": getattr(exc, "winerror", None), "message": str(exc)}

    def _run(self):
        while not self.stop.is_set():
            self.wake.clear()
            self._publish()
            self.wake.wait(5)

    def close(self):
        self.stop.set()
        self.wake.set()
        if self.path:
            self.thread.join()
            self._publish(state="stopped", ready=False, work_active=False)


def _directory(parent, name, records, binding, rule_version, model, reviewed_sha, *, expected=None):
    """Materialize the existing settle receipt format from unique sorted keys."""
    destination = parent / name
    if destination.exists():
        return destination
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".settlement-", dir=parent) as temporary:
        stage = Path(temporary) / "ready"
        stage.mkdir()
        counts, suffixes = Counter(), Counter()
        digests = {year: hashlib.sha256() for year in YEARS}
        decision_digest = hashlib.sha256()
        files = {year: (stage / f"{year}.txt").open("wb") for year in YEARS}
        previous = None
        try:
            with (stage / "reviewed_decisions.jsonl").open("wb") as out:
                for row in records:
                    h, year = row["hostname"], row["year"]
                    if (host(h) != h or type(year) is not int or year not in YEARS
                            or row.get("authority") != binding["id"]
                            or row.get("rule_version") != rule_version
                            or row.get("validation_status") != "verified_web_year"
                            or not all(row.get(key) for key in ("reviewer", "reason", "evidence_id"))):
                        raise ValueError("invalid node-reviewed settlement decision")
                    key = year, h
                    if previous is not None and key <= previous:
                        raise ValueError("review decisions must be sorted and unique by year/hostname")
                    previous = key
                    raw = canonical(row)
                    out.write(raw); decision_digest.update(raw)
                    annual = h.encode("ascii") + b"\n"
                    files[year].write(annual); digests[year].update(annual)
                    counts[year] += 1; suffixes[h.rsplit(".", 1)[-1]] += 1
                out.flush(); os.fsync(out.fileno())
        finally:
            for stream in files.values():
                stream.flush(); os.fsync(stream.fileno()); stream.close()
        w = weights(model)
        eed = sum((Decimal(number) * w.get(suffix, Decimal(0)) for suffix, number in suffixes.items()), Decimal(0))
        report = {"schema": "reviewed-delta-v1", "authority": binding, "rule_version": rule_version,
                  "scope": "node adjudication; shared ledger rechecks current A before awarding",
                  "deduplication_scope": "frozen_baseline_and_cumulative_reviewed",
                  "new_by_year": {str(year): counts[year] for year in YEARS},
                  "local_reviewed_new_eed": str(eed), "reviewed_sha256": reviewed_sha,
                  "decisions_sha256": decision_digest.hexdigest(),
                  "files": {str(year): digests[year].hexdigest() for year in YEARS}}
        if expected is not None:
            for key in ("authority", "rule_version", "new_by_year", "decisions_sha256", "reviewed_sha256", "files"):
                if report[key] != expected.get(key):
                    raise ValueError("local settlement receipt differs: " + key)
            if Decimal(expected.get("local_reviewed_new_eed", "NaN")) != eed:
                raise ValueError("local settlement EED differs from reviewed keys")
            report = expected
        _atomic(stage / "report.json", report)
        stage.rename(destination)
        _sync_directory(parent)
    return destination


class Coordinator:
    def __init__(self, config, *, source_db=None, queue_state=None):
        self.config, self.root = _configuration(config)
        options = self.config.get("source_settlement") or {}
        if not isinstance(options, dict):
            raise ValueError("source_settlement must be an object")
        self.assets = {**self.config, **options}
        self.publication_seconds = options.get("publication_seconds", 30)
        self.snapshot_retention = options.get("snapshot_retention", 2)
        self.columnar_shadow = options.get("columnar_shadow", False)
        self.columnar_exact = options.get("columnar_exact", False)
        if type(self.columnar_shadow) is not bool or type(self.columnar_exact) is not bool:
            raise ValueError("columnar_shadow and columnar_exact must be booleans")
        if (isinstance(self.publication_seconds, bool) or not isinstance(self.publication_seconds, (int, float))
                or not 0 <= self.publication_seconds < float("inf")):
            raise ValueError("publication_seconds must be finite and nonnegative")
        if self.snapshot_retention is not None and (type(self.snapshot_retention) is not int or self.snapshot_retention < 1):
            raise ValueError("snapshot_retention must be positive or null")
        def local(value):
            return (self.root / value).resolve()
        self.state = local(options.get("state", str(local(self.config["state"]) / "source-settlement")))
        self.state.mkdir(parents=True, exist_ok=True)
        self.capture_state = local(options["capture_state"]) if options.get("capture_state") else None
        auto = options.get("auto_capture_review") or {}
        if not isinstance(auto, dict):
            raise ValueError("auto_capture_review must be an object")
        self.auto_capture_reviewer = auto.get("reviewer", "capture-index-auto-v1") if auto.get("enabled") else None
        self.auto_capture_limit = auto.get("limit", 32)
        if type(self.auto_capture_limit) is not int or self.auto_capture_limit < 1:
            raise ValueError("auto_capture_review limit must be positive")
        for name in ("audit", "model", "reviewed_pointer"):
            if not self.assets.get(name):
                raise ValueError("source settlement requires " + name)
            self.assets[name] = str(local(self.assets[name]))
        self.source_db, self.queue_state = _ledger_paths(self.config, self.root, source_db, queue_state)
        self.model = Path(self.assets["model"])
        self.binding, self.annual = audit_binding(Path(self.assets["audit"]), self.model)
        self._fallback_index = self.review = self.f = self.queue = None
        self._owner = collector_lock(self.state / "owner")
        self._owner.__enter__()
        try:
            # Policy compilation does not need to open or rebuild the central B.
            review_config = {**self.assets, "baseline": None}
            self.review = ReviewContext(review_config, self.root, self.state / "policy-cache")
            self.rule_version = self.review.rule_version
            if not self.rule_version or not self.review.tlds or self.review.binding != self.binding:
                raise ValueError("settlement needs a valid bound review policy, authority and hostname semantics")
            self.data_kind = options.get("data_kind", (self.config.get("source_review") or {}).get("data_kind", self.config.get("data_kind", "recorded")))
            self.f = Frontier(self.source_db)
            from .sqlite_runtime import initialize_schema
            initialize_schema(self.f.db, "source-reviewed-publications-v1", PUBLICATION_DDL)
            initialize_schema(self.f.db, "source-capture-adjudications-v1", """
                CREATE TABLE IF NOT EXISTS source_capture_adjudications(
                candidate_sha TEXT PRIMARY KEY,decision TEXT NOT NULL,receipt TEXT NOT NULL);
            """)
            self.queue = SourceQueue(self.queue_state, self.source_db)
            with self.f.db:
                self.f.policy.bind_competition_data_kind(self.data_kind)
            self._bind_prior()
            self._recover_publication()
        except BaseException:
            self.close()
            raise

    def close(self):
        if self._fallback_index is not None:
            self._fallback_index.__exit__(None, None, None)
            self._fallback_index = None
        for name in ("review", "queue", "f"):
            component = getattr(self, name, None)
            if component is not None:
                component.close()
                setattr(self, name, None)
        if self._owner is not None:
            self._owner.__exit__(None, None, None)
            self._owner = None

    def _meta(self, key, value=None):
        key = "source_settlement:" + key
        if value is not None:
            self.f.db.execute("INSERT INTO discovery_policy_meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, canonical(value).decode()))
            return value
        row = self.f.db.execute("SELECT value FROM discovery_policy_meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def _revision(self):
        row = self.f.db.execute("SELECT value FROM discovery_policy_meta WHERE key='reviewed_revision'").fetchone()
        return int(row[0]) if row else 0

    def _bind_prior(self):
        identity = {"authority": self.binding, "rule_version": self.rule_version, "model_sha256": sha(self.model)}
        row = self.f.db.execute("SELECT value FROM discovery_policy_meta WHERE key='binding'").fetchone()
        if row:
            if json.loads(row[0]) != identity:
                raise ValueError("settlement coordinator differs from the current ledger authority/rules")
            if self._meta("published_sha256") is None:
                snapshot, path = current_snapshot(self.assets)
                for _, record in jsonl(path):
                    if not self.f.db.execute("SELECT 1 FROM discovery_seen WHERE hostname=? AND year=?", (record["hostname"], record["year"])).fetchone():
                        raise ValueError("current reviewed snapshot is absent from the bound global ledger")
                with self.f.db:
                    self._meta("published_sha256", snapshot["reviewed_sha256"])
                    self._meta("published_revision", -1)
            return
        snapshot, path = current_snapshot(self.assets)
        # This is a trusted, immutable, already-reviewed A snapshot. It is
        # imported as prior, never rediscovered EED or new learning throughput.
        with closing(sqlite3.connect(self.state / "prior.sqlite")) as db:
            db.execute("CREATE TABLE IF NOT EXISTS records(y INTEGER,h TEXT,body TEXT,PRIMARY KEY(y,h)) WITHOUT ROWID")
            with db:
                db.execute("DELETE FROM records")
                for _, record in jsonl(path):
                    if record.get("source_path"):
                        record = {**record, "source_path": str((path.parent / record["source_path"]).resolve())}
                    old = db.execute("SELECT body FROM records WHERE y=? AND h=?", (record.get("year"), record.get("hostname"))).fetchone()
                    body = canonical(record).decode()
                    if old is None or body < old[0]:
                        db.execute("INSERT OR REPLACE INTO records VALUES(?,?,?)", (record.get("year"), record.get("hostname"), body))
            directory = _directory(self.state / "receipts", "prior-" + snapshot["reviewed_sha256"],
                (json.loads(row[0]) for row in db.execute("SELECT body FROM records ORDER BY y,h")),
                self.binding, self.rule_version, self.model, snapshot["reviewed_sha256"])
        if sha(path) != snapshot["reviewed_sha256"]:
            raise ValueError("current reviewed prior changed while binding")
        self.f.policy.import_settlement(directory, self.model, prior=True)
        with self.f.db:
            # A separate importer may award between binding A and this write.
            # The pointer still names the imported snapshot, so do not claim it
            # already includes whatever revision happens to be current now.
            self._meta("published_revision", -1)
            self._meta("published_sha256", snapshot["reviewed_sha256"])

    def _baseline(self):
        if self._fallback_index is None:
            from .baseline_index import BaselineIndex
            if not self.assets.get("baseline"):
                raise ValueError("review has no audited baseline proof; configure a local baseline to finish this review")
            baseline = (self.root / self.assets["baseline"]).resolve()
            if baseline.name != self.binding["baseline_id"]:
                raise ValueError("baseline name mismatch")
            cache = (self.root / self.assets.get("baseline_index", str((self.root / self.config["state"]).resolve() / "baseline-index"))).resolve()
            self._fallback_index = BaselineIndex(baseline, self.annual, cache).__enter__()
        return self._fallback_index

    def _records(self, item, values=None):
        review = item["review_manifest"]
        proof = review.get("baseline_snapshot")
        expected = {"authority": self.binding["id"], "annual_sha256": self.binding["annual_sha256"], "normalization": self.binding["normalization"]}
        w = weights(self.model) if values is not None else None

        def intrinsic(row):
            values["intrinsic_keys"] += 1
            values["intrinsic_eed"] += w.get(row["hostname"].rsplit(".", 1)[-1], Decimal(0))
            values["intrinsic_rows"].append((row["hostname"], row["year"]))

        for row in self._verified_rows(item):
            if row.get("record_type") != "host_year" or row.get("review_status") != "verified_web_year":
                continue
            if values is not None:
                values["qualified_keys"] += 1
            if row.get("disposition") == "baseline" and proof == expected:
                if values is not None:
                    values["b_overlap_keys"] += 1
                continue
            # An already-paid key can still furnish a better proof. Keep its
            # verified decision; discovery_seen alone decides the first award.
            decision = row.get("decision") or {}
            if (decision.get("hostname") != row.get("hostname") or decision.get("year") != row.get("year")
                    or decision.get("review_policy_sha256") != self.review.policy_sha256
                    or decision.get("original_location") != review["original_location"]
                    or decision.get("source_sha256") != review["input"]["sha256"]
                    or decision.get("source_ref") != review["input"]):
                raise ValueError("reviewed decision differs from its source proof")
            if proof != expected or row.get("membership", {}).get("baseline") is not False:
                if self._baseline().contains(row["year"], row["hostname"]):
                    if values is not None:
                        values["b_overlap_keys"] += 1
                    continue
            if values is not None:
                intrinsic(row)
            yield decision

    @staticmethod
    def _verified_rows(item):
        # The Hub validated this immutable object when it accepted it. Bind the
        # current bytes again in the very stream that produces the settlement;
        # disk damage between acceptance and consumption must never be awarded.
        digest, size = hashlib.sha256(), 0
        with Path(item["review_path"]).open("rb") as stream:
            for raw in stream:
                digest.update(raw); size += len(raw)
                yield json.loads(raw)
        if {"sha256": digest.hexdigest(), "bytes": size} != item["review_manifest"]["result"]:
            raise ValueError("accepted review sidecar digest/size changed before settlement")

    def _admit_review(self, review):
        """Check the ledger contract before publishing any discovery feedback.

        A same-kind coarse review can remain pending under an incomplete policy.
        An asserted authority must still match this ledger, and qualified facts
        require its configured policy. Neither path can mix fixture/recorded
        work or teach from changed policy assets.
        """
        authority = review.get("authority")
        qualified = authority is not None and bool(review["stats"].get("source_reviewable_keys"))
        if (review.get("data_kind", "recorded") != self.data_kind
                or authority is not None and authority != self.binding
                or qualified and (review.get("policy_sha256") != self.review.policy_sha256
                                  or review.get("review_policy") != self.review.policy)):
            raise ValueError("node review policy/authority/data kind is not configured for this ledger")
        if not self.review.unchanged():
            raise ValueError("configured review policy assets changed; reload the coordinator")
        return qualified

    def consume(self, item):
        pointer = json.loads(Path(self.assets["reviewed_pointer"]).read_bytes())
        if pointer.get("authority") != self.binding["id"] or pointer.get("sha256") != self._meta("published_sha256"):
            raise ValueError("current reviewed pointer changed outside the coordinator; reconcile it before awarding")
        review = item["review_manifest"]
        from .discovery_feedback import record_consumption, snapshot_cost
        if not self._admit_review(review):
            # Pending is a durable acknowledgement, not an I/O failure state.
            # Read the accepted sidecar before removing it from retries or
            # teaching its manifest facts to the discovery selector.
            for _ in self._verified_rows(item):
                pass
            with self.f.db:
                record_consumption(self.f.policy, self.queue.db, item)
            receipt = {"state": "review_pending", "reason": "no_qualified_evidence_in_this_review",
                       "review_sha256": review["result"]["sha256"], "review_policy_sha256": review["policy_sha256"],
                       "new_count": 0, "net_eed": "0"}
            self.queue.mark_review_pending(item["job"], receipt)
            return receipt
        version = fingerprint({"policy_sha256": review["policy_sha256"], "result_sha256": review["result"]["sha256"]})
        retained = self.state / "receipts" / version
        values = {"qualified_keys": 0, "b_overlap_keys": 0, "intrinsic_keys": 0, "intrinsic_eed": Decimal(0),
                  "intrinsic_rows": []}
        if retained.exists():
            # Reuse a durable receipt after an interrupted award, but still
            # verify its accepted source object has not changed in the meantime.
            for _ in self._records(item, values):
                pass
        directory = _directory(self.state / "receipts", version, self._records(item, values),
            self.binding, self.rule_version, self.model,
            (review.get("reviewed_snapshot") or {}).get("sha256", self._meta("published_sha256")))
        # The existing staging pass has now verified the complete sidecar.
        # Do not commit evidence-bearing labels from a rejected or damaged
        # review, even though its parser completion remains a historical fact.
        with self.f.db:
            record_consumption(self.f.policy, self.queue.db, item)
        task = item["task"]
        witness = task.get("metadata_witness") or task.get("witness") or {}
        parent = self.f.policy.resolve("artifact:" + str(witness.get("resource_id", ""))) or self.f.policy.resolve(witness.get("parent"))
        node = "source-result:" + item["job"]
        with self.f.db:
            self.f.policy.register(node, kind="artifact", family=task["origin_family"], url=task["source_url"],
                context="verified source consumption", operator="source-local-review-v1", parent=parent, state="reviewed")
        # Scope names exactly the adjudicated subset; unresolved records stay in
        # the sidecar and are not relabeled as zero-yield complete sources.
        scope = "adjudicated:" + review["input"]["sha256"] + ":" + version
        shadow = None
        if self.columnar_shadow and self.assets.get("baseline"):
            shadow = self._shadow(item, version, review, scope)
        with self.f.db:
            saved = self.f.db.execute("""SELECT b.id,b.requests,b.bytes,b.wall_millis,e.body
                FROM discovery_batches b LEFT JOIN discovery_batch_cost_evidence e ON e.batch_id=b.id
                WHERE b.node_id=? AND b.scope_id=? AND b.prior=0""", (node, scope)).fetchone()
            if saved:
                # An upgrade may resume between old award and queue ACK.
                # Preserve that historical receipt exactly; don't rewrite its
                # input-byte/parse timing fields into new network accounting.
                cost = {name: saved[name] for name in ("requests", "bytes", "wall_millis")}
                cost_receipts = json.loads(saved["body"]) if saved["body"] else None
            else:
                cost, cost_receipts = snapshot_cost(self.f.policy, node, node + ":" + scope)
        first_outcome = self.f.db.execute("SELECT 1 FROM discovery_batches WHERE node_id=? AND prior=0 LIMIT 1", (node,)).fetchone() is None
        receipt = self.f.policy.import_settlement(directory, self.model, node_id=node, scope_id=scope,
            complete=True, cost=cost, metric_node=item["worker"],
            cost_evidence=cost_receipts, prepare_columnar=self._prepare_columnar if self.columnar_exact and not saved else None,
            metric_context={"job": item["job"], "source_id": task["source_id"], "review_sha256": review["result"]["sha256"]},
            learn_zero=first_outcome and not item["manifest"]["stats"]["rejected"] and not any(
                review["stats"].get(key, 0) for key in ("pending_keys", "undated_records", "excluded_records")))
        from .discovery_feedback import record_batch_value
        with self.f.db:
            if not self.f.db.in_transaction:
                self.f.db.execute("BEGIN IMMEDIATE")
            record_batch_value(self.f.policy, receipt["batch_id"], node_id=node,
                qualified_keys=values["qualified_keys"], b_overlap_keys=values["b_overlap_keys"],
                intrinsic_keys=values["intrinsic_keys"], intrinsic_eed=values["intrinsic_eed"],
                marginal_keys=receipt["new_count"], marginal_eed=receipt["net_eed"],
                intrinsic_rows=values["intrinsic_rows"], scope_key="source:" + review["input"]["sha256"],
                weights_map=weights(self.model))
            from . import pipeline_metrics
            pipeline_metrics.record_batch(self.f.db, "settlement-value:" + receipt["batch_id"], stage="settle",
                node=pipeline_metrics.dimension(item["worker"]),
                family=pipeline_metrics.dimension(task["origin_family"]),
                counters={"qualified_host_years": values["qualified_keys"],
                          "b_overlap_host_years": values["b_overlap_keys"],
                          "intrinsic_host_years": values["intrinsic_keys"],
                          "intrinsic_eed": values["intrinsic_eed"],
                          "a_overlap_host_years": values["intrinsic_keys"] - receipt["new_count"],
                          "a_overlap_eed": values["intrinsic_eed"] - Decimal(receipt["net_eed"])},
                context={"batch_id": receipt["batch_id"], "scope_id": scope})
        receipt = {"state": "settled", "review_sha256": review["result"]["sha256"],
                   "review_policy_sha256": review["policy_sha256"], **receipt}
        if shadow is not None:
            receipt["columnar_shadow"] = {key: shadow[key] for key in
                                          ("match", "exact_new", "columnar_new", "exact_eed", "columnar_eed")}
        self.queue.mark_review_settled(item["job"], receipt)
        return receipt

    def consume_capture_review(self, capture_state, decision):
        """Settle an explicit operator review of one retained capture candidate."""
        from .discovery_feedback import record_consumption, record_probe_consumption, record_cost, snapshot_cost
        from .source_capture_evidence import _open_readonly, _verified_index_candidate
        from . import source_probe_leads
        from .store import Store

        if (decision.get("validation_status") != "verified_web_year"
                or decision.get("authority") != self.binding["id"]
                or decision.get("rule_version") != self.rule_version
                or not all(isinstance(decision.get(key), str) and decision[key].strip()
                           for key in ("reviewer", "reason", "candidate_sha256"))
                or type(decision.get("year")) is not int or decision["year"] not in YEARS):
            raise ValueError("bound explicit capture review required")
        pointer = json.loads(Path(self.assets["reviewed_pointer"]).read_bytes())
        if pointer.get("authority") != self.binding["id"] or pointer.get("sha256") != self._meta("published_sha256"):
            raise ValueError("current reviewed pointer changed outside the coordinator")
        if not self.review.unchanged():
            raise ValueError("configured review policy assets changed; reload the coordinator")
        capture_state = Path(capture_state)
        with closing(_open_readonly(capture_state / "capture-evidence.sqlite")) as db:
            target = db.execute("""SELECT evidence FROM targets WHERE year=? AND host=?
                AND state IN ('index_ready_for_review','review_claimed','review_retry',
                              'index_manual_review','settled')""",
                                (decision["year"], decision["hostname"])).fetchone()
            if not target or hashlib.sha256(target[0].encode()).hexdigest() != decision["candidate_sha256"]:
                raise ValueError("review does not bind the retained capture candidate")
            saved = self.f.db.execute(
                "SELECT decision,receipt FROM source_capture_adjudications WHERE candidate_sha=?",
                (decision["candidate_sha256"],)).fetchone()
            if saved:
                if json.loads(saved["decision"]) != decision:
                    raise ValueError("reviewed capture decision cannot change")
                return {**json.loads(saved["receipt"]), "idempotent": True}
            evidence = json.loads(target[0])
            locator = evidence["record_locator"]
            # An aggregated probe stores its attempt under the probed year; a
            # local-index match for a sibling year binds the same receipt.
            attempt = db.execute("SELECT * FROM attempts WHERE id=? AND host=?",
                                 (locator["attempt"], decision["hostname"])).fetchone()
        if (evidence["authority"] != self.binding["id"] or evidence["hostname"] != decision["hostname"]
                or evidence["year"] != decision["year"] or not attempt
                or attempt["state"] not in ("potential_witness", "unresolved_no_match")
                or attempt["provider"] != evidence["provider"] or attempt["url"] != evidence["query_url"]
                or not _verified_index_candidate(evidence, Store(str(capture_state / "store")))):
            raise ValueError("capture evidence requires index verification before settlement")
        receipt = json.loads(attempt["receipt"])
        if (receipt.get("requests") != 1 or receipt.get("http_status") != 200
                or receipt.get("response_ref") != evidence["source_ref"]
                or evidence["index_record"] not in receipt.get("potential_witnesses", [])):
            raise ValueError("capture request receipt does not bind the exact index record")
        def accepted_source(origin):
            if origin.get("kind") == source_probe_leads.ORIGIN_KIND:
                return source_probe_leads.accepted_origin(self.queue.db, origin,
                                                          decision["hostname"], decision["year"])
            job = self.queue.db.execute("SELECT task,manifest,state FROM source_jobs WHERE id=?",
                                        (origin["job"],)).fetchone()
            if not job or job["state"] != "parsed" or not job["manifest"]:
                raise ValueError("capture evidence has no accepted source parser job")
            task, manifest = json.loads(job["task"]), json.loads(job["manifest"])
            if (manifest["result"]["sha256"] != origin["parser_sha256"]
                    or task["source_url"] != origin["source_url"]):
                raise ValueError("capture evidence changes its accepted source origin")
            return {"job": origin["job"], "task": task, "manifest": manifest}

        def record_source(source):
            importer = record_probe_consumption if "inspection" in source else record_consumption
            return importer(self.f.policy, self.queue.db, source)

        origin = evidence["discovery_origin"]
        source = accepted_source(origin)
        task = source["task"]
        capture_id = fingerprint({
            "provider": evidence["provider"], "original_url": evidence["original_url"],
            "timestamp": evidence["timestamp"], "archive_digest": evidence["index_record"]["digest"]})
        scope = "reviewed-capture-index:" + capture_id
        result = {key: decision[key] for key in (
            "hostname", "year", "authority", "rule_version", "validation_status", "reviewer", "reason")}
        result.update(evidence_id=capture_id, evidence_type="original_archive_record",
                      original_url=evidence["original_url"], date_semantics="archive_capture_timestamp",
                      source_ref=evidence["source_ref"], source_sha256=evidence["source_sha256"],
                      record_locator=locator, discovery_origin=origin)
        name = fingerprint({"scope": scope, "job": origin["job"]})
        path = self.state / "receipts" / name
        if path.exists():
            saved = list(jsonl(path / "reviewed_decisions.jsonl"))
            if saved != [(1, result)]:
                raise ValueError("reviewed capture decision cannot change")
        if self._baseline().contains(result["year"], result["hostname"]):
            raise ValueError("capture candidate is already in the frozen baseline")
        directory = _directory(path.parent, path.name, [result], self.binding, self.rule_version,
                               self.model, self._meta("published_sha256"))
        with self.f.db:
            parent = record_source(source)
            node = "source-capture:" + name
            self.f.policy.register(node, kind="artifact", family=task["origin_family"],
                url=task["source_url"], operator="source-capture-index-review-v1",
                parent=parent, state="reviewed", context="explicit capture index review")
            physical_attempt = fingerprint({"authority": self.binding["id"], "attempt": locator["attempt"],
                "started": attempt["started"], "provider": attempt["provider"], "url": attempt["url"],
                "response_ref": receipt["response_ref"]})
            cost_event = "source-capture-http-attempt:" + physical_attempt
            cost_measurement = {"stage": "archive-index-lookup", "requests": receipt["requests"],
                "received_bytes": evidence["source_ref"]["bytes"],
                "provenance": {"physical_attempt_id": physical_attempt,
                               "query_url": evidence["query_url"], "attempt": locator["attempt"]}}
            record_cost(self.f.policy, cost_event, node, **cost_measurement)
            cost, costs = snapshot_cost(self.f.policy, node, node + ":" + scope)
        receipt = self.f.policy.import_settlement(directory, self.model, node_id=node, scope_id=scope,
            complete=True, cost=cost, cost_evidence=costs, learn_zero=False,
            metric_context={"job": origin["job"], "source_id": task["source_id"]})
        from .discovery_feedback import record_batch_value, record_outcome
        wmap = weights(self.model)
        weight = wmap.get(result["hostname"].rsplit(".", 1)[-1], Decimal(0))
        from .source_capture_evidence import capture_origins
        with closing(_open_readonly(capture_state / "capture-evidence.sqlite")) as cdb, self.f.db:
            if not self.f.db.in_transaction:
                self.f.db.execute("BEGIN IMMEDIATE")
            record_batch_value(self.f.policy, receipt["batch_id"], node_id=node,
                qualified_keys=1, b_overlap_keys=0, intrinsic_keys=1, intrinsic_eed=weight,
                marginal_keys=receipt["new_count"], marginal_eed=receipt["net_eed"],
                intrinsic_rows=[(result["hostname"], result["year"])],
                scope_key="source-capture:" + capture_id, weights_map=wmap)
            # The award stays unique; every other discovery origin that named
            # this host-year receives its own training credit for the bridge.
            credited_jobs = {origin["job"]}
            for (raw,) in capture_origins(cdb, decision["year"], decision["hostname"]):
                other = json.loads(raw)
                other_job = other.get("job")
                if not other_job or other_job in credited_jobs:
                    continue
                try:
                    other_source = accepted_source(other)
                except (KeyError, ValueError):
                    continue
                credited_jobs.add(other_job)
                other_node = record_source(other_source)
                record_cost(self.f.policy, cost_event, other_node, **cost_measurement)
                record_outcome(self.f.policy, "capture-credit:" + capture_id + ":" + other_job, other_node,
                    facts={"evidence_bearing": True}, scope="reviewed-capture-index:" + capture_id,
                    provenance={"capture_evidence_id": capture_id, "origin": other,
                                "credit_kind": "bridge_capture_attribution"})
            self.f.db.execute("INSERT INTO source_capture_adjudications VALUES(?,?,?)",
                (decision["candidate_sha256"], canonical(decision).decode(), canonical(receipt).decode()))
        return receipt

    def _auto_capture_decision(self, evidence, reviewer):
        """Deterministic eligibility for one verified index candidate, or None."""
        from .evidence_profiles import CAPTURE_AUTO_PROFILE, capture_predicates
        try:
            if (evidence.get("review_evidence_type") != "original_archive_record"
                    or evidence.get("date_semantics") != "archive_capture_timestamp"
                    or evidence.get("authority") != self.binding["id"]
                    or type(evidence.get("year")) is not int or evidence["year"] not in YEARS
                    or capture_predicates(evidence, profile=CAPTURE_AUTO_PROFILE)["status"] != "satisfied"):
                return None
        except (ValueError, KeyError, TypeError, AttributeError):
            return None
        return {"hostname": evidence["hostname"], "year": evidence["year"],
                "authority": self.binding["id"], "rule_version": self.rule_version,
                "evidence_profile": CAPTURE_AUTO_PROFILE,
                "validation_status": "verified_web_year", "reviewer": reviewer,
                "reason": "deterministic capture-index eligibility: verified digest, 200 text/html, "
                          "archive capture timestamp bound to the exact target host-year"}

    def tick_capture_reviews(self, capture_state, *, limit=32, reviewer="capture-index-auto-v1"):
        """Auto-review verified index candidates into the authoritative ledger.

        Only digest-verified, 200/text-html archive captures with native capture
        timestamp semantics qualify; replay and migration cases
        stay on the explicit operator path.  Replays are idempotent receipts.
        """
        from .sqlite_runtime import connect, initialize_schema
        if type(limit) is not int or limit < 1:
            raise ValueError("capture review limit must be positive")
        capture_state = Path(capture_state)
        receipts, errors, skipped = [], [], 0
        db_path = capture_state / "capture-evidence.sqlite"
        if not db_path.is_file():
            return {"schema": "capture-auto-review-v1", "reviewed": 0,
                    "skipped_not_deterministic": 0, "receipts": [], "errors": []}
        with closing(connect(db_path)) as db:
            initialize_schema(db, "capture-reviews", """CREATE TABLE IF NOT EXISTS capture_reviews(
                year INTEGER NOT NULL,host TEXT NOT NULL,candidate_sha TEXT NOT NULL,
                decision TEXT,receipt TEXT,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,
                PRIMARY KEY(year,host));
            """)
            with db:
                db.execute("BEGIN IMMEDIATE")
                # Coordinator ownership is exclusive, so interrupted claims can resume immediately.
                rows = db.execute("""SELECT year,host,evidence FROM targets WHERE
                    state IN ('index_ready_for_review','review_claimed')
                    OR (state='review_retry' AND due<=?)
                    ORDER BY CASE state WHEN 'review_claimed' THEN 0 ELSE 1 END,
                        due,year,host LIMIT ?""", (time.time(), limit)).fetchall()
                from .source_dispatch import admit
                claims = []
                for year, hostname, raw in rows:
                    candidate_sha = hashlib.sha256((raw or "").encode()).hexdigest()
                    if not admit(self.source_db, "recover_and_corroborate", "review:" + candidate_sha):
                        break
                    db.execute("""INSERT INTO capture_reviews(year,host,candidate_sha)
                        VALUES(?,?,?) ON CONFLICT(year,host) DO UPDATE SET
                        candidate_sha=excluded.candidate_sha,decision=NULL,receipt=NULL,attempts=0,last_error=NULL
                        WHERE capture_reviews.candidate_sha<>excluded.candidate_sha""", (year, hostname, candidate_sha))
                    db.execute("UPDATE targets SET state='review_claimed' WHERE year=? AND host=?", (year, hostname))
                    claims.append((year, hostname, raw, candidate_sha))
            for year, hostname, raw, candidate_sha in claims:
                state, error, receipt, due = "index_manual_review", None, None, 0
                try:
                    saved = self.f.db.execute(
                        "SELECT receipt FROM source_capture_adjudications WHERE candidate_sha=?",
                        (candidate_sha,)).fetchone()
                    if saved:
                        receipt = json.loads(saved[0])
                    else:
                        prior_decision = db.execute(
                            "SELECT decision FROM capture_reviews WHERE year=? AND host=?", (year, hostname)
                        ).fetchone()[0]
                        decision = (json.loads(prior_decision) if prior_decision else
                                    self._auto_capture_decision(json.loads(raw or "{}"), reviewer))
                        if decision is not None:
                            if not prior_decision:
                                decision["candidate_sha256"] = candidate_sha
                                with db:
                                    db.execute("UPDATE capture_reviews SET decision=? WHERE year=? AND host=?",
                                               (canonical(decision).decode(), year, hostname))
                            receipt = self.consume_capture_review(capture_state, decision)
                    if receipt is None:
                        skipped += 1
                    else:
                        state = "settled"
                        receipts.append(receipt)
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    state, error = "review_retry", str(exc)
                    attempts = db.execute("SELECT attempts FROM capture_reviews WHERE year=? AND host=?",
                                          (year, hostname)).fetchone()[0]
                    due = time.time() + min(3600, 60 * 2 ** min(attempts, 6))
                    errors.append({"year": year, "hostname": hostname, "error": error})
                with db:
                    db.execute("""UPDATE capture_reviews SET receipt=?,last_error=?,attempts=attempts+?
                        WHERE year=? AND host=? AND candidate_sha=?""",
                        (canonical(receipt).decode() if receipt is not None else None, error,
                         int(error is not None), year, hostname, candidate_sha))
                    db.execute("UPDATE targets SET state=?,due=? WHERE year=? AND host=?",
                               (state, due, year, hostname))
        return {"schema": "capture-auto-review-v1", "reviewed": len(receipts),
                "skipped_not_deterministic": skipped, "receipts": receipts, "errors": errors}

    def _prepare_columnar(self, staged):
        from .columnar_settlement import prepare_exact_candidates

        if not self.assets.get("baseline"):
            raise ValueError("exact columnar settlement requires the audited local baseline")
        baseline = (self.root / self.assets["baseline"]).resolve()
        if baseline.name != self.binding["baseline_id"]:
            raise ValueError("baseline name mismatch")
        cache = (self.root / self.assets.get("baseline_index",
                 str((self.root / self.config["state"]).resolve() / "baseline-index"))).resolve()
        with self.f.export_snapshot():
            return prepare_exact_candidates(staged, baseline_dir=baseline, annual=self.annual,
                                            cache=cache, reviewed_db=self.f.db)

    def _shadow(self, item, version, review, scope):
        """Materialize a columnar micro-batch and compare it with the exact path.

        Shadow mode never changes the authoritative award; a disagreement is
        retained as an explicit report for investigation before any adoption.
        """
        from .columnar_settlement import shadow_difference, write_batch
        batch_dir = self.state / "batches" / version
        if not batch_dir.exists():
            write_batch(batch_dir, self._records(item), authority=self.binding["id"],
                        rule_version=self.rule_version, review_policy_sha256=review["policy_sha256"],
                        scope_id=scope)
        baseline = (self.root / self.assets["baseline"]).resolve()
        cache = (self.root / self.assets.get("baseline_index",
                 str((self.root / self.config["state"]).resolve() / "baseline-index"))).resolve()
        with self.f.export_snapshot():
            report = shadow_difference(batch_dir, baseline_dir=baseline, annual=self.annual, cache=cache,
                                        reviewed_db=self.f.db, model=self.model)
        _atomic(self.state / "shadow" / (version + ".json"), report)
        return report

    def _recover_publication(self):
        pending = self._meta("pending_publication")
        if pending is None:
            return None
        pointer = Path(self.assets["reviewed_pointer"])
        destination = pointer.parent / pending["pointer"]["ledger"]
        if sha(destination) != pending["pointer"]["sha256"]:
            raise ValueError("pending reviewed publication changed")
        delta = None
        with collector_lock(pointer, wait=True):
            current = json.loads(pointer.read_bytes())
            if (current.get("authority") != self.binding["id"]
                    or current.get("sha256") not in (pending["old_sha256"], pending["pointer"]["sha256"])):
                raise ValueError("external reviewed pointer changed during publication")
            if "delta_batches" in pending:
                delta = self._publish_delta(pending["pointer"]["revision"], pending["delta_batches"],
                                            pending.get("base_pointer", current), pending["pointer"])
                pending["pointer"]["delta_sha256"] = delta["sha256"]
            if current != pending["pointer"]:
                _atomic(pointer, pending["pointer"])
            with self.f.db:
                self._meta("published_revision", pending["pointer"]["revision"])
                self._meta("published_sha256", pending["pointer"]["sha256"])
                self._meta("published_at", time.time())
                self.f.db.execute("DELETE FROM discovery_policy_meta WHERE key='source_settlement:pending_publication'")
        return {**pending["pointer"], "delta": delta}

    def _publication_rows(self, *, revision=None):
        return _selected_records(self.f.db, revision)

    def _incumbent(self, key, revision=None):
        db = self.f.db
        event = db.execute("""SELECT batch_id,evidence_id FROM discovery_evidence_events
            WHERE hostname=? AND year=? AND (? IS NULL OR revision<=?) ORDER BY revision DESC LIMIT 1""",
            (*key, revision, revision)).fetchone()
        if event:
            row = db.execute("""SELECT batch_id,evidence_id,record FROM discovery_reviewed_records
                WHERE hostname=? AND year=? AND batch_id=? AND evidence_id=?""", (*key, *event)).fetchone()
        else:
            row = db.execute("""SELECT r.batch_id,r.evidence_id,r.record FROM discovery_seen s
                JOIN discovery_reviewed_records r ON r.batch_id=s.first_batch
                AND r.hostname=s.hostname AND r.year=s.year WHERE s.hostname=? AND s.year=?
                ORDER BY r.record LIMIT 1""", key).fetchone()
        if not row:
            raise ValueError("selected evidence missing from retained records")
        return row

    def _station_holds(self):
        """Only the recorded controller's fenced writer consumes its local station report."""
        root = Path.cwd() / "state/consumer"
        authority = root / "authority"
        if (self.data_kind != "recorded" or self.source_db != authority/"ledger.sqlite"
                or Path(self.assets["reviewed_pointer"]) != authority/"current-reviewed.json"
                or not (root/"WRITER").is_file() or (root/"WRITER").is_symlink()):
            return
        path = Path.cwd() / "private/cloud/search-factory/frozen-audit.json"
        if not path.is_file() or path.is_symlink():
            return
        def identity():
            return _station_stamp(path) + [self.review.policy_sha256]
        stamp = identity()
        old = self._meta("station_audit") or {}
        if old.get("stamp") == stamp:
            return
        frozen = authority/"frozen.json"
        pin = json.loads(frozen.read_bytes())
        if (json.loads((root/"WRITER").read_bytes()).get("freeze") != sha(frozen)
                or pin.get("authority") != self.binding or pin.get("data_kind") != self.data_kind
                or pin.get("rule_version") != self.rule_version or pin.get("policy_sha256") != self.review.policy_sha256):
            raise ValueError("station writer differs from frozen review authority")
        try:
            report = json.loads(path.read_bytes())
            if stamp != identity():
                return
            if report.get("program") is not None and report["program"] != stamp[-2]:
                raise ValueError("different station audit program")
            # Only evidence, authority and snapshot identity matter. A new
            # observation time must not trigger another replay of the same A.
            basis = fingerprint([report.get(k) for k in ("revision","ledger_sha256","policy_sha256",
                                                         "station_checked","count","quarantine","program","released")])
            if old.get("basis") == basis:
                status = dict(old, stamp=stamp)
            else:
                inserted = self.reconcile_reviewed(report)
                status = dict(stamp=stamp, basis=basis, revision=report["revision"], inserted=inserted,
                              program=report.get("program"))
        except (KeyError, TypeError, AttributeError, ValueError) as error:
            # An incomplete or foreign observation cannot mutate evidence or
            # stop independent settlements. A replaced report is retried.
            status = dict(stamp=stamp, rejected=type(error).__name__, reason=str(error)[:180])
        with self.f.db:
            self._meta("station_audit", status)

    def reconcile_reviewed(self, report):
        """Bind a frozen audit to its own immutable publication, even after pointer turnover."""
        db = self.f.db
        pointer = Path(self.assets["reviewed_pointer"])
        with collector_lock(pointer, wait=True), db:
            head = json.loads(pointer.read_bytes())
            revision = report.get("revision")
            if (self._meta("pending_publication") or self._meta("published_revision") != head["revision"]
                    or report.get("station_checked") is not True or type(revision) is not int
                    or revision > head["revision"] or head["sha256"] != self._meta("published_sha256")
                    or report.get("policy_sha256") != self.review.policy_sha256
                    or head["authority"] != self.binding["id"] or not isinstance(report.get("quarantine"), list)):
                raise ValueError("quarantine not bound to current ledger and review policy")
            history = db.execute("""SELECT sha256,host_years FROM source_reviewed_publications
                WHERE revision=?""", (revision,)).fetchone()
            if (not history or history[0] != report.get("ledger_sha256")
                    or report.get("count", history[1]) != history[1]
                    or revision == head["revision"] and history[0] != head["sha256"]):
                raise ValueError("quarantine publication mismatch")
            # Historical files may have been pruned. Rebuild the exact byte
            # stream once before binding legacy rows without record_sha256.
            check, count = hashlib.sha256(), 0
            for raw, _, _ in self._publication_rows(revision=revision):
                check.update(raw.encode())
                count += 1
            if check.hexdigest() != history[0] or count != history[1]:
                raise ValueError("quarantine snapshot cannot be reproduced")
            digest = fingerprint(json.loads(json.dumps(report, default=str)))
            releases = report.get("released", [])
            program = report.get("program")
            if (not isinstance(releases, list)
                    or program is not None and not re.fullmatch("[0-9a-f]{64}", str(program))
                    or releases and (not program or report.get("count") != count)):
                raise ValueError("incomplete quarantine review")
            # The last independent replay owns the current projection. A
            # delayed or partial audit cannot undo a later adjudication.
            previous = self._meta("evidence_audit") or {}
            at = report.get("at", 0)
            if type(at) not in (int, float) or at < 0 or at != at or at == float("inf"):
                raise ValueError("invalid quarantine observation time")
            if (revision, at) < (previous.get("revision", -1), previous.get("at", 0)):
                return 0
            if digest == previous.get("digest"):
                return 0
            if releases and not at:
                raise ValueError("undated quarantine release")
            if previous.get("program") and not program:
                raise ValueError("unversioned quarantine after verified program")
            db.execute("BEGIN IMMEDIATE")
            generation = db.execute("""SELECT coalesce(max(generation),0)+1
                                       FROM discovery_evidence_changes""").fetchone()[0]
            changes = set()
            checked = set()
            for index, item in enumerate(report["quarantine"] + releases):
                key = item["host"], item["year"]
                if key in checked:
                    raise ValueError("duplicate quarantine decision")
                checked.add(key)
                release = index >= len(report["quarantine"])
                reasons = [] if release else item.get("reasons")
                if (not isinstance(reasons, list) or (not release and not reasons) or not all(isinstance(r, str) and r.strip() for r in reasons)
                        or not db.execute("""SELECT 1 FROM discovery_seen s JOIN source_reviewed_publication_batches p
                        ON p.batch_id=s.first_batch WHERE s.hostname=? AND s.year=? AND p.revision<=?""",
                        (*key, revision)).fetchone()):
                    raise ValueError("invalid quarantine key or reasons")
                batch, evidence, raw = self._incumbent(key, revision)
                record_sha = hashlib.sha256(raw.encode()).hexdigest()
                if (item.get("record_sha256", record_sha) != record_sha or item.get("batch", batch) != batch
                        or str(item.get("evidence_id", evidence)) != evidence):
                    raise ValueError("quarantine decision changed")
                prior = db.execute("""SELECT reasons,report_sha256 FROM discovery_evidence_holds
                    WHERE hostname=? AND year=? AND record_sha256=?""", (*key, record_sha)).fetchone()
                encoded = canonical(sorted(set(reasons))).decode()
                if release:
                    if (item.get("batch") != batch or str(item.get("evidence_id")) != evidence
                            or item.get("record_sha256") != record_sha or not prior
                            or prior[1] != item.get("previous_report_sha256")
                            or _evidence_issue(json.loads(raw), self.review, self.binding["id"])):
                        raise ValueError("unverified quarantine release")
                    db.execute("""DELETE FROM discovery_evidence_holds
                            WHERE hostname=? AND year=? AND record_sha256=?""", (*key, record_sha))
                elif prior and prior[0] == encoded:
                    continue
                else:
                    db.execute("""INSERT OR REPLACE INTO discovery_evidence_holds VALUES(?,?,?,?,?,?,?,?)""",
                               (*key, record_sha, revision, batch, evidence, encoded, digest))
                db.execute("INSERT INTO discovery_evidence_changes VALUES(?,?,?,?,?,?,?)",
                           (generation, *key, record_sha, revision, encoded, digest))
                changes.add(key)
                if self._incumbent(key)[2] == raw:
                    db.execute("INSERT OR IGNORE INTO discovery_evidence_pending VALUES(?,?)", key)
            if changes:
                db.execute("INSERT OR REPLACE INTO discovery_policy_meta VALUES('evidence_generation',?)",
                           (str(generation),))
            self._meta("evidence_audit", dict(revision=revision, at=at, digest=digest, program=program))
        return len(changes)

    def _refresh_evidence(self):
        """Apply only qualified repairs. One revision for an atomic set of replacements."""
        db = self.f.db
        basis = [self.review.policy_sha256, (self._meta("evidence_audit") or {}).get("program"),
                 _review_build()]
        recheck = self._meta("indexed_evidence") != basis
        if not recheck and not db.execute("SELECT 1 FROM discovery_evidence_pending LIMIT 1").fetchone():
            return
        with db:
            db.execute("BEGIN IMMEDIATE")
            if recheck:
                db.execute("""INSERT OR IGNORE INTO discovery_evidence_pending
                    SELECT r.hostname,r.year FROM discovery_reviewed_records r
                    JOIN discovery_batch_keys k USING(batch_id,hostname,year)
                    GROUP BY r.hostname,r.year HAVING count(*)>1""")
                self._meta("indexed_evidence", basis)
            revision = self._revision() + 1
            changed = False
            verified = set()
            for key in db.execute("SELECT hostname,year FROM discovery_evidence_pending"):
                old_batch, old_id, raw = self._incumbent(key)
                rejected = {r[0]: json.loads(r[1]) for r in db.execute("""SELECT record_sha256,reasons
                    FROM discovery_evidence_holds WHERE hostname=? AND year=?""", key)}
                problems = rejected.get(hashlib.sha256(raw.encode()).hexdigest())
                why = ", ".join(problems) if problems else _evidence_issue(
                    json.loads(raw), self.review, self.binding["id"])
                if not why:
                    continue
                for batch, evidence, body, digest in db.execute("""SELECT r.batch_id,r.evidence_id,r.record,b.records_sha256
                    FROM discovery_reviewed_records r JOIN discovery_batch_keys k USING(batch_id,hostname,year)
                    JOIN discovery_batch_receipts b USING(batch_id) WHERE r.hostname=? AND r.year=?
                    ORDER BY r.batch_id,r.evidence_id""", key):
                    if body == raw or not digest or hashlib.sha256(body.encode()).hexdigest() in rejected:
                        continue
                    row = json.loads(body)
                    if _evidence_issue(row, self.review, self.binding["id"]):
                        continue
                    if (row["hostname"], row["year"]) != tuple(key) or str(row["evidence_id"]) != evidence:
                        raise ValueError("retained proof identity changed")
                    if batch not in verified:
                        actual = hashlib.sha256()
                        for (record,) in db.execute("""SELECT record FROM discovery_reviewed_records
                            WHERE batch_id=? ORDER BY hostname,year,evidence_id""", (batch,)):
                            actual.update(record.encode())
                        if actual.hexdigest() != digest:
                            raise ValueError("replacement receipt digest changed")
                        verified.add(batch)
                    db.execute("INSERT INTO discovery_evidence_events VALUES(?,?,?,?,?,?,?,?,?)",
                               (*key, revision, batch, evidence, old_batch, old_id, why, self.review.policy_sha256))
                    changed = True
                    break
            if changed:
                if not self.review.unchanged():
                    raise ValueError("review policy changed during evidence repair")
                db.execute("UPDATE discovery_policy_meta SET value=? WHERE key='reviewed_revision'", (str(revision),))
            db.execute("DELETE FROM discovery_evidence_pending")

    def _prune_publications(self, current):
        """Reclaim only generated, exactly reconstructible snapshots, never prior A."""
        if self.snapshot_retention is None:
            return
        rows = self.f.db.execute("SELECT * FROM source_reviewed_publications WHERE owned=1 ORDER BY revision DESC").fetchall()
        parent = Path(self.assets["reviewed_pointer"]).parent
        for row in rows[self.snapshot_retention:]:
            if row["sha256"] == current or row["ledger"] != "reviewed-" + row["sha256"] + ".jsonl":
                continue
            path = parent / row["ledger"]
            if path.exists():
                if sha(path) != row["sha256"]:
                    raise ValueError("generated historical snapshot changed; preserve it for inspection")
                try:
                    path.unlink()
                except PermissionError:
                    # A Windows reader may still hold the snapshot. Retry after
                    # a later publication; consumption must continue meanwhile.
                    continue
            with self.f.db:
                self.f.db.execute("UPDATE source_reviewed_publications SET owned=2 WHERE revision=?", (row["revision"],))
        _sync_directory(parent)

    def export_reviewed_snapshot(self, digest, output):
        """Rebuild an older generated A exactly from retained award receipts."""
        row = self.f.db.execute("SELECT * FROM source_reviewed_publications WHERE sha256=? ORDER BY revision LIMIT 1", (digest,)).fetchone()
        if row is None:
            raise ValueError("unknown generated reviewed snapshot")
        output = Path(output)
        if output.exists():
            raise FileExistsError("snapshot export destination already exists")
        output.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix=".reviewed-export-", dir=output.parent)
        result, count = hashlib.sha256(), 0
        try:
            with os.fdopen(fd, "wb") as out:
                records = self._publication_rows(revision=row["revision"])
                try:
                    for record in records:
                        raw = record[0].encode("utf-8")
                        out.write(raw); result.update(raw); count += 1
                finally:
                    records.close()
                out.flush(); os.fsync(out.fileno())
            if result.hexdigest() != digest or count != row["host_years"]:
                raise ValueError("retained receipts cannot reproduce the requested snapshot")
            from .store import publish_new_file
            publish_new_file(Path(name), output)
            _sync_directory(output.parent)
            return {"sha256": digest, "host_years": count, "path": str(output)}
        finally:
            Path(name).unlink(missing_ok=True)

    def publish_reviewed(self, *, force=True):
        """Coalesce publications; the shared SQLite award ledger stays current."""
        if recovered := self._recover_publication():
            return recovered
        self._station_holds()
        self._refresh_evidence()
        if self._meta("published_revision") == self._revision():
            return None
        if not force and time.time() - (self._meta("published_at") or 0) < self.publication_seconds:
            return None
        pointer = Path(self.assets["reviewed_pointer"])
        with collector_lock(pointer, wait=True):
            pointer_data = json.loads(pointer.read_bytes())
            if pointer_data.get("authority") != self.binding["id"]:
                raise ValueError("reviewed pointer authority changed")
            current = pointer.parent / pointer_data["ledger"]
            if sha(current) != pointer_data["sha256"]:
                raise ValueError("reviewed pointer digest changed")
            # A manual external award cannot be lost by replacing its pointer.
            # The bound immutable snapshot was checked at import; do not issue
            # another membership query per historical key on every publication.
            if pointer_data["sha256"] != self._meta("published_sha256"):
                raise ValueError("reviewed pointer changed outside the coordinator; reconcile before publication")
            from .a_sync import update_membership_digest
            fd, name = tempfile.mkstemp(prefix=".reviewed-", dir=pointer.parent)
            digest, membership_digest, count = hashlib.sha256(), hashlib.sha256(), 0
            try:
                self.f.db.execute("SAVEPOINT publish_reviewed")
                try:
                    revision = self._revision()
                    new_batches = [row[0] for row in self.f.db.execute("""SELECT DISTINCT s.first_batch FROM discovery_seen s
                        WHERE NOT EXISTS(SELECT 1 FROM source_reviewed_publication_batches p WHERE p.batch_id=s.first_batch)""")]
                    with os.fdopen(fd, "wb") as out:
                        rows = self._publication_rows()
                        try:
                            for row in rows:
                                # These are already canonical immutable receipt
                                # bytes. Do not decode/encode every historical
                                # decision for each publication.
                                raw = row[0].encode("utf-8")
                                out.write(raw); digest.update(raw); count += 1
                                update_membership_digest(membership_digest, row[1], row[2])
                        finally:
                            rows.close()
                        out.flush(); os.fsync(out.fileno())
                    if count != self.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0]:
                        raise ValueError("global reviewed keys lack retained evidence")
                finally:
                    self.f.db.execute("RELEASE publish_reviewed")
                value = digest.hexdigest()
                destination = pointer.parent / ("reviewed-" + value + ".jsonl")
                created_here = not destination.exists()
                if destination.exists():
                    if sha(destination) != value:
                        raise ValueError("immutable reviewed snapshot differs")
                    Path(name).unlink()
                else:
                    os.replace(name, destination)
                _sync_directory(pointer.parent)
                next_pointer = {"authority": self.binding["id"], "ledger": destination.name, "sha256": value,
                                "revision": revision, "host_years": count, "membership_sha256": membership_digest.hexdigest()}
                # Persist the exact publication intent before changing the
                # pointer. A crash on either side of rename is replayable.
                with self.f.db:
                    self.f.db.executemany("INSERT OR IGNORE INTO source_reviewed_publication_batches VALUES(?,?)",
                                          ((batch, revision) for batch in new_batches))
                    self.f.db.execute("INSERT OR IGNORE INTO source_reviewed_publications VALUES(?,?,?,?,?,?)",
                                      (revision, value, destination.name, count, int(created_here), time.time()))
                    self._meta("pending_publication", {"old_sha256": pointer_data["sha256"], "pointer": next_pointer,
                                                       "delta_batches": new_batches, "base_pointer": pointer_data})
                delta = self._publish_delta(revision, new_batches, pointer_data, next_pointer)
                next_pointer["delta_sha256"] = delta["sha256"]
                _atomic(pointer, next_pointer)
                with self.f.db:
                    self._meta("published_revision", revision)
                    self._meta("published_sha256", value)
                    self._meta("published_at", time.time())
                    self.f.db.execute("DELETE FROM discovery_policy_meta WHERE key='source_settlement:pending_publication'")
                self._prune_publications(value)
                return {"revision": revision, "sha256": value, "host_years": count, "delta": delta}
            finally:
                Path(name).unlink(missing_ok=True)

    def _publish_delta(self, revision, new_batches, base, pointer):
        """Additions since the previous published snapshot; full snapshots remain checkpoints.

        Retractions stay empty until a correction mechanism retracts keys; the
        field is part of the contract so nodes can apply future corrections
        without a schema change.  Prior keys are already in the base snapshot.
        """
        parent = Path(self.assets["reviewed_pointer"]).parent
        additions = []
        for start in range(0, len(new_batches), 400):
            chunk = new_batches[start:start + 400]
            rows = self.f.db.execute("""SELECT s.hostname,s.year FROM discovery_seen s
                JOIN discovery_batches b ON b.id=s.first_batch AND b.prior=0
                WHERE s.first_batch IN (""" + ",".join("?" for _ in chunk) + ") ORDER BY s.hostname,s.year", chunk)
            additions.extend({"hostname": h, "year": year} for h, year in rows)
        additions.sort(key=lambda entry: (entry["hostname"], entry["year"]))
        body = {"schema": "reviewed-a-delta-v1", "authority": self.binding["id"], "revision": revision,
                "base_sha256": base["sha256"], "result_sha256": pointer["sha256"],
                "base_revision": base.get("revision", -1), "base_delta_sha256": base.get("delta_sha256"),
                "additions": additions, "retractions": []}
        from .a_sync import delta_name
        body_digest = hashlib.sha256(canonical(body)).hexdigest()
        path = parent / delta_name(revision, body_digest)
        if path.exists():
            if path.read_bytes() != canonical(body):
                raise ValueError("immutable reviewed delta differs")
        else:
            _atomic(path, body)
        return {"revision": revision, "path": path.name, "additions": len(additions), "sha256": sha(path)}

    def tick(self, *, limit=128, progress=None, force_publication=True):
        receipts, errors = [], []
        for item in self.queue.pending_reviews(limit=limit):
            if progress:
                progress(state="settling_sources", ready=True, work_active=True, job=item["job"])
            try:
                receipts.append(self.consume(item))
            except (OSError, ValueError, KeyError, TypeError) as exc:
                self.queue.retry_review(item["job"], str(exc),
                    review_sha256=item["review_manifest"]["result"]["sha256"],
                    review_policy_sha256=item["review_manifest"]["policy_sha256"])
                errors.append({"job": item["job"], "error": str(exc)})
        if progress and self._meta("published_revision") != self._revision():
            progress(state="publishing_reviewed", ready=True, work_active=True, job=None)
        published = self.publish_reviewed(force=force_publication)
        from .source_queue_stats import readiness_summary
        return {"schema": "source-settlement-tick-v1", "receipts": receipts, "errors": errors,
                "published_reviewed": published, "ready": not errors,
                **readiness_summary(self.queue.db),
                "work_active": bool(receipts), "last_progress_at": time.time() if receipts else None}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--source-db", type=Path)
    parser.add_argument("--queue-state", type=Path)
    parser.add_argument("--idle-seconds", type=float, default=1)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--export-snapshot", help="SHA-256 of a generated historical A to reconstruct")
    parser.add_argument("--snapshot-out", type=Path)
    parser.add_argument("--capture-review", type=Path, help="Explicit review of one retained archive index candidate")
    parser.add_argument("--capture-state", type=Path, help="Local retained CaptureEvidence state for --capture-review")
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--heartbeat", type=Path)
    args = parser.parse_args(argv)
    if args.idle_seconds <= 0:
        raise ValueError("idle seconds must be positive")
    if bool(args.export_snapshot) != bool(args.snapshot_out):
        raise ValueError("--export-snapshot and --snapshot-out must be supplied together")
    if args.capture_review and not args.capture_state or args.capture_review and args.export_snapshot:
        raise ValueError("--capture-review requires --capture-state and cannot export a snapshot")
    config, root = _configuration(args.config)
    source_db, queue_state = _ledger_paths(config, root, args.source_db, args.queue_state)
    continuous = not (args.once or args.export_snapshot or args.capture_review)
    from . import ledger_write_watch
    with ExitStack() as stack:
        heartbeat = stack.enter_context(closing(_Heartbeat(args.heartbeat)))
        stack.enter_context(ledger_write_watch.observe(args.heartbeat, "source-settlement",
                                                       source_db, queue_state / "queue.sqlite3"))
        runner = _retry_sqlite_busy(lambda: Coordinator(args.config, source_db=args.source_db,
                                                        queue_state=args.queue_state),
            heartbeat=heartbeat, stop_file=args.stop_file, enabled=continuous, phase="initializing")
        if runner is _STOPPED:
            return
        stack.enter_context(closing(runner))
        if args.export_snapshot:
            print(canonical(runner.export_reviewed_snapshot(args.export_snapshot, args.snapshot_out)).decode(), end="")
            return
        if args.capture_review:
            result = runner.consume_capture_review(args.capture_state, json.loads(args.capture_review.read_bytes()))
            runner.publish_reviewed()
            print(canonical(result).decode(), end="")
            return
        capture_state = Path(args.capture_state).resolve() if args.capture_state else runner.capture_state

        def tick():
            report = runner.tick(progress=heartbeat.update, force_publication=args.once)
            capture_report = None
            if capture_state is not None and runner.auto_capture_reviewer:
                capture_report = runner.tick_capture_reviews(capture_state, limit=runner.auto_capture_limit,
                                                             reviewer=runner.auto_capture_reviewer)
                if capture_report["receipts"]:
                    report["published_reviewed"] = runner.publish_reviewed() or report["published_reviewed"]
                    report["last_progress_at"] = time.time()
            return report, capture_report

        last_progress = None
        while not (args.stop_file and args.stop_file.exists()):
            result = _retry_sqlite_busy(tick, heartbeat=heartbeat, stop_file=args.stop_file,
                                       runner=runner, enabled=continuous)
            if result is _STOPPED:
                return
            report, capture_report = result
            last_progress = report["last_progress_at"] or last_progress
            pending_readiness = report["review_readiness_by_state"].get("review_pending", {}).get("tasks", 0)
            heartbeat.update(state="degraded" if report["errors"] or (capture_report and capture_report["errors"])
                    else "waiting_for_review_readiness" if pending_readiness else "waiting_for_reviews",
                ready=report["ready"] and not (capture_report and capture_report["errors"]),
                work_active=False, job=None, last_progress_at=last_progress,
                errors=report["errors"], published_reviewed=report["published_reviewed"],
                capture_auto_review=capture_report,
                **{key: report[key] for key in ("review_readiness_by_state", "review_waiting_policy_sources",
                                               "review_pending_without_core_year_keys_sources", "parser_observation_profile")})
            if args.once:
                print(canonical({**report, "capture_auto_review": capture_report}).decode(), end="")
                break
            if not report["receipts"] and not (capture_report and capture_report["receipts"]):
                _wait_for_stop(args.stop_file, args.idle_seconds)
        # Try to drain the committed revision. If stopping while another writer
        # is busy, leave the durable revision/intent for the next service start.
        _retry_sqlite_busy(runner.publish_reviewed, heartbeat=heartbeat, stop_file=args.stop_file,
                           runner=runner, enabled=continuous, phase="draining")


if __name__ == "__main__":
    main()
