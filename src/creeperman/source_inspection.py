"""Budgeted original inspection within ordinary source jobs and leases.

The task stays immutable. This small side ledger owns cumulative acquisition
cost, version binding, continuation and terminal receipts; it awards no years.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import OrderedDict
from functools import lru_cache
from importlib import resources
from urllib.parse import urljoin

from .core import canonical, url_host
from .source_precheck import locator_key
from .sqlite_runtime import initialize_schema

_LEGACY_STOP_REASON = "OSError: source worker stop requested"
_STOP_RECOVERY = "inspection-legacy-stop-recovery-v1"
_CONTINUATION_RECOVERY = "inspection-continuation-recovery-v1"
CONTINUATION_MISMATCH = "pending inspection request differs from its continuation"

POLICY = {"revision": "source-content-inspection-v1", "step_bytes": 8 * 1024 * 1024,
          "max_bytes": 128 * 1024 * 1024, "max_requests": 2048, "max_concurrency": 1}
_CLAIM_HINT_TTL_SECONDS = 30
_CLAIM_HINT_CAPACITY = 8192
CLAIM_VERSION_DDL = """
CREATE TABLE IF NOT EXISTS source_claim_task_changes(job TEXT PRIMARY KEY,version INTEGER NOT NULL) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS source_claim_task_updated AFTER UPDATE OF task ON source_jobs
WHEN old.task IS NOT new.task BEGIN
    INSERT INTO source_claim_task_changes VALUES(new.id,1) ON CONFLICT(job) DO UPDATE SET version=version+1;
END;
CREATE TRIGGER IF NOT EXISTS source_claim_task_deleted AFTER DELETE ON source_jobs BEGIN
    INSERT INTO source_claim_task_changes VALUES(old.id,1) ON CONFLICT(job) DO UPDATE SET version=version+1;
END;
CREATE INDEX IF NOT EXISTS source_inspections_claim_stamp ON source_inspections(job,state,updated);
"""
DDL = """
CREATE TABLE IF NOT EXISTS source_inspections(
 job TEXT PRIMARY KEY,state TEXT NOT NULL,policy_revision TEXT NOT NULL,
 prior_sha TEXT NOT NULL,custodian TEXT,budget_bytes INTEGER NOT NULL,
 bytes_read INTEGER NOT NULL DEFAULT 0,requests INTEGER NOT NULL DEFAULT 0,
 uncertain_bytes INTEGER NOT NULL DEFAULT 0,
 version TEXT,cursor TEXT,receipt TEXT,cache_release TEXT,updated REAL NOT NULL);
CREATE INDEX IF NOT EXISTS source_inspection_states ON source_inspections(state,updated);
CREATE TABLE IF NOT EXISTS source_inspection_receipts(
 job TEXT NOT NULL,token TEXT NOT NULL,sha TEXT NOT NULL,body TEXT NOT NULL,
 reply TEXT NOT NULL,created REAL NOT NULL,PRIMARY KEY(job,token,sha));
CREATE TABLE IF NOT EXISTS source_inspection_ranges(
 job TEXT NOT NULL,request_id TEXT NOT NULL,url TEXT NOT NULL,range_header TEXT NOT NULL,
 etag TEXT,bytes INTEGER NOT NULL,reconciled INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(job,request_id));
CREATE INDEX IF NOT EXISTS source_inspection_ranges_pending ON source_inspection_ranges(job,reconciled);
"""


def initialize(queue):
    def migrate(db):
        fields = {row[1] for row in db.execute("PRAGMA table_info(source_inspections)")}
        if "cache_release" not in fields:
            db.execute("ALTER TABLE source_inspections ADD COLUMN cache_release TEXT")
        if "uncertain_bytes" not in fields:
            db.execute("ALTER TABLE source_inspections ADD COLUMN uncertain_bytes INTEGER NOT NULL DEFAULT 0")
    initialize_schema(queue.db, "source-content-inspection", DDL, version="3-interrupted-cost", migrate=migrate)
    initialize_schema(queue.db, "source-inspection-claim-task-versions", CLAIM_VERSION_DDL)
    capability = _capability()
    saved = queue.db.execute("SELECT value FROM source_queue_settings WHERE key='inspection_capability'").fetchone()
    if saved is None or saved[0] != capability:
        with queue.db:
            queue.db.execute("""INSERT OR IGNORE INTO source_relevance_rechecks
                SELECT id FROM source_jobs WHERE state='inspection_paused'""")
            queue.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES('inspection_capability',?)", (capability,))

    if not queue.db.execute("SELECT 1 FROM source_queue_settings WHERE key=?", (_STOP_RECOVERY,)).fetchone():
        with queue.db:
            queue.db.execute("""INSERT OR IGNORE INTO source_relevance_rechecks
                SELECT j.id FROM source_jobs j JOIN source_inspections i ON i.job=j.id
                WHERE j.state='inspection_paused' AND j.error='inspection_unsupported' AND i.state='paused'
                    AND json_extract(i.receipt,'$.status')='unsupported'
                    AND json_extract(i.receipt,'$.reason')=?""", (_LEGACY_STOP_REASON,))
            queue.db.execute("INSERT OR IGNORE INTO source_queue_settings VALUES(?,'scheduled')", (_STOP_RECOVERY,))

    if not queue.db.execute("SELECT 1 FROM source_queue_settings WHERE key=?", (_CONTINUATION_RECOVERY,)).fetchone():
        with queue.db:
            queue.db.execute("BEGIN IMMEDIATE")
            schedule_continuation_recovery(queue)


def schedule_continuation_recovery(queue):
    db = queue.db
    if not db.execute("INSERT OR IGNORE INTO source_queue_settings VALUES(?,'scheduled')",
                      (_CONTINUATION_RECOVERY,)).rowcount:
        return
    network = db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone()
    jobs = db.execute("""SELECT j.id FROM source_jobs j JOIN source_inspections i ON i.job=j.id
        WHERE j.state='inspection_paused' AND j.error='inspection_unsupported' AND i.state='paused'
            AND json_extract(i.receipt,'$.status')='unsupported'
            AND json_extract(i.receipt,'$.reason')=?""", (CONTINUATION_MISMATCH,)).fetchall()
    for (job,) in jobs:
        if network and db.execute("""SELECT 1 FROM source_inspection_ranges r
                JOIN source_network_requests n USING(request_id)
                JOIN source_network_permits p ON p.id=n.permit_id
                WHERE r.job=? AND p.ended IS NULL LIMIT 1""", (job,)).fetchone():
            continue
        db.execute("UPDATE source_inspections SET policy_revision=? WHERE job=?", (_CONTINUATION_RECOVERY, job))
        db.execute("INSERT OR IGNORE INTO source_relevance_rechecks VALUES(?)", (job,))


@lru_cache(maxsize=1)
def _capability():
    from .source_equivalence import parser_code
    native = resources.files("creeperman").joinpath("source_native_trial.py")
    body = native.read_bytes().replace(b"\r\n", b"\n") if native.is_file() else b"missing"
    return _digest([parser_code(), hashlib.sha256(body).hexdigest()])


def _settings(queue=None):
    result = dict(POLICY)
    if queue is not None:
        row = queue.db.execute("SELECT value FROM source_queue_settings WHERE key='inspection_policy'").fetchone()
        if row:
            result.update(json.loads(row[0]))
    # Concurrency alone does not grant any new inspection work. Parser changes
    # can revisit a paused source, using its remaining cumulative budget.
    revision = {key: value for key, value in result.items() if key != "max_concurrency"}
    result["revision"] = POLICY["revision"] + ":" + _digest([revision, _capability()])[:12]
    return result


def configure(queue, overrides):
    if not isinstance(overrides, dict) or set(overrides) - {"step_bytes", "max_bytes", "total_max_bytes", "max_requests", "max_concurrency"}:
        raise ValueError("invalid inspection policy")
    values = {"max_bytes" if key == "total_max_bytes" else key: value for key, value in overrides.items()}
    if any(type(value) is not int or value < 1 for key, value in values.items()
           if not (key == "max_concurrency" and value == "auto")):
        raise ValueError("inspection limits must be positive integers")
    current = _settings(queue)
    previous_revision = current["revision"]
    current.pop("revision", None)
    current.update(values)
    if current["step_bytes"] > current["max_bytes"]:
        raise ValueError("inspection step exceeds total budget")
    with queue.db:
        queue.db.execute("INSERT OR REPLACE INTO source_queue_settings VALUES('inspection_policy',?)", (canonical(current).decode(),))
        if _settings(queue)["revision"] != previous_revision:
            queue.db.execute("""INSERT OR IGNORE INTO source_relevance_rechecks
                SELECT id FROM source_jobs WHERE state='inspection_paused'""")
    return policy(queue=queue)


def policy(budget=None, *, queue=None):
    limits = _settings(queue)
    return {**limits, "total_max_bytes": limits["max_bytes"],
            "max_bytes": min(limits["max_bytes"], budget if budget is not None else limits["step_bytes"])}


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _row(queue, job):
    return queue.db.execute("SELECT * FROM source_inspections WHERE job=?", (job,)).fetchone()


def _prior(decision):
    return _digest(decision.get("historical_prior"))


def _cost_cache(queue):
    db = queue.db
    shared = getattr(queue, "_hub_range_costs", None)
    if shared is not None and db.in_transaction:
        return shared
    cache = getattr(queue, "_final_range_costs", None)
    if cache is None or cache[0] is not db:
        cache = queue._final_range_costs = (db, OrderedDict())
    return cache[1], 2048


def _read_charge(db, request, size):
    """Return (reservation, uncertain shortfall), and whether that pair is immutable."""
    row = db.execute("""SELECT p.ended,p.bytes,p.error LIKE '%actual_bytes_unknown%'
        FROM source_network_requests n JOIN source_network_permits p ON p.id=n.permit_id
        WHERE n.request_id=?""", (request,)).fetchone()
    if row is None:
        return (size, 0), False
    ended, actual, unknown = row
    actual = actual or 0
    if unknown:
        return (max(size, actual), max(size - actual, 0)), ended is not None
    return (actual if ended is not None else size, 0), ended is not None


def _charge(db, cache, key, warm=None):
    # Shared writes are serialized by BEGIN IMMEDIATE. Membership and
    # unconfirmed permits are never cached. A zero charge is a valid hit.
    final, limit = cache
    pair = final.get(key)
    if pair is not None:
        return pair
    pair = warm.get(key) if warm else None
    if pair is None:
        pair, immutable = _read_charge(db, key[1], key[2])
        if not immutable:
            return pair
    if len(final) >= limit:
        final.popitem(last=False)
    final[key] = pair
    return pair


def _warm_report(queue, worker, token, digest, status):
    """Move cold random reads off the writer. This never authorizes a report."""
    db = queue.db
    shared = getattr(queue, "_hub_range_costs", None)
    if (shared is None or db.in_transaction or status in ("cache_release_check", "cache_released")
            or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone()):
        return {}
    row = db.execute("""SELECT l.job FROM source_leases l JOIN source_jobs j ON j.id=l.job
        WHERE l.token=? AND l.worker=? AND l.status='leased' AND j.token=l.token AND j.state='leased'
        AND NOT EXISTS (SELECT 1 FROM source_inspection_receipts r
                        WHERE r.job=l.job AND r.token=l.token AND r.sha=?)""", (token, worker, digest)).fetchone()
    if not row:
        return {}
    job = row[0]
    final, limit = shared
    # Release the WAL snapshot before looking up individual receipts. Only
    # read existing shared entries. Any new entries stay request-local until
    # the writer confirms the range still belongs to this lease's job.
    rows = db.execute("""SELECT request_id,bytes FROM source_inspection_ranges
        WHERE job=? LIMIT ?""", (job, limit)).fetchall()
    warm = {}
    for request, size in rows:
        key = job, request, size
        pair = final.get(key)
        if pair is None:
            pair, immutable = _read_charge(db, request, size)
            if not immutable:
                continue
        warm[key] = pair
    return warm


def _unknown_cost(queue, job, warm=None):
    db = queue.db
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone():
        return 0
    cache = _cost_cache(queue)
    # Unknown costs include previously reconciled ranges. Re-read the
    # complete membership even on a hit and never trust a preflight sum.
    return sum(_charge(db, cache, (job, request, size), warm)[1]
               for request, size in db.execute("""SELECT request_id,bytes
                   FROM source_inspection_ranges WHERE job=?""", (job,)))


def admission(queue, job, base_decision):
    """Enrich current source permission without changing its task or dates."""
    if not base_decision.get("allowed"):
        return base_decision
    limits = _settings(queue)
    if base_decision.get("action") == "inspect":
        base_decision = {**base_decision, "inspection": policy(queue=queue)}
    if not job:
        return base_decision
    row = _row(queue, job)
    if row is None:
        return base_decision
    info = {**policy(row["budget_bytes"], queue=queue), "bytes_read": row["bytes_read"], "requests": row["requests"],
            "uncertain_bytes": row["uncertain_bytes"],
            "custodian": row["custodian"], "state": row["state"],
            "cache_release": json.loads(row["cache_release"]) if row["cache_release"] else None,
            "version": json.loads(row["version"]) if row["version"] else None,
            "cursor": json.loads(row["cursor"]) if row["cursor"] else None}
    if base_decision.get("action") == "consume" or row["state"] == "consume":
        # Internal evidence authorizes further acquisition, never qualification.
        version = info["version"] or {}
        info.update(max_bytes=version.get("size"), max_requests=None)
        return {**base_decision, "allowed": True, "action": "consume", "inspection": info,
                "reason": "internal_content_inspected" if row["state"] == "consume" else base_decision["reason"]}
    if row["state"] == "paused":
        changed = (row["policy_revision"] != limits["revision"] or row["prior_sha"] != _prior(base_decision))
        remaining = (row["bytes_read"] + row["uncertain_bytes"] < limits["max_bytes"]
                     and row["requests"] < limits["max_requests"])
        replayable = row["cache_release"] is None and row["custodian"] is not None
        receipt = json.loads(row["receipt"]) if row["receipt"] else {}
        interrupted = (receipt.get("status") == "unsupported" and receipt.get("reason") == _LEGACY_STOP_REASON
                       and row["cache_release"] is not None and row["custodian"] is None and remaining)
        if not (interrupted or changed and (remaining or replayable)):
            return {**base_decision, "allowed": False, "action": "pause", "reason": "inspection_paused",
                    "inspection": info}
        # A new witness/policy can revisit the cached range or spend only the
        # remaining cumulative budget; it does not erase past HTTP cost.
        info.update(state="inspect", max_bytes=min(limits["max_bytes"],
                    max(row["budget_bytes"], row["bytes_read"] + row["uncertain_bytes"] + limits["step_bytes"])))
    return {**base_decision, "inspection": info}


def claim_slots(queue, now):
    """None delegates admission to the worker's current free download window.

    SourceQueue.claim already bounds each pull by that window and its storage
    reservation. Avoid a cluster-wide lease scan on every pull in this mode.
    """
    limit = _settings(queue)["max_concurrency"]
    if limit == "auto":
        return None
    active = queue.db.execute("""SELECT count(*) FROM source_jobs j CROSS JOIN source_inspections i ON i.job=j.id
        WHERE i.state='inspect' AND j.state='leased' AND j.lease_until>?""", (now,)).fetchone()[0]
    return max(0, limit - active)


class FullSlotClaimHints:
    """Short-lived negative hints. A hint can defer work but never authorize it."""

    def __init__(self):
        self.entries = OrderedDict()
        self.hits = 0

    def feed_generation(self, source):
        from .source_candidates import FILE_FEED_KEY

        if source is None or source.execute("SELECT 1 FROM sqlite_schema WHERE name='source_file_changes'").fetchone() is None:
            return None
        row = source.execute("SELECT value FROM settings WHERE key=?", (FILE_FEED_KEY,)).fetchone()
        return row[0] if row else None

    def stamp(self, queue_db, source, generation, job, candidate):
        if generation is None or not candidate:
            return None
        sequence = source.execute("SELECT seq FROM source_file_changes WHERE candidate_id=?", (candidate,)).fetchone()
        if sequence is None:
            return None
        inspection = queue_db.execute("SELECT state,updated FROM source_inspections INDEXED BY source_inspections_claim_stamp "
                                      "WHERE job=?", (job,)).fetchone()
        task = queue_db.execute("SELECT version FROM source_claim_task_changes WHERE job=?", (job,)).fetchone()
        return generation, candidate, sequence[0], task[0] if task else 0, tuple(inspection) if inspection else None

    def defer(self, queue_db, source, generation, formats, now):
        """Batch-check fresh hints and put valid skips in this claim's private connection."""
        if generation is None or not self.entries:
            return False
        fresh = {job: stamp for job, (stamp, expires) in self.entries.items()
                 if stamp[0] == generation and now < expires}
        if not fresh:
            return False
        revisions = dict(source.execute("""SELECT f.candidate_id,f.seq FROM json_each(?) wanted
            CROSS JOIN source_file_changes f ON f.candidate_id=wanted.value""",
            (json.dumps(sorted({stamp[1] for stamp in fresh.values()})),)))
        eligible = [job for job, stamp in fresh.items() if revisions.get(stamp[1]) == stamp[2]]
        if not eligible:
            return False
        rows = queue_db.execute("""SELECT m.job,coalesce(c.version,0),i.state,i.updated FROM json_each(?) wanted
            CROSS JOIN source_record_members m ON m.job=wanted.value
            LEFT JOIN source_claim_task_changes c ON c.job=m.job
            LEFT JOIN source_inspections i INDEXED BY source_inspections_claim_stamp ON i.job=m.job
            WHERE m.state='queued' AND m.available<=? AND m.format IN (SELECT value FROM json_each(?))""",
            (json.dumps(eligible), now, json.dumps(formats))).fetchall()
        deferred = [(job,) for job, version, state, updated in rows
                    if fresh[job][3:] == (version, (state, updated) if state else None)]
        if not deferred:
            return False
        queue_db.execute("CREATE TEMP TABLE IF NOT EXISTS source_claim_deferrals(job TEXT PRIMARY KEY) WITHOUT ROWID")
        queue_db.execute("DELETE FROM temp.source_claim_deferrals")
        queue_db.executemany("INSERT INTO temp.source_claim_deferrals VALUES(?)", deferred)
        self.hits += len(deferred)
        return True

    def remember(self, job, stamp, now):
        if stamp is not None:
            self.entries[job] = stamp, now + _CLAIM_HINT_TTL_SECONDS
            self.entries.move_to_end(job)
            if len(self.entries) > _CLAIM_HINT_CAPACITY:
                self.entries.popitem(last=False)


def claim_ready(queue, job, worker, decision, *, inspection_slots):
    row = _row(queue, job)
    if row and row["state"] == "paused" and row["custodian"] is not None:
        # A terminal worker still owns deletion of the stable job cache path.
        # Even that same worker must ACK its deletion before a new lease can
        # create/read a cache under the path; otherwise the old cleanup races
        # the new acquisition and can erase its bytes.
        return False, "inspection_cache_release_wait"
    if row and row["custodian"] not in (None, worker) and (row["bytes_read"] or queue.db.execute(
            "SELECT 1 FROM source_inspection_ranges WHERE job=? LIMIT 1", (job,)).fetchone()):
        from .source_cache import has_copy
        if not has_copy(queue.db, job):
            return False, "inspection_custodian_wait"
    if decision.get("action") != "inspect" or inspection_slots is None:
        return True, None
    return inspection_slots > 0, "inspection_concurrency_wait"


def claimed(queue, job, worker, decision):
    if decision.get("action") == "consume" and _row(queue, job) is not None:
        queue.db.execute("UPDATE source_inspections SET state='consume',custodian=?,updated=? WHERE job=?",
                         (worker, queue.clock(), job))
        return
    if decision.get("action") != "inspect":
        return
    budget = decision["inspection"]["max_bytes"]
    queue.db.execute("""INSERT INTO source_inspections
        (job,state,policy_revision,prior_sha,custodian,budget_bytes,updated) VALUES(?,'inspect',?,?,?,?,?)
        ON CONFLICT(job) DO UPDATE SET state='inspect',policy_revision=excluded.policy_revision,
        prior_sha=excluded.prior_sha,custodian=excluded.custodian,budget_bytes=excluded.budget_bytes,
        updated=excluded.updated""",
        (job, _settings(queue)["revision"], _prior(decision), worker, budget, queue.clock()))


def _version(value, task, previous=None):
    if not isinstance(value, dict) or type(value.get("size")) is not int or value["size"] < 0:
        raise ValueError("inspection requires the observed original size")
    # A retained, verified empty file has an exact identity. A byte range
    # cannot establish an empty representation, so its size stays positive.
    if value["size"] == 0:
        expected = task.get("expected_bytes")
        if (value.get("kind") != "retained_input"
                or value.get("sha256") != hashlib.sha256(b"").hexdigest()
                or (expected is not None and (type(expected) is not int or expected != 0))):
            raise ValueError("inspection requires the observed original size")
    if value.get("kind") == "retained_input":
        original = task.get("input") or {}
        if (value.get("sha256") != original.get("sha256") or value["size"] != original.get("bytes")
                or not re.fullmatch(r"[0-9a-f]{64}", str(value.get("sha256")))):
            raise ValueError("retained inspection differs from its bound original")
        normalized = {"kind": "retained_input", "sha256": value["sha256"], "size": value["size"],
                      "source_url": task["source_url"]}
        if previous is not None and normalized != previous:
            raise ValueError("source_version_changed: inspection representation changed")
        return normalized
    etag, url = value.get("etag"), value.get("validator_url")
    if not isinstance(etag, str) or not re.fullmatch(r'"[^"\r\n]+"', etag) or not locator_key(url):
        raise ValueError("inspection requires an exact representation validator")
    declared = task.get("expected_bytes") or (task.get("input") or {}).get("bytes")
    if declared is not None and declared != value["size"]:
        raise ValueError("inspection version differs from declared size")
    normalized = {"etag": etag, "validator_url": url, "size": value["size"]}
    if previous is not None and normalized != previous:
        raise ValueError("source_version_changed: inspection representation changed")
    return normalized


def _content_evidence(evidence):
    if not isinstance(evidence, dict):
        return False
    year = evidence.get("year", evidence.get("observed_year"))
    if type(year) is not int or not 1996 <= year <= 2001 or not evidence.get("locator"):
        return False
    if evidence.get("kind") in ("native_capture_timestamp", "native_record_date"):
        try:
            url_host(evidence.get("original_url"))
        except (ValueError, TypeError, AttributeError):
            return False
        stamp = evidence.get("capture_timestamp", evidence.get("capture_date", evidence.get("crawl_date")))
        if stamp:
            try:
                # Use the native parser's date grammar and UTC convention;
                # acquisition must not reject a row its adapter parsed well.
                if evidence.get("csv_record"):
                    from .source_csv import _capture_year, _field
                    actual = _capture_year(str(stamp), _field(evidence["csv_record"].get("capture_column", "")))
                elif evidence.get("date_semantics") == "original_http_date":
                    from .temporal import _date
                    actual = _date(str(stamp), "http")[2]
                else:
                    from .source_packages import capture_date
                    actual = capture_date(stamp)[0]
                return actual == year
            except (ValueError, TypeError, OverflowError):
                return False
        return evidence.get("observed_year") == year
    return evidence.get("kind") == "explicit_directory_edition" and bool(evidence.get("excerpt"))


def report(queue, worker, token, receipt):
    """Commit a continuation/pause once; exact lost-ACK replays are harmless."""
    if not isinstance(receipt, dict):
        raise ValueError("inspection receipt must be an object")
    digest = _digest(receipt)
    limits = _settings(queue)
    warm = _warm_report(queue, worker, token, digest, receipt.get("status"))
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        lease = queue.lease(token, worker, require_active=False)
        existing = queue.db.execute("SELECT reply FROM source_inspection_receipts WHERE job=? AND token=? AND sha=?",
                                    (lease["id"], token, digest)).fetchone()
        if existing:
            return json.loads(existing[0])
        row = _row(queue, lease["id"])
        if receipt.get("status") in ("cache_release_check", "cache_released"):
            # Cached replies above describe historical events. A new release
            # must belong to the latest lease, even for the same worker name.
            latest = queue.db.execute("SELECT token,status FROM source_leases WHERE job=? "
                                      "ORDER BY rowid DESC LIMIT 1", (lease["id"],)).fetchone()
            superseded = bool(latest and latest["token"] != token)
            current = bool(latest and latest["token"] == token and latest["status"] == "inspection_paused"
                           and row and row["state"] == "paused" and row["custodian"] == worker
                           and receipt.get("acquisition_key") == lease["task"].get("acquisition_key"))
            if receipt.get("status") == "cache_release_check":
                proof = queue.db.execute("SELECT body,reply FROM source_inspection_receipts "
                                         "WHERE job=? AND token=? AND sha=?",
                                         (lease["id"], token, receipt.get("checkpoint_sha256"))).fetchone()
                if (not proof or json.loads(proof["reply"]).get("action") != "pause"
                        or receipt.get("acquisition_key") != lease["task"].get("acquisition_key")):
                    raise ValueError("unconfirmed inspection pause")
                # While current, claim_ready() blocks every successor until a
                # matching release ACK. This is a live check, never cached.
                released = queue.db.execute("SELECT 1 FROM source_inspection_receipts "
                    "WHERE job=? AND token=? AND json_extract(body,'$.status')='cache_released'",
                    (lease["id"], token)).fetchone()
                return {"status": "cache_release_check", "token": token,
                        "checkpoint_sha256": receipt["checkpoint_sha256"],
                        "allowed": current and row["receipt"] == proof["body"] and not released,
                        "released": bool(released), "superseded": superseded}
            if superseded and receipt.get("acquisition_key") == lease["task"].get("acquisition_key"):
                return {"status": "cache_release_superseded", "token": token}
            if (not current
                    or type(receipt.get("released_bytes")) is not int or receipt["released_bytes"] < 0):
                raise ValueError("invalid inspection cache-release acknowledgement")
            now = queue.clock()
            queue.db.execute("UPDATE source_inspections SET custodian=NULL,cache_release=?,updated=? WHERE job=?",
                             (canonical(receipt).decode(), now, lease["id"]))
            queue.db.execute("INSERT OR IGNORE INTO source_relevance_rechecks VALUES(?)", (lease["id"],))
            reply = {"status": "cache_released", "action": "pause", "phase": "terminal", "lease_active": False,
                     "bytes_read": row["bytes_read"], "requests": row["requests"], "uncertain_bytes": row["uncertain_bytes"]}
            queue.db.execute("INSERT INTO source_inspection_receipts VALUES(?,?,?,?,?,?)",
                (lease["id"], token, digest, canonical(receipt).decode(), canonical(reply).decode(), now))
            return reply
        if lease["state"] != "leased" or lease["token"] != token or lease["until_epoch"] <= queue.clock():
            return {"status": "stale", "action": "pause", "phase": "terminal", "lease_active": False}
        if row is None or row["custodian"] != worker:
            raise ValueError("lease has no inspection permission")
        if receipt.get("acquisition_key") != lease["task"].get("acquisition_key"):
            raise ValueError("inspection receipt belongs to another acquisition")
        used, requests = receipt.get("bytes_read"), receipt.get("requests")
        if any(type(value) is not int or value < 0 for value in (used, requests)):
            raise ValueError("invalid cumulative inspection cost")
        if used < row["bytes_read"] or requests < row["requests"]:
            raise ValueError("inspection cumulative cost cannot go backwards")
        uncertain = max(row["uncertain_bytes"], _unknown_cost(queue, lease["id"], warm))
        spent = used + uncertain
        status = receipt.get("status")
        if status not in ("partial", "content_scope_observed", "complete_without_scope", "exhausted", "unsupported"):
            raise ValueError("invalid inspection result status")
        over_budget = (row["state"] != "consume"
                       and (spent > row["budget_bytes"] or requests > limits["max_requests"]))
        previous = json.loads(row["version"]) if row["version"] else None
        proposed, version_task = receipt.get("version"), lease["task"]
        retained = receipt.get("retained_input")
        if retained is not None:
            if not isinstance(retained, dict) or set(retained) != {"sha256", "bytes"}:
                raise ValueError("invalid retained inspection input")
            bound = retained == lease["task"].get("input") or queue.db.execute(
                "SELECT 1 FROM source_cache_jobs WHERE job=? AND sha=?", (lease["id"], retained.get("sha256"))).fetchone()
            known = queue.db.execute("SELECT bytes FROM source_cache_locations WHERE sha=? LIMIT 1", (retained.get("sha256"),)).fetchone()
            if not bound or known and known[0] != retained.get("bytes"):
                raise ValueError("retained inspection input is not bound to this source job")
            version_task = {**lease["task"], "input": retained}
            proposed = {"kind": "retained_input", "sha256": retained["sha256"], "size": retained["bytes"]}
        negative = status in ("unsupported", "exhausted") or over_budget
        if (negative or used == 0) and isinstance(proposed, dict) and not (proposed.get("etag") or proposed.get("sha256")):
            proposed = None
        version = _version(proposed, version_task, previous) if proposed else previous
        if used and version is None and not negative:
            raise ValueError("inspected bytes need a representation binding")
        from .source_probe_leads import validate as validate_leads
        leads = validate_leads(receipt.get("content_probe"))
        if leads and (version is None or not (receipt.get("version") or receipt.get("retained_input"))):
            raise ValueError("inspection leads require the original version in their receipt")
        if status == "content_scope_observed" and not _content_evidence(receipt.get("evidence")):
            raise ValueError("inspection scope requires located native content evidence")
        if status == "content_scope_observed" and version is None:
            raise ValueError("inspection scope requires an original version binding")
        complete = bool(receipt.get("inspection_complete"))
        complete_small = (status == "complete_without_scope" and complete and version is not None
                          and version["size"] + uncertain <= row["budget_bytes"])
        state, reason, budget = "inspect", "inspection_continues", row["budget_bytes"]
        records = receipt.get("records")
        empty = (complete_small and receipt.get("inspection_complete") is True
                 and receipt.get("coverage") == {"complete": True}
                 and not leads and not receipt.get("evidence")
                 and isinstance(records, dict)
                 and all(type(records.get(key)) is int and records[key] == 0
                         for key in ("total", "observations", "source_links", "rejections", "other")))
        if version is not None and version["size"] == 0:
            local = receipt.get("local_bytes_read", 0)
            if (retained is None or not empty or receipt["coverage"]["complete"] is not True
                    or used or type(local) is not int or local != 0):
                raise ValueError("zero-byte inspection requires a bound, completely empty retained original")
        if over_budget:
            # Already incurred cost is a fact to retain, not permission to read
            # more. Rejecting this checkpoint leaves an immutable worker outbox
            # ahead of its failure ACK while LeaseKeeper keeps renewing it.
            # End ownership with the original grant and every charged byte.
            state, reason = "paused", "inspection_budget_exceeded"
        elif empty:
            state, reason = "paused", "empty_completed"
        elif status == "content_scope_observed" or complete_small:
            state, reason = "consume", "content_scope_observed" if status == "content_scope_observed" else "complete_original_inspected"
        elif status == "unsupported":
            state, reason = "paused", "inspection_unsupported"
        elif status in ("exhausted", "complete_without_scope") or complete or budget >= limits["max_bytes"] or requests >= limits["max_requests"]:
            state, reason = "paused", "inspection_budget_exhausted" if not complete else "inspection_complete_without_target_scope"
        else:
            budget = min(limits["max_bytes"], max(budget * 2, spent + limits["step_bytes"]))
        now = queue.clock()
        queue.db.execute("""UPDATE source_inspections SET state=?,budget_bytes=?,bytes_read=?,requests=?,
            uncertain_bytes=?,version=?,cursor=?,receipt=?,updated=? WHERE job=?""",
            (state, budget, used, requests, uncertain, canonical(version).decode() if version else None,
             canonical(receipt.get("cursor")).decode(), canonical(receipt).decode(), now, lease["id"]))
        # The worker is sequential: a report reconciles all preceding permits.
        # Actual bytes replace conservative requested-byte reservations.
        queue.db.execute("UPDATE source_inspection_ranges SET reconciled=1 WHERE job=? AND reconciled=0", (lease["id"],))
        if state == "paused":
            queue.db.execute("UPDATE source_leases SET status='inspection_paused',ended=? WHERE token=?", (now, token))
            queue.db.execute("""UPDATE source_jobs SET state='inspection_paused',worker=NULL,token=NULL,lease_until=NULL,error=?
                WHERE id=?""", (reason, lease["id"]))
        missing_reader = receipt.get("blocked_capability") if status == "unsupported" and not over_budget else None
        if missing_reader is not None:
            if not isinstance(missing_reader, dict) or len(canonical(missing_reader)) > 16384:
                raise ValueError("invalid inspection reader capability")
            from .source_acquisition_recovery import record_capability_wait
            record_capability_wait(queue.db, lease, token, receipt.get("reason") or reason, missing_reader, now)
            queue.db.execute("UPDATE source_jobs SET state='capability_wait' WHERE id=?", (lease["id"],))
        info = {**policy(budget, queue=queue), "bytes_read": used, "requests": requests, "uncertain_bytes": uncertain, "version": version,
                "cursor": receipt.get("cursor"), "custodian": worker, "state": state}
        if state == "consume":
            info.update(max_bytes=version["size"] if version else None, max_requests=None)
        reply = {"status": "committed", "action": "pause" if state == "paused" else state,
                 "phase": "terminal" if state == "paused" else state, "inspection": info,
                 "max_bytes": info["max_bytes"], "max_requests": info["max_requests"],
                 "lease_active": state != "paused", "reason": reason}
        if over_budget:
            reply["budget_overrun"] = {
                "budget_bytes": row["budget_bytes"], "bytes_read": used,
                "uncertain_bytes": uncertain, "charged_bytes": spent,
                "excess_bytes": max(0, spent - row["budget_bytes"]),
                "requests": requests, "max_requests": limits["max_requests"],
                "excess_requests": max(0, requests - limits["max_requests"]),
            }
        if missing_reader is not None:
            reply.update(outcome="blocked_capability", next_action="await_reader_revision")
        queue.db.execute("INSERT INTO source_inspection_receipts VALUES(?,?,?,?,?,?)",
            (lease["id"], token, digest, canonical(receipt).decode(), canonical(reply).decode(), now))
        return reply


def _pending_cost(queue, job):
    """Count current reservations under the writer lock. Memoize only final HTTP receipts."""
    db = queue.db
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone():
        return tuple(db.execute("""SELECT coalesce(sum(bytes),0),count(*) FROM source_inspection_ranges
            WHERE job=? AND reconciled=0""", (job,)).fetchone())
    # Each pooled queue has one owner and one database. Request IDs bind to
    # a single permit. NetworkGate._record rejects changes after ended is set.
    # Never memoize membership, lease state, ungranted or in-flight requests.
    # The Hub shares immutable receipt costs across handles of exactly
    # one ledger. The existing BEGIN IMMEDIATE serializes cache updates.
    cache = _cost_cache(queue)
    total = count = 0
    for request, size in db.execute("""SELECT request_id,bytes FROM source_inspection_ranges
            WHERE job=? AND reconciled=0""", (job,)):
        count += 1
        total += _charge(db, cache, (job, request, size))[0]
    return total, count


def range_permit(queue, worker, token, url, range_header, *, etag=None, request_id=None, gate=None):
    """Reserve a bounded range before the shared NetworkGate authorizes HTTP."""
    match = re.fullmatch(r"bytes=(\d+)-(\d+)", str(range_header))
    if not match or int(match[2]) < int(match[1]) or not isinstance(request_id, str) or not request_id:
        raise ValueError("inspection requires an exact range and request identity")
    size = int(match[2]) - int(match[1]) + 1
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        lease = queue.lease(token, worker)
        decision = queue.admission(lease["task"], job=lease["id"], request_url=url)
        if not decision.get("allowed"):
            return {"allowed": False, "reason": decision["reason"]}
        row = _row(queue, lease["id"])
        if row is None or row["custodian"] != worker:
            raise ValueError("lease has no inspection range permission")
        if decision.get("action") == "consume" and row["state"] != "consume":
            queue.db.execute("UPDATE source_inspections SET state='consume',updated=? WHERE job=?",
                             (queue.clock(), lease["id"]))
            row = _row(queue, lease["id"])
        version = json.loads(row["version"]) if row["version"] else None
        if version is None and queue.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone():
            observed = queue.db.execute("""SELECT p.url,p.headers FROM source_inspection_ranges r
                JOIN source_network_requests n ON n.request_id=r.request_id
                JOIN source_network_permits p ON p.id=n.permit_id
                WHERE r.job=? AND p.ended IS NOT NULL AND p.http_status=206 AND p.error IS NULL
                ORDER BY p.rowid DESC LIMIT 1""", (lease["id"],)).fetchone()
            if observed:
                headers = json.loads(observed["headers"] or "{}")
                content_range = re.fullmatch(r"bytes \d+-\d+/(\d+)", headers.get("content-range", ""))
                if content_range:
                    version = _version({"etag": headers.get("etag"), "validator_url": observed["url"],
                                        "size": int(content_range[1])}, lease["task"])
                    queue.db.execute("UPDATE source_inspections SET version=? WHERE job=?",
                                     (canonical(version).decode(), lease["id"]))
        if version:
            if version.get("kind") == "retained_input":
                raise ValueError("retained inspection cannot request a second original")
            if url not in (lease["task"]["source_url"], version["validator_url"]):
                raise ValueError("range URL is not the inspected representation")
            if url == version["validator_url"] and etag != version["etag"]:
                raise ValueError("source_version_changed: inspection range validator mismatch")
            if int(match[2]) >= version["size"]:
                raise ValueError("inspection range exceeds the original")
        elif locator_key(url) != locator_key(lease["task"]["source_url"]):
            # The shared gate validates observed redirect hops. Before the
            # first receipt binds a validator, only that redirect ledger may
            # authorize a different URL; no catalog host guess is sufficient.
            present = queue.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_permits'").fetchone()
            previous = queue.db.execute("""SELECT url,http_status,headers FROM source_network_permits
                WHERE token_hash=? AND worker=? AND kind='source' ORDER BY rowid DESC LIMIT 1""",
                (hashlib.sha256(token.encode()).hexdigest(), worker)).fetchone() if present else None
            if (previous is None or previous["http_status"] not in (301, 302, 303, 307, 308)
                    or locator_key(urljoin(previous["url"], json.loads(previous["headers"] or "{}").get("location", ""))) != locator_key(url)):
                raise ValueError("unobserved inspection range redirect")
        old = queue.db.execute("SELECT * FROM source_inspection_ranges WHERE job=? AND request_id=?",
                               (lease["id"], request_id)).fetchone()
        if old:
            if (old["url"], old["range_header"], old["etag"]) != (url, range_header, etag):
                raise ValueError("inspection range request identity changed")
            previous = _resume_range_request(queue, lease["id"], token, worker, request_id)
            if previous:
                return {"allowed": False, "retryable": False, "reason": "previous_range_grant_unconfirmed",
                        "previous_permit": previous}
        else:
            if row["state"] != "consume":
                reserved, requests = _pending_cost(queue, lease["id"])
                if (row["bytes_read"] + row["uncertain_bytes"] + reserved + size > row["budget_bytes"] or
                        row["requests"] + requests >= _settings(queue)["max_requests"]):
                    return {"allowed": False, "reason": "inspection_budget_exhausted", "inspection": decision.get("inspection")}
            queue.db.execute("INSERT INTO source_inspection_ranges VALUES(?,?,?,?,?,?,0)",
                             (lease["id"], request_id, url, range_header, etag, size))
        allowance = {"allowed": True, "action": decision["action"], "inspection": decision.get("inspection"),
                     "max_response_bytes": size, "validator_etag": version["etag"] if version else etag,
                     "validator_url": version["validator_url"] if version else None}
        if gate is None:
            return allowance
        if gate.queue_db != queue.path:
            raise ValueError("inspection gate belongs to a different queue")
        registered = gate.register_inspection(queue.db, lease["task"]["source_url"], url,
            token=token, worker=worker, request_id=request_id, range_header=range_header,
            etag=etag, resume_url=allowance["validator_url"])
    # No clock, network access or physical grant under the queue writer.
    grant = gate.finish_permit(registered, token=token, worker=worker, request_id=request_id)
    return {**allowance, **grant}


def range_ungranted(queue, request_id):
    """Distinguish a network denial from an unconfirmed physical grant."""
    if not queue.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone():
        return False
    return queue.db.execute("""SELECT 1 FROM source_network_requests
        WHERE request_id=? AND permit_id IS NOT NULL""", (request_id,)).fetchone() is None


def prior_range_status(queue, worker, token, previous_token, request_id, url, range_header, etag):
    """Resolve an earlier lease's exact intent, fencing a delayed grant."""
    with queue.db:
        queue.db.execute("BEGIN IMMEDIATE")
        lease = queue.lease(token, worker)
        previous = queue.lease(previous_token, worker, require_active=False)
        if previous["id"] != lease["id"] or previous_token == token:
            raise ValueError("inspection intent does not belong to an earlier lease of this source")
        if previous["lease_status"] == "leased" and previous["until_epoch"] > queue.clock():
            raise ValueError("inspection intent still has an active lease")
        result = retire_range_intent(queue, worker, lease["id"], previous_token, request_id, url, range_header, etag)
        from .source_acquisition_recovery import record_successor
        record_successor(queue.db, previous_token, token, lease["id"], request_id, result, queue.clock())
        return result


def retire_range_intent(queue, worker, job, previous_token, request_id, url, range_header, etag):
    """Fence an exact retired intent inside the caller's ownership transaction."""
    reservation = queue.db.execute("""SELECT url,range_header,etag FROM source_inspection_ranges
        WHERE job=? AND request_id=?""", (job, request_id)).fetchone()
    if reservation is None:
        # range_permit requires an active lease before the network gate sees
        # the ID. Once that lease ends, a missing reservation cannot appear.
        return {"inspection_ungranted": True}
    if tuple(reservation) != (url, range_header, etag):
        raise ValueError("inspection intent does not match the original request")
    binding = queue.db.execute("""SELECT n.worker,n.token_hash,n.permit_id,p.ended
        FROM source_network_requests n LEFT JOIN source_network_permits p ON p.id=n.permit_id
        WHERE n.request_id=?""", (request_id,)).fetchone()
    previous_hash = hashlib.sha256(previous_token.encode()).hexdigest()
    retired = "inspection-retired:" + request_id
    if binding and (binding["worker"] != worker or binding["token_hash"] not in (previous_hash, retired)):
        raise ValueError("inspection intent does not match the original lease")
    if binding and binding["permit_id"]:
        if binding["token_hash"] != previous_hash:
            raise ValueError("retired inspection intent has an unexpected grant")
        return {"permit_id": binding["permit_id"], "completed": binding["ended"] is not None}
    queue.db.execute("""INSERT INTO source_network_requests(request_id,token_hash,worker,url)
        VALUES(?,?,?,?) ON CONFLICT(request_id) DO UPDATE SET token_hash=excluded.token_hash""",
        (request_id, retired, worker, url))
    queue.db.execute("UPDATE source_inspection_ranges SET reconciled=1 WHERE job=? AND request_id=?", (job, request_id))
    return {"inspection_ungranted": True}


def _resume_range_request(queue, job, token, worker, request_id):
    """Rebind an ungranted request or identify its unconfirmed earlier grant."""
    db = queue.db
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_requests'").fetchone():
        return
    pending = db.execute("""SELECT r.token_hash,r.permit_id,p.ended FROM source_network_requests r
        LEFT JOIN source_network_permits p ON p.id=r.permit_id WHERE r.request_id=? AND r.worker=?""",
        (request_id, worker)).fetchone()
    current = hashlib.sha256(token.encode()).hexdigest()
    if pending is None or pending[0] == current:
        return
    for (previous,) in db.execute("""SELECT token FROM source_leases WHERE job=? AND worker=?
            AND (status!='leased' OR until_epoch<=?)""", (job, worker, queue.clock())):
        if hashlib.sha256(previous.encode()).hexdigest() == pending[0]:
            if pending["permit_id"]:
                if pending["ended"] is None:
                    return {"permit_id": pending["permit_id"], "token": previous}
                return None
            db.execute("""UPDATE source_network_requests SET token_hash=?
                WHERE request_id=? AND token_hash=? AND permit_id IS NULL""", (current, request_id, pending[0]))
            return


def summary(queue):
    rows = queue.db.execute("""SELECT state,count(*),sum(bytes_read),sum(uncertain_bytes)
        FROM source_inspections GROUP BY state""").fetchall()
    return {"states": {state: count for state, count, _, _ in rows},
            "bytes_read": sum(row[2] for row in rows),
            "uncertain_bytes": sum(row[3] for row in rows),
            "policy": _settings(queue), "qualified_new_eed": None}
