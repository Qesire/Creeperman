"""Small Agent work receipts around the existing parser factory.

The research executor owns Agent scheduling. This module neither runs models
nor grants HTTP or source-consumer authority. Contract failures are diagnostic
inputs, not assertions that a publisher changed its template.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from collections import Counter
from urllib.parse import urlsplit

from ..core import canonical
from ..sqlite_runtime import initialize_schema
from . import runtime, store

SCHEMA = "creeperman-parser-agent-task-v1"
REQUEST_SCHEMA = "creeperman-parser-task-request-v1"
STORE_SCHEMA = "creeperman-parser-agent-task-store-v1"
MAX_DOCUMENTS = 5
DDL = """
CREATE TABLE IF NOT EXISTS parser_factory_task_requests(
 id TEXT PRIMARY KEY,host TEXT NOT NULL,body TEXT NOT NULL,created REAL NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS parser_factory_task_request_host ON parser_factory_task_requests(host);
CREATE TABLE IF NOT EXISTS parser_factory_task_adoptions(
 task_id TEXT PRIMARY KEY,rule_id TEXT NOT NULL,revision TEXT NOT NULL,
 receipt_digest TEXT NOT NULL,state TEXT NOT NULL,body TEXT NOT NULL,updated REAL NOT NULL) WITHOUT ROWID;
"""


def _present(db, table="parser_factory_task_requests"):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE name=?", (table,)).fetchone() is not None


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _id(kind, identity):
    return "parser-task-" + _digest([kind, identity])


def _scope(spec):
    return {key: spec[key] for key in ("host", "page_type", "path_prefix", "path_template") if key in spec}


def _validate_scope(scope):
    if not isinstance(scope, dict) or set(scope) - {"host", "page_type", "path_prefix", "path_template"}:
        raise ValueError("task scope requires an exact host and page route")
    # Reuse the rule language's routing contract instead of a second URL grammar.
    validated = runtime.validate_spec({"schema": runtime.SCHEMA, "id": "task-scope", "version": "scope",
        **scope, "channels": [{"id": "scope", "source": "xpath", "kind": "locator_hint",
            "items": "//*", "fields": {"url": {"path": "@href", "required": True}}}]})
    return _scope(validated)


def _active(frontier, scope):
    if not store._present(frontier.db):
        return None
    row = frontier.db.execute("""SELECT r.rule_id,r.revision,r.receipt,r.spec FROM parser_factory_active a
        JOIN parser_factory_rules r ON r.rule_id=a.rule_id AND r.revision=a.revision
        WHERE a.host=? AND a.page_type=?""", (scope["host"], scope["page_type"])).fetchone()
    return _incumbent(row) if row else None


def _incumbent(row):
    return {"rule_id": row["rule_id"], "revision": row["revision"],
            "engine_version": json.loads(row["receipt"]).get("engine_version"), "spec": json.loads(row["spec"])}


def _document(frontier, document, role, *, require_complete=False):
    if not isinstance(document, str) or not document:
        raise ValueError("task document must identify an existing HTML document")
    row = frontier.db.execute("""SELECT d.id,d.sha,d.source_url,d.format,b.sha IS NOT NULL AS retained,
        p.document_id IS NOT NULL AS complete FROM documents d LEFT JOIN bodies b USING(sha)
        LEFT JOIN source_document_parses p ON p.document_id=d.id WHERE d.id=?""", (document,)).fetchone()
    if row is None or row["format"] != "html" or require_complete and not row["complete"]:
        raise ValueError("task samples require completely imported HTML documents")
    return {"document": document, "sha": row["sha"], "source_url": row["source_url"], "role": role,
            "availability": "retained" if row["retained"] else "unavailable"}


def _request_samples(frontier, documents, scope):
    samples = [_document(frontier, doc, "requested", require_complete=True) for doc in documents]
    if any(item["availability"] != "retained" or not runtime.applies(scope, item["source_url"]) for item in samples):
        raise ValueError("task request samples must be retained and inside the declared scope")
    return samples


def _extraction(frontier, documents):
    result = []
    for item in documents:
        rows = frontier.db.execute("""SELECT CASE
            WHEN locator GLOB 'parser-rule:*' THEN 'parser_rule'
            WHEN locator GLOB 'metadata:*' THEN 'structured'
            WHEN locator GLOB 'inventory:*' OR locator GLOB 'inventory-bound-file:*' THEN 'inventory'
            WHEN locator GLOB 'navigation:*' THEN 'navigation' ELSE 'ordinary' END AS origin,
            count(*) AS records FROM observations WHERE parent=? GROUP BY origin""", (item["document"],))
        result.append({"document": item["document"], "record_counts": dict(rows)})
    return {"interpretation": "existing extraction is context, never an expected-output label", "documents": result}


def _decorate(frontier, task):
    task = json.loads(canonical(task))
    for item in task["documents"]:
        try:
            current = _document(frontier, item["document"], item["role"])
        except ValueError:
            current = None
        item["availability"] = (current["availability"] if current and current["sha"] == item["sha"]
                                and current["source_url"] == item["source_url"] else "unavailable")
    if _present(frontier.db, "parser_factory_task_adoptions"):
        adopted = frontier.db.execute("SELECT state,body,rule_id,revision FROM parser_factory_task_adoptions WHERE task_id=?",
                                      (task["id"],)).fetchone()
        if adopted:
            task.update(state=adopted["state"], adoption=json.loads(adopted["body"]).get("result"))
            active = _active(frontier, task["scope"])
            if task["state"] == "adopting" and (active is None or
                    (active["rule_id"], active["revision"]) != (adopted["rule_id"], adopted["revision"])):
                task["state"] = "superseded"
    if task.get("state", "open") == "open" and _active(frontier, task["scope"]) != task["incumbent"]:
        task["state"] = "superseded"
    task.setdefault("state", "open")
    task["existing_extraction"] = _extraction(frontier, task["documents"])
    return task


def request(frontier, request):
    """Declare one source-specific authoring question using retained HTML only."""
    required = {"schema", "scope", "goal", "documents", "evidence"}
    if not isinstance(request, dict) or set(request) != required or request["schema"] != REQUEST_SCHEMA:
        raise ValueError("invalid parser task request")
    scope = _validate_scope(request["scope"])
    goal, evidence, documents = request["goal"], request["evidence"], request["documents"]
    if (not isinstance(goal, dict) or set(goal) != {"purpose", "requested_fields"}
            or not isinstance(goal["purpose"], str) or not goal["purpose"].strip()
            or len(goal["purpose"]) > 2000 or not isinstance(goal["requested_fields"], list)
            or not goal["requested_fields"] or any(not isinstance(field, str) or field not in runtime.FIELDS
                                                   for field in goal["requested_fields"])):
        raise ValueError("task goal requires a purpose and supported requested fields")
    goal = {"purpose": goal["purpose"].strip(), "requested_fields": sorted(set(goal["requested_fields"]))}
    if (not isinstance(evidence, dict) or not isinstance(evidence.get("reason"), str)
            or not evidence["reason"].strip() or len(canonical(evidence)) > 8192):
        raise ValueError("task request requires bounded, explicit source evidence")
    if (not isinstance(documents, list) or not 1 <= len(documents) <= MAX_DOCUMENTS
            or any(not isinstance(document, str) for document in documents) or len(set(documents)) != len(documents)):
        raise ValueError("task request requires one to five distinct HTML document IDs")
    # Reject invalid inputs without creating task tables. Both these metadata
    # references and the active rule are checked again after taking the writer.
    _request_samples(frontier, documents, scope)
    identity = {"scope": scope, "goal": goal, "evidence": evidence}
    legacy_id = _id("assess_rule_gap", identity)
    initialize_schema(frontier.db, STORE_SCHEMA, DDL)
    with frontier.db:
        if not frontier.db.in_transaction:
            frontier.db.execute("BEGIN IMMEDIATE")
        samples = _request_samples(frontier, documents, scope)
        incumbent = _active(frontier, scope)
        if incumbent and _scope(incumbent["spec"]) != scope:
            raise ValueError("task scope differs from the incumbent rule scope")
        # The same authoring question can recur after a rule upgrade. Keep
        # retries idempotent within that incumbent, not across all revisions.
        task_id = _id("assess_rule_gap", {**identity, "incumbent": incumbent})
        prior = frontier.db.execute("SELECT body FROM parser_factory_task_requests WHERE id=?", (task_id,)).fetchone()
        if prior is None:
            legacy = frontier.db.execute("SELECT body FROM parser_factory_task_requests WHERE id=?", (legacy_id,)).fetchone()
            if legacy and json.loads(legacy[0])["incumbent"] == incumbent:
                task_id, prior = legacy_id, legacy
        if prior:
            if frontier.db.execute("SELECT 1 FROM parser_factory_task_adoptions WHERE task_id=?", (task_id,)).fetchone():
                return get_task(frontier, task_id)
            task = json.loads(prior[0])
            known = {item["document"] for item in task["documents"]}
            for sample in samples:
                if sample["document"] not in known and len(task["documents"]) < MAX_DOCUMENTS:
                    task["documents"].append(sample)
                    known.add(sample["document"])
        else:
            task = {"schema": SCHEMA, "id": task_id, "kind": "assess_rule_gap", "scope": scope,
                "goal": goal, "incumbent": incumbent, "trigger": {"kind": "explicit_request", "evidence": evidence},
                "documents": samples, "state": "open"}
        frontier.db.execute("""INSERT INTO parser_factory_task_requests VALUES(?,?,?,?) ON CONFLICT(id)
            DO UPDATE SET body=excluded.body""", (task_id, scope["host"], canonical(task).decode(), time.time()))
    return _decorate(frontier, task)


def note_document(frontier, document, source_url):
    """Attach a bounded metadata reference only to an explicitly declared scope."""
    db = frontier.db
    if not _present(db):
        return 0
    rows = db.execute("""SELECT r.id,r.body FROM parser_factory_task_requests r
        LEFT JOIN parser_factory_task_adoptions a ON a.task_id=r.id
        WHERE r.host=? AND a.task_id IS NULL""", (urlsplit(source_url).hostname,)).fetchall()
    added = 0
    for row in rows:
        task = json.loads(row["body"])
        if (len(task["documents"]) >= MAX_DOCUMENTS or not runtime.applies(task["scope"], source_url)
                or any(item["document"] == document for item in task["documents"])
                or _active(frontier, task["scope"]) != task["incumbent"]):
            continue
        sample = _document(frontier, document, "observed")
        if sample["source_url"] != source_url or sample["availability"] != "retained":
            continue
        task["documents"].append(sample)
        db.execute("UPDATE parser_factory_task_requests SET body=? WHERE id=?", (canonical(task).decode(), row["id"]))
        added += 1
    return added


def _derived(frontier, *, include_closed=False):
    db = frontier.db
    if not store._present(db):
        return
    for row in db.execute("""SELECT p.*,r.receipt,r.spec FROM parser_factory_repairs p
        JOIN parser_factory_rules r ON r.rule_id=p.rule_id AND r.revision=p.revision
        ORDER BY p.last_seen DESC,p.rule_id,p.revision,p.error"""):
        if not include_closed and row["state"] != "open":
            continue
        incumbent = _incumbent(row)
        documents = []
        for item in json.loads(row["samples"]):
            try:
                documents.append(_document(frontier, item["document"], "failure"))
            except ValueError:
                documents.append({"document": item["document"], "sha": None, "source_url": item["source_url"],
                                  "role": "failure", "availability": "unavailable"})
        for sample in db.execute("""SELECT document FROM parser_factory_document_runs
            WHERE rule_id=? AND status='ok' ORDER BY recorded DESC,document LIMIT ?""", (row["rule_id"], MAX_DOCUMENTS)):
            if len(documents) >= MAX_DOCUMENTS:
                break
            if any(item["document"] == sample[0] for item in documents):
                continue
            try:
                documents.append(_document(frontier, sample[0], "previous_success"))
            except ValueError:
                continue
        yield {"schema": SCHEMA, "id": _id("triage_rule_input", [row["rule_id"], row["revision"], row["error"]]),
            "kind": "triage_rule_input", "scope": _scope(incumbent["spec"]),
            "goal": {"purpose": "Diagnose the input contract failure before deciding whether a rule change is needed",
                     "requested_fields": _rule_fields(incumbent["spec"])},
            "incumbent": incumbent, "trigger": {"kind": "failed_contract", "error": row["error"],
                "occurrences": row["occurrences"], "template_change_confirmed": False},
            "documents": documents, "state": "open" if row["state"] == "open" else "superseded"}
    for row in db.execute("""SELECT r.* FROM parser_factory_active a JOIN parser_factory_rules r
        ON r.rule_id=a.rule_id AND r.revision=a.revision ORDER BY a.rule_id"""):
        if store._current_engine(json.loads(row["spec"]), row["revision"], json.loads(row["receipt"])):
            continue
        incumbent = _incumbent(row)
        documents = []
        for sample in db.execute("""SELECT document,status FROM parser_factory_document_runs
            WHERE rule_id=? AND revision=? ORDER BY recorded DESC,document LIMIT ?""",
            (row["rule_id"], row["revision"], MAX_DOCUMENTS)):
            try:
                documents.append(_document(frontier, sample["document"], "previous_" + sample["status"]))
            except ValueError:
                continue
        yield {"schema": SCHEMA, "id": _id("revalidate_rule", [row["rule_id"], row["revision"], runtime.ENGINE_VERSION]),
            "kind": "revalidate_rule", "scope": _scope(incumbent["spec"]),
            "goal": {"purpose": "Revalidate this rule under the current parser engine", "requested_fields": _rule_fields(incumbent["spec"])},
            "incumbent": incumbent, "trigger": {"kind": "engine_changed", "engine_version": runtime.ENGINE_VERSION},
            "documents": documents, "state": "open"}


def _rule_fields(spec):
    return sorted({field for channel in spec.get("channels", []) for field in channel.get("fields", {})} or {"url"})


def get_task(frontier, task_id):
    if _present(frontier.db):
        adopted = frontier.db.execute("SELECT body FROM parser_factory_task_adoptions WHERE task_id=?", (task_id,)).fetchone()
        if adopted:
            return _decorate(frontier, json.loads(adopted[0])["task"])
        row = frontier.db.execute("SELECT body FROM parser_factory_task_requests WHERE id=?", (task_id,)).fetchone()
        if row:
            return _decorate(frontier, json.loads(row[0]))
    for task in _derived(frontier, include_closed=True):
        if task["id"] == task_id:
            return _decorate(frontier, task)
    raise ValueError("unknown parser Agent task")


def list_tasks(frontier, limit=50, include_closed=False):
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("task list limit must be 1..1000")
    tasks, seen = [], set()
    def append(task):
        if task["id"] in seen:
            return
        seen.add(task["id"])
        task = _decorate(frontier, task)
        if include_closed or task["state"] in ("open", "adopting"):
            tasks.append(task)
    if _present(frontier.db):
        for row in frontier.db.execute("SELECT body FROM parser_factory_task_adoptions ORDER BY updated,task_id"):
            append(json.loads(row[0])["task"])
            if len(tasks) == limit:
                return tasks
        for row in frontier.db.execute("SELECT body FROM parser_factory_task_requests ORDER BY created,id"):
            append(json.loads(row[0]))
            if len(tasks) == limit:
                return tasks
    for task in _derived(frontier, include_closed=include_closed):
        append(task)
        if len(tasks) == limit:
            break
    return tasks


def _sample_validation(frontier, task, spec, receipt):
    inputs = receipt.get("case_inputs")
    expected_cases = {(item["case_id"], item["split"]) for item in receipt["comparisons"]}
    if (not isinstance(inputs, list) or len(inputs) != len(expected_cases)
            or any(not isinstance(item, dict) or not isinstance(item.get("case_id"), str)
                   or item.get("split") not in ("train", "holdout")
                   or not re.fullmatch(r"[a-f0-9]{64}", str(item.get("input_sha256") or ""))
                   or not isinstance(item.get("source_url"), str) for item in inputs)
            or {(item["case_id"], item["split"]) for item in inputs} != expected_cases):
        raise ValueError("task adoption requires QA case input identities")
    exposed = {item["sha"] for item in task["documents"]}
    if any(item.get("split") == "holdout" and item.get("input_sha256") in exposed for item in inputs):
        raise ValueError("task authoring samples cannot be release holdout cases")
    training = {(item.get("input_sha256"), item.get("source_url")) for item in inputs if item.get("split") == "train"}
    counts, unavailable, verified = Counter(), [], []
    for item in task["documents"]:
        if item["availability"] != "retained":
            unavailable.append(item["document"])
            continue
        if (item["sha"], item["source_url"]) not in training:
            raise ValueError("QA training must cover every retained task sample with its exact URL")
        raw = frontier.db.execute("SELECT bytes FROM bodies WHERE sha=?", (item["sha"],)).fetchone()
        if raw is None or hashlib.sha256(raw[0]).hexdigest() != item["sha"]:
            raise ValueError("task sample changed during adoption")
        result = runtime.run_rule(spec, raw[0], item["source_url"])
        if result["status"] not in ("ok", "empty"):
            raise ValueError("candidate still fails a retained task sample")
        counts[result["status"]] += 1
        verified.append(item["document"])
    if not counts:
        raise ValueError("task adoption needs at least one available, independently labeled sample")
    return {"status_counts": dict(counts), "verified_documents": verified, "unverified_documents": unavailable,
            "all_task_samples_verified": not unavailable}


def _projection(frontier, documents, rule_id, revision):
    encoded = canonical(documents).decode()
    runs = [dict(row) for row in frontier.db.execute("""SELECT document,status,records,new_observations
        FROM parser_factory_document_runs WHERE rule_id=? AND revision=?
        AND document IN (SELECT value FROM json_each(?)) ORDER BY document""", (rule_id, revision, encoded))]
    witnessed = frontier.db.execute("""SELECT count(DISTINCT w.candidate_id) FROM source_candidate_witnesses w
        JOIN observations o USING(parent,resource_id,locator)
        WHERE w.parent IN (SELECT value FROM json_each(?))
        AND json_extract(o.body,'$.parser_rule_id')=? AND json_extract(o.body,'$.parser_rule_revision')=?""",
        (encoded, rule_id, revision)).fetchone()[0]
    return {"scope": "task_sample_documents_for_this_rule_revision", "documents": runs,
            "pending_documents": sorted(set(documents) - {row["document"] for row in runs}),
            "records": sum(row["records"] for row in runs), "new_observations": sum(row["new_observations"] for row in runs),
            "witnessed_candidates": witnessed, "consumer_intake_or_claims": "not_measured"}


def adopt(frontier, task_id, spec, receipt, limit=128):
    """Adopt a validated task result, then use the existing bounded replay lane."""
    if type(limit) is not int or limit < 1:
        raise ValueError("adoption replay limit must be positive")
    spec = runtime.validate_spec(spec)
    revision = store._check_receipt(spec, receipt)
    receipt_digest = _digest(receipt)
    task = get_task(frontier, task_id)
    if _scope(spec) != task["scope"] or task["incumbent"] and spec["id"] != task["incumbent"]["rule_id"]:
        raise ValueError("task adoption cannot change the declared scope or incumbent rule identity")
    initialize_schema(frontier.db, STORE_SCHEMA, DDL)
    store.initialize(frontier.db)
    db = frontier.db
    with db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        prior = db.execute("SELECT * FROM parser_factory_task_adoptions WHERE task_id=?", (task_id,)).fetchone()
        if prior:
            if (prior["rule_id"], prior["revision"], prior["receipt_digest"]) != (spec["id"], revision, receipt_digest):
                raise ValueError("task already has a different adoption receipt")
            saved = json.loads(prior["body"])
            if prior["state"] == "adopted":
                return saved["result"]
            current = _active(frontier, task["scope"])
            if current is None or current["rule_id"] != spec["id"] or current["revision"] != revision:
                raise ValueError("task adoption was superseded by a newer active rule")
        else:
            task = get_task(frontier, task_id)
            if task["state"] != "open" or _active(frontier, task["scope"]) != task["incumbent"]:
                raise ValueError("task incumbent changed; assess the current rule before adopting")
            validation = _sample_validation(frontier, task, spec, receipt)
            saved = {"task": task, "validation": validation, "result": None}
            db.execute("INSERT INTO parser_factory_task_adoptions VALUES(?,?,?,?,?,?,?)",
                       (task_id, spec["id"], revision, receipt_digest, "adopting", canonical(saved).decode(), time.time()))
            # install commits the intent and activation together. If interrupted
            # afterwards, retry resumes replay and cannot overwrite a new rule.
            store.install(frontier, spec, receipt)
    store.project_changes(frontier, limit, rule_id=spec["id"])
    projection = _projection(frontier, saved["validation"]["verified_documents"], spec["id"], revision)
    failed = any(row["status"] not in ("ok", "empty") for row in projection["documents"])
    state = "adopting" if projection["pending_documents"] or failed else "adopted"
    result = {"task_id": task_id, "state": state, "rule_id": spec["id"], "revision": revision,
        "validation": saved["validation"], "projection": projection,
        "resolution": "projection_failed" if failed else "pending_projection" if state == "adopting" else
            "retained_samples_verified" if saved["validation"]["all_task_samples_verified"] else "unavailable_samples_unverified",
        "historical_observations_rewritten": 0, "network_requests": 0}
    saved["result"] = result
    with db:
        db.execute("UPDATE parser_factory_task_adoptions SET state=?,body=?,updated=? WHERE task_id=?",
                   (state, canonical(saved).decode(), time.time(), task_id))
    return result


def adopt_text(queue, job_id, spec, receipt):
    """Bind release QA to one existing, never-claimed source queue job.

    Queue identity continues to name the original source. A claimed or completed
    job is immutable; parser maintenance must not rewrite its task or receipts.
    """
    from .text_qa import bind_task
    db = queue.db
    with db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT task,state,attempts,worker,token,manifest,result_sha FROM source_jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError("text adoption requires an existing exact source job")
        original = json.loads(row["task"])
        bound = bind_task(original, spec, receipt)
        binding = bound["text_rule_release"]
        result = {"job_id": job_id, "rule_id": spec["id"], "revision": binding["revision"],
            "receipt_sha256": binding["receipt_sha256"], "historical_receipts_rewritten": 0,
            "network_requests": 0, "queue_state": row["state"]}
        if original.get("text_rule") == spec and original.get("text_rule_release") == binding:
            return {**result, "adopted": False, "state": "already_adopted"}
        if (row["state"] != "queued" or row["attempts"] != 0 or row["worker"] is not None
                or row["token"] is not None or row["manifest"] is not None or row["result_sha"] is not None):
            raise ValueError("text adoption cannot change a claimed, attempted or completed source task")
        body = canonical({"kind": "text_rule_adoption", "job_id": job_id, "rule_id": spec["id"],
            "revision": binding["revision"], "receipt": receipt,
            "previous_task_sha256": _digest(original), "adopted_task_sha256": _digest(bound)})
        changed = db.execute("""UPDATE source_jobs SET task=? WHERE id=? AND task=?
            AND state='queued' AND attempts=0 AND token IS NULL AND worker IS NULL
            AND manifest IS NULL AND result_sha IS NULL""", (canonical(bound).decode(), job_id, row["task"])).rowcount
        if changed != 1:
            raise ValueError("source task changed while adopting its text rule")
        db.execute("INSERT OR IGNORE INTO source_job_witnesses VALUES(?,?,?)", (job_id, hashlib.sha256(body).hexdigest(), body.decode()))
    return {**result, "adopted": True, "state": "adopted"}


def summary(frontier):
    """Heartbeat facts only: no body reads, task creation or model work."""
    db = frontier.db
    counts = {"explicit_requests": 0, "open_explicit_requests": 0, "adopting": 0, "adopted": 0,
              "superseded_adoptions": 0, "rule_input_diagnostics": 0,
              "revalidation_required": 0}
    if _present(db):
        counts["explicit_requests"] = db.execute("SELECT count(*) FROM parser_factory_task_requests").fetchone()[0]
        counts.update(dict(db.execute("SELECT state,count(*) FROM parser_factory_task_adoptions GROUP BY state")))
        pending = """SELECT count(*) FROM parser_factory_task_requests r
            LEFT JOIN parser_factory_task_adoptions a ON a.task_id=r.id"""
        if store._present(db):
            pending += """ LEFT JOIN parser_factory_active x ON x.host=r.host
                AND x.page_type=json_extract(r.body,'$.scope.page_type') WHERE a.task_id IS NULL AND
                ((json_type(r.body,'$.incumbent')='null' AND x.rule_id IS NULL) OR
                 (x.rule_id=json_extract(r.body,'$.incumbent.rule_id') AND x.revision=json_extract(r.body,'$.incumbent.revision')))"""
            superseded = db.execute("""SELECT count(*) FROM parser_factory_task_adoptions a
                LEFT JOIN parser_factory_active x ON x.rule_id=a.rule_id
                WHERE a.state='adopting' AND x.revision IS NOT a.revision""").fetchone()[0]
            counts["superseded_adoptions"] = superseded
            counts["adopting"] -= superseded
        else:
            pending += " WHERE a.task_id IS NULL"
        counts["open_explicit_requests"] = db.execute(pending).fetchone()[0]
    if store._present(db):
        counts["rule_input_diagnostics"] = db.execute("""SELECT count(*) FROM parser_factory_repairs p
            JOIN parser_factory_active a ON a.rule_id=p.rule_id AND a.revision=p.revision WHERE p.state='open'""").fetchone()[0]
        counts["revalidation_required"] = db.execute("""SELECT count(*) FROM parser_factory_active a
            JOIN parser_factory_rules r ON r.rule_id=a.rule_id AND r.revision=a.revision
            WHERE json_extract(r.receipt,'$.engine_version') IS NOT ?""", (runtime.ENGINE_VERSION,)).fetchone()[0]
    return {"schema": SCHEMA, **counts, "execution": "external_research_agent", "network_requests": 0}
