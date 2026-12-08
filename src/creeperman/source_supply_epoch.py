"""Execute a witnessed catalog page selected by a v2 discovery epoch."""
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from . import source_frontier, source_http_transport, source_supply_planner
from .core import canonical, sha, url_host
from .discovery_epoch import CATALOG_PAGE_SCOPE, provider_for, verify_assets

SCHEMA = "catalog-page-execution-v1"


def is_catalog(plan):
    return plan["coverage"]["record_locator"].startswith(CATALOG_PAGE_SCOPE)


def _artifact(directory, body, suffix=".json"):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (hashlib.sha256(body).hexdigest() + suffix)
    if path.exists():
        if path.read_bytes() != body:
            raise ValueError("content-addressed catalog artifact changed")
        return path
    temporary = None
    try:
        with NamedTemporaryFile(dir=directory, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return path


# Keep the revision of the loaded executor for the life of this process.
# Reading installed files for each reservation could identify newer on-disk
# code while an older process is still draining work.
OPERATOR = canonical({"schema": SCHEMA, "components": {
    Path(path).name: sha(Path(path)) for path in (
        __file__, source_frontier.__file__, source_http_transport.__file__, source_supply_planner.__file__)}})


def _catalog_input(db, task_id):
    task = db.execute("SELECT * FROM tasks WHERE id=? AND action='search'", (task_id,)).fetchone()
    if not task or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_supply_choices'").fetchone():
        raise ValueError("select a witnessed source supply search task")
    spec = json.loads(task["spec"])
    if spec.get("revisit") is not None or source_frontier.digest(spec) != task_id:
        raise ValueError("catalog page must have an exact initial, continuation or retry task identity")
    row = db.execute("""SELECT c.body FROM source_supply_plans p
        JOIN source_supply_choices c ON c.plan_id=p.id WHERE p.provider=? AND p.query=?""",
        (spec["provider"], spec["key"])).fetchone()
    if not row:
        raise ValueError("select a witnessed source supply search task")
    receipt = json.loads(row[0])
    chosen = next(item for item in receipt["compared"] if item["operation_id"] == receipt["chosen"])
    return task, {"schema": "catalog-page-input-v1", "task_id": task_id, "spec": spec,
                  "url": source_frontier.endpoint(spec), "operation_id": receipt["chosen"],
                  "recipe": chosen["operation"]["scope"]["recipe"], "witness": chosen["witness"]}


def _action(recorder, action_id):
    row = recorder.db.execute("SELECT * FROM discovery_epoch_actions WHERE epoch_id=? AND action_id=?",
                              (recorder.id, action_id)).fetchone()
    if not row:
        raise ValueError("declare the catalog action first")
    return row


def fetch_for_action(recorder, action_id, user_agent):
    plan = json.loads(_action(recorder, action_id)["plan"])
    bound = plan["cost_bound"]
    if not is_catalog(plan) or bound["bytes"] < 2:
        raise ValueError("action is not a declared catalog page")
    # One lookahead byte detects a response cut at the byte ceiling. Leave
    # time in the reservation for projecting and retaining the catalog result.
    wall_seconds = bound["wall_millis"] / 1000
    return source_frontier.http_fetcher(user_agent, max_bytes=bound["bytes"] - 1,
                                       request_seconds=wall_seconds * .8)


def _validate_pending(recorder, task, body):
    db = recorder.db
    if task["state"] != "queued" or db.execute("SELECT 1 FROM attempts WHERE task_id=?", (task["id"],)).fetchone():
        raise ValueError("catalog page already attempted or no longer queued")
    if source_frontier.catalog_relevance.evaluate(db, task)["allowed"] is not True:
        raise ValueError("catalog page no longer has current source authority")
    lane = recorder.context().get("provider_lane")
    if lane and provider_for(url_host(body["url"])) != lane["provider"]:
        raise ValueError("catalog page lies outside the epoch provider allocation")


def declare(recorder, action_id, task_id, directory, byte_bound, wall_millis):
    if recorder.context().get("strategy_version") != 2:
        raise ValueError("initialize a v2 epoch first")
    if type(byte_bound) is not int or byte_bound < 2 or type(wall_millis) is not int or wall_millis < 1:
        raise ValueError("catalog action needs at least two response bytes and a positive wall bound")
    task, body = _catalog_input(recorder.db, task_id)
    _validate_pending(recorder, task, body)
    directory = directory.resolve()
    return recorder.declare(action_id, node_id="catalog:" + task_id,
        input_path=_artifact(directory, canonical(body)), operator_path=_artifact(directory, OPERATOR),
        record_locator=CATALOG_PAGE_SCOPE + task_id, capture_or_edition=str(body["recipe"]["year"]) + " catalog query",
        initial=True, cost_bound={"requests": 1, "bytes": byte_bound, "wall_millis": wall_millis},
        operation_kind="discovery")


def _binding(recorder, row, plan):
    task_id = plan["coverage"]["record_locator"].removeprefix(CATALOG_PAGE_SCOPE)
    task, body = _catalog_input(recorder.db, task_id)
    assets = json.loads(row["assets"])
    if (row["operation_kind"] != "discovery" or row["node_id"] != "catalog:" + task_id
            or plan["locator"] != body["url"] or plan["cost_bound"]["requests"] != 1
            or plan["cost_bound"]["bytes"] < 2 or plan["cost_bound"]["wall_millis"] < 1
            or Path(assets["input"]["path"]).read_bytes() != canonical(body)):
        raise ValueError("catalog action does not bind its exact witnessed page")
    return task, body, assets


def reserve(recorder, plan):
    """Fence the selected page in the same transaction as the v2 choice."""
    row = _action(recorder, plan["id"])
    task, body, assets = _binding(recorder, row, plan)
    verify_assets(assets)
    if Path(assets["operator"]["path"]).read_bytes() != OPERATOR:
        raise ValueError("catalog executor differs from the predeclared operator")
    _validate_pending(recorder, task, body)
    if recorder.db.execute("SELECT 1 FROM catalog_epoch_reservations WHERE task_id=?", (task["id"],)).fetchone():
        raise ValueError("catalog page already reserved by a discovery epoch")
    recorder.db.execute("""INSERT INTO catalog_epoch_reservations
        (task_id,epoch_id,action_id,reserved_at) VALUES(?,?,?,?)""",
                        (task["id"], recorder.id, plan["id"], source_frontier.utc()))


def _observed(recorder, row, plan):
    task, body, assets = _binding(recorder, row, plan)
    db = recorder.db
    saved = db.execute("""SELECT r.reserved_at,a.started,a.ended,a.status,a.url,a.http_status,a.sha,
            b.bytes AS payload,c.requests,c.received_bytes,c.elapsed_seconds,c.provenance
        FROM catalog_epoch_reservations r JOIN attempts a USING(task_id)
        LEFT JOIN bodies b ON b.sha=a.sha
        LEFT JOIN discovery_cost_events c ON c.event_id='catalog:' || a.task_id
        WHERE r.task_id=? AND r.epoch_id=? AND r.action_id=?""",
        (task["id"], recorder.id, plan["id"])).fetchone()
    if not saved or saved["ended"] is None or saved["requests"] is None:
        return None
    observed = dict(saved)
    provenance = json.loads(observed.pop("provenance"))
    payload = observed.pop("payload") or b""
    elapsed = observed.pop("elapsed_seconds")
    if (observed["url"] != body["url"] or observed["requests"] != 1
            or not datetime.fromisoformat(observed["reserved_at"]) <= datetime.fromisoformat(observed["started"])
                <= datetime.fromisoformat(observed["ended"])
            or provenance != {"task_id": task["id"], "http_status": observed["http_status"],
                              "response_sha256": observed["sha"]}
            or observed["received_bytes"] != len(payload) or elapsed is None or not math.isfinite(elapsed)
            or elapsed < 0 or (observed["sha"] or None) != (hashlib.sha256(payload).hexdigest() if payload else None)):
        raise ValueError("catalog attempt, receipt cost or retained response bytes disagree")
    observed["elapsed_seconds"] = elapsed
    complete = observed["status"] == "parsed" and bool(payload) and observed["http_status"] == 200
    coverage = plan["coverage"]
    actual = {"schema": SCHEMA, "task_id": task["id"], "catalog_attempt": observed,
              "cost": {"requests": 1, "bytes": len(payload), "wall_millis": math.ceil(elapsed * 1000)},
              "operation": {"kind": "discovery", "scope_id": coverage["record_locator"],
                            "input_sha256": coverage["input_sha256"], "operator_sha256": coverage["operator_revision"],
                            "complete": complete},
              "outputs": {observed["sha"] + ".response.json": observed["sha"]} if complete else {}}
    if lane := recorder.context().get("provider_lane"):
        actual["provider_execution"] = {
            "window_sha256": lane["window_sha256"], "epoch_id": recorder.id, "action_id": plan["id"],
            "requests_by_host": {url_host(observed["url"]): 1}}
    reason = None if complete else "catalog page " + observed["status"]
    return actual, payload, reason, Path(assets["input"]["path"]).parent


def validate_execution(recorder, row, plan, receipt, raw, reason, batch_id):
    observed = _observed(recorder, row, plan)
    if observed is None:
        raise ValueError("catalog action requires a finished measured attempt")
    expected, _, expected_reason, directory = observed
    expected_name = hashlib.sha256(raw).hexdigest() + ".execution.json"
    if batch_id or reason != expected_reason or raw != canonical(expected) or receipt != directory / expected_name:
        raise ValueError("execution receipt does not match the reserved catalog attempt")


def _block(recorder, action_id, requests, *, status, cost):
    # An unknown or over-budget cost cannot be replayed. Keep the physical
    # attempt and release the cross-epoch reservation without a reward event.
    body = {"status": status, "cost": cost}
    with recorder.db:
        recorder.db.execute("""UPDATE catalog_epoch_reservations SET blocked=?
            WHERE epoch_id=? AND action_id=? AND blocked IS NULL""",
            (canonical(body).decode(), recorder.id, action_id))
    return {"action_id": action_id, **body, "catalog_requests_this_run": requests}


def bound_response(plan, result):
    if len(result["body"]) >= plan["cost_bound"]["bytes"] and result["status"] == "received":
        return {**result, "status": "truncated"}
    return result


def seal_attempt(recorder, action_id, *, requests=0):
    """Seal a finished attempt, including one retained before a restart."""
    row = _action(recorder, action_id)
    plan = json.loads(row["plan"])
    if row["outcome"]:
        return {"status": "sealed", "outcome": json.loads(row["outcome"]), "catalog_requests_this_run": 0}
    if blocked := recorder.catalog_block():
        return {**blocked, "catalog_requests_this_run": 0}
    observed = _observed(recorder, row, plan)
    if observed is None:
        return _block(recorder, action_id, requests, status="catalog_attempt_cost_unavailable", cost=None)
    actual, payload, reason, directory = observed
    if any(actual["cost"][key] > value for key, value in plan["cost_bound"].items()):
        return _block(recorder, action_id, requests, status="catalog_attempt_exceeded_reservation",
                      cost=actual["cost"])
    if actual["outputs"]:
        _artifact(directory, payload, ".response.json")
    receipt = _artifact(directory, canonical(actual), ".execution.json")
    outcome = recorder.finish(action_id, receipt, reason=reason)
    return {"status": "sealed", "outcome": outcome, "catalog_requests_this_run": requests}


def start_attempt(recorder, action_id, *, fetch, interval, waiting, **bounds):
    row = _action(recorder, action_id)
    plan = json.loads(row["plan"])
    task, _, assets = _binding(recorder, row, plan)
    verify_assets(assets)
    if Path(assets["operator"]["path"]).read_bytes() != OPERATOR:
        raise ValueError("catalog executor differs from the predeclared operator")
    recorder.f.configure_http_limits(fetch)
    return recorder.f.start_catalog_request([task["provider"]], interval=interval,
        epoch_task_id=task["id"], waiting=waiting, **bounds)


def execute(recorder, action_id, *, fetch, interval=0):
    """Run or recover one reserved page while the caller owns the catalog lock."""
    row = _action(recorder, action_id)
    plan = json.loads(row["plan"])
    if not is_catalog(plan):
        raise ValueError("action is not a declared catalog page")
    if row["outcome"]:
        return {"status": "sealed", "outcome": json.loads(row["outcome"]), "catalog_requests_this_run": 0}
    if blocked := recorder.catalog_block():
        return {**blocked, "catalog_requests_this_run": 0}
    task, _, assets = _binding(recorder, row, plan)
    verify_assets(assets)
    if not 0 <= interval <= 3600:
        raise ValueError("catalog interval must be between 0 and 3600 seconds")
    reservation = recorder.db.execute("""SELECT 1 FROM catalog_epoch_reservations
        WHERE task_id=? AND epoch_id=? AND action_id=?""", (task["id"], recorder.id, action_id)).fetchone()
    if not reservation:
        raise ValueError("select the catalog action with the v2 policy before executing it")
    requests = 0
    if not recorder.db.execute("SELECT 1 FROM attempts WHERE task_id=?", (task["id"],)).fetchone():
        waiting = []
        started = start_attempt(recorder, action_id, fetch=fetch, interval=interval, waiting=waiting)
        if not started:
            state = recorder.db.execute("SELECT state FROM tasks WHERE id=?", (task["id"],)).fetchone()[0]
            return {"status": "catalog_page_not_ready", "catalog_state": state,
                    "waiting": waiting, "catalog_requests_this_run": 0}
        selected, url = started
        result = bound_response(plan, source_frontier.fetch_catalog_response(url, fetch))
        recorder.f.complete_catalog_response(selected, result)
        requests = 1
    return seal_attempt(recorder, action_id, requests=requests)
