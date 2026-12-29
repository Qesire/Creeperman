"""Read-only weighted, non-explicit annual queue diagnostics; no bodies, no network.

Use report("state") on the controller. An optional emit callback receives private
detail per target with a request or recorded attempt. Only aggregates go to stdout.
The cohort reflects current queue priority. These are operational counts, not EED.
"""
import argparse
from collections import Counter
from contextlib import closing
from itertools import groupby
import json
from math import ceil
from pathlib import Path
import sqlite3
import time
from urllib.parse import parse_qs, urlsplit


TARGETS = """
SELECT t.id,t.hostname,t.year,t.state,t.created,t.due,t.attempts,t.result,
       r.receipt,a.ref,a.attempt_id,a.issued,a.expires,a.reported,a.cost,a.origin,
       u.frame,u.url,u.meta,u.requests,u.sha256
FROM targets t INDEXED BY ranked_targets
LEFT JOIN resolutions r ON r.target=t.id
LEFT JOIN network.attempts a INDEXED BY annual_origin ON a.hostname=t.hostname AND a.year=t.year
LEFT JOIN network.annual_attempt u ON u.id=a.ref
WHERE t.state=? AND t.explicit=0 AND t.priority>=8
ORDER BY t.priority DESC,t.due,t.id
"""


def _states(db):
    # Seek to the next state instead of scanning all unweighted targets.
    state = db.execute("SELECT min(state) FROM targets").fetchone()[0]
    while state is not None:
        yield state
        state = db.execute("SELECT min(state) FROM targets WHERE state>?", (state,)).fetchone()[0]


def _times(values):
    if not values:
        return {"count": 0}
    values.sort()
    return dict(count=len(values), p50=round(values[ceil(.5*len(values))-1], 3),
                p95=round(values[ceil(.95*len(values))-1], 3), maximum=round(values[-1], 3))


def _request(row, now, scope, counts, responses):
    cost = json.loads(row["cost"] or "{}")
    meta = json.loads(row["meta"] or "{}")
    params = parse_qs(urlsplit(row["url"] or "").query)
    page = ("count" if "showNumPages" in params else
            "page-" + params["page"][0] if "page" in params else "unpaged")
    counts["reservations"] += 1
    if row["frame"] != scope:
        counts["missing_or_other_scope"] += 1
    if row["reported"] is None:
        outcome = "reserved" if row["expires"] > now else "expired_unreported"
    else:
        outcome = meta.get("state", "missing_response")
        if meta.get("http_status") is not None:
            outcome += "_" + str(meta["http_status"])
        if cost.get("unknown") or row["requests"] is None:
            counts["unknown_cost"] += 1
        if row["requests"] != cost.get("requests"):
            counts["cost_mismatch"] += 1
        counts["charged_requests"] += row["requests"] or 0
        counts["charged_bytes"] += cost.get("bytes", 0)
        if "hops" not in meta:
            counts["legacy_without_hops"] += 1
    hops = Counter(h["endpoint"] for h in meta.get("hops", ()))
    counts["cdx_hops"] += hops["cdx"]
    counts["robots_hops"] += hops["robots"]
    responses[outcome] += 1
    return dict(id=row["ref"], attempt=row["attempt_id"], issued=row["issued"], reported=row["reported"],
                expires=row["expires"], page=page, reported_pages=meta.get("cdx_pages"), outcome=outcome,
                requests=row["requests"], hops=dict(hops), origin=json.loads(row["origin"]),
                response_sha256=row["sha256"], current_scope=row["frame"] == scope)


def report(state="state", *, now=None, emit=None):
    directory = Path(state).resolve() / "annual"
    now = time.time() if now is None else now
    states, waiting, reasons, retry, last = (Counter() for _ in range(5))
    counts, responses, operations = Counter(), Counter(), Counter()
    first_latency, no_check, overdue = [], [], []
    with closing(sqlite3.connect((directory / "followup.sqlite").as_uri()+"?mode=ro", uri=True,
                                 timeout=3)) as db:
        db.row_factory = sqlite3.Row
        db.execute("ATTACH DATABASE ? AS network", ((directory / "annual.sqlite").as_uri()+"?mode=ro",))
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        kind, authority, scope, _ = json.loads(db.execute(
            "SELECT value FROM identity WHERE name='annual-sources-v1'").fetchone()[0])
        network = json.loads(db.execute(
            "SELECT value FROM network.identity WHERE name='annual-network-v1'").fetchone()[0])
        if (kind, authority["id"], scope) != (network[0], network[1], network[3]):
            raise ValueError("annual authority or query scope mismatch")
        for status in _states(db):
            for _, rows in groupby(db.execute(TARGETS, (status,)), key=lambda row: row["id"]):
                items = list(rows)
                row = items[0]
                result = json.loads(row["result"] or "{}")
                events = sorted((_request(r, now, scope, operations, responses)
                                 for r in items if r["ref"] is not None), key=lambda x: (x["issued"], x["id"]))
                states[status] += 1
                counts["targets"] += 1
                counts["scheduler_attempted"] += int(row["attempts"] > 0)
                counts["with_reservation"] += bool(events)
                counts["with_reported_charge"] += any(e["requests"] for e in events)
                counts["with_cdx_hop"] += any(e["hops"].get("cdx") for e in events)
                counts["with_resolution"] += int(row["receipt"] is not None)
                if events:
                    first_latency.append(events[0]["issued"] - row["created"])
                if status == "pending":
                    due = row["due"] <= now
                    lane = "retry" if row["attempts"] else "first"
                    waiting[lane + ("_due" if due else "_backoff")] += 1
                    if not events:
                        no_check.append(now - row["created"])
                    if row["attempts"] and due:
                        overdue.append(now - row["due"])
                    reason = result.get("reason") or "unspecified"
                    reasons[reason] += 1
                    if row["attempts"]:
                        retry[reason] += 1
                    if events:
                        last[events[-1]["page"] + "/" + events[-1]["outcome"]] += 1
                if emit and (events or row["attempts"]):
                    emit(dict(id=row["id"], hostname=row["hostname"], year=row["year"], state=status,
                              created=row["created"], due=row["due"], attempts=row["attempts"],
                              reason=result.get("reason"), query_scope_complete=result.get("query_scope_complete"),
                              completed_pages=result.get("completed_pages"), request_ids=result.get("request_ids"),
                              resolution=json.loads(row["receipt"]) if row["receipt"] else None, events=events))
    return dict(at=now, data_kind=kind, counts=dict(counts), states=dict(states),
                pending=dict(waiting), pending_reason=dict(reasons), retry_reason=dict(retry),
                pending_last_request=dict(last), operations=dict(operations), responses=dict(responses),
                first_reservation_s=_times(first_latency), pending_without_reservation_s=_times(no_check),
                due_retry_wait_s=_times(overdue))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path("state"))
    args = parser.parse_args()
    print(json.dumps(report(args.state), sort_keys=True))


if __name__ == "__main__":
    main()
