"""Read-only annual queue diagnostics. No network or response bodies in output.

Use report("state") on the controller. An optional emit callback receives private
detail per target with a request or recorded attempt. Only aggregates go to stdout.
By default the cohort reflects current priority. --save-unreserved freezes
pending keys without a reservation. --cohort follows those same keys later.
First publication and current export eligibility are separate measurements.
"""
import argparse
from collections import Counter
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
from itertools import groupby
import json
from math import ceil
import os
from pathlib import Path
import sqlite3
import time
from urllib.parse import parse_qs, urlsplit


TARGETS = """
SELECT t.id,t.hostname,t.year,t.state,t.created,t.due,t.attempts,t.result,t.explicit,t.priority,
       r.receipt,a.ref,a.attempt_id,a.issued,a.expires,a.reported,a.cost,a.origin,
       u.frame,u.url,u.meta,u.requests,u.sha256
FROM targets t INDEXED BY ranked_targets
LEFT JOIN resolutions r ON r.target=t.id
LEFT JOIN network.attempts a INDEXED BY annual_origin ON a.hostname=t.hostname AND a.year=t.year
LEFT JOIN network.annual_attempt u ON u.id=a.ref
WHERE t.state=? AND t.explicit=0 AND t.priority>=8
ORDER BY t.priority DESC,t.due,t.id
"""
BY_KEY = TARGETS.partition("WHERE t.state=")[0].replace(" INDEXED BY ranked_targets", "") + """
WHERE t.hostname=? AND t.year=?"""


def _sample(db, cohort, identity, changes):
    if cohort is None:
        for status in _states(db):
            yield status, db.execute(TARGETS, (status,))
        return
    if cohort.get("identity") != identity:
        raise ValueError("foreign cohort identity")
    seen = set()
    for key in cohort["keys"]:
        name, year, target, priority = key
        if (name, year) in seen:
            raise ValueError("duplicate cohort key")
        seen.add((name, year))
        rows = db.execute(BY_KEY, (name, year)).fetchall()
        if not rows or rows[0]["id"] != target:
            changes["missing_or_replaced"] += 1
            continue
        row = rows[0]
        changes["became_explicit"] += bool(row["explicit"])
        changes["priority_changed"] += row["priority"] != priority
        changes["boost_removed"] += row["priority"] < 8
        yield row["state"], rows


def _publication(db, root, authority):
    pointer = root / "current-reviewed.json"
    if not pointer.exists():
        return None
    head = json.loads(pointer.read_bytes())
    if head["authority"] != authority:
        raise ValueError("foreign publication authority")
    revision = head.get("revision")
    if revision is None:
        return None
    db.execute("ATTACH DATABASE ? AS book", ((root / "ledger.sqlite").as_uri()+"?mode=ro",))
    if not db.execute("SELECT 1 FROM book.source_reviewed_publications WHERE revision=? AND sha256=?",
                      (revision, head["sha256"])).fetchone():
        raise ValueError("unbound publication revision")
    return revision


def _first(db, revision, row, result, events):
    """Join original first credit to the matching annual request chain.

    This checks retained identifiers and costs. Full response replay and
    export qualification remain separate in frozen_reconciliation.py.
    """
    if revision is None:
        return None
    key = row["hostname"], row["year"]
    seen = db.execute("""SELECT s.first_batch,s.weight,s.prior,p.revision,h.created AS published
                      FROM book.discovery_seen s JOIN book.source_reviewed_publication_batches p
                      ON p.batch_id=s.first_batch JOIN book.source_reviewed_publications h USING(revision)
                      WHERE s.hostname=? AND s.year=? AND p.revision<=?""",
                      (*key, revision)).fetchone()
    if not seen:
        return None
    first = dict(seen)
    first["channel"] = "prior" if seen["prior"] else "other"
    if seen["prior"]:
        return first
    receipt = json.loads(row["receipt"] or "{}")
    proof = db.execute("""SELECT record FROM book.discovery_reviewed_records
        WHERE batch_id=? AND hostname=? AND year=? ORDER BY evidence_id LIMIT 1""",
                       (seen["first_batch"], *key)).fetchone()
    if not proof:
        first["channel"] = "unlinked"
        return first
    record = json.loads(proof[0])
    if record.get("reviewer") != "d140-exact-archive-v2":
        if record.get("reviewer") == "D141/printed-site-v1":
            first["channel"] = "printed"
        return first
    first["channel"] = "annual_unlinked"
    locator = record.get("record_locator") or {}
    source = record.get("discovery_origin") or {}
    ids = result.get("request_ids") or []
    paid = {e["id"]:e for e in events if e["current_scope"] and e["paid_response"]}
    page = paid.get(locator.get("attempt"))
    raw = (json.dumps(source, ensure_ascii=False, sort_keys=True, separators=(",", ":"))+"\n").encode()
    def bound(event):
        origin = event["origin"]
        return event["issued"] <= event["reported"] <= seen["published"] and db.execute(
            """SELECT 1 FROM origins WHERE target=? AND batch=? AND version=? AND line=? AND sha256=?""",
            (row["id"], origin.get("batch"), origin.get("version"), origin.get("line"),
             origin.get("sha256"))).fetchone()
    if (receipt.get("settlement_id") == seen["first_batch"] and receipt.get("new_count") == 1
            and receipt.get("evidence_id") == record["evidence_id"]
            and (record.get("hostname"), record.get("year")) == key
            and (source.get("hostname"), source.get("year")) == key
            and source.get("job") == receipt.get("batch")
            and result.get("query_scope_complete") is True and result.get("first_witness")
            and ids and ids == locator.get("request_ids") and set(ids) <= paid.keys()
            and all(bound(paid[i]) for i in ids)
            and page and page["id"] in ids and page["response_sha256"] == record.get("source_sha256")
            and db.execute("""SELECT 1 FROM origins WHERE target=? AND batch=? AND version=?
                AND line=? AND sha256=?""", (row["id"], source["job"], receipt.get("review"),
                                            source.get("parser_record_line"), sha256(raw).hexdigest())).fetchone()):
        first["channel"] = "annual"
    return first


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
    paid = (row["reported"] is not None and not cost.get("unknown") and row["requests"]
            and row["requests"] == cost.get("requests") and row["sha256"] and outcome == "received_200")
    return dict(id=row["ref"], attempt=row["attempt_id"], issued=row["issued"], reported=row["reported"],
                expires=row["expires"], page=page, reported_pages=meta.get("cdx_pages"), outcome=outcome,
                requests=row["requests"], hops=dict(hops), origin=json.loads(row["origin"]),
                paid_response=bool(paid), response_sha256=row["sha256"], current_scope=row["frame"] == scope)


def _partial(db, row, pages):
    """Optional local replay of retained data pages. Never infer a complete year."""
    from creeperman import annual, cdx
    for event in pages:
        identity = event["id"]
        frame, url, raw = db.execute("SELECT frame,url,body FROM network.annual_attempt WHERE id=?",
                                     (identity,)).fetchone()
        params = cdx.annual_params(row["hostname"], row["year"])
        if event["page"] == "unpaged":
            params.pop("pageSize", None)
        else:
            params["page"] = event["page"].removeprefix("page-")
        if (frame != cdx.QUERY_SCOPE or url not in annual.request_urls(params) or raw is None
                or sha256(raw).hexdigest() != event["response_sha256"]):
            return "unbound_partial_page"
        try:
            seen, witness = annual.read_page(raw, row["hostname"], row["year"])
        except (ValueError, TypeError, RecursionError):
            return "invalid_partial_page"
        event["matching_rows"] = seen
        if witness:
            return "partial_positive"
    return "partial_no_match"


def report(state="state", *, now=None, emit=None, cohort=None, capture=None, replay_partial=False):
    if cohort is not None and capture is not None:
        raise ValueError("cannot replace a fixed cohort")
    directory = Path(state).resolve() / "annual"
    now = time.time() if now is None else now
    states, waiting, reasons, retry, last = (Counter() for _ in range(5))
    counts, responses, operations = Counter(), Counter(), Counter()
    progress, changes, published = Counter(), Counter(), Counter()
    credit, first_cdx, selected = Decimal(0), [], []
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
        revision = _publication(db, directory.parent / "consumer/authority", authority["id"])
        identity = [kind, authority["id"], scope]
        for status, records in _sample(db, cohort, identity, changes):
            for _, rows in groupby(records, key=lambda row: row["id"]):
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
                first = _first(db, revision, row, result, events)
                if first:
                    published[first["channel"]] += 1
                    if first["channel"] == "annual":
                        credit += Decimal(first["weight"])
                sent = next((e for e in events if e["current_scope"] and e["hops"].get("cdx")), None)
                if sent:
                    first_cdx.append(sent["issued"] - row["created"])
                received = [e for e in events if e["paid_response"] and e["current_scope"]]
                pages = [e for e in received if e["page"] != "count"]
                if result.get("query_scope_complete") is True:
                    progress["complete_positive" if result.get("first_witness") else "complete_negative"] += 1
                elif pages:
                    progress[_partial(db, row, pages) if replay_partial else "received_incomplete"] += 1
                elif received:
                    progress["page_count_only"] += 1
                elif sent:
                    progress["cdx_no_retained_page"] += 1
                elif any(e["requests"] for e in events):
                    progress["charge_no_confirmed_cdx"] += 1
                else:
                    progress["reservation_no_confirmed_charge" if events else "no_reservation"] += 1
                if events:
                    first_latency.append(events[0]["issued"] - row["created"])
                if status == "pending":
                    due = row["due"] <= now
                    lane = "retry" if row["attempts"] else "first"
                    waiting[lane + ("_due" if due else "_backoff")] += 1
                    if not events:
                        no_check.append(now - row["created"])
                        if capture is not None:
                            selected.append([row["hostname"],row["year"],row["id"],row["priority"]])
                    if row["attempts"] and due:
                        overdue.append(now - row["due"])
                    reason = result.get("reason") or "unspecified"
                    reasons[reason] += 1
                    if row["attempts"]:
                        retry[reason] += 1
                    if events:
                        last[events[-1]["page"] + "/" + events[-1]["outcome"]] += 1
                if emit and (cohort is not None or events or row["attempts"]):
                    emit(dict(id=row["id"], hostname=row["hostname"], year=row["year"], state=status,
                              created=row["created"], due=row["due"], attempts=row["attempts"],
                              reason=result.get("reason"), query_scope_complete=result.get("query_scope_complete"),
                              completed_pages=result.get("completed_pages"), request_ids=result.get("request_ids"),
                              resolution=json.loads(row["receipt"]) if row["receipt"] else None,
                              first_publication=first, priority=row["priority"], explicit=row["explicit"], events=events))
    if capture is not None:
        capture(dict(identity=identity, at=now, keys=selected))
    return dict(at=now, data_kind=kind, counts=dict(counts), states=dict(states),
                cohort_at=cohort["at"] if cohort is not None else None, changes=dict(changes),
                progress=dict(progress), first_cdx_reservation_s=_times(first_cdx),
                publication_revision=revision, first_publication=dict(published),
                annual_first_weight=str(credit) if revision is not None else None,
                pending=dict(waiting), pending_reason=dict(reasons), retry_reason=dict(retry),
                pending_last_request=dict(last), operations=dict(operations), responses=dict(responses),
                first_reservation_s=_times(first_latency), pending_without_reservation_s=_times(no_check),
                due_retry_wait_s=_times(overdue))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path("state"))
    parser.add_argument("--replay-partial", action="store_true", help="use installed reader for unfinished pages")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--cohort", type=Path)
    group.add_argument("--save-unreserved", type=Path)
    args = parser.parse_args()
    def save(sample):
        with open(args.save_unreserved, "x", encoding="utf-8",
                  opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
            json.dump(sample, stream, separators=(",",":"))
    print(json.dumps(report(args.state, replay_partial=args.replay_partial,
                            cohort=json.loads(args.cohort.read_bytes()) if args.cohort else None,
                            capture=save if args.save_unreserved else None), sort_keys=True))


if __name__ == "__main__":
    main()
