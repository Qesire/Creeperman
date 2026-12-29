"""Read the last published hour after each edition pass. No authority to dispatch or settle."""
from collections import defaultdict
from contextlib import closing
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
from tempfile import NamedTemporaryFile
import time


def read(path):
    db = sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro", uri=True, timeout=2)
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def original(frontier, reviews, approval, published):
    if not approval or not re.fullmatch("[a-f0-9]{64}", approval):
        return None
    try:
        doc = json.loads((reviews/approval/"approved.json").read_bytes())
        raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if hashlib.sha256(raw.encode()).hexdigest() != approval:
            return None
        row = frontier.execute("""SELECT a.issued,t.provider FROM batches b
            JOIN attempts a ON a.attempt_id=b.attempt_id JOIN tasks t ON t.task_id=a.task_id
            WHERE b.batch_id=? AND a.outcome='complete' AND a.issued<=a.reported AND a.reported<=?""",
            (doc["batch"], published)).fetchone()
        return tuple(row) if row else None
    except (OSError, ValueError, KeyError, TypeError):
        return None


def account(ledger, frontier, reviews, now):
    start = now-3600
    rows = ledger.execute("""SELECT s.weight, p.created, c.approval
        FROM discovery_seen s JOIN source_reviewed_publication_batches j ON s.first_batch=j.batch_id
        JOIN source_reviewed_publications p ON j.revision=p.revision
        LEFT JOIN d140_edition_credit c ON c.batch_id=j.batch_id
        WHERE s.prior=0 AND p.created>? AND p.created<=?""", (start, now))
    cache = {}
    groups = {"all": [], "issued_in_hour": [], "issued_earlier": [], "unattributed": []}
    sources = defaultdict(list)
    for weight, published, approval in rows:
        w = Decimal(weight)
        groups["all"].append(w)
        if approval not in cache:
            cache[approval] = original(frontier, reviews, approval, published)
        linked = cache[approval]
        if linked is None:
            groups["unattributed"].append(w)
            continue
        issued, provider = linked
        groups["issued_in_hour" if issued > start else "issued_earlier"].append(w)
        sources[provider].append(w)

    def totals(items):
        return {k: dict(host_years=len(ws), net_eed=str(sum(ws, Decimal(0)))) for k,ws in items.items()}
    return dict(start_exclusive=start, end_inclusive=now, **totals(groups), providers=totals(sources))


def service_limits(frontier, now, names):
    limits = {}
    for name in names:
        row = frontier.execute("""SELECT policy,window,requests,bytes,next_epoch,busy_until FROM providers
            WHERE provider=?""", (name,)).fetchone()
        if not row:
            continue
        policy, window, used, size, due, busy = row
        rule = json.loads(policy)
        span = rule["window_seconds"]
        current = int(now//span)
        flags = []
        if current > window:
            used = size = 0
        elif current < window:
            flags.append("clock")
        budget = rule["requests"]
        volume = rule["bytes"]
        ready = list(frontier.execute("""SELECT t.requests_max,t.bytes_max,count(*) FROM published p
            JOIN tasks t ON p.task=t.task_id WHERE p.provider=? AND t.state='READY'
            GROUP BY t.requests_max,t.bytes_max""", (name,)))
        if ready and budget is not None and min(r for r,b,n in ready) > budget-used:
            flags.append("request_limit")
        if ready and volume is not None and min(b for r,b,n in ready) > volume-size:
            flags.append("byte_limit")
        if max(due or 0,busy or 0) > now:
            flags.append("waiting")
        if flags or ready:
            limits[name] = dict(flags=flags, ready=sum(n for r,b,n in ready),
                                minimum_reservation=min((r for r,b,n in ready), default=None),
                                request_budget=budget, requests_used=used,
                                next_window=(current+1)*span, next_epoch=due, busy_until=busy)
    return limits


def latest(lines, now):
    for line in reversed(lines):
        try:
            event = json.loads(line)
            if not 0 <= now-event["at"] <= 180:
                continue
            f = event["forecast"]
            return dict(at=event["at"], **{k:f[k] for k in ("demand","covered","viable","shortfall")},
                        pending={k:n for k,n in event["pending"].items() if type(n) is int and n>0},
                        search=f.get("search",{}).get("state"))
        except (KeyError, ValueError, TypeError, AttributeError):
            continue
    return None


def main():
    home = Path("private/cloud/edition-flow")
    authority = Path("state/consumer/authority")
    reg = json.loads(Path("state/directory/registry.json").read_bytes())["services"]
    try:
        log = subprocess.run(["journalctl","-u","creeperman-d140-directory.service","-n","5",
                              "--no-pager","-o","cat"], capture_output=True, timeout=4, check=True)
        lines = log.stdout.splitlines()
    except (OSError, subprocess.SubprocessError):
        lines = []
    now = time.time()
    with closing(read(authority/"ledger.sqlite")) as a, closing(read("state/frontier/frontier.sqlite")) as d:
        data = dict(schema="d140.directory-hour.v1", hour=account(a,d,authority/"edition-reviews",now),
                    forecast=latest(lines,now), limits=service_limits(d,now,reg))
    # Only the latest report is kept. Failures never partially replace it.
    tmp = None
    try:
        with NamedTemporaryFile(dir=home, prefix=".hour-", delete=False) as stream:
            tmp = Path(stream.name)
            stream.write(json.dumps(data, sort_keys=True, allow_nan=False).encode())
        os.replace(tmp, home/"hour.json")
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
    print(json.dumps(dict(hour=data["hour"]["all"], fresh=data["hour"]["issued_in_hour"],
                          unattributed=data["hour"]["unattributed"], forecast=data["forecast"])))


if __name__ == "__main__":
    main()
