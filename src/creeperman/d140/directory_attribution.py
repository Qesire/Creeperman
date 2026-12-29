"""Attribute new supply to reviewed search cards using the local Frontier receipts.

This is a read-only projection for the search adapter. The caller verifies the
search card against the saved result and supplies the Feed's exact admission
edges. A provider name alone never proves which calendar issued an original.
No evidence or website year is inferred here.
"""
from collections import defaultdict
from heapq import heappop, heappush
from math import fsum, log, log1p

from .common import digest, fingerprint, identifier, integer, require, seconds, wire
from .directory_stock import _p90


def summarize(searches):
    """Same minimum age for successes and misses, diminishing return per service."""
    groups, seen = defaultdict(list), set()
    for row in searches:
        if "attribution" not in row:
            continue
        tag, item = row["strategy"], row["attribution"]
        require(type(item["mature"]) is bool, "invalid search maturity")
        for name, stats in item["providers"].items():
            require(identifier(name) not in seen, "duplicate search service")
            seen.add(name)
            n = integer(stats["objects"])
            if n:
                seconds(stats["delivery_s"])
            else:
                require(stats["delivery_s"] is None, "delivery without original")
        groups[tag].append(item)
    result = {}
    for tag, items in groups.items():
        observed = [i for i in items if i["mature"]]
        counts = [v["objects"] for i in observed for v in i["providers"].values()]
        # One new original from each of two providers is more useful than
        # two from one. One pseudo-success and one miss keep cold lanes open.
        reward = fsum(log1p(n) / log(2) for n in counts)
        result[tag] = dict(mature=len(observed), pending=len(items)-len(observed),
                           tested=len(counts), supplied=sum(n > 0 for n in counts), objects=sum(counts),
                           score=round((1 + reward) / (2 + len(observed)), 8))
    return result


def _ownership(searches, actions, initial, now):
    """Freeze first enrollment, including manual, previously known and host-only entries."""
    known = set(initial)
    owners, approved, edges = {}, {}, []
    for event in sorted(actions, key=lambda value: seconds(value["at"])):
        at = event["at"]
        if at > now:
            break
        for row in event.get("host_only", ()):
            known.add(identifier(row["provider"]))
        for row in event.get("approved", ()):
            name, url = identifier(row["provider"]), row["url"]
            query = row.get("search")
            if query is not None:
                search = searches[integer(query, 0, len(searches)-1)]
                require(search["at"] <= at and "index_url" not in row, "invalid search approval")
            if name not in known:
                known.add(name)
                if query is not None:
                    owners[name] = query
            if name not in owners or (name, url) in approved:
                continue
            # A later unrelated manual addition cannot inherit the search,
            # even if its URL also appears in a subsequent calendar expansion.
            approved[name, url] = (query, at)
            if "index_url" in row:
                edges.append(dict(row, at=at))
    return owners, approved, edges


def _paths(db, owners, approved, edges, children, now):
    """Follow paid, same-provider parent edges in causal order, without URL guessing."""
    linked = defaultdict(list)
    for edge in children:
        name = edge["provider"]
        if name not in owners:
            continue
        if "url" in edge and (name, edge["url"]) in approved:
            continue
        edges.append(edge)
    for edge in edges:
        name = edge["provider"]
        require(("task_id" in edge) != ("url" in edge), "invalid calendar edge")
        linked[name, edge["index_url"]].append(edge)
    receipts = defaultdict(list)
    if linked:
        for name, url_hash, sha, issued, reported in db.execute("""
                SELECT a.provider,a.url_sha256,d.sha256,a.issued,a.reported
                FROM discovery_attempts a JOIN discovery_responses d USING(attempt_id)
                WHERE a.lane='pages' AND a.reason='directory_index_received' AND d.bytes>0
                  AND a.reported BETWEEN a.issued AND ? AND a.reported<a.expires
                  AND json_extract(a.cost,'$.unknown')=0 AND json_extract(a.cost,'$.requests')>0""", (now,)):
            if name in owners:
                receipts[name, url_hash, sha].append((issued, reported))
    queue, urls, tasks = [], {}, {}
    for (name, url), (query, at) in approved.items():
        if query == owners[name]:
            heappush(queue, (at, name, url))
    while queue:
        start, name, url = heappop(queue)
        if (name, url) in urls:
            continue
        urls[name, url] = start
        for edge in linked.get((name, url), ()):
            key = name, fingerprint(url), digest(edge["index_sha256"])
            end = seconds(edge.get("at", now))
            paid = min((t for issued, t in receipts.get(key, ()) if issued >= start and t <= end),
                       default=None)
            if paid is None or end > now:
                continue
            when = edge.get("at", paid)
            if "task_id" in edge:
                dest = name, edge["task_id"]
                tasks[dest] = min(when, tasks.get(dest, when))
            else:
                heappush(queue, (when, name, edge["url"]))
    return urls, tasks


def _deliveries(db, owners, approved, urls, tasks, now, direct_tasks=None):
    """Count the first confirmed original per URL, including a successful retry."""
    seen = defaultdict(dict)
    if owners:
        query = """
                SELECT t.provider,t.task_id,json_extract(t.description,'$.source_url'),t.enqueued,a.reported
                FROM tasks t JOIN attempts a USING(task_id)
                JOIN document_receipts r ON r.task_id=a.task_id AND r.attempt_id=a.attempt_id
                WHERE t.provider IN (SELECT value FROM json_each(?)) AND t.recovery_of IS NULL
                  AND t.state='PRODUCED' AND a.outcome='complete' AND a.requests>0
                  AND a.late=0 AND a.unknown=0 AND a.issued>=t.enqueued
                  AND a.reported BETWEEN a.issued AND ? AND a.reported<a.expires
                  AND r.bytes>0 AND json_extract(r.binding,'$.url')=json_extract(t.description,'$.source_url')
                  AND json_extract(t.description,'$.contract') LIKE 'directory-%'"""
        args = [wire(sorted(owners)).decode(),now]
        if direct_tasks is not None:
            # Drive lookups by the few authorized task IDs. The state index
            # covers millions of historical PRODUCED rows and is not selective.
            query = query.replace("FROM tasks t JOIN attempts a USING(task_id)",
                                  "FROM json_each(?) ids CROSS JOIN tasks t ON t.task_id=ids.value "
                                  "CROSS JOIN attempts a ON t.task_id=a.task_id").replace(
                                     "t.state='PRODUCED'","+t.state='PRODUCED'")
            args.insert(0,wire(sorted(set(direct_tasks))).decode())
        for name, task, url, enqueued, reported in db.execute(query,args):
            start = urls.get((name, url))
            # A manual approval after this original was queued should not
            # retrospectively revoke a verified Feed admission.
            approval = approved.get((name, url))
            if approval is None or approval[1] > enqueued:
                start = tasks.get((name, task))
            if start is not None and enqueued >= start:
                seen[name][url] = min(reported, seen[name].get(url, reported))
    return seen


def _legacy(item):
    return ("mature_at" not in item and "maturity_key" not in item
            and type(item.get("mature")) is bool and isinstance(item.get("providers"), dict))


def _maturity(row, index, previous, wait, now, legacy_feedback):
    """Keep the first informed deadline, never the projected delivery counts."""
    def binding(deadline):
        # Position and card identify this search across journal replacements.
        # Receipt fields such as provider and delivery_s change after launch.
        return fingerprint([index, row["strategy"], row.get("query"), row["start"], row["at"],
                            row.get("elapsed_s"), row.get("sha256"), row.get("count"), deadline])

    result = row["attribution"]
    when = previous.get("mature_at")
    if when is not None and previous.get("maturity_key") == binding(when):
        require(seconds(when) >= row["at"] and type(previous.get("mature")) is bool,
                "invalid search maturity clock")
        require(not previous["mature"] or now >= when, "search maturity clock regressed")
        result.update(mature=now >= when, mature_at=when, maturity_key=previous["maturity_key"])
        return
    if legacy_feedback and _legacy(previous) and previous["mature"]:
        # A legacy journal recorded eligibility, not its exact timestamp.
        # The first migration snapshot is a conservative upper bound.
        when = now
    elif wait is None:
        # API latency alone measures when the cards came back. Keep the
        # search pending until a real delivery supplies an observation age.
        result["mature"] = False
        return
    else:
        when = max(row["at"], seconds(row["start"] + wait))
    result.update(mature=now >= when, mature_at=when, maturity_key=binding(when))


def attribute(db, searches, actions, *, initial, now, maturity_s=None, children=(), direct_tasks=None):
    """Compute an idempotent search-history copy under the caller's read snapshot.

    initial contains groups registered before this journal began. actions holds
    timestamped 'approved' and 'host_only' rows. A calendar child supplies its
    provider, index_url and index_sha256, and either a task_id (Feed admission)
    or url (intermediate page). Explicit reviewed calendar rows in actions
    already carry this information. Search positions are zero-based.

    Pass the previous output rows on refresh. maturity_s is the current
    estimate for new searches. The API-only estimate remains provisional.
    A supplied maturity_s explicitly defines the observation age for new rows.
    """
    now = seconds(now)
    if maturity_s is not None:
        seconds(maturity_s)
    rows = [dict(row) for row in searches]
    previous = []
    for row in rows:
        old = row.get("attribution", {})
        require(isinstance(old, dict), "invalid search attribution")
        previous.append(old)
        row["attribution"] = dict(providers={}, delivery_s=None)
        require(seconds(row["start"]) <= seconds(row["at"]) <= now, "invalid search clock")
    owners, approved, edges = _ownership(rows, actions, initial, now)
    urls, tasks = _paths(db, owners, approved, edges, children, now)
    seen = _deliveries(db, owners, approved, urls, tasks, now,direct_tasks)
    delays = []
    for name, query in owners.items():
        search, originals = rows[query], seen[name]
        result = search["attribution"]
        delay = None
        if originals:
            delay = min(originals.values()) - search["start"]
            delays.append(delay)
            if result["delivery_s"] is None or delay < result["delivery_s"]:
                result["delivery_s"] = delay
        result["providers"][name] = dict(objects=len(originals), delivery_s=delay)
    direct = [seconds(r["delivery_s"]) for r in rows if r.get("delivery_s") is not None]
    informed = maturity_s is not None or bool(direct or delays)
    if maturity_s is None:
        maturity_s = max(_p90([seconds(r["elapsed_s"]) for r in rows]), _p90(direct), _p90(delays))
    legacy_feedback = any(_legacy(old) and (row.get("delivery_s") is not None
                          or (old.get("delivery_s") is not None and seconds(old["delivery_s"]) <= now-row["start"]))
                          for row, old in zip(rows, previous))
    for i, row in enumerate(rows):
        _maturity(row, i, previous[i], maturity_s if informed else None, now, legacy_feedback)
    return dict(searches=rows, strategy=summarize(rows), maturity_s=maturity_s)


def record(db, provider, index, witnesses, admissions):
    """Commit the witnessed calendar chain only when the task itself was created.

    The parent can have been restored from a paid snapshot. A different
    provider's incoming link is never an ancestor in this credit chain.
    Keep the immediate admission and each shared calendar edge once.
    """
    rows = []
    for item, result in admissions:
        parent, sha = item.get("index"), item.get("index_sha256")
        if parent != index.url or not sha:
            continue
        for task in result["created"]:
            rows.append((provider, parent, digest(sha), "task_id", task))
    if not rows:
        return
    current, seen = index.url, set()
    while current not in seen:
        seen.add(current)
        witness = witnesses.get("learned-"+fingerprint(current), {})
        if ("index_sha256" not in witness or not witness.get("parent")
                or witness.get("url") != current or witness.get("activation")):
            break
        parent = witness["parent"]
        rows.append((provider, parent, digest(witness["index_sha256"]), "url", current))
        current = parent
    db.execute("""CREATE TABLE IF NOT EXISTS directory_admissions(
        provider TEXT NOT NULL, parent TEXT NOT NULL, sha TEXT NOT NULL,
        kind TEXT NOT NULL, child TEXT NOT NULL, PRIMARY KEY(provider,kind,child)) WITHOUT ROWID""")
    db.executemany("INSERT OR IGNORE INTO directory_admissions VALUES(?,?,?,?,?)", rows)


def admissions(db):
    """Older ledgers have no chain and receive direct-hit credit only."""
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='directory_admissions'").fetchone():
        for name, parent, sha, kind, child in db.execute(
                "SELECT provider,parent,sha,kind,child FROM directory_admissions"):
            require(kind in ("task_id", "url"), "invalid admission edge")
            yield {"provider": name, "index_url": parent, "index_sha256": sha, kind: child}
