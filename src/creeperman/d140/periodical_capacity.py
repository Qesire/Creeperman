"""Rank already witnessed D112 continuations. This module never grants an HTTP request."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import re

from . import issue_growth, periodical_resume, periodical_windows as windows
from .common import decode, fingerprint, integer, require


PREFIX = windows.PREFIX + "v2-"
SCHEMA = "d140.d112.capacity.v1"
# A topic alone is never evidence of subject matter. Look at the witnessed
# query after the mandatory scope, not at user-supplied search labels.
_FOCUSED = re.compile(
    r"magazine|newsletter|periodical|fanzine|comput(?:ing|er)|internet|"
    r"yellow pages|director(?:y|ies)|user[- ]group|web sites?|reference-index", re.I)
_COLLECTIONS = re.compile(r'\bcollection:(?:"([a-z0-9_.-]+)"|\(([^()]+)\)|([a-z0-9_.-]+))')


class Ordinary:
    """The two cadence SELECTs of pinned source61, excluding independent lanes.

    Keep the real database for every other lookup, including assignments,
    provider backoff and receipts. Do not create a TEMP view on a shared
    connection or change the search table seen by the producer.
    """
    _CLOCKS = frozenset((
        "select topic,url,state,at,added from searches order by id",
        "select topic,url,found,state,at from searches order by id",
    ))

    def __init__(self, db):
        self.db = db

    def execute(self, sql, *args):
        if sql in self._CLOCKS:
            return self.db.execute(sql.removesuffix(" order by id") + """
                WHERE coalesce(topic,'') NOT LIKE ? AND coalesce(topic,'') NOT LIKE ?
                ORDER BY id""", (periodical_resume.PREFIX + "%", issue_growth.PREFIX + "%"))
        return self.db.execute(sql, *args)


@dataclass(frozen=True)
class Plan:
    choice: tuple[str, str]
    trace: dict


def _signals(row, cohorts, outcomes):
    """Use only measured cohorts, never the historical D112 URL proxy weights.

    Optional caller-reconciled task aggregates must identify this receipt and
    attempt as well as its body hash. Unknown observations remain null. Counts
    overlap: corroboration can later be settled; they must never be added.
    """
    sha = row["sha"]
    facts = dict(query_sha256=sha, search_id=row["id"], added=row["added"],
                 published=row["sent"] if row["total"] is not None else None,
                 attempted=None, completed=None, novel_vs_b_tasks=None, corroborated_tasks=None,
                 net_positive_tasks=None, net_units=None, task_ms=None)
    measured = cohorts.get(sha)
    if measured:
        n, done, positive, units, ms = measured[0]
        facts.update(attempted=n, completed=done, net_positive_tasks=positive, net_units=units,
                     task_ms=ms)
    data = outcomes.get(sha)
    if data:
        require(row["receipt"] and row["cost"] and
                fingerprint(decode(row["receipt"])) == data.get("query_receipt") and
                data.get("query_attempt") and data["query_attempt"] == decode(row["cost"]).get("attempt_id"),
                "unmatched query performance")
        attempted = integer(data["attempted"], 1, row["sent"])
        completed = integer(data["completed"], 0, attempted)
        fields = dict(attempted=attempted, completed=completed, task_ms=integer(data["task_ms"], 1))
        for key in ("novel_vs_b_tasks", "corroborated_tasks", "net_positive_tasks", "net_units"):
            if data.get(key) is not None:
                fields[key] = integer(data[key], 0, completed if key != "net_units" else 2**63-1)
        require(bool(fields.get("net_positive_tasks")) == bool(fields.get("net_units")),
                "inconsistent query net performance")
        require(all(facts[key] is None or facts[key] == value for key, value in fields.items()),
                "conflicting query performance")
        facts.update(fields)
    return facts


def _series(query):
    for match in _COLLECTIONS.finditer(query):
        if not query[:match.start()].endswith("NOT "):
            names = next(x for x in match.groups() if x)
            yield from (name.strip('"') for name in names.split(" OR "))


def _quality(query, facts, live, annual):
    # Never advertise a series-level signal as the yield of an individual
    # query. The label and unit stay in the selection receipt.
    ms = facts["task_ms"]
    for rank, key in ((5, "net_units"), (4, "corroborated_tasks"), (3, "novel_vs_b_tasks")):
        if facts[key]:
            return rank, facts[key] / ms, key, None
    names = sorted(set(_series(query)))
    for name in names:
        if annual.get(name, {}).get("host_years", 0) > 0:
            return 2, 0, "series_annual", name
    for name in names:
        if live.get(name, {}).get("urls", 0) >= 2:
            return 1, 0, "series_urls", name
    if _FOCUSED.search(query):
        return 0, 0, "catalogue_topic", None
    return None


def plan(program, db, *, live=None, annual=None, cohorts=None, outcomes=None):
    """Continue measured productive queries, splitting only a proven overflow.

    Bound the number of consecutive promoted searches. The next ordinary turn
    (including its own recovery or title trial) and the continuation shelf keep
    making progress. Existing pages and every failed URL are left to their
    original retry owner. A split can have empty early pages where its parent
    already covered the identifiers, so retain its witnessed parent merit.
    """
    last = db.execute("""SELECT topic FROM searches WHERE coalesce(topic,'') NOT LIKE ?
                         AND coalesce(topic,'') NOT LIKE ? ORDER BY id DESC LIMIT 2""",
                      (periodical_resume.PREFIX + "%", issue_growth.PREFIX + "%")).fetchall()
    if len(last) == 2 and all((r[0] or "").startswith(PREFIX) for r in last):
        return None
    if not db.execute("""SELECT 1 FROM searches WHERE state='ok' AND received=2500
            AND found>2500 AND added>0 LIMIT 1""").fetchone():
        return None
    history, tried, overflow = defaultdict(dict), set(), {}
    for row in db.execute("""SELECT id,topic,url,sha,found,received,added,sent,total,state,cost,receipt
            FROM searches WHERE coalesce(topic,'') NOT LIKE ? ORDER BY id""",
                          (periodical_resume.PREFIX + "%",)):
        query, number = program.parse(row["url"])
        tried.add((query, number))
        if (row["topic"] or "").startswith(issue_growth.PREFIX):
            continue
        if row["state"] == "ok":
            history[query][number] = row
        elif number == 5 and row["state"] == "OSError" and row["cost"]:
            cost = decode(row["cost"])
            root = history.get(query, {}).get(4)
            if (root and root["found"] > 10000 and cost.get("last_status") == 507
                    and not cost.get("unknown", True)):
                overflow[query] = row["id"]
    candidates = []

    def add(parent, child, number, remaining, source):
        if (child, number) in tried or not source["added"] or not source["received"]:
            return
        if parent == child and not (source["total"] == source["sent"] == source["added"]):
            return  # A legacy or partially emitted page is not a completed supply turn.
        facts = _signals(source, cohorts or {}, outcomes or {})
        quality = _quality(parent[len(program.CONSTRAINT):], facts, live or {}, annual or {})
        if not quality:
            return
        tier, rate, metric, name = quality
        # Rank within a quality band by attainable page size and observed
        # admission fraction. Neither ranking input is a host-year count.
        # A broad six-year page can be followed by independently charged
        # year-specific queries. Only count *new* catalogue IDs in those
        # later, strictly narrower searches; do not count their raw hits.
        overlap = 0
        suffix = parent[len(program.CONSTRAINT):]
        if parent == child and _COLLECTIONS.fullmatch(suffix):
            for year in range(1996, 2002):
                narrow = program.CONSTRAINT + f"year:{year} AND " + suffix
                overlap += sum((r["added"] or 0) for r in history.get(narrow, {}).values()
                               if r["id"] > source["id"] and r["total"] is not None)
        size = min(2500, remaining - overlap)
        if size <= 0:
            return
        seen = history[parent].values()
        received = sum(r["received"] or 0 for r in seen)
        added = sum(r["added"] or 0 for r in seen)
        score = size * added / received
        key = (-tier, -rate, -score, child != parent, -number, child)
        trace = dict(schema=SCHEMA, boundary_search=overflow.get(parent), parent=fingerprint(parent),
                     mode="follow" if parent == child else "split", page=number,
                     parent_remaining=remaining, later_year_additions=overlap,
                     parent_added=added, parent_received=received,
                     metric=metric, series=name, observed=facts)
        candidates.append((key, trace, child, number))

    for parent, pages in history.items():
        for n, row in pages.items():
            if n < 4 and row["received"] == 2500 and row["found"] > 2500*n:
                add(parent, parent, n+1, row["found"] - 2500*n, row)
        root = pages.get(4)
        if parent not in overflow or not root or root["found"] <= 10000 or root["received"] != 2500:
            continue
        for child in windows.spans(program, parent):
            observed = history.get(child, {})
            for n in range(1, 5):
                if n not in observed:
                    add(parent, child, n, root["found"] - 10000, root)
                    break
                if observed[n]["received"] != 2500 or observed[n]["found"] <= n*2500:
                    break
    if not candidates:
        return None
    _, trace, query, page = min(candidates, key=lambda row: row[0])
    return Plan((PREFIX + trace["parent"], program.url(query, page)), trace)
