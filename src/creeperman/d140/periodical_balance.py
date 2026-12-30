"""Rank witnessed D112 collection pages when a paid family has stopped adding work.

Never owns a request, a retry, a reservation or a website date. All decisions
come from already committed catalogue pages and the current producer stock.
"""
from __future__ import annotations

from collections import defaultdict
from fractions import Fraction
from functools import lru_cache
import re

from . import periodical_windows as windows
from .common import fingerprint


# Canonicalize only a single positive collection predicate. No words from a
# title, negative predicate, unrelated clause or page topic become a source.
_SELECTOR = re.compile(
    r'(?:(date:\[(\d{4}-\d\d-\d\d) TO (\d{4}-\d\d-\d\d)\]) AND )?'
    r'(?:year:(199[6-9]|200[01]) AND )?collection:'
    r'(?P<paren>\()?(?P<quoted>")?([a-z0-9_-]+)(?(quoted)")(?(paren)\))')
_YEARS = tuple(range(1996, 2002))


def eligible(program, ordinary):
    """Only the actual positive collection predicate identifies this scope."""
    query, _ = program.parse(ordinary[1])
    return _scope(query[len(program.CONSTRAINT):]) is not None


@lru_cache(maxsize=8192)
def _scope(expr):
    match = _SELECTOR.fullmatch(expr)
    if match:
        return match[7], int(match[4]) if match[4] else None, match[2], match[3]
    return None


def _observed(row):
    # Legacy D112 pages know their accepted count but not D140 delivery.
    # Neither a failed response nor a partially emitted shelf is negative data.
    return (row["state"] == "ok" and row["received"] is not None and row["added"] is not None
            and 0 <= row["added"] <= row["received"]
            and (row["total"] is None or row["total"] == row["sent"] == row["added"]))


def _dry(program, history, scope):
    """Distinguish this family's drought from a cluster-wide lack of new IDs."""
    events, empty = [], []
    productive = 0
    for query, pages in history.items():
        item = _scope(query[len(program.CONSTRAINT):])
        for page, row in pages.items():
            if row["total"] is None or not _observed(row):
                continue
            if row["added"]:
                productive = max(productive, row["id"])
            else:
                empty.append((row["id"], row["received"]))
            if item and item[0] == scope[0]:
                events.append((row["id"], row, page, item))
    events.sort(key=lambda event: -event[0])
    dry = []
    for event in events:
        if event[1]["added"]:
            break
        dry.append(event)
    if not dry:
        return None
    # Equal cardinality in nested windows is a scheduling clue only. It
    # cannot prove that an unrequested page has the same IDs or close a gap.
    equal = None
    narrowed = {}
    for ident, row, page, (_, year, start, end) in dry:
        if not start or not row["found"]:
            continue
        key = (year, row["found"], page)
        inner = narrowed.get(key)
        if (inner and start <= inner[1] <= inner[2] <= end and (start, end) != inner[1:]):
            equal = [ident, inner[0]]
            break
        narrowed[key] = (ident, start, end)
    tail = [count for ident, count in empty if ident > productive]
    return dict(collection=scope[0], first=dry[-1][0], last=dry[0][0], pages=len(dry),
                received=sum(row["received"] for _, row, _, _ in dry),
                consecutive=len(tail), consecutive_received=sum(tail),
                equal_nested_hits=equal)


def _overlap(db, gap, program):
    # These are admission categories from D140's own page transaction.
    # Do not treat reserved, duplicate, and excluded items as interchangeable.
    duplicates = reserved = excluded = covered = 0
    for row in db.execute("""SELECT url,received,added,total,sent,state,
              json_extract(diagnostics,'$.duplicates'), json_extract(diagnostics,'$.reserved'),
              json_extract(diagnostics,'$.other_exclusions') FROM searches
              WHERE id BETWEEN ? AND ? AND state='ok' AND total=0 AND json_valid(diagnostics)""",
              (gap["first"], gap["last"])):
        query, _ = program.parse(row["url"])
        scope = _scope(query[len(program.CONSTRAINT):])
        if not scope or scope[0] != gap["collection"] or not _observed(row):
            continue
        d, r, e = row[-3:]
        if all(type(k) is int and k >= 0 for k in (d, r, e)) and d+r+e == row["received"]:
            duplicates += d
            reserved += r
            excluded += e
            covered += row["received"]
    return dict(classified=covered, duplicates=duplicates, reserved=reserved, other_exclusions=excluded)


def _evidence(name, annual, live, ordered, scores):
    # Only a scheduling preference. Never attach series yields to new issues.
    if annual.get(name, {}).get("host_years", 0):
        return 4, "series_annual"
    if live.get(name, {}).get("urls", 0):
        return 3, "series_urls"
    if name in ordered:
        return 2, "series_hint"
    if scores.get(name, 0) > 0:
        return 1, "series_prior"
    return 0, "observed_admissions"


def plan(program, db, ordinary, history, attempted, complete, *, live, hints, stock, annual, scores):
    """Choose a fresh next page or an unvisited year of a productive collection.

    The eligibility proof for an alternative is a positive, fully emitted
    single-collection search. On a truncated RPC snapshot the producer
    provides a conservative upper bound for a missing series. Historical hints
    can order years but never
    override this instantaneous count with an old snapshot of the queue.
    """
    query, number = program.parse(ordinary[1])
    scope = _scope(query[len(program.CONSTRAINT):])
    if not scope or (query, number) in attempted:
        return None
    gap = _dry(program, history, scope)
    if gap is None:
        return None
    present = set()
    for link, page in attempted:
        key = _scope(link[len(program.CONSTRAINT):])
        if key:
            present.add((key, page))
    if (scope, number) in present:
        return None  # Leave an equivalent pending retry to the native clock.
    pages = defaultdict(list)
    for link, observed in history.items():
        key = _scope(link[len(program.CONSTRAINT):])
        if not key or key[2] or key[0] == scope[0] or not program.valid_series(key[0]):
            continue
        for n, row in observed.items():
            if _observed(row):
                pages[key[0]].append((link, key, n, row))
    ordered = {name: years for name, years, _ in program.valid_hints(hints)}
    available = sum(stock.values())
    offers = []

    def offer(link, n, topic, name, basis, size, mode, prior=None):
        if not topic or not basis or size <= 0 or (link, n) in attempted:
            return
        added = sum(r["added"] for r in basis)
        received = sum(r["received"] for r in basis)
        if not added or not received:
            return
        # Only current observations with a completed D140 delivery know
        # "sent". Keep imported history distinct from these real receipts.
        sent = sum(r["sent"] for r in basis) if all(r["total"] is not None for r in basis) else None
        evidence, signal = _evidence(name, annual, live, ordered, scores)
        if sent is None and not evidence:
            return
        expected = Fraction(size * added, received)
        headroom = expected - stock.get(name, 0)
        # The shortfall follows the actual measured page mass, the length
        # of the dry run and queue occupancy. There is no new fixed waterline.
        if headroom <= 0 or (available and expected * gap["consecutive"] <= available):
            return
        witness = max((r for r in basis if r["added"]), key=lambda r: r["id"])
        # Give a URL-bearing series preference when its projected additions
        # alone can exceed current stock. No unmeasured net credit is imputed.
        useful = signal in ("series_urls", "series_annual") and expected > available
        key = (not useful, -headroom, -evidence, mode != "same_query", -witness["id"], link)
        details = dict(mode=mode, collection=name, signal=signal, source_search=witness["id"],
                       source_query=fingerprint(program.parse(witness["url"])[0]),
                       observations=len(basis), received=received, added=added, sent=sent,
                       live_stock=stock.get(name, 0), all_stock=available,
                       projected_numerator=expected.numerator, projected_denominator=expected.denominator,
                       parent=prior)
        if "$omitted" in stock and name not in stock:
            details["live_stock_upper_bound"] = details.pop("live_stock")
        offers.append((key, topic, link, n, details))

    for name, rows in pages.items():
        # Prefer observations from this deployment. Old paid pages still
        # suppress every equivalent query even after the producer restarts.
        modern = [item for item in rows if item[3]["total"] is not None]
        sample = modern or rows
        year_pages = [r for _, key, _, r in sample if key[1] is not None]
        for link, key, n, row in rows:
            if (n >= windows._WINDOW or row["received"] != windows._ROWS or not row["found"]
                    or row["found"] <= n*windows._ROWS or (key, n+1) in present):
                continue
            remaining = row["found"] - n * windows._ROWS
            if key[1] is None:
                # A later narrower year search may have already delivered
                # this entire tail. Mirror the ordinary capacity adjustment.
                remaining -= sum(r["added"] for _, k, _, r in modern
                                 if k[1] is not None and r["id"] > row["id"])
            remaining = min(windows._ROWS, remaining)
            if row["added"]:
                offer(link, n+1, row["topic"], name, [row], remaining, "same_query", row["id"])
            elif key[1] is not None and any(
                    yr[1] is not None and k == n+1 and r["added"] for _, yr, k, r in sample):
                # A new year may also have an empty first page. Count the
                # cost of *all* observed years in this extrapolation.
                offer(link, n+1, row["topic"], name, year_pages, remaining, "sibling_page", row["id"])
        first = [r for _, key, k, r in sample if key[1] is not None and k == 1]
        if not first or not any(r["added"] for r in first):
            continue
        years = ordered.get(name, tuple(reversed(_YEARS)))
        for year in years:
            if (year not in _YEARS or (name, year) in complete or
                    ((name, year, None, None), 1) in present):
                continue
            next_query = program.CONSTRAINT + f'year:{year} AND collection:"{name}"'
            size = Fraction(sum(r["received"] for r in first), len(first))
            offer(next_query, 1, "refill69-"+name, name, first, size, "other_year")
            break
    if not offers:
        return None
    _, topic, link, n, details = min(offers, key=lambda item: item[0])
    gap.update(_overlap(db, gap, program))
    return topic, link, n, dict(dry=gap, alternatives=len(offers), predicted=details)
