"""Continue large D112 families using smaller date spans, preserving query receipts.

Only remap a saturated result window after a charged 507 at the boundary.
No assumption about IA identifier collation, and no change to a historical page.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
import re

from .common import decode, fingerprint

PREFIX = "slice-d112-"
_DATES = re.compile(r"date:\[(\d{4}-\d\d-\d\d) TO (\d{4}-\d\d-\d\d)\](?: AND |$)")
_YEAR = re.compile(r"year:(199[6-9]|200[01])(?: AND |$)")
_WINDOW = 4
_ROWS = 2500


def spans(program, query):
    # Only dates consistent with the edition's 1996..2001 publication year
    # can satisfy D112. A date narrows the catalogue, never a website year.
    expression = query[len(program.CONSTRAINT):]
    lower, upper = date(1996, 1, 1), date(2001, 12, 31)
    if match := _DATES.match(expression):
        lower = max(lower, date.fromisoformat(match[1]))
        upper = min(upper, date.fromisoformat(match[2]))
        expression = expression[match.end():]
    elif match := _YEAR.match(expression):
        yr = int(match[1])
        lower, upper = date(yr, 1, 1), date(yr, 12, 31)
    if upper <= lower:
        return
    mid = lower + (upper - lower) // 2
    for start, end in ((mid + timedelta(days=1), upper), (lower, mid)):
        child = program.CONSTRAINT + f"date:[{start} TO {end}]"
        if expression:
            child += " AND " + expression
        if len(child) <= 3200:
            yield child


def choose(program, db, ordinary, now):
    """Give usable native pages precedence. Partition only on overflow turns."""
    if ordinary and program.parse(ordinary[1])[1] <= _WINDOW:
        return ordinary
    if not db.execute("""SELECT 1 FROM searches WHERE state='OSError' AND cost IS NOT NULL
            AND json_extract(cost,'$.last_status')=507 AND url LIKE '%&page=5' LIMIT 1""").fetchone():
        return ordinary

    roots, present, failures, blocked = {}, {}, Counter(), set()
    overflow = set()
    for row in db.execute("""SELECT topic,url,found,state,at,received,added,cost FROM searches ORDER BY id"""):
        topic, url, found, state, at, seen, added, raw = row
        if (topic or "").startswith("resume-d112-"):
            continue
        query, number = program.parse(url)
        key = query, number
        if state == "ok":
            present[key] = found or 0
            if number == _WINDOW and found and found > _WINDOW * _ROWS:
                roots[query] = ((added or 0)+1) / ((seen or 0)+20)
        else:
            failures[key] += 1
            if at > now - min(86400, 900 * 2**min(7, failures[key]-1)):
                blocked.add(key)
            if number == _WINDOW+1 and query in roots and raw:
                cost = decode(raw)
                if cost.get("last_status") == 507 and not cost.get("unknown", True):
                    overflow.add(query)
    if not overflow or (ordinary and program.parse(ordinary[1])[0] not in overflow):
        return ordinary
    # Preserve every other query family, even when the chooser keeps returning
    # the same over-deep continuation. Never synthesize a successful page.
    possible = []
    for parent, merit in roots.items():
        if parent not in overflow:
            continue
        for query in spans(program, parent):
            for page in range(1, _WINDOW + 1):
                key = query, page
                if key not in present:
                    if key not in blocked:
                        possible.append((failures[key], -merit, page, query, parent))
                    break
                if present[key] <= _ROWS * page:
                    break
    if not possible:
        return None
    _, _, number, query, parent = min(possible)
    return PREFIX + fingerprint(parent), program.url(query, number)
