"""Decide which real catalogue collections and publication years to search next."""
import math
import re
from collections import Counter

YEARS69 = tuple(range(2001, 1995, -1))


def discovery_hints(start, end, ready, years):
    """Return bounded series/year hints. Only signed differences affect priority."""
    from .recall_recent_yield import recent_scores
    scores = recent_scores(start, end, end['scores'])
    ranking = []
    for name in scores:
        if not re.fullmatch('[a-z0-9][a-z0-9_-]{0,80}', name) or name.startswith(
                ('ia-', 'fav-', 'additional_', 'booksbylanguage')):
            continue
        old, new = start['series'].get(name, {}), end['series'][name]
        n, attempts, units, literal = (new[k] - old.get(k, 0) for k in
                                      ('success', 'attempts', 'capped_units', 'capped_url_units'))
        if n < 3 or units <= 0 or not scores[name] > 0:
            continue
        # Combine rate, confidence from repeated observations and stock in publications.
        supply = ready.get(name, 0)
        value = (units + literal) / (attempts + 30) * math.log1p(n) / (1 + supply / 30)
        counts = years.get(name, {})
        order = sorted(YEARS69, key=lambda y: (counts.get(y, 0), -y))
        ranking.append((-value, name, order, supply))
    return [[s, ys, stock] for _,s,ys,stock in sorted(ranking)[:16]]


def valid_hints(rows):
    if not isinstance(rows, list) or len(rows) > 16:
        return []
    out = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            return []
        name, years, stock = row
        if (not isinstance(name, str) or not re.fullmatch('[a-z0-9][a-z0-9_-]{0,80}', name)
                or type(stock) is not int or stock < 0 or not isinstance(years, list)
                or len(years) != 6 or any(type(y) is not int for y in years)
                or set(years) != set(YEARS69)):
            return []
        out.append(row)
    return out if len({row[0] for row in out}) == len(out) else []


def source_choices(hints, live, available, probes):
    """Diverse refill order. Keep a miss local to its collection and year."""
    wanted = {}
    for rank,(name, years, stock) in enumerate(valid_hints(hints)):
        if stock < 30:
            wanted[name] = (1 / (1 + rank), years)
    for name, row in live.items():
        if (row.get('success', 0) >= 3 and row.get('urls', 0) >= 2
                and row.get('url_units', 0) > 0 and name not in wanted):
            value = row['url_units'] / (120 + row['seconds'])
            wanted[name] = (value / (value+150), YEARS69)
    history = Counter()
    for name, added in probes:
        history[name] += 1 if added else 2
    for name in sorted(wanted, key=lambda s: ((1 + history[s]) / wanted[s][0], s)):
        if available.get(name, 0) < 30:
            for year in wanted[name][1]:
                yield name, year
