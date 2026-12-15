"""Prefer verifiable web references per worker-second without charging corroboration twice."""
from __future__ import annotations

from collections import Counter, defaultdict
from math import sqrt
import re

from .recall_schedule import PRIORS

_WEB = re.compile(r'internet|web[-_. ]?(?:site|directory|guide|page|design|master)|net[-_. ]?guide|'
                  r'yellow[-_. ]?pages|netmagazine|webmagazine|webzine|net[-_. ]?surf', re.I)
_TECH = re.compile(r'computer|computing|chipmag|macworld|macuser|macaddict|amiga|boardwatch|'
                   r'(?:^|[_. -])pc(?:[_. -]|mag|world|zone|user|guide|format|review)', re.I)


def credit(counter, row, units):
    """Only for ranking. The ledger is still the sole authority for EED."""
    if row.get("support_only") or row.get("role") != "literal_web_address":
        return
    name = row["series"]
    counter[name] += units * (2 if row.get("literal_url") else 1)


def web_priority(counter, row, units):
    """Ranking-only correction to the unmodified net ledger.

    Bare OCR fragments and address suffixes still enter the discovery ledger.
    They get 1/4 normal weight for scheduling. Prefer protocol links and www.
    """
    if row.get("support_only"):
        return
    if row.get("role") != "literal_web_address":
        counter[row["series"]] -= (3 * units) // 4
    elif row.get("literal_url"):
        counter[row["series"]] += 6 * units
    elif row.get("raw_token", "").lower().startswith(("https://", "http://")):
        counter[row["series"]] += 2 * units
    else:
        counter[row["series"]] += units


def affinity(row):
    """Let a relevant item in an otherwise mixed catalogue get a first sample."""
    value = row[0] + ' ' + row[1]
    return 4 if _WEB.search(value) else 2 if _TECH.search(value) else 1


_DIRECTORY = re.compile(r"(?i)internet resources?|online resources?|web resources?|web directories|web directory|"
                        r"web ?sites|internet addresses|internet sites|web addresses|resource links|web links|hotlist")
_CURATED = re.compile(r"(?i)directory|annotated|guide|bibliograph|list of|compilation|recommended|selected|"
                      r"references|index of|best of|collection of|where to find")


def title_rank(value):
    """Search-page title used for ordering only. The archive member still supplies its date."""
    if not isinstance(value,str) or not _DIRECTORY.search(value):
        return 0
    return 2 if _CURATED.search(value) else 1


def mixed_batch(candidates, learning, bonus, limit):
    """When productive groups remain, give them at least half the normal slots."""
    if limit < 1:
        return []
    groups = defaultdict(list)
    for row in candidates:
        d = learning.get(row[1], {})
        if row[2].get('resource_title', 0):
            groups['resource'].append(row)
        elif (d.get('issues', 0) >= 2 and
              float(d.get('eed', 0)) + bonus.get(row[1], 0)/10000 >= .18*max(1, d.get('seconds', 0))):
            groups['proven'].append(row)
        elif not (d.get('issues') or d.get('misses')):
            groups['new'].append(row)
    proven = select(groups['proven'], learning, bonus, (limit+1)//2)
    resource = sorted(groups['resource'],key=lambda x: (-x[2]['resource_title'],-int(x[2]['year']),x[0]))
    sizes = (limit+2)//4, max(1,limit//5)
    first = proven + resource[:sizes[0]] + select(groups['new'], learning, bonus, sizes[1])
    out = {}
    for r in first:
        out.setdefault(r[0].casefold(),r)
    if len(out) < limit:
        remaining = [r for r in candidates if r[0].casefold() not in out]
        for r in select(remaining, learning, bonus, limit-len(out)):
            out[r[0].casefold()]=r
    return list(out.values())[:limit]


def select(candidates, learning, bonus, limit):
    """Prioritize marginal yield, with a reserved fifth slot for new collections.

    The ranking bonus is in 1/10000 units. An unseen series gets a modest prior
    and loses it progressively on slow or empty downloads. Never infer new keys.
    """
    if limit < 1:
        return []
    groups = defaultdict(list)
    seen = set()
    for row in candidates:
        ident = row[0].casefold()
        if ident not in seen:
            seen.add(ident)
            groups[row[1]].append(row)
    for rows in groups.values():
        rows.sort(key=lambda x: (-affinity(x), -int(x[2]['year']), x[0]), reverse=True)
    counts = Counter()
    result = []
    scores = {}
    novel = set()
    for name, rows in groups.items():
        hist = learning.get(name, {})
        issues = hist.get('issues', 0)
        if not issues and not hist.get('misses'):
            novel.add(name)
        seconds = hist.get('seconds') or 5 * (issues + hist.get('misses', 0))
        prior = PRIORS.get(name, 6)
        scores[name] = (max(0, float(hist.get('eed', 0)) + bonus.get(name, 0)/10000) + 2*prior) / (10 + seconds)
    while groups and len(result) < limit:
        pool = novel if novel and len(result) % 5 == 4 else groups
        def order(name):
            a = affinity(groups[name][-1])
            observed = learning.get(name, {}).get('issues', 0)
            factor = 1 + (a-1) * 2/(2+observed)
            return (-scores[name] * factor / sqrt(1 + counts[name]), name)
        selected = min(pool, key=order)
        counts[selected] += 1
        novel.discard(selected)
        result.append(groups[selected].pop())
        if not groups[selected]:
            del groups[selected]
    return result
