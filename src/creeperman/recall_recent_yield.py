"""Rank already eligible OCR work by recent, closed receipt deltas. No ledger writes."""
from collections import Counter, defaultdict
import json
from math import isfinite, sqrt

from .recall_series_policy import VERSION, prioritize

FIELDS = ('attempts', 'success', 'capped_units', 'capped_url_units', 'capped_urls', 'url_editions')


def _check(row):
    if not all(type(row[k]) is int and row[k] >= 0 for k in FIELDS):
        raise ValueError('invalid receipt counts')
    sec = row['seconds']
    if (type(sec) not in (int, float) or not isfinite(sec) or sec < row['attempts']
            or row['url_editions'] > row['success'] or row['success'] > row['attempts']
            or not row['url_editions'] <= row['capped_urls'] <= 8 * row['url_editions']
            or row['capped_url_units'] > min(row['capped_units'], 50000 * row['url_editions'])
            or row['capped_units'] > 200000 * row['success']):
        raise ValueError('inconsistent receipt totals')


def _value(row):
    # A literal first occurrence already contributes to capped_units. This extra
    # weight affects scheduling only. No extra credit for URL count alone.
    return (row['capped_units'] + 4 * row['capped_url_units']) / 10000


def recent_scores(start, end, published):
    """Smooth a recent interval with 120 worker-seconds at the older closed rate."""
    if (end['scores'] != published or start['started'] != end['started']
            or start['through'] > end['through'] or start['cursor'] >= end['cursor']
            or not start['series'].keys() <= end['series'].keys()
            or end['successes'] - start['successes'] != end['cursor'] - start['cursor']):
        raise ValueError('unmatched receipt interval')
    scores = {}
    for name, row in end['series'].items():
        old = start['series'].get(name, {})
        delta = {k: row[k] - old.get(k, 0) for k in FIELDS}
        delta['seconds'] = round(row['seconds'] - old.get('seconds', 0), 3)
        _check(row)
        if old:
            _check(old)
        _check(delta)
        if name not in published:
            continue
        if (row['promote'] is not True or row['url_editions'] < 2
                or row['success'] * 2 < row['attempts'] or row['score'] != published[name]):
            raise ValueError('unmatched promotion')
        prior = _value(old) / (30 + old['seconds']) if old else 0
        scores[name] = (_value(delta) + 120 * prior) / (delta['seconds'] + 120)
    if scores.keys() != published.keys():
        raise ValueError('missing series')
    return scores


def _read(folder, cursor):
    path = folder / f'score-{cursor}.json'
    if (path.is_symlink() or path.resolve(strict=True) != path
            or not 0 < path.stat().st_size <= 16 * 2**20):
        raise ValueError('snapshot path or size')
    full = json.loads(path.read_bytes())
    if full['version'] != VERSION or full['cursor'] != cursor:
        raise ValueError('wrong snapshot')
    return full


class RecentYield:
    """Refresh on a new LiveRank cursor only. Fall back to the original selector."""
    def __init__(self, supplement, learning):
        self.supplement = supplement
        self.learning = learning
        self.cursor = None
        self.scores = None

    def current(self):
        rank = self.supplement._rank
        published = rank.current()
        if self.cursor != rank.cursor and published:
            self.cursor = rank.cursor
            self.scores = None
            try:
                folder = rank.path.parent
                # Use the last publication at least 1200 completions back. Never read
                # newer unpublished snapshots or treat an absent prior as zero.
                previous = max(int(p.stem[6:]) for p in folder.glob('score-*.json')
                               if p.stem[6:].isdecimal() and 1200 <= rank.cursor - int(p.stem[6:]) <= 3000)
                self.scores = recent_scores(_read(folder, previous), _read(folder, rank.cursor), published)
                print('YIELD67', previous, self.cursor, len(self.scores), flush=True)
            except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
                print('YIELD67_FALLBACK', self.cursor, type(exc).__name__, flush=True)
        return self.scores if self.scores is not None else published

    def select_due(self, pool, retry, slots, sample, choose):
        if not self.scores:
            return self.supplement.select_due(pool, retry, slots, sample, choose)
        counts = Counter(r[1] for r in pool)

        def ordinary(rows, limit):
            used = counts - Counter(r[1] for r in rows)
            return mixed_recent(rows, limit, choose, self.scores, used, self.learning)

        return prioritize(pool, retry, slots, sample, ordinary, self.scores)


def mixed_recent(rows, limit, choose, scores, used, learning):
    """Keep mixed exploration and title picks. Share the other slots across leaders."""
    original = choose(rows, limit)
    chosen = {}
    for row in original:
        info = learning.get(row[1], {})
        if (row[2].get('resource_title') or not (info.get('issues') or info.get('misses'))):
            chosen[row[0].casefold()] = row
    # At least a quarter of ordinary slots continue using the local learner.
    for row in original:
        if len(chosen) >= (limit + 3) // 4:
            break
        chosen[row[0].casefold()] = row
    used.update(row[1] for row in chosen.values())
    groups = defaultdict(list)
    for row in rows:
        if row[1] in scores and row[0].casefold() not in chosen:
            groups[row[1]].append(row)
    for group in groups.values():
        group.sort(key=lambda r: (-int(r[2].get('year') or 0), r[0]), reverse=True)
    while groups and len(chosen) < limit:
        # Every additional position discounts the same series continuously.
        name = min(groups, key=lambda s: (-scores[s] / sqrt(1 + used[s]), s))
        row = groups[name].pop()
        chosen[row[0].casefold()] = row
        used[name] += 1
        if not groups[name]:
            del groups[name]
    for row in original:
        if len(chosen) >= limit:
            break
        chosen.setdefault(row[0].casefold(), row)
    return list(chosen.values())
