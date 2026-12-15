"""Bounded discovery scheduling. Scores determine order only, never eligibility or EED."""
from collections import Counter, defaultdict
import hashlib
import json
from math import sqrt, isfinite

VERSION = 'series-receipt-v1'


def rank_series(samples):
    """One sample per edition. Include empty results and charge failed requests to their series.

    Cap the scheduling bonus for one OCR-heavy issue. Keep the actual units in the report.
    A promotion needs literal URLs in at least two different issues.
    """
    totals = defaultdict(Counter)
    for name, seconds, units, urls, url_units, ok in samples:
        if (not name or not isfinite(seconds) or seconds < 0 or
                not all(type(v) is int and v >= 0 for v in (units, urls, url_units)) or
                url_units > units or (not ok and (urls or units))):
            raise ValueError('invalid closed edition')
        row = totals[name]
        row['attempts'] += 1
        row['seconds'] += max(1., seconds)
        row['units'] += units
        row['url_units'] += url_units
        row['urls'] += urls
        row['success'] += int(ok)
        row['url_editions'] += int(urls > 0)
        row['capped_units'] += min(units, 200000)
        row['capped_urls'] += min(urls, 8)
        row['capped_url_units'] += min(url_units, 50000)
    for row in totals.values():
        # 30 worker-seconds of prior cost limit overfitting to tiny samples.
        row['seconds'] = round(row['seconds'], 3)
        row['promote'] = row['url_editions'] >= 2 and row['success'] * 2 >= row['attempts']
        row['score'] = round((row['capped_units']/10000 + row['capped_urls'] * 2 +
                              4 * row['capped_url_units']/10000) / (30 + row['seconds']), 6)
    return {k: dict(v) for k,v in totals.items()}


def prioritize(pool, retry, slots, sample, choose, rankings):
    """Start with due retries, reserve at most two trials and two proven series per ten.

    Preserve all inputs for the next batch. No new identifiers, fabricated dates or retry changes.
    """
    if not 0 <= len(retry) <= slots <= 10:
        raise ValueError('slots')
    used = {r[0].casefold() for r in retry}
    if len(used) != len(retry):
        raise ValueError('duplicate retry')
    out = list(retry)
    eligible = {}
    for row in pool:
        k = row[0].casefold()
        if k not in used:
            eligible.setdefault(k,row)
    for k in sample:
        if len(out) >= min(slots,len(retry)+2):
            break
        row = eligible.pop(k.casefold(),None)
        if row is not None:
            out.append(row)
    take = min(2, slots-len(out))
    leaders = {}
    if take:
        for k, row in eligible.items():
            series = row[1]
            if series not in rankings:
                continue
            order = (-int(row[2].get('year') or 0), k)
            if series not in leaders or order < leaders[series]:
                leaders[series] = order
        counts = Counter(row[1] for row in out)
        best = sorted(leaders,key=lambda s:(-rankings[s]/sqrt(1+counts[s]),s))
        for series in best[:take]:
            out.append(eligible.pop(leaders[series][1]))
    if len(out) < slots and eligible:
        for row in choose(list(eligible.values()),slots-len(out)):
            k = row[0].casefold()
            if len(out)>=slots or eligible.pop(k,None)!=row:
                raise ValueError('selection outside eligible pool')
            out.append(row)
    return out


class LiveRank:
    """Consume only scores from atomically published local data. Never execute plan data."""
    def __init__(self, path):
        self.path = path
        self.stamp = None
        self.cursor = 0
        self.data = {}

    def current(self):
        try:
            info = self.path.stat()
            stamp = (info.st_ino, info.st_mtime_ns, info.st_size)
            if self.stamp == stamp:
                return self.data
            if (self.path.is_symlink() or self.path.resolve() != self.path or
                    not 0 < info.st_size <= 2**20):
                return self.data
            raw = self.path.read_bytes()
            record = json.loads(raw)
            payload = record['payload'].encode('utf8')
            if hashlib.sha256(payload).hexdigest() != record['sha256']:
                return self.data
            data = json.loads(payload)
            if (data['version'] != VERSION or type(data['cursor']) is not int or
                    data['cursor'] <= self.cursor):
                return self.data
            scores = data['scores']
            if not all(isinstance(k,str) and k and type(v) in (int,float) and
                       isfinite(v) and 0 < v < 1e4 for k,v in scores.items()):
                return self.data
            self.data = scores
            self.cursor = data['cursor']
            self.stamp = stamp
        except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
            pass
        return self.data
