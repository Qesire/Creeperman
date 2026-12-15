"""D64. Offer local editions to the existing selector, never dispatch or open a network."""
from collections import Counter, defaultdict
import gzip
import hashlib
import itertools
import json
from pathlib import Path

PIN = '2a75b97a23463fafd4fe30c842b2a205a753f23016f26cfdb3d2beb8f8fdba66'
SIZE = 257751
HERE = Path(__file__).resolve().parent
FILE = (HERE.parent / 'discovery64/winpolicy' if HERE.name == 'discovery6' else HERE) / 'reserve64.json.gz'


def load64(path=FILE):
    if path.is_symlink() or path.resolve(strict=True) != path or path.stat().st_size != SIZE:
        raise ValueError('D64 projection path or size')
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != PIN:
        raise ValueError('D64 projection digest')
    return json.loads(gzip.decompress(raw))


class Promote64:
    """Use the two live-score positions as a demand signal. No separate retry clock."""
    def __init__(self):
        data = load64()
        self.blocked = set(data['excluded'])
        self.stock = {}
        self.aliases = {}
        self.signatures = {}
        self.groups = defaultdict(list)
        urls = {}
        for name, series, meta, title, aliases in data['rows']:
            key = name.casefold()
            signature = series, meta['date'][:10], title
            if key in self.stock or key in self.blocked or signature in self.signatures:
                raise ValueError('D64 duplicate edition')
            meta['query_url'] = urls.setdefault(meta['query_sha256'], meta['query_url'])
            self.signatures[signature] = key
            self.stock[key] = (name, series, meta)
            self.groups[series].append(key)
            for other in aliases:
                self.aliases[other] = key
        for group in self.groups.values():
            group.sort(key=lambda k: (-self.stock[k][2]['year'], k))
        self.pending = None
        self.owned = set()
        print('RESERVE64_LOADED', len(self.stock), len(self.blocked), flush=True)

    def _skip(self, current, remote, done):
        # Include assignment changes and newly visible title matches. Recheck owned
        # editions too, since a new assignment can arrive after an earlier refill.
        occupied = {k.casefold() for group in (remote, done) for k in group}
        conflicts = {key for key in occupied.intersection(self.stock)
                     if self.stock[key][0] in self.owned}
        for name, series, meta in current.values():
            key = name.casefold()
            occupied.add(key)
            if key in self.stock and self.stock[key][0] != name:
                conflicts.add(key)
            title = meta.get('title')
            if isinstance(title, str) and isinstance(meta.get('date'), str):
                sig = series, meta['date'][:10], ' '.join(title.casefold().split())
                key = self.signatures.get(sig)
                if key and key != name.casefold():
                    conflicts.add(key)
        conflicts.update(self.aliases[k] for k in self.aliases.keys() & occupied)
        occupied.update(conflicts)
        return occupied, conflicts

    def restore(self, current, remote, done, root):
        """Restore materialized editions before the worker replays its local OCR files."""
        skip, _ = self._skip(current, remote, done)
        rows = {}
        for path in root.glob('*.ocr'):
            key = path.stem.casefold()
            row = self.stock.get(key)
            if row and key not in skip and row[0] == path.stem:
                rows[row[0]] = row
        self.owned.update(rows)
        return rows

    def refill(self, addition, current, pool, remote, done, retries, misses, now, scores):
        """Update addition and this batch's ready pool. Retry and pilot slots remain unchanged."""
        skip, conflicts = self._skip(current, remote, done)
        if conflicts:
            pool[:] = [r for r in pool if r[0] not in self.owned or r[0].casefold() not in conflicts]

        def ready(name):
            return retries.ready(name, now) and misses.ready(name, now)

        # Restore failed editions even if their series lost promotion after restart.
        if self.pending is None:
            self.pending = set()
            for name in retries.due:
                key = name.casefold()
                if key in self.stock and name not in done and name not in current:
                    if self.stock[key][0] == name:
                        self.pending.add(key)
                    else:
                        self.blocked.add(key)
        skip.update(self.blocked)
        if self.pending:
            restored = {}
            for key in sorted(self.pending):
                row = self.stock[key]
                name = row[0]
                if key not in skip:
                    restored[name] = row
                    skip.add(key)
                    if ready(name):
                        pool.append(row)
            self.owned.update(restored)
            addition.update(restored)
            self.pending.difference_update(k.casefold() for k in restored)
            if restored:
                print('RESERVE64_RESTORED', len(restored), flush=True)

        if not scores:
            return
        # Match choose52: expired negative probes cannot stand in for fresh supply.
        active = Counter(series for name, series, _ in pool if series in scores and
                         not (name in misses.events and name not in retries.timeouts and
                              now >= misses.events[name]['at'] + 86400))
        leaders = 0
        offered = {}
        for series in sorted(scores, key=lambda s: (-scores[s], s)):
            count = active[series]
            if count < 4:
                for key in self.groups.get(series, ()):
                    if key in skip:
                        continue
                    row = self.stock[key]
                    if not ready(row[0]):
                        continue
                    offered[row[0]] = row
                    count += 1
                    if count == 12:
                        break
            if count:
                leaders += 1
                if leaders == 2:
                    break
        if offered:
            self.owned.update(offered)
            addition.update(offered)
            pool.extend(offered.values())
            print('RESERVE64', len(offered), dict(Counter(r[1] for r in offered.values())), flush=True)

    def fallback(self, reserve, current, remote, done):
        """Keep the original low-stock reader and limit, excluding known duplicates."""
        skip, _ = self._skip(current, remote, done)
        rows = reserve.take(itertools.chain(skip, self.blocked), (), ())
        self.owned.update(k for k in rows if k.casefold() in self.stock)
        return rows
