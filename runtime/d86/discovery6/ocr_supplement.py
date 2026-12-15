"""Extra catalogues are independent of the original schedule and cloud reservations."""
from pathlib import Path
import hashlib
import sys


def load(existing, remote):
    folder = Path(__file__).resolve().parents[1]/'discovery33/sources'
    source = folder/'load_local.py'
    if source.is_symlink() or hashlib.sha256(source.read_bytes()).hexdigest() != (
            '541cb5b935828f927527a5de9fd772642dae8cccacdc0f2a4cd8441433d8b4da'):
        raise ValueError('unexpected catalogue reader version')
    sys.path.insert(0, str(folder))
    try:
        import load_local
        if Path(load_local.__file__).resolve() != source:
            raise ValueError('unexpected catalogue reader')
        rows = load_local.load_local(1200, existing, remote)
        sample = tuple(load_local.load_local(30, existing, remote))
    finally:
        sys.path.pop(0)
    # Keep both source samples eligible without increasing the batch limit.
    from itertools import zip_longest
    try:
        script=Path(__file__).resolve().parents[1]/'discovery35/supply/load_pilot.py'
        if script.is_symlink() or script.resolve(strict=True)!=script:
            raise ValueError('pilot path')
        raw=script.read_bytes()
        if hashlib.sha256(raw).hexdigest()!='a7558889a078faf7f98c464caa9eb2f759f608e778cc162259d13d75b0f13129':
            raise ValueError('pilot code')
        scope={'__file__':str(script),'__name__':'pilot35'}
        exec(compile(raw,str(script),'exec'),scope)
        pilot=scope['load_pilot'](existing,remote)
        if {k.casefold() for k in rows}.intersection(k.casefold() for k in pilot):
            raise ValueError('overlapping pilots')
    except (OSError, KeyError, ValueError, TypeError, ImportError) as exc:
        print('SUPPLEMENT35_SKIPPED',type(exc).__name__,flush=True)
        pilot={}
    sample=tuple(k for pair in zip_longest(pilot,sample) for k in pair if k is not None)
    rows.update(pilot)
    try:
        script=Path(__file__).resolve().parents[1]/'discovery38/supply/load38.py'
        if script.is_symlink() or script.resolve(strict=True)!=script:
            raise ValueError('pilot path')
        raw=script.read_bytes()
        if hashlib.sha256(raw).hexdigest()!='79203a3bd2787d14e7ecef27a72e1b77f028e73dec70ff29d741d9599d600dd7':
            raise ValueError('pilot code')
        scope={'__file__':str(script),'__name__':'pilot38'}
        exec(compile(raw,str(script),'exec'),scope)
        pilot=scope['load_pilot'](existing,remote)
        if {k.casefold() for k in rows}.intersection(k.casefold() for k in pilot):
            raise ValueError('overlapping pilots')
    except (OSError, KeyError, ValueError, TypeError, ImportError, EOFError, RuntimeError) as exc:
        print('SUPPLEMENT38_SKIPPED',type(exc).__name__,flush=True)
        pilot={}
    sample=tuple(k for pair in zip_longest(pilot,sample) for k in pair if k is not None)
    rows.update(pilot)
    try:
        path=Path(__file__).resolve().parents[1]/'discovery39/win/extension.py'
        raw=path.read_bytes()
        if path.is_symlink() or path.resolve(strict=True)!=path or hashlib.sha256(raw).hexdigest()!='7772f68dc363cd76eeafece643e32b7dc659568ca31b489db4c7a0fdf394db38':
            raise ValueError('changed d39')
        scope={'__name__':'discovery39','__file__':str(path)}
        exec(compile(raw,str(path),'exec'),scope)
        rows,sample=scope['extend'](rows,sample,existing,remote)
    except (OSError,ValueError,TypeError,KeyError,EOFError,RuntimeError,ImportError) as exc:
        print('SUPPLEMENT39_SKIPPED',type(exc).__name__,flush=True)
    return rows, sample



from creeperman.recall_series_policy import LiveRank,prioritize
_rank=LiveRank(Path(__file__).resolve().parents[1]/'discovery39/win/priority.json')
def select_due(pool, retry, slots, sample, choose):
    scores=_rank.current()
    if scores:
        return prioritize(pool,retry,slots,sample,choose,scores)
    return _fallback(pool,retry,slots,sample,choose)

def _fallback(pool, retry, slots, sample, choose):
    """Reserve at most two of ten slots for a diverse pilot. Never bypass due filters."""
    if not 0 <= len(retry) <= slots:
        raise ValueError('retry slots')
    used = {r[0].casefold() for r in retry}
    left = slots - len(retry)
    eligible = {r[0]:r for r in pool if r[0].casefold() not in used}
    front = [eligible[k] for k in sample if k in eligible][:min(2,left)]
    used.update(r[0].casefold() for r in front)
    other = [r for r in eligible.values() if r[0].casefold() not in used]
    return retry + front + choose(other, left-len(front))


def _reserve():
    """Rehydrate dates from the signed catalogue only when the queue gets short."""
    import gzip, json
    from creeperman.recall_catalog import expand
    from creeperman.recall_editions import publication_year
    folder = Path(__file__).resolve().parents[1]/'discovery33/sources'
    raw = (folder/'manifest.json').read_bytes()
    if hashlib.sha256(raw).hexdigest() != '1d5ff939cfc6abb7f3a76bd978a9b4947b0daa7a176503589592bc984d1c782a':
        raise ValueError('changed survey')
    manifest = json.loads(raw)
    blob = (folder/'reserve.jsonl.gz').read_bytes()
    if hashlib.sha256(blob).hexdigest() != manifest['files']['reserve.jsonl.gz']:
        raise ValueError('changed reserve')
    by_id = {}
    for digest, source in manifest['sources'].items():
        body = gzip.decompress((folder/source['cache']).read_bytes())
        proof = dict(url=source['url'],sha256=digest,count=source['docs'])
        for ident,series,meta in expand([(body,proof)],set()):
            by_id[digest,meta['doc_index']] = (ident,series,meta)
    used = set()
    for raw in gzip.decompress(blob).splitlines():
        line = json.loads(raw)
        ident,series,meta = by_id[line['query_sha256'],line['doc_index']]
        if (ident != line['id'] or series != line['series'] or ident.casefold() in used
                or publication_year(meta['date']) != meta['year'] or not 1996 <= meta['year'] <= 2001):
            raise ValueError('changed reserve item')
        used.add(ident.casefold())
        yield ident,series,meta
    if len(used) != manifest['reserve']:
        raise ValueError('incomplete reserve')


class Reserve:
    def __init__(self):
        self.rows = _reserve()
        self.empty = False

    def take(self, existing, remote, done, limit=1200):
        if self.empty:
            return {}
        skip = {k.casefold() for seq in (existing, remote, done) for k in seq}
        out = {}
        try:
            for row in self.rows:
                if row[0].casefold() in skip:
                    continue
                out[row[0]] = row
                if len(out) == limit:
                    return out
            self.empty = True
        except (ValueError, OSError, TypeError, KeyError, EOFError) as exc:
            self.empty = True
            print('RESERVE33_SKIPPED',type(exc).__name__,flush=True)
            return {}
        return out
