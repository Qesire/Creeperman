"""Verified optional triples consumed by stream_ocr_v14 after catalogues() completes."""
from pathlib import Path
import hashlib,json,re
from creeperman.recall_editions import publication_year
from creeperman.recall_offline import SAFE

ROOT=Path(__file__).resolve().parent
PIN='9a2feb6d6515d0003fa4c72161a4749650079c4c68a022abdc6d683d687c476d'

def load_local(limit=30,existing=(),remote=()):
    """Return a dict keyed by edition, excluding existing and remote names.

    Prefix is taken before exclusions; repeats do not expand the pilot.
    Call only once at worker startup. Live remote_ids() still applies to each batch.
    """
    if type(limit) is not int or not 0 <= limit <= 1200:raise ValueError('pilot limit')
    body=(ROOT/'local_schedule.json').read_bytes()
    if hashlib.sha256(body).hexdigest()!=PIN:raise ValueError('changed local schedule')
    rows=json.loads(body)
    if len(rows)!=1200:raise ValueError('row count')
    seen=set();pool={}
    excluded={k.casefold() for k in existing}
    excluded.update(k.casefold() for k in remote)
    for i,(name,s,m) in enumerate(rows):
        k=name.casefold()
        if not (SAFE.fullmatch(name) and not name.endswith('.') and k not in seen
                and isinstance(s,str) and s and type(m['year']) is int
                and publication_year(m['date'])==m['year']
                and type(m['doc_index']) is int and 0<=m['doc_index']<2500
                and re.fullmatch('[0-9a-f]{64}',m['query_sha256'])):
            raise ValueError('invalid local schedule')
        seen.add(k)
        if i<limit and k not in excluded:pool[name]=(name,s,m)
    return pool

if __name__=='__main__':
    print('proposed candidates only',len(load_local()),len(load_local(1200)))
