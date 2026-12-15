"""Full discovery ledger: union historical keys and current sightings outside each frozen year."""
from pathlib import Path
from decimal import Decimal as D
from collections import Counter,defaultdict
import sys,os,json,time,argparse,sqlite3,hashlib,gzip
from contextlib import closing
if (Path(__file__).resolve().parents[1]/'src/creeperman').is_dir():
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from creeperman.core import audit_binding,bit,canonical,weights,host,YEARS
from creeperman.recall_collection import readonly,atomic_report
from creeperman.baseline_index import BaselineIndex
from creeperman.year_masks import baseline_masks,accepted_revision
def count(keys,model):
    counts=Counter(h.rsplit('.',1)[-1] for y,h in keys)
    total=sum((model.get(t,D(0))*n for t,n in counts.items()),D('0.0000'))
    return dict(keys=len(keys),eed=str(total),no_model=sum(n for t,n in counts.items() if t not in model))
def measure(current,history,model,base):
    """Count raw sightings. Source dates do not establish target website years."""
    merged=history|current
    total=count(merged,model)
    byyear={str(y):count({(t,h) for t,h in merged if t==y},model) for y in YEARS}
    if sum(D(row['eed']) for row in byyear.values())!=D(total['eed']):raise ValueError('year aggregation')
    return dict(all=total,hosts=len({h for y,h in merged}),years=byyear,existing=count(history,model),
                collected=count(current-history,model),overlap=len(history&current),baseline_eed=str(base),
                scope='raw_discovery_diagnostic_only',minimum=str(base/100),
                qualified_eed=None,confirmed_increment=None,submission_ready=False,
                increase_percent=None,remaining=None)
def cloud(root):
    opts=json.loads((root/'node.json').read_bytes())
    opt={**opts,**opts.get('source_settlement',{})}
    model=root/opt['model']
    binding,annual=audit_binding(root/opt['audit'],model)
    idx=root/opt.get('baseline_index',str(Path(opts['state'])/'baseline-index'))
    state=root/'recall'
    meta=json.loads((state/'latest.json').read_bytes())
    if meta['baseline_binding']!=binding['id']:raise ValueError('binding mismatch')
    gz=(state/meta['file']).read_bytes()
    if hashlib.sha256(gz).hexdigest()!=meta['sha256']:raise ValueError('snapshot mismatch')
    with closing(readonly(root/opts['source_db'])) as source:
        source.execute('BEGIN')
        if accepted_revision(source)!=meta['reviewed_revision']:raise ValueError('history changed, retry after sync')
        history={(y,host(h,candidate=False)) for y,h in source.execute('SELECT year,hostname FROM discovery_seen WHERE year BETWEEN 1996 AND 2001')}
    with BaselineIndex(root/opt['baseline'],annual,idx,build_if_missing=False) as index:
        masks=baseline_masks(index,[h for y,h in history])
        index.verify_sources()
    history={k for k in history if not masks[k[1]]&bit(k[0])}
    current={(r['year'],r['hostname']) for r in map(json.loads,gzip.decompress(gz).splitlines()) if r['year'] in YEARS}
    if len(current)!=meta['counts'].get('unreviewed_year',0):raise ValueError('partial snapshot')
    report=measure(current,history,weights(model),D(str(binding['baseline_eed'])))
    report.update(snapshot=meta['snapshot'],baseline=meta['baseline'],generated=int(time.time()),mode='collection_union')
    pace=json.loads((state/'pace.json').read_bytes())
    if pace['snapshot']!=meta['snapshot']:raise ValueError('pace not ready')
    report['first_seen_eed_24h']=pace['last_24h']['conditional_eed']
    report['full_window']=pace['full_window']
    report['first_seen_today']=pace['today']['conditional_eed']
    if json.loads((state/'latest.json').read_bytes())['snapshot']!=meta['snapshot']:raise ValueError('snapshot rolled')
    atomic_report(state/'collection_eed.json',report)
    return report
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--root',type=Path,required=True)
    opts=ap.parse_args()
    print(json.dumps(cloud(opts.root.resolve())))

