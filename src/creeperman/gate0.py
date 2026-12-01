"""Preflight a declared finite original-host index before a bulk acquisition."""
import argparse
import json
from decimal import Decimal
from pathlib import Path

from .baseline_index import cache_dir, matching_masks
from .core import YEARS, annual_hits, audit_binding, bit, canonical, host, jsonl, sha, weights
from .source_precheck import new_output


def screen(manifest, baseline, audit, model, reviewed, remaining, out):
    if not remaining.is_finite() or remaining <= 0:
        raise ValueError('remaining EED must be finite and positive')
    manifest_hash = sha(manifest)
    specs = json.loads(manifest.read_bytes())
    binding, annual = audit_binding(audit, model)
    if baseline.name != binding['baseline_id']:
        raise ValueError('baseline name mismatch')
    ledger_hash = sha(reviewed)
    prior = set()
    for _,r in jsonl(reviewed):
        if (r.get('authority') != binding['id'] or r.get('validation_status') != 'verified_web_year'
                or type(r['year']) is not int or r['year'] not in YEARS or host(r['hostname']) != r['hostname']):
            raise ValueError('incompatible reviewed ledger')
        prior.add((r['year'],r['hostname']))
    scopes, populations, hashes = {}, {}, {}
    def checked(spec, field):
        path = manifest.parent/spec[field]
        digest = spec[field+'_sha256']
        if sha(path) != digest:
            raise ValueError('changed input: '+field)
        hashes[path]=digest
        return path
    for spec in specs:
        name = spec['scope']
        if not name or name in scopes:
            raise ValueError('missing or duplicated scope')
        checked(spec,'coverage_evidence')
        coverage = spec['coverage']
        if coverage not in ('complete','partial','unknown') or not spec.get('date_basis'):
            raise ValueError('invalid coverage or date basis')
        if spec['date_status'] not in ('observed','hypothetical','outside','unknown'):
            raise ValueError('invalid date status')
        keys = set()
        if coverage != 'unknown':
            for _, r in jsonl(checked(spec,'keys')):
                if type(r['year']) is not int or r['year'] not in YEARS or host(r['hostname']) != r['hostname']:
                    raise ValueError('unexpected indexed host-year')
                keys.add((r['year'],r['hostname']))
        if keys and spec['date_status'] == 'outside':
            raise ValueError('out-of-period scope contains core keys')
        populations[name]=keys
        scopes[name]={'coverage':coverage,'date_status':spec['date_status'],'date_basis':spec['date_basis'],
                      'coverage_sha256':spec['coverage_evidence_sha256'],'index_sha256':spec.get('keys_sha256'),
                      'bulk_url':spec.get('bulk_url'),'bulk_bytes':spec.get('bulk_bytes')}
    universe = set().union(*populations.values())
    wanted={y:set() for y in YEARS}
    for y,h in universe:
        wanted[y].add(h)
    index=cache_dir(audit,binding)
    if (index/'baseline-manifest.json').exists():
        masks=matching_masks(baseline,annual,binding,index,wanted)
        hits={(y,h) for y,h in universe if masks.get(h,0)&bit(y)}
    else:
        hits={(y,h) for y,targets in wanted.items() if targets for h in annual_hits(baseline/f'{y}.txt',annual[y],targets)}
    weight=weights(model)
    union=set()
    dated_union=set()
    def mass(keys):
        return sum((weight.get(h.rsplit('.',1)[-1],Decimal(0)) for y,h in keys),Decimal(0))
    for name,keys in populations.items():
        scope=scopes[name]
        outside=keys-hits-prior
        total=mass(outside)
        complete=scope['coverage']=='complete' and scope['date_status']!='unknown'
        if complete:
            union.update(outside)
            if scope['date_status']=='observed':
                dated_union.update(outside)
        scope.update(enumerated=len(keys),baseline_hits=len(keys&hits),prior_only=len((keys-hits)&prior),
                     observed_outside=len(outside),weight_on_enumerated_keys=str(total),upper_eed=str(total) if complete else None,
                     percent_of_gap=str(100*total/remaining) if complete else None,
                     eligible_for_bulk=bool(complete and scope['date_status']=='observed' and total>0))
    for path,digest in {**hashes, reviewed:ledger_hash,manifest:manifest_hash}.items():
        if sha(path)!=digest:
            raise ValueError('input changed during screening')
    total=mass(union)
    all_finite=all(s['upper_eed'] is not None for s in scopes.values())
    result={'schema':'source-capacity-v1','authority':binding['id'],'reviewed_sha256':ledger_hash,
            'manifest_sha256':manifest_hash,'remaining_eed':str(remaining),'scopes':scopes,
            'bounded_union_keys':len(union),'bounded_union_eed':str(total),
            'bounded_observed_year_keys':len(dated_union),'bounded_observed_year_upper_eed':str(mass(dated_union)),
            'all_sources_upper_eed':str(total) if all_finite else None}
    with new_output(out) as stage:
        (stage/'report.json').write_bytes(canonical(result))
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('manifest','baseline','audit','model','reviewed','out'):
        p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--remaining',type=Decimal,required=True)
    screen(**vars(p.parse_args()))


if __name__=='__main__':
    main()
