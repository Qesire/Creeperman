"""Recheck source rows without loading the full cloud export or advancing its cursor."""
from collections import Counter,defaultdict
from contextlib import ExitStack,closing
from decimal import Decimal as D
from pathlib import Path
import gzip,json,re,sys,tempfile,hashlib
from creeperman.core import canonical
from creeperman.recall_memory import SortedHosts
from creeperman.recall_streaming import get_header
from filename_policy import binding, rules, weak
from creeperman import recall_clean_ledger

Q=Path(__file__).resolve().parent
W=Q.parent
INPUT=W/'submit/batch/inputs'
B=Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')
AUDIT_VERSION='receipt-audit-v3'
sys.path.insert(0,'G:/Creeperman/scripts')
import audit_recall_evidence as audit
from audit_recall_evidence import sha,load,require
sys.path.insert(0,str(INPUT))
from equivalent_english_domains import HOST_RE,load_english_weights,calculate

def resolve(rel):
    p=(W/rel).resolve(strict=True)
    require(p.is_relative_to(W) and p.is_file(),'invalid local source')
    return p

def inspect_rows(directory,label,proof):
    """Bind the remote packet to local observations, including repeats within a packet."""
    p=directory/'records.jsonl'
    note=load(directory/'receipts.json')
    d=proof['digest']
    require(re.fullmatch('[a-f0-9]{64}',d) and note['digest']==d and note['rows']==proof['n'] and
            sha(p) in ({note['records_sha']} if 'records_sha' in note else {note['source_sha'],d}),'packet identity')
    first=proof['first']
    require(all(type(x)is int and 1<=x<=proof['n'] for x in first) and first==sorted(set(first)),'receipt indexes')
    wanted=set(first)
    h=hashlib.sha256()
    n=0
    seen=set()
    with p.open('rb')as src,gzip.open(W/'cloud'/(d+'.jsonl.gz'),'rb')as cloud:
        for n,(a,b)in enumerate(zip(src,cloud,strict=True),1):
            r=json.loads(a)
            require(json.loads(b)==dict(r,status='unreviewed',evidence=r.get('evidence','dated_reference')),'altered observation')
            h.update(b)
            k=audit.key(r)
            require(n not in wanted or k not in seen,'late duplicate used for credit')
            seen.add(k)
            yield r,n,n in wanted
    require(n==proof['n'] and h.hexdigest()==d and len(seen)==note['keys'],'payload hash or count')

def check_totals(rows,weight,scope):
    require(rows==scope.get('new',0) and weight==D(scope.get('raw_weight',0)),'cloud allocation mismatch')

def file_decision(row,isolated,file_reason,clean_keys):
    """Only an original, non-isolated observation can support a clean key."""
    k=audit.key(row)
    why=file_reason(row,k[1])
    if not isolated and not why:
        clean_keys.add(k)
    return dict(file_filter_decision='isolated' if isolated else 'excluded' if why else 'retained',
                file_exclusion_reason=why or None)

def clean_totals(fresh,clean_keys,model):
    keys=fresh & clean_keys
    mass=sum((model.get(h.rsplit('.',1)[1],D(0))for _,h in keys),D('0.0000'))
    return len(keys),str(mass)

def issue(row,action,isolated):
    if isolated:return 'isolated_source'
    if action in ('hostname_quarantine','semantic_review','prior_exclusion','outside_core_or_undated'):return action
    if row.get('role')=='native_http_site':return 'directory_http_fields_review'
    if row.get('directory') or row.get('role') in ('institutional_directory','publisher_designated_home_page'):
        return 'directory_review'
    if action.startswith('archive_'):return action
    return 'source_only'

def records(readout):
    lines=[line for line in readout.read_text('utf-8-sig').splitlines() if line.startswith('EXPANSION ')]
    require(len(lines)==1,'missing completed readout')
    z=json.loads(lines[0].split(' ',1)[1])
    require(z['failures']==z['pending_errors']==0 and re.fullmatch('[a-f0-9]{64}',z['snapshot']),'unclean readout')
    return z

def audit_identity(manifest,tld):
    return dict(version=AUDIT_VERSION,manifest=sha(manifest),implementation=sha(Path(__file__)),
                rules=sha(audit.ROOT/'src/creeperman/recall_evidence.py'),audit=sha(Path(audit.__file__)),
                iana=sha(tld),ledger_sha256=sha(Path(recall_clean_ledger.__file__)),**binding())

def verify_cache(target,identity,snapshot):
    prior=load(target/'audit.json')
    require(all(prior.get(k)==v for k,v in identity.items()) and prior['snapshot']==snapshot and
            sha(target/'decisions.jsonl.gz')==prior['decisions_sha256'] and
            prior['confirmed_increment'] is None and prior['submission_ready'] is False,'stale ledger')

def run(path):
    manifest=Path(path).resolve(strict=True)
    require(manifest.is_relative_to(W),'outside workspace')
    spec=load(manifest)
    readout=resolve(spec['readout'])
    require(sha(readout)==spec['readout_sha'],'changed ingress receipt')
    z=records(readout)
    proof=z['receipt_proof']
    require(proof and set(proof)==set(spec['groups']) and len(set(x['digest']for x in proof.values()))==len(proof),'coverage')
    hdr=get_header(W/'cloud/export38.json.gz')
    require(all(z[k]==hdr[k] for k in ('baseline_binding','reviewed_revision','weights_sha256')),'bindings')
    base=load(INPUT/'baseline_summary.json')
    require(hdr['baseline']==base['baseline']==B.name and sha(INPUT/'q2_tld_top_langs.json')==base['model_sha256']
            and sha(INPUT/'equivalent_english_domains.py')==base['calculator_sha256'],'calculator identity')
    model=load_english_weights(INPUT/'q2_tld_top_langs.json')
    require(hashlib.sha256(canonical(sorted((k,str(v))for k,v in model.items()))).hexdigest()==z['weights_sha256'],'model')
    old,_,local=audit.proposals(INPUT.parent,z['baseline_binding'])
    old={audit.key(row)for row in old}
    tld=audit.ROOT/'config/iana_tlds_2026-12-02.txt'
    tlds={s.lower()for s in tld.read_text('ascii').splitlines() if s and not s.startswith('#')}
    counts=defaultdict(Counter)
    bygroup=defaultdict(set)
    credited=set()
    clean_keys=set()
    first_refs={}
    # Keep immutable receipts for the unfiltered and tag-only classifiers separate.
    identity=audit_identity(manifest,tld)
    bucket=W/'guardrail'/AUDIT_VERSION
    bucket.mkdir(parents=True,exist_ok=True)
    # Immutable cache per input AND implementation. An updated reporting
    # engine must neither reuse a stale receipt nor overwrite the old audit.
    target=bucket/hashlib.sha256(canonical(identity)).hexdigest()
    if target.exists():
        verify_cache(target,identity,z['snapshot'])
        print('verified previous receipt audit',target);return
    with tempfile.TemporaryDirectory(dir=bucket)as tmp,ExitStack() as stack:
        folder=Path(tmp)/'ready'
        folder.mkdir()
        indexes={}
        for year in base['years']:
            y=year['year'];p=B/f'{y}.txt'
            require(p.stat().st_size==year['bytes'] and sha(p)==year['sha256'],'annual digest')
            indexes[y]=stack.enter_context(closing(SortedHosts(p)))
        dest=folder/'decisions.jsonl.gz'
        with gzip.open(dest,'wb',compresslevel=2)as out:
            def record(label,g,r,n,isolated,first):
                y,h=k=audit.key(r)
                require(r['locator'] is not None and r['source_url'] and r.get('field_date') and
                        re.fullmatch('[a-f0-9]{64}',r['sha256']) and r['year_evidence_for_target'] is False,'locator')
                action,risks=audit.assess(h,y,r,tlds,withheld=k in old and k not in local)
                disposition=issue(r,action,isolated)
                decision=file_decision(r,isolated,rules.file_reason,clean_keys)
                decision['legacy_filename_hint']=bool(rules.legacy_hint(r))
                if not isolated:
                    require(y in indexes and HOST_RE.fullmatch(h) and not indexes[y].lookup(h)[1],'baseline or syntax')
                    bygroup[g].add(k)
                    counts[g]['intake_rows']+=1
                    if decision['file_exclusion_reason']:counts[g]['file_excluded_rows']+=1
                    elif weak(r,h):counts[g]['legacy_hint_retained_rows']+=1
                if first:
                    require(not isolated and k not in credited and k not in old and k not in local,'duplicate first')
                    credited.add(k)
                    first_refs[k]=g
                counts[g][disposition]+=1
                if isolated:counts[g]['isolated_rows']+=1
                review=spec.get('spelling_review',{}).get(r.get('source_row',''))
                if review:counts[g]['possible_typo']+=1
                out.write(canonical(dict(label=label,group=g,seq=n,first=first,isolated=isolated,
                    digest=None if isolated else proof[label]['digest'],hostname=h,year=y,action=action,reasons=risks,
                    disposition=disposition,spelling_review=review,locator=r['locator'],sha256=r['sha256'],
                    source_url=r['source_url'],source_row=r.get('source_row'),field_date=r['field_date'],
                    year_basis=r.get('year_basis'),flags=r.get('flags'),prior_proposal=k in local,
                    original_quarantine=r.get('quarantine_reason'),annual_acceptance=None,**decision)))
            for label,item in proof.items():
                require(re.fullmatch('[a-z][a-z0-9]+',label),'label')
                count=0;mass=D('0.0000')
                for r,n,first in inspect_rows(Q/label,label,item):
                    record(label,spec['groups'][label],r,n,False,first)
                    if first:
                        count+=1;mass+=model.get(r['hostname'].rsplit('.',1)[1],D(0))
                check_totals(count,mass,z['scopes'][label])
            for ref in spec['isolated']:
                p=resolve(ref['path'])
                require(sha(p)==ref['sha'],'isolation digest')
                with p.open('rb')as stream:
                    for n,line in enumerate(stream,1):
                        record(ref['label'],ref['group'],json.loads(line),n,True,False)
        annual={}
        clean_annual={}
        for y in indexes:
            names=sorted(h for year,h in credited if year==y)
            if not names:continue
            p=Path(tmp)/'receipt-check.list'
            p.write_bytes(''.join(h+'\n' for h in names).encode())
            stats,_=calculate(p,model)
            mass=sum((model.get(h.rsplit('.',1)[1],D(0)) for h in names),D('0.0000'))
            require(stats['unique_valid_domains']==len(names) and D(stats['equivalent_english_domains'])==mass,'calculator')
            annual[y]=[len(names),str(mass)]
            clean_annual[y]=clean_totals({(y,h)for h in names},clean_keys,model)
        # Keep the cloud's original first group even when a different group
        # supplies the valid observation. Neither row order nor repeats add EED.
        for g,keys in bygroup.items():
            fresh={k for k in keys if first_refs.get(k)==g}
            counts[g].update(unique_keys=len(keys),first_count=len(fresh))
            counts[g]['first_weight']=str(sum((model.get(h.rsplit('.',1)[1],D(0))for _,h in fresh),D('0.0000')))
            counts[g]['file_clean_first_count'],counts[g]['file_clean_first_weight']=clean_totals(fresh,clean_keys,model)
        clean_count,clean_weight=clean_totals(credited,clean_keys,model)
        require(sum(v['intake_rows']+v['isolated_rows']for v in counts.values())==spec['rows'],'incomplete source decisions')
        note=dict(scope='receipt rows only, discovery weights',groups=counts,
             yearly_file_clean_discovery=clean_annual,
             file_clean_first_count=clean_count,file_clean_first_weight=clean_weight,
             snapshot=z['snapshot'],decisions_sha256=sha(dest),yearly_discovery=annual,
             confirmed_increment=None,submission_ready=False,**identity)
        (folder/'audit.json').write_bytes(canonical(note))
        require(identity==audit_identity(manifest,tld),'changed audit inputs')
        verify_cache(folder,identity,z['snapshot'])
        folder.rename(target)
        print(target,json.dumps(counts,ensure_ascii=False))
