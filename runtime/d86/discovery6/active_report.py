"""Read the sealed Azure index and refresh only the local active report."""
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
from pathlib import Path
import json,re,time,subprocess
from filename_policy import binding
from creeperman.recall_collection import atomic_report
from creeperman.core import sha
from creeperman.locking import collector_lock

P=Path(__file__).resolve().parent
R=P.parent/'discovery32'
CST=timezone(timedelta(hours=8))
CLIENT=Path('C:/Users/H/Documents/Codex/2026-12-08/qing/work/cloud-rollout/cloud-stream.ps1')

def need(test,reason):
    if not test:raise ValueError(reason)

def validate(response):
    items=response.splitlines()
    proof,=[v for v in items if v.startswith('verified_prefix ')]
    body,=[json.loads(v[7:])for v in items if v.startswith('ACTIVE ')]
    version=json.loads((R/'version.json').read_bytes())
    pin=binding()
    need(body['artifact']==version['artifact']==sha(R/'active.pyz') and body['version']==pin['file_rule']
         and pin['file_filter_sha256']==version['files']['creeperman/recall_file_filter.py'],'incorrect active rules')
    need(body['primary']=='active' and body['baseline']=='merge261121-3' and body['submission_ready'] is False
         and body['qualified_eed'] is None and re.fullmatch('[a-f0-9]{64}',body['snapshot']),'scope')
    through=datetime.fromtimestamp(body['through'],CST).isoformat()
    need(proof.startswith(f"verified_prefix {body['batches']} through {through} "),'clock')
    need('UnitFileState=enabled' in items,'cloud timer is not enabled')
    need(body['through']<=body['generated']<=time.time()+60,'creation time')
    extra={}
    if 'legacy_ambiguous' in body:
        # A subset of active leads. Never add it to the active count.
        hints=body['legacy_ambiguous']
        need(isinstance(hints,dict) and type(hints.get('keys')) is int and 'weight' in hints,'legacy subset')
        extra['legacy_ambiguous']=hints
    need(set(body['active_years'])<={str(y) for y in range(1996,2002)},'annual range')
    for i,k in enumerate(('keys','weight')):
        val=lambda name:D(body[name]['all'][k])
        need(val('raw')==val('file_free')+val('file_only'),'unbalanced report')
        need(0<=val('active')<=val('file_free')<=val('raw') and 0<=val('rescued')<=val('file_free'),'eligibility')
        need(sum(D(pair[i]) for pair in body['active_years'].values())==val('active'),'annual totals')
        if extra:need(0<=D(hints[k])<=val('active'),'legacy subset')
    return dict(through=through,source_sha256=body['artifact'],snapshot=body['snapshot'],
                baseline=body['baseline'],version=body['version'],batches=body['batches'],
                active=body['active'],yearly=body['active_years'],
                file_only=body['file_only']['all'],separate_clean_evidence=body['rescued']['all'],
                nonfile_before_structure=body['file_free'],scope='discovery only',qualified_eed=None,
                submission_ready=False,**extra)

def refresh():
    output=P/'ledger'/'active.json'
    with collector_lock(output.with_suffix('.refresh')):
        raw=subprocess.run(['pwsh','-NoLogo','-NoProfile','-File',str(CLIENT),'-Node','azure',
            '-ScriptFile',str(R/'read_active.sh')],capture_output=True,check=True,timeout=180)
        result=validate(raw.stdout.decode('utf-8-sig'))
        if output.exists():
            prior=json.loads(output.read_bytes())
            need(result['through']>=prior['through'] and result['batches']>=prior['batches'],'clock regression')
        atomic_report(output,result)
    print(json.dumps(result,ensure_ascii=False))
