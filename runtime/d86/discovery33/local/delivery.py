"""One-time preparation, local pinning, and post-delivery manifest. No network I/O."""
from prepare import *
import tempfile,shutil
sys.path.insert(0,str(W/'discovery30'))
import report30
from creeperman.recall_intake import pin_once

def inputs():
    source=load(OUT/'source.json')
    need(source['start']==START and source['end']==END and source['anchor']==END_SIG and source['after']==Z5 and all(source[k]==v for k,v in binding().items()),'wrong release')
    x=START
    for label,pkt in source['packets'].items():
        path=OUT/label
        need(re.fullmatch(re.escape(PREFIX)+'[0-9]{2,}',label) and x==pkt['lo'] and x<pkt['hi']<=END,'packet sequence')
        for name,sig in [('source','source_sha'),('records','records_sha'),('quarantine','quarantine_sha')]:
            f=path/(name+'.jsonl')
            body=f.read_bytes() if name!='quarantine' or f.exists() else b''
            need(sha(body)==pkt[sig],'changed '+name)
        x=pkt['hi']
    need(x==END,'incomplete')
    return source

def build():
    src=inputs()
    receipts={}
    with tempfile.TemporaryDirectory(dir=P) as d:
        temp=Path(d)
        (temp/'discovery6').mkdir()
        (temp/'cloud').mkdir()
        for f in ('pace-inbox.py','pace-head.sh'):
            shutil.copyfile(W/'cloud'/f,temp/'cloud'/f)
        prev.WORK=temp
        prev.Q=temp/'discovery6'
        for label,pkt in src['packets'].items():
            loc=OUT/label
            accepted=list(read(loc/'records.jsonl'))
            quarantined=list(read(loc/'quarantine.jsonl')) if (loc/'quarantine.jsonl').is_file() else []
            need(len(accepted)==pkt['rows'] and len(accepted)+len(quarantined)==pkt['checkpoint'],'row totals')
            prev.RULES[label]=(None,pkt['source_sha'],None)
            prev.build(label,pkt['source_sha'],range(pkt['checkpoint']),accepted,quarantined)
            note=load(prev.Q/label/'receipts.json')
            need(note['records_sha']==pkt['records_sha'] and note['keys']==note['rows'],'digest or duplicates')
            keep(loc/'receipts.json',pack(note))
            gz=note['digest']+'.jsonl.gz'
            keep(OUT/gz,(temp/'cloud'/gz).read_bytes())
            receipts[label]=note
        combined=prev.batch(list(receipts))
        keep(P/'publish.sh',combined)
    report30.Q=OUT
    report30.P=P
    report30.RULES={k:('',r['source_sha'],set()) for k,r in receipts.items()}
    report30.report()
    bind=dict(source=sha((OUT/'source.json').read_bytes()),publish=sha(combined),sealed=sha((P/'sealed.sh').read_bytes()),
              packets=receipts,upload_bytes=len(combined),records=sum(n['rows'] for n in receipts.values()))
    keep(P/'release.json',pack(bind))
    print('READY',bind['publish'],bind['records'],bind['upload_bytes'])

def check():
    plan=inputs()
    release=load(P/'release.json')
    need(release['source']==sha((OUT/'source.json').read_bytes()) and release['publish']==sha((P/'publish.sh').read_bytes()) and
         release['sealed']==sha((P/'sealed.sh').read_bytes()) and set(plan['packets'])==set(release['packets']),'release files')
    copies=[]
    allkeys=set()
    for label,m in release['packets'].items():
        need(m==load(OUT/label/'receipts.json') and m['records_sha']==plan['packets'][label]['records_sha'],'receipt pin')
        path=OUT/(m['digest']+'.jsonl.gz')
        n=0;digest=hashlib.sha256()
        with gzip.open(path,'rb') as cloud:
            for r,b in zip(read(OUT/label/'records.jsonl'),cloud,strict=True):
                need(key(r) not in allkeys and r['year_evidence_for_target'] is False and not rules.file_reason(r,r['hostname']),'duplicate or invalid receipt')
                allkeys.add(key(r))
                need(json.loads(b)==dict(r,status='unreviewed',evidence=r.get('evidence','dated_reference')),'payload')
                digest.update(b);n+=1
        need(n==m['rows']==m['keys'] and digest.hexdigest()==m['digest'],'identity')
        for item in ('records.jsonl','receipts.json'):
            copies.append((OUT/label/item,Q/label/item))
        copies.append((path,W/'cloud'/path.name))
    need(len(allkeys)==plan['totals']['accepted']==release['records'],'wrong total')
    return copies

def install():
    # Optional local hand-off for the existing receipt-audit-v3 reader. No cursor update.
    copies=check()
    for src,dst in copies:
        need(not dst.is_symlink() and not dst.parent.is_symlink() and (not dst.exists() or src.read_bytes()==dst.read_bytes()),'nonmatching destination')
    for src,dst in copies:
        dst.parent.mkdir(exist_ok=True)
        pin_once(dst,src.read_bytes())
    print('installed local receipt audit inputs',len(copies))

def manifest(name):
    need(re.fullmatch('[a-zA-Z0-9_-]+[.]txt',name),'invalid readout')
    path=P/name
    z,=[json.loads(line[10:])for line in path.read_text('utf-8-sig').splitlines() if line.startswith('EXPANSION ')]
    packets=inputs()['packets']
    need(z['failures']==z['pending_errors']==0 and set(z['receipt_proof'])==set(packets),'missing readout')
    iso=[];groups={};n=0
    for k,pkt in packets.items():
        note=load(OUT/k/'receipts.json')
        proof=z['receipt_proof'][k]
        need(proof['digest']==note['digest'] and proof['n']==pkt['rows'],'wrong allocation')
        groups[k]='windows33'
        f=OUT/k/'quarantine.jsonl'
        if f.is_file():iso.append(dict(label=k,path=f.relative_to(W).as_posix(),group='windows33',sha=pkt['quarantine_sha']))
        n+=pkt['checkpoint']
    spec=dict(readout=path.relative_to(W).as_posix(),readout_sha=sha(path.read_bytes()),groups=groups,rows=n,isolated=iso,spelling_review={})
    keep(P/(name+'.manifest.json'),pack(spec))
    print('verified',n,'rows',z['totals'])

if __name__=='__main__':
    mode=sys.argv[1:]
    if not mode:build()
    elif mode==['--verify']:print('verified',len(check()),'local audit files')
    elif mode==['--install']:install()
    elif len(mode)==2 and mode[0]=='--manifest':manifest(mode[1])
    else:raise SystemExit('expected no arguments or --verify, --install, --manifest <readout.txt>')
