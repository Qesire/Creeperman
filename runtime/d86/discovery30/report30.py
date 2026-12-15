from intake30 import source_rows,P,W,Q,RULES,keep,pack,sha,need,json,sys
def report():
    extra={}
    for k,(_,sig,origins) in RULES.items():
        note=json.loads((Q/k/'receipts.json').read_bytes())
        need(note['source_sha']==sig,'input changed')
        extra[note['digest']]=(k,note['rows'])
    src=(W/'discovery27/paged.sh').read_text('utf8')
    text=src[:src.index('aws,az,manual=')]+f'manual={extra!r}\n'
    text+=src[src.index("print('rolling coverage'"):src.index('p=P(\'aws-ocr-')]
    text+=src[src.index('for d,(label,n) in manual.items():add'):src.index('topics=')]
    text+='edition_tag={}\n'+src[src.index('quality=collections.defaultdict'):].replace('if category==\'azure\' and ident not in native:continue','assert ident is None')
    text=text.replace("print('epochs',","print('DELTA',json.dumps({k:r.get(k)for k in ('mode','since_scanned_payloads','enumeration','phase_seconds')}))\nprint('epochs',")
    text=text.replace('uri=True,timeout=2','uri=True,timeout=30')
    # A report can lag a successful SQLite commit. Wait without holding a
    # read transaction, then let the original signature checks pin the inputs.
    gate="""expected=EXPECT
deadline=time.monotonic()+260
while True:
    anchor=read('recall/ingress.json')
    gate_db=db('recall/recall.sqlite3')
    try:
        seats=[gate_db.execute('select rowid,n from batches where digest=?',(d,)).fetchall() for d in expected]
    finally:gate_db.close()
    if all(v and v[0][0]<=anchor['payloads'] and v[0][1]==n for v,n in zip(seats,expected.values())):break
    if time.monotonic()>=deadline:raise TimeoutError('batch outside sealed prefix')
    time.sleep(8)
""".replace('EXPECT',repr({d:n for d,(label,n)in extra.items()}))
    text=text.replace('started=time.monotonic()',gate+'started=time.monotonic()',1)
    compile(text.split("<<'PY'\n",1)[1].rsplit('\nPY',1)[0],'report','exec')
    keep(P/'sealed.sh',text.encode())
def manifest(name):
    path=P/name
    item=json.loads(next(l[10:]for l in path.read_text('utf-8-sig').splitlines() if l.startswith('EXPANSION ')))
    need(set(item['receipt_proof'])==set(RULES),'source set')
    iso=[];typos={};rowcount=0
    for k,(folder,sig,_)in RULES.items():
        q=Q/k/'quarantine.jsonl'
        data=q.read_bytes() if q.exists() else b""
        note=json.loads((Q/k/'receipts.json').read_bytes())
        need(note['source_sha']==sig and note['quarantined']==len(data.splitlines()),'wrong source')
        if data:iso.append(dict(label=k,path=q.relative_to(W).as_posix(),group='round30',sha=sha(data)))
        rows=source_rows(k)
        need(sha(rows)==sig and len(rows.splitlines())==note['rows']+note['quarantined'],'rows')
        rowcount+=len(rows.splitlines())
        for r in map(json.loads,rows.splitlines()):
            if 'possible_typo_as_published'in r.get('flags',[]):typos[r['source_row']]='as printed, spelling unconfirmed'
    spec=dict(readout=path.relative_to(W).as_posix(),readout_sha=sha(path.read_bytes()),groups={k:'round30' for k in RULES},
              rows=rowcount,isolated=iso,spelling_review=typos)
    raw=pack(spec)
    keep(P/(name+'.manifest.json'),raw)
    print('manual',item['totals'],sha(raw))
if __name__=='__main__':
    if len(sys.argv)==1:report()
    else:manifest(sys.argv[1])
