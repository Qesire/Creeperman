"""Use only a published prefix that already contains every offered receipt."""
from prepare import keep, load, need, sha

# Both standalone, read-only probes must use the same ordered prefix as sealed.sh.
# A count does not identify a rowid in a ledger with gaps.
PREFIX_QUERY = """def published_upper(db,count):
    if type(count) is not int or count<0:raise ValueError('invalid prefix size')
    if count==0:return None
    row=db.execute('select rowid from batches order by rowid limit 1 offset ?',(count-1,)).fetchone()
    if row is None:raise ValueError('shortened prefix')
    return row[0]
"""

# Immutable v1 templates from after-15302, with the specific receipt binding
# replaced by EXPECTED. Keep them intact on restart, never execute them.
LEGACY = {
    'preflight.sh':'19cefbe16a8b03ec179c267280578145e3ce7a05a1a21437652e7b6895970729',
    'wait_sealed.sh':'aa85b67176fe0a85a44f3a194df7cdf4af8aa442d30e3d5346ea0c6e6f278f09',
}

def pin_query(path,body,binding,head=b'',tail=b''):
    need(not path.is_symlink(),'unexpected query link')
    if path.exists():
        prior=path.read_bytes()
        if prior!=body:
            template=prior.removeprefix(head).removesuffix(tail)
            token=repr(binding).encode()
            need(head+template+tail==prior and template.count(token)==1 and
                 sha(template.replace(token,b'EXPECTED'))==LEGACY[path.name],'changed query')
            path=path.with_suffix('.v2.sh')
            need(not path.is_symlink(),'unexpected query link')
    keep(path,body)
    return path

WAIT = """expected=EXPECTED
deadline=time.monotonic()+360
while True:
    a,b,t,r=[read('recall/'+f+'.json')for f in ('latest','pace','run','ingress')]
    same=a==t['inventory'] and a['snapshot']==b['snapshot']==r['published_snapshot']
    if same:
        gate_db=db('recall/recall.sqlite3')
        try:
            upper=published_upper(gate_db,r['payloads'])
            matched=gate_db.execute('SELECT digest,n FROM batches WHERE rowid<=? AND digest IN ('+','.join('?'*len(expected))+')',(upper,*expected)).fetchall()
        finally:gate_db.close()
        if dict(matched)==expected:break
    if time.monotonic()>=deadline:raise TimeoutError('incomplete published prefix')
    time.sleep(5)
"""

def build_gate(folder):
    release=load(folder/'release.json')
    script=(folder/'sealed.sh').read_bytes()
    need(sha(script)==release['sealed'],'report change')
    bound={v['digest']:v['rows'] for v in release['packets'].values()}
    need(bound and len(bound)==len(release['packets']),'invalid receipt set')
    old,=[line for line in script.splitlines() if line.startswith(b'a,b,t,r=')]
    head,tail=script.split(old+b'\n',1)
    new=head+(PREFIX_QUERY+WAIT.replace('EXPECTED',repr(bound))).encode()+tail
    compile(new.split(b"<<'PY'\n",1)[1].rsplit(b'\nPY',1)[0],'gated','exec')
    path=pin_query(folder/'wait_sealed.sh',new,bound,head,tail)
    print('bound',len(bound),'sha',sha(new),path.name)
    return path

if __name__ in ('__main__','<run_path>'):
    from prepare import P
    build_gate(P)
