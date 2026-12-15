"""Offline preflight. Prepare and independently verify a single 7z. No delivery or ledger writes."""
from pathlib import Path
import argparse,csv,json,hashlib,sys,subprocess,shutil,time,tempfile,os,zipfile
from xml.etree import ElementTree as E
from decimal import Decimal as D
def sha(p):
    with p.open('rb') as fp:return hashlib.file_digest(fp,'sha256').hexdigest()
def require(ok,text):
    if not ok:raise ValueError(text)
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('root',type=Path,help='prepared preflight directory with inputs and code')
    ap.add_argument('out',type=Path,help='external preflight .7z file')
    ap.add_argument('--baseline',type=Path,help='optional, re-run the six frozen baseline comparisons')
    ap.add_argument('--merged',type=Path,help='optional merged output directory for a fresh reverse comparison')
    ap.add_argument('--document-python',help='interpreter with python-docx 1.2 to rerender this version of the narrative')
    ap.add_argument('--replace',action='store_true',help='replace an existing preflight only after passing extraction QA')
    opt=ap.parse_args()
    tic=time.monotonic()
    root=opt.root.resolve();out=opt.out.resolve()
    require(out.suffix=='.7z' and not out.is_relative_to(root) and 'preflight' in out.name.lower(),'choose an external Preflight 7z path')
    require(opt.replace or not out.exists(),'existing package, choose a new name')
    require(not opt.merged or opt.baseline,'--merged also needs --baseline')
    if opt.merged:require(not opt.merged.resolve().is_relative_to(root),'keep merged files outside archive')
    tar=shutil.which('tar.exe') or shutil.which('bsdtar')
    require(tar,'libarchive bsdtar with 7z support required')
    out.parent.mkdir(parents=True,exist_ok=True)
    def run(script,*args,py=sys.executable,cwd=root):
        subprocess.run([py,'-B','-X','utf8',script,*args],cwd=cwd,check=True)
    def get(p):return json.loads((root/p).read_bytes())
    def records(p):return list(map(json.loads,(root/p).read_bytes().splitlines()))
    if (root/'SHA256SUMS').exists():run('code/verify_batch.py')
    if opt.baseline:
        run('code/prepare_competition_batch.py','.',opt.baseline.resolve(),*(['--merged',opt.merged.resolve()] if opt.merged else []))
    run('code/source_inventory.py')
    run('code/recheck_debian.py')
    run('code/consultants.py')
    obs=json.loads(subprocess.check_output([sys.executable,'-B','Open Research Questions/reproduce.py'],cwd=root))
    require(obs==get('Open Research Questions/observed.json'),'research result changed')
    run('code/verify_batch.py',*(['--merged',opt.merged.resolve(),'--write-report'] if opt.merged else []))
    data=records('evidence/annual.jsonl')
    m=get('reports/reconciliation.json');ind=get('reports/independent.json')
    require(ind['full_reverse_merge'] and ind['annual']==m['annual_count'] and D(ind['eed'])==D(m['local_increment']) and ind['candidate_only']==m['candidate_count'],'refresh the reverse comparison')
    require(m['confirmed_increment'] is None and m['official_receipt'] is None,'preflight only')
    if opt.document_python:run('code/documents.py',py=opt.document_python)
    def inspect_doc(doc):
        with zipfile.ZipFile(root/doc) as zf:
            require(zf.testzip() is None,'Word CRC')
            dom=E.fromstring(zf.read('word/document.xml'))
            return [[''.join(s.text or '' for s in c.findall('.//{*}t')) for c in r.findall('{*}tc')] for r in dom.findall('.//{*}tr')]
    doc=inspect_doc('Submission Methods.docx')
    require(inspect_doc('Open Research Questions/Open Research Questions.docx'),'second Word document')
    require([(v[0].split()[0],int(v[1]),v[2]) for v in doc if len(v)==4 and v[0].startswith('E') and v[0][1:5].isdigit()]==[(x['id'],x['year'],x['hostname']) for x in data],'Word index or order mismatch')
    require(any(f"{D(m['local_increment']):,.4f}" in row for row in doc),'Word totals')
    lookup={(x['year'],x['hostname']):x for x in records('inputs/locators.jsonl')}
    src={'new_consultants_directory':'Linux 顾问目录','new_debian_bookmarks':'Debian 书签','new_cdx':'Wayback CDX','new_iana_web_directory':'IANA 服务网址'}
    def save(name,items):
        with (root/'reports'/name).open('w',encoding='utf-8-sig',newline='') as fd:
            w=csv.writer(fd);w.writerow(['编号','年份','完整主机名','预估 EED','证据类型','原始网址','日期依据','原件入口','原件位置','包内凭据','疑点或处理说明'])
            for x in items:
                f=x['reference'].split('#')
                g=x['group']
                note=''
                if g in ('new_debian_bookmarks','new_consultants_directory','new_iana_web_directory'):
                    note=' | '.join(records(f[0])[int(f[1])-1].get('flags',[])) or '仅证目录收录，待裁定'
                elif g=='new_cdx':note='同一主机年 3 次捕获，另见 Debian 书签，仅计 1 次'
                else:note='尚缺本地文件散列复核'
                v=[x['id'],x['year'],x['hostname'],x['weight'],src.get(g,g),x['original_url'],x['date_basis'],x['source'],x['locator'],x['reference'],note]
                w.writerow(["'"+str(z) if str(z).lstrip().startswith(('=','+','-','@')) else z for z in v])
    save('new_proposals.csv',[x for x in data if x['group'] in src])
    save('needs_local_copy.csv',[x for x in data if x['group'] not in src and not lookup[x['year'],x['hostname']]['local_sha256_verified']])
    with tempfile.TemporaryDirectory(dir=out.parent,prefix='check-') as tmp:
        stage=Path(tmp)/'batch';stage.mkdir()
        names=['code','reports','inputs','evidence','review','candidates','extended_years','Open Research Questions','README.md','Submission Methods.docx','candidate_pool.txt']+[str(y)+'.txt' for y in range(1996,2002)]
        for name in names:
            p=root/name
            require(p.exists() and not p.is_symlink(),name)
            if p.is_dir():shutil.copytree(p,stage/name,ignore=shutil.ignore_patterns('__pycache__','*.pyc','*.tmp','raw','.git','.venv'))
            else:shutil.copyfile(p,stage/name)
        files=sorted(f for f in stage.rglob('*') if f.is_file())
        require(not any(f.suffix.lower() in {'.key','.pem','.env','.pfx','.exe','.dll','.db'} for f in files),'unexpected payload')
        (stage/'SHA256SUMS').write_bytes(''.join(sha(f)+'  '+f.relative_to(stage).as_posix()+'\n' for f in files).encode())
        package=Path(tmp)/'pending.7z'
        subprocess.run([tar,'-caf',str(package),'-C',str(stage),'.'],check=True)
        with package.open('rb') as fd:require(fd.read(6)==b'7z\xbc\xaf\x27\x1c','file format')
        extracted=Path(tmp)/'check';extracted.mkdir()
        subprocess.run([tar,'-xf',str(package),'-C',str(extracted)],check=True)
        require(sha(extracted/'SHA256SUMS')==sha(stage/'SHA256SUMS'),'manifest after extraction')
        run('code/verify_batch.py',cwd=extracted)
        run('code/recheck_debian.py',cwd=extracted)
        run('code/consultants.py',cwd=extracted)
        os.replace(package,out)
    print(json.dumps(dict(archive=out.name,files=len(files)+1,bytes=out.stat().st_size,sha256=sha(out),elapsed_seconds=round(time.monotonic()-tic,2),status='verified_preflight')))
if __name__=='__main__':main()

