"""Read public metadata and historical text files from named providers only; no extracted target is requested."""
from pathlib import Path
import requests, hashlib, time, re, json, os, sys
from urllib.parse import urlsplit
BASE=Path(__file__).resolve().parent
sites={'free':'cgit.freebsd.org','wiki':'dumps.wikimedia.org'}
def sha(raw):return hashlib.sha256(raw).hexdigest()
def pack(x):return (json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()
def keep(f,b):
    if not f.exists():
        with f.open('xb') as fp:fp.write(b)
    if f.is_symlink() or f.read_bytes()!=b:raise ValueError('changed artifact '+f.name)
def get(lane,name,path,limit=2048*1024):
    root=BASE/lane
    root.mkdir(exist_ok=True)
    url='https://'+sites[lane]+path
    p=root/name
    m=p.with_suffix(p.suffix+'.receipt')
    if m.is_file():
        r=json.loads(m.read_bytes())
        if r.get('url')!=url or r['status']!=200 or not p.is_file() or r['sha256']!=sha(p.read_bytes()):raise RuntimeError('prior receipt '+name)
        return p,r
    if (root/'stop').exists():raise RuntimeError('hold')
    assert re.fullmatch('[a-zA-Z0-9_.-]+',name) and path.startswith('/') and not p.exists()
    assert urlsplit(url).hostname==sites[lane]
    last=max((f.stat().st_mtime for f in root.glob('*.receipt')),default=0)
    time.sleep(max(0,last+3.2-time.time()))
    record=dict(url=url,at=int(time.time()),status=0)
    tmp=p.with_suffix(p.suffix+'.partial')
    h=hashlib.sha256()
    try:
        with requests.get(url,timeout=(8,40),stream=True,allow_redirects=False,headers={'User-Agent':'Creeperman/0.3 (public historical source acquisition)'})as res:
            record.update(status=res.status_code,mime=res.headers.get('Content-Type'))
            if res.status_code in (401,403,429,503):
                keep(root/'stop',pack(record))
            if res.status_code!=200:
                if res.is_redirect:record.update(location=res.headers.get('Location','')[:190])
                raise RuntimeError(str(record))
            if int(res.headers.get('Content-Length')or 0)>limit:raise RuntimeError('oversize')
            with tmp.open('xb') as dest:
                for part in res.iter_content(65536):
                    h.update(part);dest.write(part)
                    if dest.tell()>limit:raise ValueError('size')
                record.update(sha256=h.hexdigest(),size=dest.tell())
            tmp.rename(p)
    finally:
        tmp.unlink(missing_ok=True)
        keep(m,pack(record))
    print(name,record['size'],record['mime'],flush=True)
    return p,record
if __name__=='__main__':
    for args in [('wiki','index','/archive/2001-xml/'),('free','index','/doc/log/en/gallery/gallery.db')]:
        try:
            p,r=get(*args)
            print('title',re.findall(rb'<title>([^<>]{1,80})',p.read_bytes())[:1])
            if args[0]=='wiki':print('filenames', [x[:80] for x in re.findall(rb'href="([^" ]+)"',p.read_bytes())[:22]])
        except Exception as ex:print(type(ex).__name__,str(ex)[:250])
