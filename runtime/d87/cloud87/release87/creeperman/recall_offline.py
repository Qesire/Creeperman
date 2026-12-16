"""Autonomous, bounded public OCR lane. Never request the names found in a document."""
import argparse
from contextlib import closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import time
from urllib.parse import quote, urlsplit, urljoin
import zlib

from .recall_crosscheck import issue_rows, url_at
from .recall_editions import date_warnings, publication_year, metadata_date_hint, outside_period

MIB = 1024**2
WEB = re.compile(rb'(?i)(?<![a-z0-9@_.-])(?:https?://|(?=www[0-9]*\.))([a-z0-9-]+(?:\.[a-z0-9-]+)+)')
BROAD = re.compile(rb'(?<![a-zA-Z0-9._-])[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+')
HOST = re.compile(r'(?=.{1,253}\Z)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}\Z')
SAFE = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,220}')
BLOCKS = (403,429,503)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def encode(r):
    return (json.dumps(r,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def allowed(url):
    parts = urlsplit(url)
    return (parts.scheme=='https' and (parts.hostname=='archive.org' or (parts.hostname or '').endswith('.archive.org'))
            and not parts.username and not parts.password and parts.port in (None,443))


class Status(Exception):
    def __init__(self, code):
        self.code = code


def fetch(url, limit):
    import requests
    for _ in range(6):
        if not allowed(url):
            raise ValueError('archive only')
        with requests.get(url,timeout=(6,20),stream=True,allow_redirects=False,
                          headers={'User-Agent':'PeriodicalHistory/1.0'}) as r:
            if r.status_code in (301,302,303,307,308):
                url=urljoin(url,r.headers['Location'])
                continue
            if r.status_code!=200:
                raise Status(r.status_code)
            if int(r.headers.get('Content-Length') or 0)>limit:
                raise ValueError('too large')
            buf=bytearray()
            for part in r.iter_content(65536):
                if len(buf)+len(part)>limit:
                    raise ValueError('too large')
                buf.extend(part)
            return bytes(buf)
    raise ValueError('redirect limit')


def source(record, labels, get=fetch):
    item=record['id']
    if type(record.get('doc_index')) is not int or record['doc_index']<0:
        raise ValueError('missing catalogue position')
    if not SAFE.fullmatch(item) or item.endswith('.') or not re.fullmatch('[0-9a-f]{64}',record['query_sha256']):
        raise ValueError('catalogue reference')
    addr='https://archive.org/metadata/'+item
    raw=get(addr,2*MIB)
    doc=json.loads(raw)
    info=doc['metadata']
    collections=info.get('collection',[])
    if isinstance(collections,str):collections=[collections]
    if (info.get('identifier')!=item or doc.get('is_dark') or {'inlibrary','printdisabled'}.intersection(collections) or
            str(doc.get('access-restricted-item',False)).lower() not in ('false','0','none') or
            str(info.get('access-restricted-item',False)).lower() not in ('false','0','none')):
        raise ValueError('restricted or different identifier')
    stamp=str(info.get('date',''))
    year=publication_year(stamp)
    if not year:
        raise ValueError('no single publication year')
    files=[f for f in doc['files'] if f.get('name','').endswith('_djvu.txt') and not f.get('private')
           and not re.search(r'[/\\\x00-\x1f]',f['name']) and 2000<int(f.get('size',0))<6*MIB and f.get('sha1')]
    if not files:
        raise ValueError('no public OCR')
    f=max(files,key=lambda entry:int(entry['size']))
    link='https://archive.org/download/'+item+'/'+quote(f['name'],safe='')
    body=get(link,int(f['size']))
    if len(body)!=int(f['size']) or hashlib.sha1(body).hexdigest()!=f['sha1']:
        raise ValueError('OCR checksum')
    title=str(info.get('title',''))[:512]
    volume=str(info.get('volume',''))[:96]
    flags=['ocr_unverified',*date_warnings(item,year,title,volume)]
    meta=dict(edition=item,series=record['series'],publication=title,volume=volume,year=year,
              year_basis='Publication metadata.date only',field_date=stamp,year_evidence_for_target=False,
              date_url=addr,date_locator='metadata.date',date_sha256=sha(raw),source_url=link,
              source_file=f['name'],sha256=sha(body),catalogue_sha256=record['query_sha256'],
              catalogue_row=record['doc_index'],flags=flags,verified='sha256+literal_offset',
              rule='azure-periodicals-v1',status='unreviewed')
    meta.update(metadata_date_hint(stamp))
    if outside_period(meta):
        raise ValueError('known later volume')
    lines=bytearray()
    count=urls=0
    for r in issue_rows(body,meta,set(),lambda y,h:False,WEB,BROAD,labels,HOST):
        start=r['byte_offset']
        if (not body.startswith(r['raw_token'].encode('ascii'),start)
                or r.get('literal_url') and r['literal_url']!=url_at(body,start,r['hostname'])):
            raise ValueError('literal offset')
        count+=1
        urls+=bool(r.get('literal_url'))
        lines.extend(encode(r))
        if len(lines)>18*MIB:
            raise ValueError('oversized issue receipts')
    return meta,bytes(lines),len(body)+len(raw),count,urls


def start(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS done(id TEXT PRIMARY KEY,at INTEGER,outcome TEXT,meta BLOB,bytes INTEGER,
      n INTEGER,urls INTEGER,receipt TEXT,body BLOB,batch TEXT);
    CREATE TABLE IF NOT EXISTS retry(id TEXT PRIMARY KEY,after_at INTEGER,error TEXT);
    CREATE TABLE IF NOT EXISTS control(name TEXT PRIMARY KEY,value TEXT);
    """)


def publish(db, inbox):
    """Freeze before publication. A crash after linking reuses the same batch on retry."""
    first=db.execute('SELECT batch FROM done WHERE body IS NOT NULL AND batch IS NOT NULL LIMIT 1').fetchone()
    if first:
        rows=db.execute('SELECT id,receipt,body FROM done WHERE batch=? AND body IS NOT NULL ORDER BY rowid',first).fetchall()
    else:
        rows=db.execute('SELECT id,receipt,body FROM done WHERE body IS NOT NULL ORDER BY rowid LIMIT 64').fetchall()
    if not rows:
        return None
    digest=hashlib.sha256()
    with tempfile.NamedTemporaryFile(dir=inbox,delete=False) as f:
        tmp=Path(f.name)
    try:
        with tmp.open('wb') as file:
            with gzip.GzipFile(fileobj=file,mode='wb',mtime=0,filename='',compresslevel=3) as sink:
                for identifier,asserted,packed in rows:
                    raw=zlib.decompress(packed)
                    if sha(raw)!=asserted:
                        raise ValueError('corrupt pending receipt')
                    digest.update(raw)
                    sink.write(raw)
            file.flush()
            os.fsync(file.fileno())
        key=digest.hexdigest()
        if first and first[0]!=key:
            raise ValueError('interrupted batch changed')
        with db:
            db.executemany('UPDATE done SET batch=? WHERE id=?',[(key,x[0]) for x in rows])
        dest=inbox/(key+'.jsonl.gz')
        try:
            os.link(tmp,dest)
        except FileExistsError:
            pass
        with gzip.open(dest,'rb') as src:
            if hashlib.file_digest(src,'sha256').hexdigest()!=key:
                raise ValueError('published file mismatch')
        with db:
            db.execute('UPDATE done SET body=NULL WHERE batch=?',(key,))
        return key
    finally:
        tmp.unlink(missing_ok=True)


def run(db,inbox,plan,labels,limit,seconds,delay=3,get=fetch):
    start(db)
    init=publish(db,inbox)
    if db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
        return {'state':'provider_stop'}
    begin=time.monotonic()
    info=dict(at=int(time.time()),attempted=0,success=0,observations=0,urls=0,prior_pending=init)
    for row in plan:
        if info['attempted']>=limit or time.monotonic()-begin>=seconds:
            break
        if db.execute('SELECT 1 FROM done WHERE id=?',(row['id'],)).fetchone():
            continue
        prior=db.execute('SELECT after_at FROM retry WHERE id=?',(row['id'],)).fetchone()
        if prior and prior[0]>time.time():
            continue
        if shutil.disk_usage(inbox).free < 4*1024**3:
            info['hold']='disk'
            break
        info['attempted']+=1
        try:
            meta,raw,size,n,urls=source(row,labels,get)
        except Exception as exc:
            code=exc.code if isinstance(exc,Status) else None
            error=('HTTP '+str(code)) if code else type(exc).__name__
            with db:
                if code in BLOCKS:
                    db.execute("INSERT OR REPLACE INTO control VALUES('provider_stop',?)",(error,))
                    info['hold']=error
                    break
                temporary=(code is not None and code>=500) or (code is None and not isinstance(exc,(ValueError,KeyError,TypeError)))
                if temporary and not prior:
                    db.execute('INSERT INTO retry VALUES(?,?,?)',(row['id'],int(time.time())+3600,error))
                else:
                    db.execute('INSERT INTO done VALUES(?,?,?,?,0,0,0,NULL,NULL,NULL)',
                               (row['id'],int(time.time()),error,encode(row)))
                    db.execute('DELETE FROM retry WHERE id=?',(row['id'],))
            info[error]=info.get(error,0)+1
        else:
            with db:
                db.execute('DELETE FROM retry WHERE id=?',(row['id'],))
                db.execute('INSERT INTO done VALUES(?,?,?,?,?,?,?,?,?,NULL)',
                    (row['id'],int(time.time()),'ok',encode(meta),size,n,urls,sha(raw),zlib.compress(raw,2) if n else None))
            info['success']+=1
            info['observations']+=n
            info['urls']+=urls
            del raw
        if delay:time.sleep(delay)
    info['digest']=publish(db,inbox)
    info['done']=db.execute('SELECT count(*) FROM done').fetchone()[0]
    return info


def main():
    import fcntl
    a=argparse.ArgumentParser()
    a.add_argument('directory',type=Path)
    a.add_argument('--take',type=int,default=32)
    a.add_argument('--seconds',type=int,default=260)
    args=a.parse_args()
    root=args.directory.resolve(strict=True)
    inbox=root.parent/'recall/inbox'
    if not inbox.is_dir():raise ValueError('missing production inbox')
    with (root/'lock').open('a+b') as handle:
        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        docs=(root/'plan.jsonl').read_bytes()
        if sha(docs)!=(root/'plan.sha256').read_text().strip():raise ValueError('schedule changed')
        labels=set((root/'labels').read_bytes().split())
        with closing(sqlite3.connect(root/'state.sqlite3')) as db:
            result=run(db,inbox,map(json.loads,docs.splitlines()),labels,args.take,args.seconds)
        print(json.dumps(result),flush=True)
        tmp=root/'last.tmp'
        tmp.write_bytes(encode(result))
        os.replace(tmp,root/'last.json')


if __name__=='__main__':
    main()

def fetch85(record, labels, get=fetch):
    item=record['id']
    if type(record.get('doc_index')) is not int or record['doc_index']<0:
        raise ValueError('missing catalogue position')
    if not SAFE.fullmatch(item) or item.endswith('.') or not re.fullmatch('[0-9a-f]{64}',record['query_sha256']):
        raise ValueError('catalogue reference')
    addr='https://archive.org/metadata/'+item
    raw=get(addr,2*MIB)
    doc=json.loads(raw)
    info=doc['metadata']
    collections=info.get('collection',[])
    if isinstance(collections,str):collections=[collections]
    if (info.get('identifier')!=item or doc.get('is_dark') or {'inlibrary','printdisabled'}.intersection(collections) or
            str(doc.get('access-restricted-item',False)).lower() not in ('false','0','none') or
            str(info.get('access-restricted-item',False)).lower() not in ('false','0','none')):
        raise ValueError('restricted or different identifier')
    stamp=str(info.get('date',''))
    year=publication_year(stamp)
    if not year:
        raise ValueError('no single publication year')
    files=[f for f in doc['files'] if f.get('name','').endswith('_djvu.txt') and not f.get('private')
           and not re.search(r'[/\\\x00-\x1f]',f['name']) and 2000<int(f.get('size',0))<6*MIB and f.get('sha1')]
    if not files:
        raise ValueError('no public OCR')
    f=max(files,key=lambda entry:int(entry['size']))
    link='https://archive.org/download/'+item+'/'+quote(f['name'],safe='')
    body=get(link,int(f['size']))
    if len(body)!=int(f['size']) or hashlib.sha1(body).hexdigest()!=f['sha1']:
        raise ValueError('OCR checksum')
    title=str(info.get('title',''))[:512]
    volume=str(info.get('volume',''))[:96]
    flags=['ocr_unverified',*date_warnings(item,year,title,volume)]
    meta=dict(edition=item,series=record['series'],publication=title,volume=volume,year=year,
              year_basis='Publication metadata.date only',field_date=stamp,year_evidence_for_target=False,
              date_url=addr,date_locator='metadata.date',date_sha256=sha(raw),source_url=link,
              source_file=f['name'],sha256=sha(body),catalogue_sha256=record['query_sha256'],
              catalogue_row=record['doc_index'],flags=flags,verified='sha256+literal_offset',
              rule='azure-periodicals-v1',status='unreviewed')
    meta.update(metadata_date_hint(stamp))
    if outside_period(meta):
        raise ValueError('known later volume')
    return body,meta,len(raw),labels

def extract85(body,meta,raw_size,labels):
    lines=bytearray()
    count=urls=0
    for r in issue_rows(body,meta,set(),lambda y,h:False,WEB,BROAD,labels,HOST):
        start=r['byte_offset']
        if (not body.startswith(r['raw_token'].encode('ascii'),start)
                or r.get('literal_url') and r['literal_url']!=url_at(body,start,r['hostname'])):
            raise ValueError('literal offset')
        count+=1
        urls+=bool(r.get('literal_url'))
        lines.extend(encode(r))
        if len(lines)>18*MIB:
            raise ValueError('oversized issue receipts')
    return meta,bytes(lines),len(body)+raw_size,count,urls

def run85(db,inbox,plan,labels,limit,seconds,delay=3,get=fetch):
    """One fetch owner, at most one parse future, all journal updates on owner."""
    from concurrent.futures import ThreadPoolExecutor
    start(db)
    init=publish(db,inbox)
    if db.execute("SELECT 1 FROM control WHERE name='provider_stop'").fetchone():
        return {'state':'provider_stop'}
    begin=time.monotonic()
    info=dict(at=int(time.time()),attempted=0,success=0,observations=0,urls=0,prior_pending=init)
    stats=info['parse85']=dict(parsed=0,async_count=0,parse_ms=0,join_ms=0,overlap_ms=0)
    def failed(row,prior,exc):
        code=exc.code if isinstance(exc,Status) else None
        error=('HTTP '+str(code)) if code else type(exc).__name__
        with db:
            if code in BLOCKS:
                db.execute("INSERT OR REPLACE INTO control VALUES('provider_stop',?)",(error,))
                info['hold']=error
                return
            temporary=(code is not None and code>=500) or (code is None and not isinstance(exc,(ValueError,KeyError,TypeError)))
            if temporary and not prior:
                db.execute('INSERT INTO retry VALUES(?,?,?)',(row['id'],int(time.time())+3600,error))
            else:
                db.execute('INSERT INTO done VALUES(?,?,?,?,0,0,0,NULL,NULL,NULL)',
                           (row['id'],int(time.time()),error,encode(row)))
                db.execute('DELETE FROM retry WHERE id=?',(row['id'],))
        info[error]=info.get(error,0)+1

    def parse(packet):
        before=time.monotonic()
        meta,raw,size,n,urls=extract85(*packet)
        item=(encode(meta),size,n,urls,sha(raw),zlib.compress(raw,2) if n else None)
        return item,before,time.monotonic()

    pending=None
    pool=None
    def commit():
        nonlocal pending
        if pending is None:return
        row,prior,f=pending
        pending=None
        join=time.monotonic()
        try:
            item,a,b=f.result()
        except Exception as exc:
            failed(row,prior,exc)
            return
        stats['join_ms']+=round(1000*(time.monotonic()-join))
        stats['parse_ms']+=round(1000*(b-a))
        stats['overlap_ms']+=round(1000*max(0,min(b,join)-a))
        stats['parsed']+=1
        with db:
            db.execute('DELETE FROM retry WHERE id=?',(row['id'],))
            db.execute('INSERT INTO done VALUES(?,?,?,?,?,?,?,?,?,NULL)',
                       (row['id'],int(time.time()),'ok',*item))
        info['success']+=1
        info['observations']+=item[2]
        info['urls']+=item[3]
    try:
        for row in plan:
            if info['attempted']>=limit or time.monotonic()-begin>=seconds:break
            if db.execute('SELECT 1 FROM done WHERE id=?',(row['id'],)).fetchone():continue
            prior=db.execute('SELECT after_at FROM retry WHERE id=?',(row['id'],)).fetchone()
            if prior and prior[0]>time.time():continue
            if shutil.disk_usage(inbox).free < 4*1024**3:
                info['hold']='disk'
                break
            info['attempted']+=1
            try:
                packet=source(row,labels,get)
            except Exception as exc:
                # Record a refusal immediately, even if the preceding parse is pending.
                if isinstance(exc,Status) and exc.code in BLOCKS:
                    failed(row,prior,exc)
                    break
                commit()
                failed(row,prior,exc)
            else:
                commit()
                try:
                    if not room85():raise RuntimeError('serial fallback')
                    if pool is None:pool=ThreadPoolExecutor(max_workers=1)
                    future=pool.submit(parse,packet)
                except RuntimeError:
                    from concurrent.futures import Future
                    future=Future()
                    try:future.set_result(parse(packet))
                    except Exception as exc:future.set_exception(exc)
                    pending=(row,prior,future)
                    commit()
                else:
                    pending=(row,prior,future)
                    stats['async_count']+=1
                del packet,future
            if delay:time.sleep(delay)
    finally:
        try:commit()
        finally:
            if pool:pool.shutdown(wait=True)
    info['digest']=publish(db,inbox)
    info['done']=db.execute('SELECT count(*) FROM done').fetchone()[0]
    return info
