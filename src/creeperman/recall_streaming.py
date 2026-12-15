"""Read a published collection in bounded batches and pin all public fields."""
import gzip
import hashlib
import heapq
import json
import os
import tempfile
from pathlib import Path

import ijson

from .recall_delta import summary_hash


def get_header(path, name='snapshot'):
    with gzip.open(path,'rb') as fp:
        return next(ijson.items(fp,name,use_float=True))


def row_key(row):
    return row['year'] or 0,row['hostname']


def iter_rows(path):
    with gzip.open(path,'rb') as fp:
        yield from ijson.items(fp,'rows.item',use_float=True)


def collect_keys(path, wanted=None):
    header=get_header(path)
    if header['baseline']!='merge261121-3':
        raise ValueError('different baseline')
    keys=set()
    found={}
    for row in iter_rows(path):
        y,h=row_key(row)
        if not y:
            continue
        k=(y,h)
        if k in keys:
            raise ValueError('duplicate key')
        keys.add(k)
        if wanted and k in wanted:
            found[k]=row['first']
    if len(keys)!=header['counts']['unreviewed_year']:
        raise ValueError('incorrect key count')
    return header,keys,found


def save_increment(path,dest,metadata,packet,expected,new):
    """Join sorted streams, verifying prior and combined canonical SHA before publish."""
    if packet['mode']!='increment':
        raise ValueError('changed source, use full replay after memory recovers')
    if dest.exists():
        raise FileExistsError(dest)
    delta=packet['rows']
    missing=set(new)
    for row in delta:
        k=row_key(row)
        if k[0]:
            if k not in missing:
                raise ValueError('unexpected or repeated source key')
            row.update(new[k])
            missing.remove(k)
    if missing:
        raise ValueError('missing source key')
    def encode(row):
        return json.dumps(row,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
    def public(row):
        return json.dumps({k:v for k,v in row.items() if k not in ('first','line','batch_digest')},
                          sort_keys=True,separators=(',',':'),allow_nan=False).encode()+b'\n'
    prior=hashlib.sha256()
    def old():
        for row in iter_rows(path):
            if row['year']:
                prior.update(public(row))
                yield row
    total=0
    last=None
    with tempfile.NamedTemporaryFile(dir=dest.parent,delete=False,suffix='.incomplete') as fp:
        tmp=Path(fp.name)
    try:
        with tmp.open('wb') as target, gzip.GzipFile(filename='',mode='wb',compresslevel=3,mtime=0,fileobj=target) as f:
            f.write(encode(metadata)[:-1]+b',"rows":[')
            def checked_rows():
                nonlocal last,total
                for row in heapq.merge(old(),delta,key=row_key):
                    k=row_key(row)
                    if last is not None and k<=last:
                        raise ValueError('unsorted or duplicate row')
                    if total:
                        f.write(b',')
                    f.write(encode(row))
                    last=k
                    total+=1
                    yield row
            full=summary_hash(checked_rows())
            f.write(b']}')
        if prior.hexdigest()!=packet['previous'] or total!=packet['verified_rows'] or full!=expected:
            raise ValueError('changed stream')
        if dest.exists():
            raise FileExistsError(dest)
        os.rename(tmp,dest)
    finally:
        tmp.unlink(missing_ok=True)
    return total

