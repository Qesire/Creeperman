import json
import sqlite3
import tempfile
import time
import unittest
import zlib
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import feedback61 as f


class Test(unittest.TestCase):
    def write(self, path, sql, *args):
        with f.closing(sqlite3.connect(path)) as db, db:
            db.execute(sql, args)

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        art = sha256(b'active').hexdigest()
        for key, value in dict(BASE=self.base, ART=art).items():
            change = patch.object(f, key, value)
            change.start()
            self.addCleanup(change.stop)
        directory = self.base/('filefilter-' + art[:12])
        directory.mkdir()
        (directory/'active.pyz').write_bytes(b'active')
        self.index = directory/'index.sqlite3'
        self.status = directory/'status.json'
        self.status.write_text(json.dumps(dict(artifact=art, baseline='merge261121-3',
            version='filename-exclusion-2', through=250, snapshot=art, batches=1)))
        self.raw = self.base/'recall/recall.sqlite3'
        self.reg = self.base/'fleet56/registry.sqlite3'
        self.queue = self.base/'fleet56/autosupply61/queue.sqlite3'
        self.raw.parent.mkdir()
        self.queue.parent.mkdir(parents=True)
        self.write(self.queue, 'create table editions(seq integer primary key,id text unique,series,query_sha256,doc_index)')
        self.write(self.reg, 'create table done(id text primary key,at,outcome,meta,n,urls,receipt,batch)')
        self.write(self.reg, 'create table jobs(id text primary key,node,allocated,ack)')
        self.write(self.index, 'create table batches(d text primary key,n,t)')
        self.write(self.index, 'create table seen(h,y,d,seq,known,first,shape,units,primary key(h,y))')
        self.write(self.raw, 'create table batches(digest text primary key,n,at)')
        self.write(self.raw, 'create table sightings(digest,seq,h,y,payload,primary key(digest,seq))')
        self.data = []
        for key, host, url in [('a','abc',True),('a','xyz',True),('a','klm',False),('b','abc',True)]:
            obs = dict(edition=key, hostname=host, year=2001)
            if url:
                obs['literal_url']='https://' + host
            self.data.append(json.dumps(obs).encode()+b'\n')
        self.digest = sha256(b''.join(self.data)).hexdigest()
        self.write(self.index, 'insert into batches values(?,4,110)', self.digest)
        self.write(self.raw, 'insert into batches values(?,4,110)', self.digest)
        for i, line in enumerate(self.data, 1):
            h = json.loads(line)['hostname']
            self.write(self.raw, 'insert into sightings values(?,?,?,2001,?)', self.digest, i, h, zlib.compress(line[:-1]))
            self.write(self.index, 'insert or ignore into seen values(?,2001,?,?,?,?,0,5345)', h, self.digest, i, int(h=='xyz'), 110)
        for pos, key in enumerate('abcd', 1):
            meta = dict(series='one' if key!='b' else 'two',id=key, query_sha256=art,doc_index=pos)
            self.write(self.queue,'insert into editions values(?,?,?,?,?)', pos,key,meta['series'],art,pos)
            if key != 'd':
                meta = dict(series=meta['series'], edition=key,catalogue_sha256=art,catalogue_row=pos)
            lines = [line for line in self.data if json.loads(line)['edition']==key]
            self.write(self.reg,'insert into jobs values(?,"node",90,?)',key,art)
            self.write(self.reg,'insert into done values(?,?,?,?,?,?,?,?)',key,90+10*pos,
                       'ok' if key!='d' else 'failure',json.dumps(meta),len(lines),
                       sum(b'literal_url' in line for line in lines),
                       sha256(b''.join(lines)).hexdigest() if key!='d' else None,
                       self.digest if lines else None)
        self.expected = dict(one=dict(success=2,attempts=3,urls=1,url_units=5345,seconds=30.0),
                             two=dict(success=1,attempts=1,urls=0,url_units=0,seconds=10.0))

    def test_active_owner_mixed_batch_and_read_only(self):
        files = [self.raw, self.index, self.reg, self.queue]
        before = [p.read_bytes() for p in files]
        self.assertEqual(f.collect(), self.expected)
        self.assertEqual(f.collect(), self.expected)
        self.assertEqual(before, [p.read_bytes() for p in files])

    def test_unpublished_tail_and_late_zero(self):
        self.write(self.reg,"update done set batch=null where id='b'")
        self.assertEqual(f.collect(),dict(one=dict(success=1,attempts=1,urls=1,url_units=5345,seconds=10.0)))

    def test_unacked_or_mismatched(self):
        self.write(self.reg,"update jobs set ack=null where id='b'")
        self.write(self.queue,"update editions set doc_index=12 where id='a'")
        self.assertEqual(f.collect(),dict(one=dict(success=1,attempts=2,urls=0,url_units=0,seconds=20.0)))

    def test_legacy_plan(self):
        self.queue.unlink()
        self.reg.rename(self.base/'periodicals.sqlite3')
        (self.base/'periodicals').mkdir()
        (self.base/'periodicals.sqlite3').rename(self.base/'periodicals/state.sqlite3')
        self.assertEqual(f.collect(), self.expected)

    def test_bad_receipt(self):
        self.write(self.reg,"update done set receipt=? where id='a'", '0'*64)
        self.assertEqual(f.collect(), {})

    def test_corrupt_batch(self):
        self.write(self.raw,"update sightings set payload=? where seq=1",zlib.compress(b' '*65536))
        self.assertEqual(f.collect(), {})

    def test_unpublished_index(self):
        self.write(self.index,"insert into batches values('extra',1,200)")
        self.assertEqual(f.collect(), {})

    def test_index_moves(self):
        real = f.sample
        def moving(*args):
            ans=real(*args)
            self.write(self.index,'update seen set known=1')
            return ans
        with patch.object(f, 'sample', moving):
            self.assertEqual(f.collect(), {})

    def test_busy(self):
        start = time.monotonic()
        with f.closing(sqlite3.connect(self.reg)) as db:
            db.execute('begin exclusive')
            self.assertEqual(f.collect(), {})
        self.assertLess(time.monotonic()-start, 1)

    def test_time_budget(self):
        with patch.object(f, 'monotonic', side_effect=[0,100]):
            self.assertEqual(f.collect(), {})


if __name__ == '__main__':
    unittest.main()
