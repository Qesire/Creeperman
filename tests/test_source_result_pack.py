import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from creeperman import source_result_pack as packer


class TestPack(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name).resolve()
        self.paths = []
        self.payload = b'{"sample":42}\n' * 100000
        self.ref = dict(sha256=hashlib.sha256(self.payload).hexdigest(),bytes=len(self.payload))
        for token, status in [('old','stale'),('new','committed')]:
            folder = self.root/'jobs'/hashlib.sha256(token.encode()).hexdigest()
            folder.mkdir(parents=True)
            p = folder/'result.jsonl'
            if self.paths:
                os.link(self.paths[0],p)
            else:
                p.write_bytes(self.payload)
            manifest = dict(input=dict(sha256='a'*64),result=self.ref)
            body = dict(manifest=manifest,worker='w',token=token,result_delivery='full',
                        parser_cache=dict(self.ref,worker='w',path=str(p)))
            job = dict(id='j',token=token,phase='finished',outbox=dict(route='complete',body=body,result_path=str(p)),
                       acknowledgement=dict(status=status,id='j'))
            (folder/'job.json').write_text(json.dumps(job))
            (folder/'result.manifest.json').write_text(json.dumps(dict(manifest=manifest)))
            self.paths.append(p)

    def run_pack(self):
        return packer.pack(self.root,self.paths,'w',reserve=1)

    def test_restore_and_repack(self):
        size, comp = self.run_pack()
        self.assertLess(comp,size)
        self.assertTrue(all(not p.exists() for p in self.paths))
        p = self.paths[-1]
        packer.restore(p,self.ref)
        self.assertEqual(p.read_bytes(),self.payload)
        self.assertEqual(packer.pack(self.root,[p],'w',reserve=1),(size,comp))
        packer.restore(self.paths[0],self.ref)
        self.assertEqual(self.paths[0].read_bytes(),self.payload)

    def test_pending(self):
        f = self.paths[0].parent/'reviews'/'v'/'review-update.json'
        f.parent.mkdir(parents=True)
        f.write_text('{}')
        with self.assertRaises(ValueError):
            self.run_pack()
        self.assertTrue(all(p.exists() for p in self.paths))

    def test_unknown_link(self):
        os.link(self.paths[0],self.root/'unknown')
        with self.assertRaises(ValueError):
            self.run_pack()

    def test_legacy_stale_needs_live_confirmation(self):
        for p in self.paths:
            f = p.parent/'job.json'
            job = json.loads(f.read_bytes())
            job['acknowledgement'] = {'status':'stale'}
            f.write_text(json.dumps(job))
        with self.assertRaises(ValueError):
            self.run_pack()
        self.assertTrue(all(p.exists() for p in self.paths))
        job['acknowledgement'] = {'status':'duplicate','id':'j'}
        f.write_text(json.dumps(job))
        self.run_pack()
        packer.restore(p,self.ref)
        self.assertEqual(p.read_bytes(),self.payload)

    def test_corrupt(self):
        self.run_pack()
        p = self.paths[-1]
        archive = p.with_name(packer.NAME)
        archive.write_bytes(archive.read_bytes()[:-3])
        with self.assertRaises((ValueError,OSError)):
            packer.restore(p,self.ref)
        self.assertFalse(p.exists())

    def test_bad_digest(self):
        self.paths[0].write_bytes(b'x'*len(self.payload))
        with self.assertRaises(ValueError):
            self.run_pack()
        self.assertTrue(all(p.exists() for p in self.paths))

    def test_reserve(self):
        with self.assertRaises(ValueError):
            packer.pack(self.root,self.paths,'w',reserve=2**62)
        self.assertTrue(all(p.exists() for p in self.paths))

    def test_publish_failure(self):
        with patch.object(os,'link',side_effect=OSError('full')):
            with self.assertRaises(OSError):
                self.run_pack()
        self.assertTrue(all(p.exists() for p in self.paths))
