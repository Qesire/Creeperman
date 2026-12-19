import json
from pathlib import Path
import time
import tempfile
import unittest
from unittest.mock import patch
import tkinter as tk

import app, dashboard
import fleet134 as nodes


def snapshots():
    return {k:dict(node=k,at=int(time.time()),flags=dict.fromkeys(nodes.ROLES[k],True),
                   cpu=22.4,io=3.0,mem=800,total=2000,disk=5500,inflight=2) for k in nodes.ORDER}


class Fleet(unittest.TestCase):
    def test_full_hour_at_high_volume(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            path=root/'attempts.jsonl'
            line=lambda age: json.dumps(dict(at=4000-age,complete=True,padding='x'*960)).encode()
            path.write_bytes(b'\n'.join([line(3600),line(3599),b'bad']+[line(1)]*2300+[line(0)]))
            with patch.object(nodes.api,'LED',root),patch.object(nodes.api,'W',root),patch.object(nodes.api.time,'time',return_value=4000):
                stats=nodes.api.performance()
            self.assertEqual((stats['trials'],stats['saved']),(2301,2301))
            self.assertEqual(stats['dots'],[1]+[0]*28+[2300])

    def test_reverse_records_across_all_boundaries(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'records'
            for end in (b'',b'unfinished'):
                path.write_bytes(b'old\nnewest\n'+end)
                for block in range(1,25):
                    self.assertEqual(list(nodes.api.reverse_records(path,block)),[b'newest',b'old'])

    def test_invalid_isolated(self):
        samples=snapshots()
        self.assertEqual(nodes.checked('pc',samples['pc'])['node'],'pc')
        for changes in [dict(at=0),dict(cpu=True),dict(flags={}),dict(mem=-1),dict(io=float('nan')),
                        dict(node='gcp'),dict(mem=2456),dict(at=int(time.time()+200))]:
            with self.assertRaises(ValueError):
                nodes.checked('pc',dict(samples['pc'],**changes))

    def test_no_private_fields(self):
        sample=dict(snapshots()['gcp'],unknown='private',commits={'pc':1,'sy2':-2,'bad':'string','gcp':True})
        clean=nodes.checked('gcp',sample)
        self.assertNotIn('unknown',clean)
        self.assertEqual(clean['commits'],{'pc':1})

    def test_all_nodes_and_degraded_state(self):
        root=tk.Tk()
        root.withdraw()
        self.addCleanup(root.destroy)
        with patch.object(root,'after'),patch.object(app.Dashboard,'cloud_tick'):
            ui=app.App(root,dashboard=False)
            ui.samples=snapshots()
            ui.samples['gcp']['commits']={'pc':5,'gcp':0,'sy2':3,'aws':2}
            ui.report={'fleet':{'nodes':{'AWS':[330,221,222,int(time.time())]}}}
            def strings():
                return [ui.c.itemcget(i,'text') for i in ui.c.find_all() if ui.c.type(i)=='text']
            for page in (0,1):
                ui.switch(page)
                for name,role in dashboard.LABELS.values():
                    self.assertIn(name,strings())
            self.assertIn('221 / 222',strings())
            self.assertIn('3',strings())
            ui.results.put(('sy2',None))
            ui.samples['gcp']['flags']['hub']=False
            ui.samples['aws']['at']-=200
            with patch.object(nodes,'save'),patch.object(nodes,'launch') as launch:
                ui.tick_nodes()
                self.assertEqual(launch.call_count,5)
                self.assertIn('缓存快照',strings())
                self.assertIn('Hub待查',strings())
                self.assertIn('已过期',strings())
                ui.results.put(('sy2',snapshots()['sy2']))
                ui.tick_nodes()
                self.assertNotIn('缓存快照',strings())

    def test_read_only_ssh(self):
        with patch.object(nodes.subprocess,'run') as run:
            for k in nodes.ORDER[1:]:
                run.return_value.stdout=json.dumps(snapshots()[k]).encode()
                nodes.fetch(k)
                cmd=run.call_args.args[0]
                self.assertTrue(Path(cmd[0]).is_absolute())
                self.assertTrue('-hostkey' in cmd or 'StrictHostKeyChecking=yes' in cmd)
                self.assertEqual(cmd[-2], 'creeperman-'+k)
                self.assertIn('ClearAllForwardings=yes',cmd)
                self.assertEqual(cmd[-1],f'cd ~/Creeperman/work/{k}-edge && venv/bin/python -IB -')
                self.assertIn(b'mode=ro',run.call_args.kwargs['input'])


if __name__=='__main__':
    unittest.main()
