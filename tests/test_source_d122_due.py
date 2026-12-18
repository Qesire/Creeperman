from contextlib import closing
from pathlib import Path
import json
from test_source_inspection import _queue,_claim,URL
from creeperman import source_due122 as due,source_inspection
from creeperman.source_queue import SourceQueue
import pytest
def init(q):
 x,=_claim(q)['items']
 details={'intent_token':x['token'],'request_id':'ungranted','url':URL,'range_header':'bytes=0-65535','etag':None}
 q.recover('one',x['token'],'lease_rollover_required','interruption',details)
 with q.db:
  q.db.execute('update d122_mode set mode=2')
 return dict(q.db.execute('select job,recovery_id,generation from d122_todo').fetchone())
def claim(q,i,h=None,room=128*1024):
 return _claim(q,pull=str(i),storage={'available_bytes':room},recovery=h)
def test_defer_replay_restart(tmp_path):
 with closing(_queue(tmp_path,count=2)) as q:
  h=init(q)
  r=claim(q,2,h,0)
  assert not r['items'] and r['recovery_decision']['reason']=='storage'
  assert q.db.execute("select count(*) from d122_outbox").fetchone()[0]==2
  assert claim(q,2,h)['recovery_decision']==r['recovery_decision']
  assert not claim(q,3,h)['items']
  with q.db:q.db.execute('update d122_todo set next_epoch=0')
  result=claim(q,4,h);x,=result['items']
  assert x['id']==h['job'] and result['recovery_decision']['status']=='LEASED'
 with closing(SourceQueue(tmp_path/'hub',tmp_path/'source.sqlite')) as q:
  assert claim(q,4,h)['items'][0]['token']==x['token']
  assert not claim(q,5,h)['items']
  with q.db:
   q.db.execute('update source_leases set until_epoch=0 where status="leased"')
   q.db.execute('update source_jobs set lease_until=0 where state="leased"')
  y,=claim(q,6)['items']
  assert y['id']==x['id'] and y['token']!=x['token']
  assert q.db.execute("select count(*) from source_leases where status='leased'").fetchone()[0]==1
def test_generation_worker_custody(tmp_path):
 with closing(_queue(tmp_path,count=2)) as q:
  h=init(q)
  assert claim(q,2,dict(h,generation=9))['recovery_decision']['status']=='superseded'
  assert not _claim(q,worker='two',pull='3',storage={'available_bytes':999999},recovery=h)['items']
  assert claim(q,4)['items'][0]['id']==h['job']
def test_off_then_pilot(tmp_path):
 with closing(_queue(tmp_path)) as q:
  h=init(q)
  with q.db:q.db.execute('update d122_mode set mode=1')
  assert not claim(q,2,h)['items']
  with q.db:q.db.execute('update d122_todo set pilot=1')
  assert claim(q,3,h)['items'][0]['id']==h['job']
