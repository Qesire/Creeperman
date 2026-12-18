from creeperman.source_worker import SourceRecovery,_json
from creeperman.source_inspection_worker import _fence_unanswered,_checkpoint
import pytest
def test_cache_only_eof_after_grant_loss(tmp_path):
 j={'token':'a','inspection_cache':str(tmp_path)}
 v=dict(intent_token='a',request_id='op',url='https://example.org/a',range_header='bytes=2-3',etag=None,awaiting_grant_reply=True)
 p=tmp_path/'request.json'
 _json(p,v)
 with pytest.raises(SourceRecovery) as e:
  _checkpoint(None,None,j,None,{},'complete_without_scope')
 assert p.exists() and 'inspection_outbox' not in j
 assert e.value.outcome=='lease_rollover_required'
 for k in [dict(permit_id='p'),dict(intent_token='b'),dict(state='started'),dict(receipt={'status':206}),dict(awaiting_grant_reply=False)]:
  _json(p,{**v,**k})
  _fence_unanswered(j)
