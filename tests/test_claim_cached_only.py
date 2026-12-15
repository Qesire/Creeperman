from contextlib import closing

from creeperman.source_queue import SourceQueue
from creeperman import source_inspection
from test_source_cache import task, register, stored
from test_source_inspection import _claim, _queue, _receipt


def test_storage_pressure_probe_can_run_local_original_with_no_free_bytes(tmp_path):
    ref, cache, root = stored(tmp_path,'aws')
    with closing(SourceQueue(tmp_path/'queue', original_roots=[root])) as q:
        ident, _ = q.enqueue(task(ref))
        register(q, ref, cache, "my-copy", job=ident)
        def pull(name):
            return q.claim(name,1,['archive-tar'],'probe',{'available_bytes':0},
                           custody_only=True,cached_only=True)
        assert not pull('other')['items']
        result = pull('aws')
        assert result['items'][0]['id']==ident
        assert result['storage']['committed_original_bytes']==0
        assert pull('aws')==result


def test_cache_probe_excludes_inspection_prefix_without_losing_it(tmp_path):
    with closing(_queue(tmp_path,count=2)) as q:
        item, = _claim(q)['items']
        source_inspection.report(q,'one',item['token'],_receipt(item))
        q.fail('one',item['token'],'provider wait',retry_after=0)
        assert not _claim(q,pull='cache',custody_only=True,cached_only=True)['items']
        again, = _claim(q,pull='continue',custody_only=True)['items']
        assert again['id']==item['id']

