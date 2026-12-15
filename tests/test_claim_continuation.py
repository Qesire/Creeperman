from contextlib import closing
from types import SimpleNamespace

from creeperman import source_queue
from creeperman.source_queue import SourceQueue
from test_source_queue_groups import task, claim, flavor_records


def test_progress_across_empty_pulls_and_replay(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as q:
        q.enqueue(task(1001, 'first', 40))
        q.enqueue(task(1001, 'second', 42))
        q.enqueue(task(1002, 'small', 2))
        # Advance the monotonic clock after inspecting one member.
        t = [0.]
        original = q.admission
        calls = []
        def slow(task, **opts):
            t[0] += 5
            calls.append(task['source_id'])
            return original(task, **opts)
        monkeypatch.setattr(q, 'admission', slow)
        monkeypatch.setattr(source_queue, 'time', SimpleNamespace(monotonic=lambda:t[0], sleep=lambda _:None))
        result = claim(q, 'aws', pull='a', capacity=10)
        assert result['claim_state']=='scan_pending' and not result['items']
        assert claim(q,'aws',pull='a',capacity=10)==result and len(calls)==1
        assert claim(q,'aws',pull='b',capacity=10)['claim_state']=='scan_pending'
        assert calls==['synthetic-1001-first','synthetic-1001-second']
        assert flavor_records(claim(q,'aws',pull='c',capacity=10))==[('1002',None)]
        assert not q.db.execute("SELECT 1 FROM source_queue_settings WHERE key LIKE 'claim-scan-v1:%'").fetchone()
        assert flavor_records(claim(q,'aws',pull='d',capacity=41))==[('1001',None)]


def test_cursor_exhaustion_does_not_permanently_hide_earlier_job(tmp_path,monkeypatch):
    with closing(SourceQueue(tmp_path)) as q:
        q.enqueue(task(2001,'first',40))
        original = q.admission
        t=[0.]
        def slow(task, **opts):
            t[0] += 6
            return original(task, **opts)
        monkeypatch.setattr(q,'admission',slow)
        monkeypatch.setattr(source_queue,'time',SimpleNamespace(monotonic=lambda:t[0], sleep=lambda _:None))
        assert claim(q,'one',pull='a',capacity=4)['claim_state']=='scan_pending'
        assert not claim(q,'one',pull='b',capacity=4)['items']
        assert flavor_records(claim(q,'one',pull='c',capacity=41))==[('2001',None)]

