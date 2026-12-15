from contextlib import closing
import pytest

from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from test_source_intake import import_files


def test_short_hub_intake_drains_all_pages_without_losing_jobs(tmp_path):
    db = tmp_path/'history.sqlite'
    with closing(Frontier(db)) as frontier:
        import_files(frontier, *[
            {"url": f"https://data.example.org/archive-{n}.cdxj.gz",
             "description": "Historical web archive", "source_role": "original", "size": 12+n}
            for n in range(7)])
    def drain(state, size):
        with closing(SourceQueue(state, db)) as queue:
            with pytest.raises(ValueError):
                queue.intake(batch_size=0)
            for i in range(40):
                report=queue.intake(batch_size=size)
                assert report["changed_candidates"]<=size
                if not report["more"]:
                    break
            assert not report["more"]
            assert queue.intake(batch_size=size)["enqueued"]==0
            return sorted(r[0] for r in queue.db.execute("SELECT id FROM source_jobs")), i
    full, _ = drain(tmp_path/'full',512)
    paged, count = drain(tmp_path/'short',2)
    assert len(full)>=7 and paged==full and count>=3

