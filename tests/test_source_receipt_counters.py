"""A finished lease owes recovery I/O, never another failure or score."""
from creeperman import source_worker as worker
from creeperman.source_hub import open_server
from test_source_worker_pipeline import TOKEN, args, retained_db, serving


def test_old_dispositions_do_not_recur_or_renew(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(worker, "parser_capabilities",
                        lambda: {"formats": ["urls"], "unavailable_formats": {}})
    db = tmp_path / "sources.db"
    retained_db(db, [])
    old = ["retry_scheduled", "committed", "stale", "handed_off"]
    def pending(journal, progress=None):
        if progress is not None:
            progress(len(old), len(old))
        return [dict(id=str(i), token="old-" + str(i), receipts_only=True, task={"format": "urls"},
                     acknowledgement={"status": status}, phase="finished") for i, status in enumerate(old)]
    monkeypatch.setattr(worker.Journal, "pending", pending)
    original = worker.LeaseKeeper.set
    def monitor(self, tokens, *a, **kw):
        assert not tokens
        return original(self, tokens, *a, **kw)
    monkeypatch.setattr(worker.LeaseKeeper, "set", monitor)
    with serving(open_server(db, tmp_path / "hub", TOKEN, port=0)) as server:
        report = worker.work(args(tmp_path, server))
    assert report["receipts_replayed"] == len(old)
    assert not any(report[k] for k in ("claimed", "failed", "committed", "stale", "handed_off", "retry_scheduled"))
    assert report["remaining_local_jobs"] == 0
