import pytest

from creeperman import source_worker as worker


def test_aws_inspection_recovers_after_one_fast_download(monkeypatch):
    io = dict(download_slots=128, download_slots_explicit=False)
    jobs = {i: {"admission": {"inspection": True}} for i in range(4)}
    samples = {"download": [0.75, 1], "parse": [22., 1]}
    mem = [1_062_137_856]
    monkeypatch.setattr(worker, "available_memory", lambda: mem[0])
    assert worker._download_target(io, jobs, 2, samples, 77_668_352) == 6
    assert io["inspection_window"] == 6
    mem[0] = 120_000_000
    assert worker._download_target(io, jobs, 2, samples, 77_668_352) == 1
    mem[0] = 1_500_000_000
    assert worker._download_target(io, jobs, 2, samples, 77_668_352) == 9
    assert worker._download_target(io, {}, 2, samples, 77_668_352) == 1
    assert "inspection_window" not in io


@pytest.mark.parametrize("flag", ["outbox", "stale", "raw_cache", "receipts_only"])
def test_processing_or_retiring_cannot_expand_inspection(monkeypatch, flag):
    monkeypatch.setattr(worker, "available_memory", lambda: 1000)
    jobs = {"a": {flag: True, "admission": {"inspection": True}}}
    assert worker._download_target(dict(download_slots=32), jobs, 2,
                                   {"download": [1, 3], "parse": [1, 1]}, 10) == 1


def test_explicit_and_descriptor_limits(monkeypatch):
    jobs = {"a": {"admission": {"inspection": True}}}
    monkeypatch.setattr(worker, "available_memory", lambda: 1000)
    empty = {"download": [0, 0], "parse": [0, 0]}
    assert worker._download_target(dict(download_slots=5), jobs, 2, empty, 10) == 5
    explicit = dict(download_slots=8, download_slots_explicit=True)
    assert worker._download_target(explicit, jobs, 2, empty, 300) == 8
    monkeypatch.setattr(worker, "available_memory", lambda: None)
    assert worker._download_target(dict(download_slots=64), jobs, 2,
                                   {"download": [1, 1], "parse": [4, 1]}, 100) == 1


def test_stale_parser_activity_is_not_live_work():
    assert worker._queued_phase("downloading", False, 15, 12) == "retry_wait"
    assert worker._queued_phase("downloading", False, 15, 17) == "download_queued"
    assert worker._queued_phase("downloading", True, 0, 11) == "downloading"
    assert worker._queued_phase("parsing", True, 0, 11) == "parsing"
