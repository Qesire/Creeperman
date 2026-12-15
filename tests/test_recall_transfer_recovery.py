from creeperman.recall_transfer_recovery import extra_slots


def step(**changes):
    args = dict(limit=4, target=24, previous=12, successes=3, since_cut=6,
                since_probe=2, losses=3, pending=4, live=3, metadata=0,
                ocr=0, metadata_due=True, normal=0)
    return extra_slots(**{**args, **changes})


def test_after_burst():
    assert step() == (2, 'recover')
    assert step(limit=2, pending=2, live=1) == (1, 'recover')
    assert step(target=5) == (1, 'recover')
    assert step(previous=5) == (1, 'recover')
    assert step(losses=1, successes=2, normal=1) == (2, 'recover')


def test_only_a_ready_metadata_slot():
    args = dict(limit=20, pending=20, live=15, ocr=4, losses=0)
    assert step(**args) == (1, 'metadata_gap')
    for change in [dict(ocr=7), dict(metadata=1), dict(live=10),
                   dict(losses=1), dict(metadata_due=False), dict(pending=21)]:
        assert step(**{**args, **change}) == (0, '')


def test_no_stale_queue_or_memory_override():
    for change in [dict(successes=2), dict(since_probe=1), dict(since_cut=2),
                   dict(metadata=None), dict(ocr=None), dict(target=3),
                   dict(live=0), dict(pending=8), dict(ocr=3), dict(limit=0)]:
        assert step(**change) == (0, '')
    assert step(normal=2, metadata=1) == (2, '')
