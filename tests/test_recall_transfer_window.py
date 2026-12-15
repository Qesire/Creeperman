from creeperman.recall_transfer_window import expansion, stage_slots


def probe(**changes):
    opts = dict(limit=18, target=106, live=18, waiting=0, mean_waiting=0,
                successes=2, losses=0, since_cut=5, since_probe=2)
    return expansion(**{**opts, **changes})


def test_single_loss_uses_reduced_live_cap_for_both_stages():
    assert stage_slots(17) == 17
    assert stage_slots(2) == 2
    assert stage_slots(0) == 0
    assert probe(losses=1, since_cut=1) == (0, "")
    assert probe(losses=1) == (1, "probe")


def test_permit_backlog_is_not_an_additional_loss():
    for waiting in (3, 8, 50):
        assert probe(waiting=waiting, mean_waiting=5) == (0, "permit_queue")
    assert probe(waiting=1, mean_waiting=0.75) == (1, "probe")
    assert probe(waiting=0, mean_waiting=3.8) == (1, "probe")


def test_starved_pipeline_can_replenish_both_stage_heads():
    assert probe() == (2, "probe")
    assert probe(live=13) == (1, "probe")
    assert probe(target=19) == (1, "probe")
    assert probe(target=17) == (0, "memory")
    assert probe(limit=0) == (0, "memory")


def test_no_probe_during_repeated_failures_or_early_recovery():
    for args in (dict(losses=2), dict(successes=1), dict(since_cut=2.99), dict(since_probe=1.39)):
        assert probe(**args) == (0, "")
