from creeperman.recall_schedule import select_batch


def row(item, series, year=2001):
    return item, series, {"year": year}


def test_measured_seconds_beat_high_nominal_totals():
    data = {"fast": {"issues": 10, "seconds": 20, "eed": "100.3144"},
            "slow": {"issues": 10, "seconds": 400, "eed": "300.1000"}}
    assert select_batch([row("a", "slow"), row("b", "fast")], data, 1)[0][0] == "b"


def test_diverse_unseen_series_get_exploration_slots():
    data = {"hot": {"issues": 6, "seconds": 4, "eed": 99999}}
    choices = [row(str(i), "hot") for i in range(12)] + [row("early", "cold"), row("other", "seed")]
    selected = select_batch(choices, data, 10)
    assert {selected[0][1], selected[5][1]} == {"cold", "seed"}
    assert len({r[0] for r in selected}) == 10
    assert selected == select_batch(reversed(choices), data, 10)


def test_zero_volume_and_older_timings_do_not_starve_sources():
    seq = [row("b", "foo", 1996), row("a", "foo"), row("c", "bar", 1999)]
    assert select_batch(seq, {}, 0) == []
    selected = select_batch(seq, {"foo": {"issues": 100, "eed": 0}}, 6)
    assert [r[0] for r in selected] == ["c", "a", "b"]

