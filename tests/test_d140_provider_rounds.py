"""Physical providers share a fleet round and rotate across individual workers."""
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_forecast, dispatch, potential, source_tree
from creeperman.d140.common import MIB, database
from test_d140_cross_origin import setup, other
from test_d140_directory_forecast import hot
from test_d140_potential import activate


def stock(f, n=12):
    for i in range(n):
        f.enqueue(name=f"geocities-{i}", online=True, priority=100)
    for i in range(n):
        other(f, f"quiet-{i}", priority=1)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=?", (n,))
        db.execute("UPDATE source_arms SET strength=CASE provider WHEN 'provider' THEN 99999999 ELSE 1 END")


def body(f, node="w", limit=1):
    return f.claim(node, limit=limit, available_outbox_bytes=64*MIB, available_scratch_bytes=64*MIB)


def take(f, node="w", limit=1):
    return [t["provider"] for t in f.central.claim_batch(node, body(f, node, limit))["tasks"]]


@pytest.mark.parametrize("mode", ["rank", "learn", "off"])
def test_batches_and_restarts_preserve_one_share_per_eligible_provider(tmp_path, mode):
    f = setup(tmp_path)
    activate(f, mode)
    stock(f)
    first = take(f, limit=5)
    assert len(first) == 5 and first == [first[0], first[1]]*2 + [first[0]]
    assert set(first) == {"provider", "other"}
    if mode == "rank":
        assert first[0] == "provider"
    f = setup(tmp_path)
    activate(f, mode)
    assert take(f, limit=3) == [first[1], first[0], first[1]]
    with database(f.central.path) as db:
        assert dict(db.execute("SELECT provider,grants FROM provider_rounds")) == {"provider": 4, "other": 4}


def test_alternating_workers_do_not_bind_to_a_single_origin(tmp_path):
    f = setup(tmp_path)
    stock(f)
    pairs = [(take(f)[0], take(f, "peer")[0]) for _ in range(8)]
    assert pairs == [("provider", "other"), ("other", "provider")]*4
    with database(f.central.path) as db:
        assert list(db.execute("SELECT DISTINCT cycle FROM provider_rounds"))[0][0] == 8


def test_cooling_origin_rejoins_without_missed_shares_or_an_empty_slot(tmp_path):
    f = setup(tmp_path)
    stock(f)
    assert take(f) == ["provider"]
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=? WHERE provider='provider'", (f.now+5,))
    assert take(f, limit=6) == ["other"]*6
    f.now += 5
    assert take(f, limit=4) == ["provider", "other"]*2


def test_unpriced_backlog_is_visible_before_the_next_pricing_sweep(tmp_path):
    f = setup(tmp_path)
    activate(f, "off")
    other(f, "first")
    activate(f)
    for i in range(4):
        f.enqueue(name=f"geocities-{i}", online=True, priority=100)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=4")
        assert not db.execute("SELECT 1 FROM source_arms WHERE provider='other'").fetchone()
    assert take(f, limit=4) == ["provider", "other", "provider", "provider"]


def test_no_grant_on_rollback_poll_or_duplicate_request(tmp_path, monkeypatch):
    f = setup(tmp_path)
    stock(f, 4)
    req = body(f)
    with monkeypatch.context() as patch:
        def fail(db, node):
            raise RuntimeError("after updating the provider round")
        patch.setattr(potential, "granted", fail)
        with pytest.raises(RuntimeError, match="provider round"):
            f.central.claim_batch("w", req)
    assert not take(f, limit=0)
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM worker_rounds").fetchone()
        assert not db.execute("SELECT 1 FROM provider_rounds").fetchone()
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda _: f.central.claim_batch("w", req), range(4)))
    assert results == results[:1]*4
    assert take(f) == ["other"]
    with database(f.central.path) as db:
        assert db.execute("SELECT sum(grants) FROM provider_rounds").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2


def test_nonpublishing_claim_reaches_past_global_priority_lookahead(tmp_path):
    f = setup(tmp_path)
    stock(f, 3)
    with database(f.central.path, write=True) as db:
        args = (db, f.now, "w", 64*MIB, 64*MIB, 64*MIB, None)
        assert dispatch.candidates(*args)[0]["provider"] == "provider"
        dispatch.granted(db, "w", "provider")
        assert dispatch.candidates(*args)[0]["provider"] == "other"
        assert dispatch.candidates(*args, denied=["other"])[0]["provider"] == "provider"


def test_source_score_pools_sibling_articles_but_keeps_provider_and_year():
    def leaf(title, provider="one", year=1999):
        return source_tree.classify(dict(format="html", contract="directory-tidbits-v1",
            provider=provider, source_semantics=dict(core_years=[year]),
            source_url=f"https://tidbits.com/{year}/05/31/{title}/"))
    assert leaf("guide") == leaf("hardware")
    assert leaf("guide") != leaf("guide", provider="two")
    assert leaf("guide") != leaf("guide", year=2000)


def test_outage_does_not_use_the_lost_provider_to_price_its_replacements(tmp_path, monkeypatch):
    _, owner = hot(tmp_path)
    monkeypatch.setattr(directory_forecast, "_timings", lambda *args: (1, 1, 2.5, 1))
    monkeypatch.setattr(directory_forecast, "_supply", lambda hub, db, now, idx, *args:
                        (0, 100 if idx.provider == "education" else 1))
    result = directory_forecast.select(owner)
    assert result["demand"] == 4 and result["covered"] == 101
    assert result["fallback_capacity"] == result["expected_per_replacement"] == 1
    assert result["after_largest_outage"] == 3 and result["independent_needed"] == 1
    assert result["activated"] == ["lwn", "ariadne"]
