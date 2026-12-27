"""Exercise the learned directory path through real Hub grants, with local responses only."""
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cli, directory_feed as feed, directory_forecast, directory_growth as growth, source_tree
from creeperman.d140.common import MIB, database, decode, fingerprint, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from d140_support import responses
from test_d140_directory_feed import EDUCATION, RULES, setup
from test_d140_directory_forecast import hot

PARENT = "https://curator.example.org/issues/1998/"
BASE = "https://www.educationworld.com/archive/"
SECOND = "https://www.educationworld.com/newsletter/"
OTHER = "https://www.ibiblio.org/archive/"
ISSUE = "https://www.educationworld.com/1999/04/30/"
PAST = "https://www.educationworld.com/1999/03/01/"
ARCHIVE = b"""<title>Web Newsletter</title><h1>Back issues</h1>
<a href="/1999/03/01/">1 March 1999</a>
<a href="/1999/04/30/">30 April 1999</a>
<a href="http://www.educationworld.com/1999/04/30/">30 April 1999</a>
<a href="https://other.example.org/1999/04/29/">29 April 1999</a>"""


def key(url):
    return "learned-"+fingerprint(url)


def stats(count):
    return dict(objects=3, failures=0, requests=8, bytes=4000, seconds=10., distinct_pairs=count)


def entry(url):
    witness = dict(url=url, href=url.replace("https:", "http:"), label="Newsletter", signal=growth.signal(url, "Newsletter"),
                   parent=PARENT, source_sha256=fingerprint("body"), provider="curator", attempt_id="attempt",
                   batch=fingerprint("batch"), position=[15, 8], record_line=7)
    return dict(witness=witness, parents=["curator"], witnesses=1)


def profile(path, *urls, seen=(), measures=None):
    data = dict(schema=growth.SCHEMA, leads=[entry(u) for u in urls],
                originals=[fingerprint(u) for u in (PARENT, *seen)],
                stats={"curator": stats(20), **(measures or {})})
    save(path, data, replace=True)
    return data


def config(path, *services):
    return dict(profile=path, providers=list(services or ("education",)))


def test_learned_index_to_verified_issue_preserves_budget_and_deduplicates_history(tmp_path):
    hub, worker, options = setup(tmp_path)
    path = tmp_path/"profile.json"
    profile(path, BASE, BASE, OTHER, SECOND, seen=(PAST, SECOND))
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, ARCHIVE)))
    assert list(owner.indexes) == [key(BASE)]
    assert owner.standby == ["education"]
    assert feed.index_url(hub, key(BASE)) == BASE and key(BASE) not in feed.INDEXES
    with ThreadPoolExecutor(1) as pool:
        result = owner.once(pool)
    assert result["created"] == {key(BASE): 1}
    with database(hub.path) as db:
        receipt, = db.execute("SELECT provider,url_sha256,reason FROM discovery_attempts")
        assert tuple(receipt) == ("education", fingerprint(BASE), "directory_index_received")
        task, = db.execute("SELECT description FROM tasks")
        task = decode(task[0])
        assert task["source_url"] == ISSUE and task["origin_family"] == "datedarchive"
        assert task["contract"] == "directory-datedarchive-v1" and task["provider"] == "education"
        leaf = source_tree.classify(task)
        assert leaf.role == "reference" and leaf.series == "dated-archive" and leaf.year is None
    worker.opener = responses(RULES, (200, {}, b'<html><a href="https://link.example.org/">Link</a></html>'))
    assert worker.tick()["state"] == "complete"
    worker.close()
    # CLI restart uses the verified snapshot and resolves the profile relative to the config.
    save(tmp_path/"node.json", dict(role="frontier", state="hub", isolation="separate_quota", data_kind="recorded",
         frontier=options, directory_feed=dict(root="indexes", providers={}, growth=config(path.name))))
    assert cli.main(["--config", str(tmp_path/"node.json"), "directory-feed"]) == 0
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
        assert db.execute("SELECT requests FROM providers WHERE provider='education'").fetchone()[0] == 4


def test_gate_rejects_guessed_paths_keys_host_and_lane_before_charging(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, BASE, OTHER)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path))
    index = owner.indexes[key(BASE)]
    for name, url, lane in [(key(BASE), SECOND, "pages"), (key(SECOND), SECOND, "pages"),
                            (key(OTHER), OTHER, "pages"), (key(OTHER), BASE, "pages"),
                            (key(BASE), BASE, "catalog"), (key(BASE), "https://elsewhere.example.org/archive/", "pages")]:
        request = index._request(url)
        request["discovery"].update(directory_index=name, lane=lane)
        with pytest.raises(ValueError, match="unregistered directory index"):
            hub.claim_batch("d", request)
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        assert not db.execute("SELECT 1 FROM providers WHERE requests<>0").fetchone()
    with pytest.raises(ValueError, match="unregistered directory provider"):
        feed.Index(hub, tmp_path/"indexes", key(BASE), "lsm")
    # Registration must stay local to this control instance.
    another, second, _ = setup(tmp_path/"another")
    second.close()
    assert feed.index_url(another, key(BASE)) is None


def test_live_reload_from_empty_profile_and_same_service_reuses_issued_original(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, ARCHIVE), RULES, (200, {}, ARCHIVE)))
    with ThreadPoolExecutor(1) as pool:
        assert owner.tick(pool)["forecast"]["learned"] == 0
        for i, urls in enumerate(((BASE,), (BASE, SECOND)), 1):
            profile(path, *urls, seen=(PAST,))
            cycle = owner.tick(pool)
            assert cycle["forecast"]["learned"] == i
            assert cycle["forecast"]["activated"] == (["education"] if i == 1 else [])
            for result in owner.futures.values():
                result.result(timeout=5)
            owner.tick(pool)
            assert not owner.problems
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
        assert db.execute("SELECT requests FROM providers WHERE provider='education'").fetchone()[0] == 4


def test_rank_known_and_cold_origins_at_activation_without_duplicating_calendars(tmp_path):
    hub, _ = hot(tmp_path)
    path = tmp_path/"profile.json"
    services = ["ariadne", "adminet", "lwn"]
    urls = ["https://"+hub.providers[name]["hosts"][0]+"/newsletter/" for name in services]
    profile(path, *urls, urls[1]+"archive/", measures={"ariadne": stats(0), "lwn": stats(100)})
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path, *services),
                      acquire=True, opener=responses())
    assert len(owner.indexes) == 4 and owner.standby == ["lwn", "adminet", "ariadne"]
    assert directory_forecast.select(owner)["activated"] == ["lwn", "adminet"]
    assert owner.standby == ["ariadne"]
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()


@pytest.mark.parametrize("bad", [
    {"href": SECOND}, {"signal": "editorial"}, {"provider": "other"},
    {"parent": "https://different.example.org/"}, {"record_line": 0},
])
def test_inconsistent_observation_never_registers_an_origin(tmp_path, bad):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    data = profile(path, BASE)
    data["leads"][0]["witness"].update(bad)
    save(path, data, replace=True)
    with pytest.raises(ValueError):
        feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True)
    assert feed.index_url(hub, key(BASE)) is None


def test_profile_revision_reprices_standby_without_replacing_indexes(tmp_path):
    hub, _ = hot(tmp_path, announce=False)
    path = tmp_path/"profile.json"
    services = ["adminet", "lwn"]
    urls = ["https://"+hub.providers[name]["hosts"][0]+"/newsletter/" for name in services]
    profile(path, *urls, measures={"adminet": stats(0), "lwn": stats(2)})
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path, *services),
                      acquire=True, opener=responses())
    initial = owner.indexes.copy()
    assert owner.standby == ["lwn", "adminet"]
    profile(path, *urls, measures={"adminet": stats(100), "lwn": stats(2)})
    with ThreadPoolExecutor(1) as pool:
        cycle = owner.tick(pool)
        assert not cycle["forecast"]["activated"] and not owner.futures
    assert owner.standby == ["adminet", "lwn"] and owner.indexes == initial
    assert owner.yields["adminet"]["distinct_pairs"] == 100


def test_hot_prior_deduplicates_an_issue_already_in_the_local_buffer(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, BASE)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      max_pending=1, opener=responses(RULES, (200, {}, ARCHIVE)))
    with ThreadPoolExecutor(1) as pool:
        first = owner.once(pool)
        assert first["pending"] == {key(BASE): 1} and first["created"] == {key(BASE): 1}
        assert owner.pending[key(BASE)][0]["url"] == ISSUE
        with database(hub.path, write=True) as db:
            db.execute("UPDATE tasks SET state='PRODUCED'")
        profile(path, BASE, seen=(ISSUE,))
        result = owner.tick(pool)
        assert result["pending"] == {key(BASE): 0} and not any(result["created"].values())
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1


def test_static_and_learned_roots_on_one_host_have_one_activation(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, BASE, SECOND)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={"education": "education"},
                      standby=["education"], growth=config(path), acquire=True, opener=responses())
    assert set(owner.indexes) == {"education", key(BASE), key(SECOND)}
    assert set(owner.witnesses) == {key(BASE), key(SECOND)}
    assert owner.standby == ["education"]
    result = directory_forecast.select(owner)
    assert result["activated"] == ["education"] and result["independent_needed"] == 1


def test_once_reloads_published_profile_before_taking_the_visit_snapshot(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, ARCHIVE)))
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["forecast"]["learned"] == 0
        profile(path, BASE, seen=(PAST,))
        assert owner.once(pool)["created"] == {key(BASE): 1}


@pytest.mark.parametrize("already_used", [False, True])
def test_withdrawn_learned_url_cannot_get_a_new_grant(tmp_path, already_used):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, BASE)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses())
    index = owner.indexes[key(BASE)]
    request = index._request(BASE)
    request["discovery"]["directory_index"] = key(BASE)
    if already_used:
        profile(path, BASE, seen=(BASE,))
    else:
        profile(path)
    with ThreadPoolExecutor(1) as pool:
        owner.tick(pool)
    assert feed.index_url(hub, key(BASE)) is None
    assert not owner.futures and not owner.standby
    with pytest.raises(ValueError, match="unregistered directory index"):
        hub.claim_batch("d", request)
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()


def test_witnessed_static_root_uses_existing_parser_and_requires_parent_for_continuation(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, feed.INDEXES["education"], feed.INDEXES["edu0698"])
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, EDUCATION)))
    assert set(owner.indexes) == {"education"}
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["created"] == {"education": 2}
    with database(hub.path) as db:
        tasks = [decode(row[0]) for row in db.execute("SELECT description FROM tasks")]
        assert {t["contract"] for t in tasks} == {"directory-education-v1"}
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1


def test_pagination_requires_a_paid_parent_and_withdrawal_revokes_the_whole_chain(tmp_path):
    hub = Frontier(tmp_path/"hub", data_kind="recorded", consumer_id="pc",
                   workers={"d": ["discovery"], "a": ["html"]},
                   providers={"linuxfr": dict(hosts=["linuxfr.org"], interval_s=0, window_seconds=3600,
                                              requests=8, bytes=64*MIB)},
                   discovery=dict(node="d", low=2, high=4, providers={"linuxfr": dict(requests_max=2, bytes_max=2*MIB)}),
                   publisher=dict(reserve_bytes=0, claimants=["a"]))
    worker = Worker(Outbox(tmp_path/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                    hub, capabilities=["html"], opener=responses())
    assert worker.tick()["state"] == "waiting"
    worker.close()
    root, page = "https://linuxfr.org/news/", "https://linuxfr.org/news?page=1905"
    nav = """<title>Les dépêches - LinuxFr.org</title>
    <nav class="pagination"><span class="current">1</span>
    <span class="last"><a href="/news?page=1905">Dernier ›</a></span></nav>""".encode()
    news = """<title>Les dépêches - LinuxFr.org</title><main id="contents">
    <article class="news hentry"><header><h1 class="entry-title"><a href="/news/une-nouvelle">Test</a></h1>
    <span class="posted_by_spanblock"><time class="updated" datetime="1999-03-01T11:45:00+01:00">le 01 mars 1999 à 11:45</time>
    </span></header></article></main>""".encode()
    path = tmp_path/"profile.json"
    profile(path, root)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path, "linuxfr"), acquire=True,
                      opener=responses(RULES, (200, {}, nav), RULES, (200, {}, news)))
    request = owner.indexes[key(root)]._request(page)
    request["discovery"]["directory_index"] = key(page)
    with pytest.raises(ValueError, match="unregistered directory index"):
        hub.claim_batch("d", request)
    with ThreadPoolExecutor(1) as pool:
        cycle = owner.once(pool)
        assert cycle["created"] == {key(root): 0, key(page): 1}
        assert cycle["forecast"]["learned"] == 1
        assert feed.index_url(hub, key(page)) == page
        profile(path)
        owner.tick(pool)
    assert not owner.indexes and not owner.pending and not owner.witnesses
    assert feed.index_url(hub, key(page)) is feed.index_url(hub, key(root)) is None
    with pytest.raises(ValueError, match="unregistered directory index"):
        hub.claim_batch("d", request)
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2
        assert db.execute("SELECT requests FROM providers WHERE provider='linuxfr'").fetchone()[0] == 4
        task, = db.execute("SELECT description FROM tasks")
        assert decode(task[0])["source_url"] == "https://linuxfr.org/news/une-nouvelle"


def test_bad_replacement_withdraws_grants_and_recovers_without_restart(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, BASE)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path))
    with ThreadPoolExecutor(1) as pool:
        path.write_bytes(b"{")
        assert owner.tick(pool)["forecast"]["profile_error"]
        assert feed.index_url(hub, key(BASE)) is None
        path.unlink()
        assert owner.tick(pool)["forecast"]["profile_error"] == "FileNotFoundError"
        profile(path, SECOND)
        owner.once(pool)
    assert not owner.profile_error and feed.index_url(hub, key(SECOND)) == SECOND


def test_parallel_snapshot_recovery_never_upgrades_a_local_replay_to_a_fetch(tmp_path):
    from concurrent.futures import Future

    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, BASE, SECOND)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True, opener=responses())
    for index in owner.indexes.values():
        save(index.snapshot, {})
    submitted = []

    class Local:
        def submit(self, read, *, acquire):
            assert not acquire
            submitted.append(read.__self__.key)
            return Future()

    turn = owner.tick(Local())
    assert set(submitted) == set(owner.indexes) and turn["replaying"]
    assert cli._delay("directory-feed", turn) < .5
    assert cli._delay("directory-feed", {"state": "feeding"}) == .5
    for job in owner.futures.values():
        job.cancel()
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()


def test_learned_calendar_walks_only_witnessed_months_inside_approved_host(tmp_path):
    hub, worker, _ = setup(tmp_path)
    root = "https://www.educationworld.com/pipermail/guide/"
    month = root + "1999-June/date.html"
    issue = root + "1999-June/016501.html"
    listing = b"""<title>The Guide Archives</title>
    <a href="1999-June/date.html">[ Date ]</a>
    <a href="1995-June/date.html">[ Date ]</a>
    <a href="//foreign.example/1999-May/date.html">[ Date ]</a>"""
    subjects = b"""<title>The Guide June 1999 Archive by date</title>
    <a href="016501.html">Online guides and new websites</a>
    <a href="999999.html">Please unsubscribe</a>"""
    path = tmp_path/"profile.json"
    profile(path)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, listing), RULES, (200, {}, subjects)))
    profile(path, root, "https://foreign.example/pipermail/foreign/")
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
        assert feed.remaining_hops(owner.indexes[key(root)]) == 2
        owner.once(pool)
    assert set(owner.indexes) == {key(root), key(month)}
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2
        task, = db.execute("SELECT description FROM tasks")
        item = decode(task[0])
        assert item["source_url"] == issue and item["origin_family"] == "listarchive"
        leaf = source_tree.classify(item)
        assert leaf.role == "reference" and leaf.year is None and leaf.series == "list-archive"
    worker.opener = responses(RULES, (200, {}, b"<html>Guide</html>"))
    assert worker.tick()["state"] == "complete"
    worker.close()


def test_list_introduction_to_public_month_uses_three_receipts_and_withdraws_chain(tmp_path):
    hub, worker, _ = setup(tmp_path)
    root = "https://www.educationworld.com/mailman/listinfo/guide"
    listing = "https://www.educationworld.com/pipermail/guide/"
    month = listing + "2001-December/date.html"
    assert growth.signal(root, "") == "list-archive"
    info = b'<title>Guide Info Page</title><a href="/pipermail/guide/">Guide archives</a>'
    calendar = b'<title>Gli archivi di GUIDE</title><a href="2001-December/date.html">[ Data ]</a>'
    page = b'<title>The guide 2001-December Archive by Date</title><a href="000001.html">Nuovo sito</a>'
    path = tmp_path/"profile.json"
    profile(path, root)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path), acquire=True,
                      opener=responses(RULES, (200, {}, info), RULES, (200, {}, calendar), RULES, (200, {}, page)))
    with ThreadPoolExecutor(1) as pool:
        for url, hops in [(root, 3), (listing, 2), (month, 1)]:
            assert feed.remaining_hops(owner.indexes[key(url)]) == hops
            owner.once(pool)
        assert owner.learned_roots == {key(u): key(root) for u in [root, listing, month]}
        profile(path)
        owner.once(pool)
        assert not owner.indexes
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 3
        task, = db.execute("SELECT description FROM tasks")
        item = decode(task[0])
        assert item["source_url"] == listing + "2001-December/000001.html"
        assert item["origin_family"] == "listarchive" and source_tree.classify(item).year is None
    worker.close()
