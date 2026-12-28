"""Atomic search handoffs are validated by the same feed as signed-off references."""
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed
from creeperman.d140.common import database, fingerprint, save
from d140_support import responses
from test_d140_directory_feed import RULES, setup
from test_d140_directory_growth_feed import ARCHIVE, BASE, OTHER, PAST, config, profile


def catalogs(path, *urls):
    save(path, dict(schema="d140.directory-catalogs.v1",
                    sources=[dict(provider="education", url=url) for url in urls]), replace=True)


def test_search_handoff_wakes_empty_feed_and_validates_before_registration(tmp_path):
    hub, worker, _ = setup(tmp_path)
    path, handoff = tmp_path/"profile.json", tmp_path/"sources.json"
    profile(path, seen=(PAST,))
    catalogs(handoff)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(path), catalogs=handoff),
                      acquire=True, opener=responses(RULES, (200, {}, ARCHIVE)))
    assert not owner.profile_changed() and owner.tick(None)["forecast"]["routed_services"] == 0
    catalogs(handoff, BASE, BASE, PAST)
    assert owner.profile_changed()
    key = "learned-"+fingerprint(BASE)
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["created"] == {key: 1}
    assert not owner.profile_changed() and owner.witnesses[key]["activation"] == "approved_search"
    catalogs(handoff)
    assert owner.tick(None)["forecast"]["routed_services"] == 0
    assert feed.index_url(hub, key) is None
    catalogs(handoff, BASE)
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
    worker.close()


@pytest.mark.parametrize("bad", [OTHER, BASE+"?query=1", BASE.replace("https:", "http:"), None])
def test_bad_catalog_withdraws_its_own_routes_only(tmp_path, bad):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path, handoff = tmp_path/"profile.json", tmp_path/"sources.json"
    profile(path, BASE)
    catalogs(handoff, BASE, PAST)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(path), catalogs=handoff))
    assert len(owner.indexes) == 2
    catalogs(handoff, PAST, bad)
    owner._refresh()
    assert owner.catalog_error == "ValueError" and not owner.profile_error
    assert [i.url for i in owner.indexes.values()] == [BASE]
    handoff.unlink()
    assert owner.profile_changed()
    owner._refresh()
    assert len(owner.indexes) == 1
    catalogs(handoff, PAST)
    owner._refresh()
    assert len(owner.indexes) == 2 and owner.catalog_error is None


def test_empty_paid_listing_can_supply_an_independent_calendar_and_withdraw_its_cycle(tmp_path):
    hub, worker, _ = setup(tmp_path)
    path = tmp_path/"profile.json"
    profile(path, BASE)
    remote = "https://www.ibiblio.org/pipermail/projects/"
    # No dated item on the seed. The second publisher also points back.
    seed = f'<title>Newsletter archive</title><a href="{remote}">Project archives</a>'.encode()
    calendar = (f'<title>The projects Archives</title><a href="{BASE}">Newsletter archive</a>'
                '<a href="2001-July/date.html">[ Date ]</a>').encode()
    month = (b'<title>The projects July 2001 Archive by Date</title>'
             b'<a href="000021.html">Web site directory launch</a>')
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=config(path, "education", "lsm"),
                      acquire=True, opener=responses(RULES, (200, {}, seed), RULES, (200, {}, calendar),
                                                     RULES, (200, {}, month)))
    with ThreadPoolExecutor(2) as pool:
        owner.once(pool)
    origin = "learned-"+fingerprint(remote)
    assert owner.witnesses[origin]["activation"] == "index_link"
    assert owner.witnesses[origin]["parent"] == BASE
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 3
        assert [tuple(r) for r in db.execute(
            "SELECT provider,json_extract(description,'$.source_url') FROM tasks"
        )] == [("lsm", remote+"2001-July/000021.html")]
    profile(path)
    owner._refresh()
    assert not owner.indexes and not owner.standby and not owner.learned_roots
    assert feed.index_url(hub, origin) is None
    worker.close()


def test_index_links_accept_only_enabled_provider_scope(tmp_path):
    hub, worker, _ = setup(tmp_path)
    path = tmp_path/"profile.json"
    profile(path, BASE)
    seed = b'<a href="https://www.ibiblio.org/pipermail/projects/">Project archives</a>'
    for i, options in enumerate((config(path), dict(config(path, "education", "lsm"), index_links=False))):
        owner = feed.Feed(hub, tmp_path/str(i), providers={}, growth=options, acquire=True,
                          opener=responses(RULES, (200, {}, seed)))
        with ThreadPoolExecutor(1) as pool:
            owner.once(pool)
        assert [idx.provider for idx in owner.indexes.values()] == ["education"]
    worker.close()


def test_registry_replaced_after_scope_read_preserves_pending_catalog(tmp_path, monkeypatch):
    from creeperman.d140 import directory_growth
    from test_d140_directory_registry import REMOTE, approve, entry, pair
    from test_d140_discovery_strategy import article, catalogs as publish

    _, _, hub = pair(tmp_path)
    path = tmp_path/"profile.json"
    existing = dict(provider="education", url=BASE, strategy="review")
    handoff = publish(tmp_path, existing, article())
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(path), catalogs=handoff))
    root = "learned-"+fingerprint(BASE)
    active = owner.indexes[root]
    document, = owner.pending
    pending, index = owner.pending[document], owner.indexes[document]
    read = directory_growth.catalogs
    scopes = []

    def race(path, control, allowed, *args, **kwargs):
        scopes.append(set(allowed))
        if len(scopes) == 1:
            # A local publisher commits the registry first, after this tick
            # has already selected the old set of authorized services.
            approve(tmp_path/"registry.json", peer=entry())
            publish(tmp_path, existing, article(), dict(provider="peer", url=REMOTE, strategy="serial"))
        return read(path, control, allowed, *args, **kwargs)

    monkeypatch.setattr(directory_growth, "catalogs", race)
    profile(path)
    owner._refresh()
    assert not owner.catalog_error and not owner.registry_error
    assert scopes == [{"education"}, {"education", "peer"}]
    assert not owner.profile_changed()
    assert owner.indexes[root] is active and not active.withdrawn and feed.index_url(hub, root) == BASE
    assert owner.pending[document] is pending and owner.indexes[document] is index and not index.withdrawn
    assert owner.indexes["learned-"+fingerprint(REMOTE)].provider == "peer"
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM directory_services WHERE provider='peer'").fetchone()[0] == 1
        assert not db.execute("SELECT 1 FROM tasks").fetchone()


def test_repeated_catalog_replacement_defers_without_dropping_work(tmp_path, monkeypatch):
    from creeperman.d140 import directory_growth
    from test_d140_directory_registry import REMOTE, pair
    from test_d140_discovery_strategy import article, catalogs as publish

    _, _, hub = pair(tmp_path)
    path = tmp_path/"profile.json"
    handoff = publish(tmp_path, article())
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(path), catalogs=handoff))
    document, = owner.pending
    pending = owner.pending[document]
    read = directory_growth.catalogs
    calls = []

    def changing(*args, **kwargs):
        calls.append(True)
        assert len(calls) <= 2
        try:
            return read(*args, **kwargs)
        finally:
            # The first read was valid but has already been superseded.
            publish(tmp_path, article(), dict(provider="peer", url=REMOTE, strategy="serial"))

    publish(tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr(directory_growth, "catalogs", changing)
        owner._refresh()
    assert len(calls) == 2 and owner.profile_changed() and not owner.catalog_error
    assert list(owner.indexes) == [document] and owner.pending[document] is pending
    assert "peer" not in hub.providers and feed.index_url(hub, "learned-"+fingerprint(REMOTE)) is None
    # A stable out-of-scope catalog still withdraws its own routes.
    owner._refresh()
    assert owner.catalog_error == "ValueError" and not owner.indexes and not owner.pending


def test_hot_profile_does_not_starve_catalog_approval_or_withdrawal(tmp_path, monkeypatch):
    from creeperman.d140 import directory_growth
    from test_d140_directory_registry import REMOTE, approve, entry, pair
    from test_d140_discovery_strategy import catalogs as publish

    _, _, hub = pair(tmp_path)
    path = tmp_path/"profile.json"
    handoff = publish(tmp_path)
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(path), catalogs=handoff))
    read = directory_growth.profile

    def project(*args, **kwargs):
        snapshot = read(*args, **kwargs)
        profile(path)
        return snapshot

    monkeypatch.setattr(directory_growth, "profile", project)
    approve(tmp_path/"registry.json", peer=entry())
    publish(tmp_path, dict(provider="peer", url=REMOTE, strategy="serial"))
    owner._refresh()
    assert [i.url for i in owner.indexes.values()] == [REMOTE] and owner.profile_changed()
    publish(tmp_path)
    owner._refresh()
    assert not owner.indexes and not owner.catalog_error and owner.profile_changed()


def test_replaced_bad_profile_is_retried_but_stable_damage_withdraws_grants(tmp_path, monkeypatch):
    from creeperman.d140 import directory_growth
    from test_d140_directory_registry import pair
    from test_d140_discovery_strategy import article, catalogs as publish

    _, _, hub = pair(tmp_path, BASE)
    path = tmp_path/"profile.json"
    handoff = publish(tmp_path, article())
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(path), catalogs=handoff))
    document, = owner.pending
    pending = owner.pending[document]
    read = directory_growth.profile

    def repair(*args, **kwargs):
        try:
            return read(*args, **kwargs)
        except ValueError:
            profile(path, BASE)
            raise

    save(path, dict(schema="bad"), replace=True)
    with monkeypatch.context() as patch:
        patch.setattr(directory_growth, "profile", repair)
        owner._refresh()
    assert not owner.profile_error and not owner.profile_changed()
    assert owner.pending[document] is pending and len(owner.indexes) == 2
    save(path, dict(schema="bad"), replace=True)
    owner._refresh()
    assert owner.profile_error == "ValueError" and not owner.indexes and not owner.pending


def test_superseded_empty_profile_keeps_existing_calendar(tmp_path, monkeypatch):
    from creeperman.d140 import directory_growth
    from test_d140_directory_registry import controller, pair

    _, _, hub = pair(tmp_path, BASE)
    owner = controller(hub, tmp_path)
    root, = owner.indexes.values()
    path = tmp_path/"profile.json"
    read = directory_growth.profile

    def restore(*args, **kwargs):
        snapshot = read(*args, **kwargs)
        if not snapshot[2]:
            profile(path, BASE)
        return snapshot

    profile(path)
    with monkeypatch.context() as patch:
        patch.setattr(directory_growth, "profile", restore)
        owner._refresh()
    assert list(owner.indexes.values()) == [root] and not root.withdrawn
    assert not owner.profile_changed()
    profile(path)
    owner._refresh()
    assert not owner.indexes and root.withdrawn
