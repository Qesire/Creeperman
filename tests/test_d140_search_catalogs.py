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
