"""End-to-end issue navigation with a local recorded Frontier and synthetic replies."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

pytest.importorskip("zstandard")

from d140_support import responses
from test_d140_crln_archive import ARCHIVE, ISSUE, VIEW, ISSUE_URL, VIEW_URL, DOWNLOAD_URL
from test_d140_directory_feed import RULES, setup
from creeperman.d140 import crln_archive as journal, directory_feed as feed, directory_forecast as forecast
from creeperman.d140.common import database, decode
from creeperman.d140.frontier import Frontier
from creeperman.d140.worker import Worker


@pytest.mark.parametrize("wrong_frame", [False, True])
def test_archive_to_grant_and_local_restart(tmp_path, wrong_frame):
    _, old, opts = setup(tmp_path/"prior")
    old.close()
    opts["providers"]["journal"] = dict(opts["providers"]["education"], hosts=["crln.acrl.org"])
    opts["discovery"]["providers"]["journal"] = dict(opts["discovery"]["providers"]["education"])
    hub = Frontier(tmp_path/"hub", data_kind="recorded", **opts)
    worker = Worker(old.box, hub, opener=responses())
    assert worker.tick()["state"] == "waiting"
    calls = []
    pages = {journal.ROOT: ARCHIVE, ISSUE_URL: ISSUE, VIEW_URL: VIEW}
    if wrong_frame:
        pages[VIEW_URL] = VIEW.replace(b"?inline=1", b"?inline=0")

    @contextmanager
    def lookup(url, agent, timeout):
        if url.endswith("/robots.txt"):
            answer = RULES
        else:
            calls.append(url)
            answer = (200, {"Content-Type": "text/html"}, pages[url])
        with responses(answer)(url, agent, timeout) as stream:
            yield stream

    params = dict(providers={"crln": "journal"}, acquire=True, opener=lookup)
    # Six archive pages were needed in the field. A shorter live path is
    # still eligible with funding for archive + issue + viewer + original.
    hub.providers["journal"]["requests"] = 8
    standby = feed.Feed(hub, tmp_path/"indexes", standby=["journal"], **params)
    prediction = forecast.select(standby)
    assert prediction["index_hops"] == 8 and prediction["activated"] == ["journal"]
    assert not calls
    with ThreadPoolExecutor(2) as pool:
        service = feed.Feed(hub, tmp_path/"indexes", **params)
        result = service.once(pool)
        assert calls == [journal.ROOT, ISSUE_URL, VIEW_URL]
        assert sum(result["created"].values()) == int(not wrong_frame)
        assert bool(service.problems) == wrong_frame
        if not wrong_frame:
            with database(hub.path) as db:
                task = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
            assert task["source_url"] == DOWNLOAD_URL and task["origin_family"] == "crln"
            assert task["contract"] == "directory-crln-v1" and task["format"] == "html"
            worker.opener = responses(RULES, (200, {"Content-Type": "text/html"},
                                               b'<html><a href="http://example.org/">Review</a></html>'))
            assert worker.tick()["state"] == "complete"
        again = feed.Feed(hub, tmp_path/"indexes", **params)
        assert sum(again.once(pool)["created"].values()) == 0
        assert calls == [journal.ROOT, ISSUE_URL, VIEW_URL]
        with database(hub.path) as db:
            assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 3
            assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == int(not wrong_frame)
    worker.close()
