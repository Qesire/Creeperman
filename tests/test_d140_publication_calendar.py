"""A paid issue list has to survive the ordinary Feed, Hub and worker checks."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256

import pytest

pytest.importorskip("zstandard")
from creeperman.d140 import directory_feed, publication_calendar as calendar, source_tree
from creeperman.d140.common import database, decode, MIB
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from d140_support import responses
from test_d140_directory_feed import RULES
from test_d140_directory_growth_feed import config, key, profile
from test_d140_discovery_strategy import catalogs

ROOT = "https://cmpso.org/comet/page/46/"
ISSUE = "https://cmpso.org/comet-vol-1-no-8-19-march-2000/"
NEXT = "https://cmpso.org/comet/page/45/"
PAGE = f"""<meta charset="utf-8">
<title>California Online Mathematics Education Times (COMET) – Page 46 – California Mathematics Project</title>
<a href="{ISSUE}">COMET • Vol. 1, No. 08 – 19 March 2000</a>
<a href="{NEXT}">Previous</a>""".encode()


@pytest.mark.parametrize("root", [ROOT.replace("https:", "http:"), ROOT+"?year=2000",
                                  ROOT.replace(".org", ".org.example.com"), ROOT.replace("46", "45")])
def test_exact_calendar(root):
    assert calendar.parse(root, PAGE) == ([], [])


def test_publication_rejects_conflicts_and_invalid_dates():
    assert calendar.parse(ROOT, b'<base href="https://example.org/">'+PAGE) == ([], [])
    assert calendar.parse(ROOT, PAGE+b"<title>Injected</title>") == ([], [])
    for old, new in [(b"19 March", b"20 March"), (b"1-no-8", b"1-no-9"), (b"Vol. 1", b"Vol. 2"),
                     (b"cmpso.org/comet-vol", b"example.com/comet-vol"), (b"March", b"February")]:
        assert calendar.parse(ROOT, PAGE.replace(old, new)) == ([], [])
    rows, more = calendar.parse(ROOT, PAGE)
    assert len(rows) == 1 and more == [NEXT]
    assert rows[0]["url"] == ISSUE and rows[0]["published"] == "2000-03-19"
    assert rows[0]["index_sha256"] == sha256(PAGE).hexdigest()


def test_paid_calendar_honors_owner_and_exclusions(tmp_path):
    hub = Frontier(tmp_path/"hub", data_kind="recorded", workers={"d": ["discovery"], "a": ["html"]},
                   consumer_id="pc", publisher=dict(reserve_bytes=0, claimants=["a"]),
                   providers={"math": dict(hosts=["cmpso.org"], window_seconds=3600,
                                           interval_s=0, bytes=64*MIB, requests=24)},
                   discovery=dict(node="d", low=2, high=4,
                                  providers={"math": dict(requests_max=2, bytes_max=2*MIB)}))
    box = Outbox(tmp_path/"worker", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
    worker = Worker(box, hub, capabilities=["html"], opener=responses())
    assert worker.tick()["state"] == "waiting"
    path = tmp_path/"profile.json"
    profile(path)
    signed = catalogs(tmp_path, dict(provider="math", url=ROOT, strategy="serial"))
    owner = directory_feed.Feed(hub, tmp_path/"indexes", providers={}, acquire=True,
                                growth=dict(config(path, "math"), catalogs=signed),
                                exclude_sha256=[sha256(NEXT.encode()).hexdigest()],
                                opener=responses(RULES, (200, {}, PAGE)))
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["created"] == {key(ROOT): 1}
    assert key(NEXT) not in owner.indexes
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        provider, raw = db.execute("SELECT provider,description FROM tasks").fetchone()
        task = decode(raw)
        assert provider == "math" and task["source_url"] == ISSUE
        assert source_tree.classify(task).year is None
    worker.opener = responses(RULES, (200, {}, b"<html>Newsletter</html>"))
    assert worker.tick()["state"] == "complete"
    worker.close()
