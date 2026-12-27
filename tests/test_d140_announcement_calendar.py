"""Discovered calendars only expand through witnessed issue and timestamp links."""
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import announcement_calendar as cal, directory_feed as feed, source_tree
from creeperman.d140.common import database, decode, fingerprint
from d140_support import responses
from test_d140_directory_feed import RULES
from test_d140_directory_growth_feed import config, profile
from test_d140_feed_fairness import _specialist

SERIES = "djgpp-announce"
BASE = cal.ROOT+"browse.cgi?p="
DAY = SERIES+"/2000/02/29"
STAMP = DAY+"/01:02:03"


def link(path, label=None):
    return f'<a href="browse.cgi?p={path}">{label or path.split("/")[-1]}</a>'


def doc(path, text):
    return (f'<title>Mail Archives: {path}</title><base href="{cal.ROOT}browse.cgi">'+text).encode()


def row(path=STAMP, title="Web site launch"):
    return f'<tr><td><tt>{link(path)}</tt></td><td><tt><b>{title}</b></tt></td></tr>'


@pytest.mark.parametrize("path", [
    "other", "djgpp", SERIES+"/1995", SERIES+"/2002", SERIES+"/1999/02/29", SERIES+"/2000/01/00",
    DAY+"/24:00:01", DAY+"/23:60:00", STAMP+"/extra", STAMP+"#a", STAMP+"&query=1",
])
def test_calendar_invalid_dates_and_paths(path):
    assert cal.remaining(BASE+path) is None
    assert cal.category("delorie", BASE+path) is None
    with pytest.raises(ValueError):
        cal.parse("delorie", BASE+path, b"")


def test_calendar_title_and_exact_child_anchor_must_agree():
    page = doc(SERIES, link(SERIES+"/1999")+link(SERIES+"/1996", "1997")+link(SERIES+"/1995")
               +link(SERIES+"/2000/01")+link("cygwin-announce/1997")+link(SERIES+"/1999"))
    assert cal.parse("delorie", BASE+SERIES, page) == ([BASE+SERIES+"/1999"], [])
    with pytest.raises(ValueError):
        cal.parse("delorie", BASE+"cygwin-announce", page)
    with pytest.raises(ValueError):
        cal.parse("delorie", BASE+SERIES, page.replace(b"www.delorie.com", b"elsewhere.example"))
    assert cal.parse("delorie", BASE+DAY, doc(DAY, row()+row(title="Other release"))) == ([], [])
    for invalid in (row().replace("01:02:03</a>", "01:02:04</a>"), row().replace("<tr>", "<tr hidden>"),
                    row().replace("<a ", "<a onclick='skip()' "), row().replace("browse.cgi", "//example.org/browse.cgi"),
                    row(DAY+"/24:00:00"), row(SERIES+"/2000/02/28/01:02:03")):
        assert cal.parse("delorie", BASE+DAY, doc(DAY, invalid)) == ([], [])


def test_learned_specialist_resumes_generic_receipts_and_publishes_once(tmp_path):
    hub = _specialist(tmp_path, "delorie")
    root, path = tmp_path/"idx", tmp_path/"profile.json"
    profile(path, cal.ROOT)
    pages = [("<h2>Browse</h2>"+link(SERIES)).encode(), doc(SERIES, link(SERIES+"/2000")),
             doc(SERIES+"/2000", link(SERIES+"/2000/02")), doc(SERIES+"/2000/02", link(DAY)),
             doc(DAY, row())]
    opener = responses(*(reply for b in pages for reply in (RULES, (200, {}, b))))
    old = "learned-"+fingerprint(cal.ROOT)
    hub._learned_indexes = {old: cal.ROOT}
    first = feed.Index(hub, root, old, "delorie", opener=opener)
    assert first.read(acquire=True) == pages[0]
    owner = feed.Feed(hub, root, providers={}, acquire=True, growth=config(path, "delorie"), opener=opener)
    assert owner.indexes["delorie"].snapshot == first.snapshot
    with ThreadPoolExecutor(2) as pool:
        outcome = owner.once(pool)
        assert sum(outcome["created"].values()) == 1
        assert sorted(feed.remaining_hops(i) for i in owner.indexes.values()) == [1, 2, 3, 4, 5]
        assert set(owner.learned_roots.values()) == {old}
        profile(path)
        owner.tick(pool)
        assert not owner.indexes
        profile(path, cal.ROOT)
        assert not sum(owner.once(pool)["created"].values())
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == len(pages)
        task, = db.execute("SELECT description FROM tasks")
        task = decode(task[0])
        assert task["source_url"] == BASE+STAMP
        assert source_tree.classify(task).role == "reference"


def test_pending_generic_receipt_cannot_be_bypassed_by_new_specialist(tmp_path):
    hub = _specialist(tmp_path, "delorie")
    root = tmp_path/"idx"
    prior = root/("learned-"+fingerprint(cal.ROOT))
    prior.mkdir(parents=True)
    (prior/"request.json").touch()
    idx = feed.Index(hub, root, "delorie", "delorie", opener=responses())
    with pytest.raises(ValueError, match="unresolved prior"):
        idx.read(acquire=True)
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()


@pytest.mark.parametrize("declared", [False, True])
@pytest.mark.parametrize("index_read", [False, True])
def test_200_retry_notice_defers_both_index_and_original_without_losing_cost(tmp_path, declared, index_read):
    from creeperman.d140.worker import Worker
    from creeperman.d140.outbox import Outbox
    from creeperman.d140.common import MIB

    hub = _specialist(tmp_path, "delorie")
    raw = b"Try again later.\n"
    headers = {"Content-Length": str(len(raw))} if declared else {}
    opener = responses(RULES, (200, headers, raw))
    if index_read:
        idx = feed.Index(hub, tmp_path/"idx", "delorie", "delorie", opener=opener)
        assert idx.read(acquire=True) is None
        assert not idx.snapshot.exists() and not idx.review.exists()
    else:
        _, rows = cal.parse("delorie", BASE+DAY, doc(DAY, row()))
        with database(hub.path, write=True) as db:
            hub.register(db, feed.prepare(hub, "delorie", "delorie", rows[0]))
        box = Outbox(tmp_path/"worker", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
        worker = Worker(box, hub, opener=opener)
        try:
            worker.tick()
        finally:
            worker.close()
    with database(hub.path) as db:
        if index_read:
            reason, detail = db.execute("SELECT reason,cost FROM discovery_attempts").fetchone()
            assert not db.execute("SELECT 1 FROM discovery_responses").fetchone()
        else:
            reason, detail = db.execute("SELECT reason,details FROM attempts").fetchone()
            assert not db.execute("SELECT 1 FROM document_receipts").fetchone()
            assert not db.execute("SELECT 1 FROM batches").fetchone()
        assert reason == "service_backoff_200"
        assert decode(detail)["last_status"] == 200
        count, size, until = db.execute("SELECT requests,bytes,next_epoch FROM providers WHERE provider='delorie'").fetchone()
        assert (count, size) == (2, len(raw)) and until > hub.clock()


def test_other_content_keeps_its_own_eligibility(tmp_path):
    hub = _specialist(tmp_path, "delorie")
    for key, data in [("education", b"Try again later.\n"), ("delorie", b"Try again later.\nMore"),
                      ("delorie", b"x"*17), ("delorie", b"short")]:
        index = feed.Index(hub, tmp_path/str(len(data))/key, key, key, opener=responses(RULES, (200, {}, data)))
        assert index.read(acquire=True) == data
