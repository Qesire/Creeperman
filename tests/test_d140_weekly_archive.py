"""Observed issue links, alternative editions and undated targets in LWN."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json

import pytest

pytest.importorskip("zstandard")

from creeperman import source_execution
from creeperman.d140 import directory_feed as feed, native, weekly_archive as weekly
from creeperman.d140.common import MIB, database
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from d140_support import responses


HEADER = b"""<TITLE> LWN.net Archives</TITLE>
<h1>Welcome to the LWN.net Archives!</h1>
<th align="left">Standard Format</th><th align="left">One Big Page</th>"""
EARLY = b'<a href="/1998/0806/">Thursday, August 06, 1998</a>'
LATE = b'<a href="/2001/1220/bigpage.php3">Thursday, December 20, 2001</a>'


def test_only_single_observed_full_edition_per_week():
    data = (HEADER + EARLY + EARLY.replace(b'0806/', b'0806/bigpage.php3') +
            LATE.replace(b'bigpage.php3', b'') + LATE + LATE)
    early, late = feed.candidates("lwn", data)
    assert early["years"] == [1998] and early["url"] == "https://lwn.net/1998/0806/"
    assert late["years"] == [2001] and late["url"] == "https://lwn.net/2001/1220/bigpage.php3"
    assert early["index_sha256"] == late["index_sha256"] == hashlib.sha256(data).hexdigest()
    assert weekly.years("https://lwn.net/2001/0704/bigpage.php3", "Wednesday, July 4, 2001") == (2001,)
    assert weekly.years("https://lwn.net/2000/0817/bigpage.php3", "Thursday, August 17,\n    2000") == (2000,)
    assert weekly.years("https://lwn.net/1998/0903/bigpage.php3", "Thursday, September 3, 1998") == (1998,)


@pytest.mark.parametrize("old,new", [
    (b"Thursday", b"Saturday"), (b"December", b"November"), (b"20,", b"21,"),
    (b"/2001/", b"/2002/"), (b"1220", b"0230"), (b"php3", b"php3?edit=1"),
    (b"bigpage", b"frontpage"), (b"/2001/", b"https://foreign.example.org/2001/"),
])
def test_reject_mismatched_issue(old, new):
    assert not feed.candidates("lwn", HEADER + LATE.replace(old, new))


def test_wrong_archive():
    for marker in (b"LWN.net Archives", b"Welcome", b"One Big Page"):
        with pytest.raises(ValueError, match="wrong LWN archive"):
            feed.candidates("lwn", HEADER.replace(marker, b"bad") + LATE)


def test_weekly_index_to_registered_legacy_html(tmp_path):
    hub = Frontier(tmp_path/"hub", data_kind="recorded", consumer_id="pc",
                   workers={"d": ["discovery"], "a": ["html"]},
                   providers={"weekly": dict(hosts=["lwn.net"], interval_s=0, window_seconds=3600,
                                             requests=None, bytes=None, adaptive=dict(initial_s=5))},
                   discovery=dict(node="d", low=2, high=6, providers={"weekly": dict(requests_max=2, bytes_max=3*MIB)}),
                   publisher=dict(reserve_bytes=0, claimants=["a"], parallel=["weekly"]))
    box = Outbox(tmp_path/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
    worker = Worker(box, hub, capabilities=["html"])
    try:
        assert worker.tick()["state"] == "waiting"
    finally:
        worker.close()
    owner = feed.Feed(hub, tmp_path/"indexes", providers={"lwn": "weekly"}, acquire=True,
                      opener=responses((404, {}, b""), (200, {}, HEADER+EARLY+LATE)))
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["created"]["lwn"] == 2
    with database(hub.path) as db:
        tasks = [json.loads(row[0]) for row in db.execute("SELECT description FROM tasks WHERE state='READY'")]
    assert len(tasks) == 2
    raw = b'<title>LWN.net weekly edition</title><a href="http://www.example.org/">Caf\xe9</a>'
    for task in tasks:
        assert task["options"]["charset"] == "iso-8859-1" and task["contract"] == "directory-lwn-v1"
        ref = dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        _, output = source_execution.parse_bytes(native.execution_task(task, ref, task["source_url"]), raw)
        rows = [r["record"] for r in map(json.loads, output.splitlines()) if r["record_type"] == "observation"]
        assert any(row["kind"] == "html_reference" for row in rows)
        assert all(row["observed_year"] is None and not row["year_evidence_for_target"] for row in rows)
