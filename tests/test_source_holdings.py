from contextlib import closing
from datetime import datetime, timezone

import pytest

from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from creeperman.source_supply_planner import refill


PAGE = b"""<html><body><h2>Holdings</h2><ul>
<li><a href='https://publisher.example/catalog/meridian'>Meridian Annual Issues 4-8</a>:
Coverdiscs containing offline web content from 1998.</li>
<li><a href='https://publisher.example/catalog/tools'>Skyline Browser Tools</a>:
Coverdiscs with no archived websites from 1998.</li></ul>
<h2>Excluded</h2><ul><li><a href='https://publisher.example/excluded'>Meridian Excluded Series</a>:
Coverdiscs containing offline web content from 1998.</li></ul></body></html>"""


@pytest.mark.parametrize("selection", ["deterministic", "value_ranked"])
def test_witnessed_holdings_refill_follow_exact_item_and_resume_ingest_window(tmp_path, selection):
    path = tmp_path / "sources.sqlite"
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)
    calls = []

    def fetch(url):
        calls.append(url)
        if "/advancedsearch.php?" in url:
            return 200, {}, canonical({"response": {"numFound": 2, "docs": [
                {"identifier": "meridian-annual-4", "title": "Meridian Annual No. 4", "date": "1998",
                 "collection": ["coverdiscs_misc"]},
                {"identifier": "unrelated", "title": "Tutorial mentioning Meridian Annual", "date": "1998"}]}})
        assert url.endswith("/metadata/meridian-annual-4")
        return 200, {}, canonical({"metadata": {"identifier": "meridian-annual-4", "title": "Meridian Annual No. 4",
            "date": "1998", "collection": ["coverdiscs_misc"]},
            "files": [{"name": "original.iso", "source": "original", "format": "ISO Image",
                       "size": "409600", "sha1": "1" * 40}]})

    with closing(Frontier(path)) as frontier:
        for source in ("https://publisher-a.example/source-history", "https://library-b.example/inventory"):
            with frontier.db:
                frontier.import_document_bytes(PAGE, "html", source, "catalog-holdings")
        plan = refill(frontier, ["ia"], now=now, selection=selection)
        assert plan["recipe"] == {"kind": "witnessed-holdings", "goal": "internet-directory",
                                  "year": 1998, "subject": "Meridian Annual"}
        assert frontier.db.execute("SELECT count(*) FROM source_supply_plans").fetchone()[0] == 1
        assert frontier.db.execute("SELECT count(*) FROM source_supply_holdings").fetchone()[0] == 2
        for _ in range(2):
            frontier.run(providers=["ia"], limit=1, interval=0, fetch=fetch, summarize=False)
        assert len(calls) == 2
        assert frontier.db.execute("SELECT count(*) FROM source_supply_results").fetchone()[0] == 1
        with closing(SourceQueue(tmp_path / "hub", path)) as queue:
            assert queue.intake()["enqueued"] == 1
            task, = queue.claim("test-inspector", 1, ["iso9660"], "new-holding", inspection_capable=True)["items"]
            assert task["task"]["source_url"].endswith("/meridian-annual-4/original.iso")
            assert task["task"]["source_semantics"]["historical_year_verified"] is False
    with closing(Frontier(path)) as frontier:
        refresh = refill(frontier, ["ia"], now=now, selection=selection)
        assert refresh["recipe"]["added_week"] == "2026-11-30"
        assert refresh["query"] != plan["query"]
