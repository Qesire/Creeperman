"""Native IA cursor, publication-only exploration and exact retained replay."""
from contextlib import closing
from urllib.parse import parse_qs, urlsplit

import pytest

from creeperman import source_bulk_inventory as bulk
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, SCHEMA, digest, endpoint, spec, continuation
from creeperman.source_queue import SourceQueue

KEY = "ia-bulk-v1:fixture-collection:1998:texts"


def page(items, total, cursor=None):
    return {"items": items, "count": len(items), "total": total,
            **({"cursor": cursor} if cursor is not None else {})}


def test_native_scope_count_sort_and_cursor():
    task = spec("ia", "search", KEY)
    url = urlsplit(endpoint(task))
    params = parse_qs(url.query)
    assert url.path == "/services/search/v1/scrape"
    assert params["count"] == ["1000"]
    assert params["sorts"] == ["identifier asc"]
    assert "fixture-collection" in params["q"][0]
    assert "internet directory" not in params["q"][0]
    data = page([{"identifier": "x"}], 2, "native-token")
    second = continuation(task, data, False)
    assert second["page"] == 2 and second["cursor"] == "native-token"
    assert parse_qs(urlsplit(endpoint(second)).query)["cursor"] == ["native-token"]
    with pytest.raises(ValueError, match="failed to advance"):
        continuation(second, data, True)
    with pytest.raises(ValueError, match="remaining total"):
        continuation(second, page([{"identifier": "x"}], 2), False)
    assert continuation(second, page([{"identifier": "x"}], 1), False) is None
    with pytest.raises(ValueError):
        spec("ia", "search", KEY, 2)
    with pytest.raises(ValueError):
        spec("ia", "search", "ia-bulk-v1:fixture-collection:2026:texts")


def test_zero_signal_pages_continue_and_medical_pdf_is_claimable(tmp_path):
    source = tmp_path / "sources.sqlite"
    calls = []
    def fetch(url):
        calls.append(url)
        params = parse_qs(urlsplit(url).query)
        if urlsplit(url).path == "/services/search/v1/scrape":
            cursor = params.get("cursor", [None])[0]
            if cursor is None:
                return 200, {}, canonical(page([{"identifier": "a", "title": "Ordinary text"}], 3, "c1"))
            if cursor == "c1":
                return 200, {}, canonical(page([{"identifier": "b", "title": "Ordinary text"}], 2, "c2"))
            assert cursor == "c2"
            return 200, {}, canonical(page([{"identifier": "c", "title": "National Medical Institutions Directory",
                "date": "1998", "collection": ["fixture-collection"], "mediatype": "texts"}], 1))
        assert url.endswith("/metadata/c")
        return 200, {}, canonical({"metadata": {"identifier": "c", "title": "National Medical Institutions Directory",
            "date": "1998", "collection": ["fixture-collection"], "mediatype": "texts"},
            "files": [{"name": "directory.pdf", "source": "original", "format": "Text PDF",
                "size": "400000", "sha1": "1" * 40}]})
    with closing(Frontier(source)) as frontier:
        frontier.init({"schema": SCHEMA, "seeds": [{"provider": "ia", "key": KEY,
            "family": "fixture-bulk", "one_shot": True}]})
        result = frontier.run(providers=["ia"], limit=3, interval=0, fetch=fetch,
                              detail_providers=[], summarize=False)
        assert result["parsed_this_run"] == 3
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE action='search' AND state='parsed'").fetchone()[0] == 3
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE action='detail' AND state='queued'").fetchone()[0] == 1
        frontier.run(providers=["ia"], limit=1, interval=0, fetch=fetch, summarize=False)
        assert len(calls) == 4
        root = digest(spec("ia", "search", KEY))
        report = bulk.audit(frontier, [root])
        assert report["network_requests"] == 0 and report["results"][0]["observations"] == 1
        with closing(SourceQueue(tmp_path / "hub", source)) as queue:
            assert queue.intake()["enqueued"] == 1
            item, = queue.claim("worker", 1, ["pdf"], "pilot", inspection_capable=True)["items"]
            assert item["admission"]["action"] == "inspect"
            assert item["admission"]["target_years"] == []
            assert item["task"]["source_semantics"]["historical_year_verified"] is False


def test_bad_cursor_restarts_bounded_inventory_at_first_offset_page(tmp_path, monkeypatch):
    monkeypatch.setattr(bulk, "COUNT", 2)
    calls = []

    def fetch(url):
        parsed = urlsplit(url)
        params = parse_qs(parsed.query)
        calls.append((parsed.path, params))
        if parsed.path.endswith("/scrape"):
            if params.get("cursor"):
                return 400, {}, canonical({"error": "Bad cursor"})
            return 200, {}, canonical(page([{"identifier": "a"}, {"identifier": "c"}], 3, "expired"))
        assert params["sort[]"] == ["identifier asc"]
        number = int(params["page"][0])
        items = [{"identifier": value} for value in (["a", "b"] if number == 1 else ["c"])]
        return 200, {}, canonical({"response": {"start": (number - 1) * 2, "numFound": 3, "docs": items}})

    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        frontier.init({"schema": SCHEMA, "seeds": [{"provider": "ia", "key": KEY, "family": "bulk"}]})
        result = frontier.run(providers=["ia"], limit=4, interval=0, fetch=fetch,
                              detail_providers=[], summarize=False)
        assert result["parsed_this_run"] == 3
        assert [params["page"][0] for path, params in calls if path.endswith("advancedsearch.php")] == ["1", "2"]
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE action='detail'").fetchone()[0] == 3


def test_publication_role_and_bound_pdf_representation():
    catalog = {"kind": "collection_record", "provider": "ia", "identity": "medical",
               "url": "https://archive.org/details/medical", "catalog_record_complete": True,
               "title": "Medical Institutions Directory", "metadata_date": "1998"}
    record = {"kind": "file_descriptor", "provider": "ia", "record_id": "medical",
              "identity": "medical/scan.pdf", "url": "https://archive.org/download/medical/scan.pdf",
              "file_name": "scan.pdf", "format": "Text PDF", "file_role": "derivative"}
    assert bulk.contemporary_directory(catalog)
    assert bulk.exploratory_carrier({**record, "original_file_bound": True}, catalog)
    assert not bulk.exploratory_carrier(record, catalog)
    assert not bulk.exploratory_carrier({**record, "file_role": "original"}, {**catalog, "metadata_date": "2012"})
    assert not bulk.exploratory_carrier({**record, "file_role": "original"}, {**catalog, "identity": "another"})


def test_native_probe_has_exact_undated_mask_without_assigning_year():
    import io
    import sqlite3
    from creeperman.core import YEARS
    from creeperman.source_native_trial import inspect
    from creeperman.year_masks import MembershipScreen

    class Baseline:
        years = YEARS
        def contains(self, year, hostname):
            return hostname == "www.covered.org"

    with closing(sqlite3.connect(":memory:")) as accepted:
        accepted.execute("CREATE TABLE discovery_seen(hostname TEXT, year INTEGER)")
        screen = MembershipScreen(Baseline(), accepted, max_keys=2)
        try:
            raw = b"www.covered.org http://new.com/contact\n"
            result = inspect(io.BytesIO(raw), {"format": "text", "source_url": "https://catalog.example.org/scan.txt"},
                             membership=screen)
        finally:
            screen.close()
    probe = result["content_probe"]
    assert probe["unique_host_lower_bound"] == 2
    assert probe["membership"]["undated_unique_hosts"] == 2
    assert probe["membership"]["undated_fully_covered_hosts"] == 1
    assert probe["membership"]["undated_possible_host_years"] == 6
    assert probe["membership"]["unique_host_years"] == 0
    assert probe["qualified_new_eed"] is None


def test_bound_directory_imprint_is_acquisition_evidence_only():
    from creeperman.source_native_trial import _edition
    text = "National Medical Institutions Directory, 1998 edition"
    assert _edition(text, "page:1") is None
    witness = _edition(text, "page:1", carrier_year=1998)
    assert witness["year"] == 1998 and witness["kind"] == "explicit_directory_edition"
    assert _edition(text, "page:1", carrier_year=1999) is None
