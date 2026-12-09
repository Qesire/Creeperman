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
