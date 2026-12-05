import json

import pytest

pytest.importorskip("mwparserfromhell")

from creeperman.source_frontier import Frontier, parsed, spec
from creeperman.sources import records
from creeperman.wiki_references import extract_references, parse


def revision(content):
    return {"batchcomplete": True, "query": {"pages": [{"ns": 0, "title": "Web history", "pageid": 5,
            "revisions": [{"revid": 19022, "timestamp": "2026-12-01T00:00:00Z", "slots": {"main": {
                "contentmodel": "wikitext", "content": content}}}]}]}}


def test_reference_context_and_capture_identity():
    wiki = """
    <ref>{{cite web|url=http://correct.test/|date=1999|url-status=dead}}</ref>
    <ref>{{cite web|url=http://ambig.test/|date=1999}} [http://other.test/ here] {{dead link}}</ref>
    <ref>{{cite web|url=http://marked.test/|date=1998}} {{dead link|date=June 2025}}</ref>
    {{cite web|url=http://live.test/|date=1999|url-status=live}}
    {{cite web|url=http://x.test/|access-date=1998|url-status=dead}}
    {{cite web|url=ftp://wrong.test/|date=1999|url-status=dead}}
    {{cite web|url=http://arch.test/a|archive-url=https://web.archive.org/web/19980203121212/http://arch.test/a|url-status=dead}}
    {{cite web|url=http://arch.test/b|archive-url=https://web.archive.org/web/19980203121212/http://arch.test/c|url-status=dead}}
    {{cite web|url=http://arch.test/d|archive-url=https://web.archive.org/web/19980230121212/http://arch.test/d|url-status=dead}}
    """
    rows = list(extract_references(wiki))
    assert [(r["hostname"], r["citation_year_hint"], r["archive_timestamp_hint"]) for r in rows] == [
        ("correct.test", 1999, None), ("marked.test", 1998, None), ("arch.test", None, "19980203121212")]
    assert all(r["observed_year"] is None for r in rows)


def test_wiki_offline_and_online_export_one_seed_with_both_witnesses(tmp_path):
    task = spec("wikipedia", "search", "web archives")
    data = revision("<ref>{{cite web|url=https://past.test/path|date=2000|url-status=dead}}</ref>")
    raw = json.dumps(data).encode()
    f = Frontier(tmp_path / "w.sqlite")
    try:
        f.init({"schema": "source-frontier-v1", "seeds": [
            {"provider": "wikipedia", "action": "search", "key": task["key"], "family": "refs"}]})
        result = f.run(providers=["wikipedia"], limit=1, interval=4, fetch=lambda _: (200,{},raw))
        assert result["attempted_this_run"] == result["reference_seeds_seen_this_run"] == 1
        with f.db:
            f.import_document_bytes(raw,"wikipedia-revisions","https://en.wikipedia.org/w/api.php","local-revisions")
        out = tmp_path / "out"
        f.export(out)
        row, = [json.loads(x) for x in (out / "historical_reference_seeds.jsonl").read_bytes().splitlines()]
        assert row["revision_url"].endswith("/19022") and len(row["witnesses"]) == 2
        assert row["observed_year"] is None and row["citation_year_hint"] == 2000
        _, item, error = next(records(out / "historical_reference_seeds.jsonl", "observations"))
        assert error is None and item["original_url"] == row["url"] and item["revision_id"] == 19022
        assert f.summary()["source_candidate_states"] == {}
    finally:
        f.close()
    with pytest.raises(ValueError):
        parse({"error": {"code":"maxlag"}}, 1)
    assert parsed(task, {"batchcomplete":True}) == ([], [], False)
    data["continue"] = {"gsroffset":5,"continue":"gsroffset||"}
    assert parsed(task, data)[2]
