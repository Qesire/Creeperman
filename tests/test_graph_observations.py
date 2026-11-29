"""Graph identities and source-year semantics survive observation transport."""
from creeperman.core import canonical
from creeperman.extract import extract
from creeperman.sources import records


def test_jisc_graph_endpoints_survive_observation_roundtrip(tmp_path):
    graph = tmp_path / "graph.tsv"
    graph.write_text(
        "1996|WWW.Example.org|Example.org\t2\n"
        "2001|example.org|WWW.Example.org\t7\n",
        encoding="utf-8",
    )
    extracted = list(extract(graph, "jisc"))
    assert all(error is None for _, error in extracted)
    rows = [row for row, _ in extracted]
    observations = tmp_path / "observations.jsonl"
    observations.write_bytes(b"".join(canonical(row) for row in rows))
    loaded = list(records(observations, "observations"))
    assert all(error is None for _, _, error in loaded)
    restored = [row for _, row, _ in loaded]

    assert restored == rows
    assert [row["hostname"] for row in restored] == [
        "www.example.org", "example.org", "example.org", "www.example.org"
    ]
    for pair, year, source, target, count, locator in (
        (restored[:2], 1996, "www.example.org", "example.org", 2, "line:1"),
        (restored[2:], 2001, "example.org", "www.example.org", 7, "line:2"),
    ):
        for row, role in zip(pair, ("source", "target"), strict=True):
            assert row["kind"] == f"jisc_{role}_hint"
            assert row["graph_role"] == role
            assert row["source_hostname"] == source
            assert row["target_hostname"] == target
            assert row["graph_crawl_year"] == row["observed_year"] == year
            assert row["date_semantics"] == "source_capture_year"
            assert row["link_count"] == count
            assert row["link_count_unit"] == "linking_urls"
            assert row["locator"] == locator
            assert row["original_url"] is None
            assert "capture_timestamp" not in row
            assert "capture_status" not in row
            assert "validation_status" not in row
            assert "evidence_type" not in row


def test_invalid_graph_endpoint_does_not_emit_half_a_relationship(tmp_path):
    graph = tmp_path / "invalid.tsv"
    graph.write_text("1999|source.example.org|not-a-host\t2\n", encoding="utf-8")
    rows = list(extract(graph, "jisc"))
    assert len(rows) == 1
    assert rows[0][0] is None
    assert rows[0][1] == "JISC line 1: invalid hostname"


def test_ordinary_page_link_is_not_promoted_to_graph_evidence(tmp_path):
    source = tmp_path / "pages.jsonl"
    source.write_bytes(canonical({
        "source_original_url": "http://source.example.org/", "observed_year": 1999,
        "html": '<a href="http://WWW.Example.org/">Example</a>',
        "date_semantics": "declared_source_year",
    }))
    extracted = list(extract(source, "pages-jsonl"))
    assert all(error is None for _, error in extracted)
    observations = tmp_path / "observations.jsonl"
    observations.write_bytes(b"".join(canonical(row) for row, _ in extracted))
    loaded = list(records(observations, "observations"))
    assert all(error is None for _, _, error in loaded)
    link = next(row for _, row, _ in loaded if row["kind"] == "html_reference")
    assert link["hostname"] == "www.example.org"
    assert link["source_observed_year"] == 1999
    assert link["year_evidence_for_target"] is False
    assert link["reference_role"] == "navigation"
    assert not {"graph_role", "graph_crawl_year", "link_count", "link_count_unit",
                "validation_status", "evidence_type"}.intersection(link)
