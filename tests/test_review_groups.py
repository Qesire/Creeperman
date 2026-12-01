import pytest

from creeperman.cli import main
from creeperman.core import canonical, jsonl, sha
from creeperman.review_groups import group_review_export


def test_review_groups_keep_individual_source_rows_and_unresolved_outcomes(tmp_path):
    sample = {"hostname": "alice.tripod.com", "original_url": "http://alice.tripod.com/site",
              "observed_year": 1999, "provider": "ia", "source_id": "hosting",
              "source_ref": {"sha256": "a" * 64, "bytes": 112},
              "validation_status": "pending_review", "kind": "cdx_lookup_html"}
    rows = [sample, {**sample, "hostname": "bob.tripod.com", "original_url":"http://bob.tripod.com/site"},
            {**sample, "observed_year": 2000}, {**sample, "provider":"arquivo"},
            {**sample, "observed_year": None, "state": "transport_error", "reason": "timeout"},
            {**sample, "kind": "historical_graph"}, {**sample, "source_id": "independent"},
            {**sample, "original_url":"http://www.alice.tripod.com/"}, sample]
    data = b"\n" + b"".join(canonical({**row, "record_locator": f"line:{80+i}"}) for i, row in enumerate(rows))
    source, report = tmp_path / "review.jsonl", tmp_path / "groups.jsonl"
    source.write_bytes(data)
    main(["review-groups", "--input", str(source), "--out", str(report)])
    header, *following = [record for _, record in jsonl(report)]
    assert header == {"type":"report", "schema":"review-groups-v1","export_sha256":sha(source),
                      "physical_lines":10,"review_rows":9,"groups":8}
    groups = {row["group_id"]:row for row in following if row["type"] == "group"}
    pointers = [row for row in following if row["type"] == "members"]
    assert sorted(line for row in pointers for line in row["export_lines"]) == list(range(2, 11))
    for item in pointers:
        group = groups[item["group_id"]]
        assert group["rows"] == len(item["export_lines"])
        if group["rows"] == 2:
            assert item["export_lines"] == [2,10]
        if "timeout" in group["key"]["issues"]:
            assert group["key"]["record_state"] == "transport_error"
            assert "unresolved_year" in group["key"]["issues"]
            assert group["key"]["year"] is None
        if "original_hostname_mismatch" in group["key"]["issues"]:
            assert group["key"]["hostname"] == "www.alice.tripod.com"
    assert source.read_bytes() == data
    with pytest.raises(FileExistsError):
        group_review_export(source,report)


def test_new_report_is_atomic_and_member_lists_bounded(tmp_path):
    source, out = tmp_path / "review.jsonl", tmp_path / "groups.jsonl"
    source.write_text('{"state":"unresolved"}\ninvalid\n')
    with pytest.raises(ValueError, match="line 2"):
        group_review_export(source,out)
    assert not out.exists()
    source.write_bytes(canonical({"state":"unresolved"}) * 514)
    assert group_review_export(source,out)["groups"] == 1
    header, group, a, b = [row for _, row in jsonl(out)]
    assert group["rows"] == header["review_rows"] == 514
    assert a["export_lines"] == list(range(1,513)) and b["export_lines"] == [513,514]


def test_platform_batches_match_longest_domain_and_preserve_exact_evidence(tmp_path):
    def row(hostname, **changes):
        return {"hostname": hostname, "original_url": f"http://{hostname}/home",
                "year": 2000, "kind": "cdx_html", "provider": "ia",
                "source_ref": {"sha256": "a" * 64}, **changes}

    alice = row("alice.tripod.com")
    rows = [alice, row("bob.tripod.com", source_ref={"sha256": "b" * 64}), alice,
            row("tripod.com"), row("a.special.tripod.com"), row("nottripod.com"),
            row("tripod.com.example.org"), row("alice.tripod.com", year=2001),
            row("bob.tripod.com", state="transport_error", year=None, reason="timeout"),
            row("bob.tripod.com", provider="arquivo"),
            row("bob.tripod.com", source_sha256="c" * 64)]
    source, out = tmp_path / "review.jsonl", tmp_path / "platforms.jsonl"
    source.write_bytes(b"".join(map(canonical, rows)))
    main(["review-groups", "--input", str(source), "--out", str(out),
          "--platform-domain", "TRIPOD.COM.", "--platform-domain", "special.tripod.com",
          "--platform-domain", "tripod.com"])
    header, *report = [r for _, r in jsonl(out)]
    assert header["schema"] == "review-groups-v2"
    assert header["export_sha256"] == sha(source)
    assert header["platform_domains"] == ["special.tripod.com", "tripod.com"]
    assert (header["review_rows"], header["groups"], header["platform_groups"]) == (11, 10, 6)
    platforms = {r["platform_id"]: r for r in report if r["type"] == "platform"}
    leaves = {r["group_id"]: r for r in report if r["type"] == "group"}
    visited = {}
    for item in (r for r in report if r["type"] == "members"):
        group = leaves[item["group_id"]]
        for line in item["export_lines"]:
            assert line not in visited
            assert group["key"]["hostname"] == rows[line - 1]["hostname"]
            assert group["key"]["source_sha256"] == rows[line - 1]["source_ref"]["sha256"]
            visited[line] = group.get("platform_id")
    assert sorted(visited) == list(range(1, 12))
    assert visited[1] == visited[2] == visited[3] == visited[4]
    parent = platforms[visited[1]]
    assert parent["key"]["platform_domain"] == "tripod.com"
    assert (parent["rows"], parent["exact_groups"]) == (4, 3)
    assert platforms[visited[5]]["key"]["platform_domain"] == "special.tripod.com"
    assert visited[6] is None and visited[7] is None
    assert len({visited[i] for i in (1, 5, 8, 9, 10, 11)}) == 6
    assert platforms[visited[9]]["key"]["issues"] == ["timeout", "unresolved_year"]
    assert "source_digest_mismatch" in platforms[visited[11]]["key"]["issues"]
    bad = tmp_path / "invalid.groups"
    with pytest.raises(ValueError, match="invalid hostname"):
        group_review_export(source, bad, platform_domains=["https://tripod.com/"])
    assert not bad.exists()
