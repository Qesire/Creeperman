from contextlib import closing
import json

from creeperman import annual, source_research_assets, source_strategy, source_watch
from creeperman.core import audit_binding, canonical, sha
from creeperman.source_frontier import Frontier, SCHEMA, digest, spec
from test_parquet_difference import make_authority


def test_retained_strategy_separates_evidence_from_exact_follow_up(tmp_path):
    baseline, audit, model = make_authority(tmp_path)
    authority, _ = audit_binding(audit, model)
    ledger = tmp_path / "reviewed.jsonl"
    ledger.write_bytes(canonical({"authority": authority["id"], "hostname": "reviewed.example.com",
                                  "year": 1997, "validation_status": "verified_web_year"}))
    path = tmp_path / "input.cdxj"
    tuples = [
        ("example.com", 1996, "200", "text/html"),
        ("example.com", 1997, "200", "text/html"),
        ("a.example.com", 1997, "404", "text/html"),
        ("a.example.com", 1997, "200", "text/html"),
        ("a.example.com", 1997, "200", "text/html"),
        ("reviewed.example.com", 1997, "200", "text/html"),
        ("ww.example.com", 1997, "200", None),
        ("www.example.com", 1997, "302", "text/html"),
        ("errors.example.com", 1997, "404", None),
        ("sub.another.org", 1997, "200", "text/html"),
        ("end-example.com", 1997, "200", "text/html"),
    ]
    with path.open("wb") as stream:
        for name, y, status, mime in tuples:
            capture = {"url": "http://" + name + "/", "status": status, "mime": mime}
            stream.write(f"- {y}0101000000 ".encode() + canonical(capture))
        stream.write(b"invalid capture\n")
    out = tmp_path / "outputs"
    r = source_strategy.run(path, "cdxj", roots=["example.com", "another.org"], years=[1996, 1997],
        source_url="https://web.archive.org/cdx/search/cdx", baseline=baseline, reviewed=ledger,
        audit=audit, model=model, out=out)
    assert r["qualified_new_eed"] is None
    assert r["network_requests"] == 0
    assert r["provider_inventory_complete"] is None
    assert r["malformed_rows"] == 1
    rows = {(c["platform"], c["year"]): c for c in r["cohorts"]}
    assert rows["example.com", 1996]["baseline_hits"] == 1
    assert rows["example.com", 1997]["already_reviewed"] == 1
    assert rows["example.com", 1997]["capture_classes"] == {
        "page_capture": 2, "missing_response_fields": 1, "redirect": 1, "other": 1}
    assert rows["another.org", 1996]["exact_hosts"] == 0
    rr = [json.loads(x) for x in (out / "review-input.jsonl").read_bytes().splitlines()]
    assert [x["locator"] for x in rr if x["hostname"] == "a.example.com"] == ["line:4"]
    frame = annual.read_frame(out / "annual-frame.jsonl")
    assert [(x["hostname"], x["year"]) for x in frame] == [("ww.example.com", 1997), ("www.example.com", 1997)]
    assert all(x["membership_scope"] == "target_year" for x in frame)

    old = tmp_path / "prior-decisions.jsonl"
    old.write_bytes(canonical({"authority": authority["id"], "hostname": "a.example.com", "year": 1997,
                               "validation_status": "needs_additional_evidence"}))
    second = tmp_path / "with-prior"
    rerun = source_strategy.run(path, "cdxj", roots=["example.com", "another.org"], years=[1996, 1997],
        source_url="https://web.archive.org/cdx/search/cdx", baseline=baseline, reviewed=ledger,
        audit=audit, model=model, out=second, prior_decisions=old, prior_decisions_index_sha256=sha(path))
    assert rerun["previously_deferred_page_captures"] == 1
    assert rerun["review_input_rows"] == r["review_input_rows"] - 1
    assert rerun["annual_frame_keys"] == r["annual_frame_keys"]


def test_catalog_search_for_documented_gap_runs_once_on_normal_watch(tmp_path, monkeypatch, capsys):
    query = 'title:"Open Directory Project" AND description:1999'
    operation = {"kind": "catalog_search", "operator": "edition-gap", "scope": "1999 original",
        "status": "open", "provider": "ia", "key": query, "year": 1999,
        "evidence": [{"locator": "missing 1999 publisher edition"}]}
    assets = {"schema": source_research_assets.SCHEMA, "assets": [
        {"id": "fixture-archive", "family": "archive", "status": "active_inventory",
         "citations": ["https://archive.org/"], "operations": [operation]}]}
    (tmp_path / "assets.json").write_bytes(canonical(assets))
    seeds = tmp_path / "seeds.json"
    seeds.write_bytes(canonical({"schema": SCHEMA, "seeds": [], "research_assets": "assets.json"}))
    urls = []
    def fetch(url):
        urls.append(url)
        return 200, {}, b'{"response":{"numFound":0,"docs":[]}}'
    monkeypatch.setattr(source_watch, "http_fetcher", lambda agent: fetch)
    db = tmp_path / "source.sqlite"
    args = ["--db", str(db), "--seeds", str(seeds), "--providers", "ia", "--allow-public-catalog",
            "--user-agent", "fixture", "--refresh-hours", "1"]
    source_watch.main(args)
    assert json.loads(capsys.readouterr().out)["parsed_responses"] == 1
    with closing(Frontier(db)) as f, f.db:
        task = digest(spec("ia", "search", query))
        f.db.execute("UPDATE attempts SET ended='2020-01-01T00:00:00+00:00' WHERE task_id=?", (task,))
    source_watch.main(args)
    assert len(urls) == 1
