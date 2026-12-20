"""Four private query comparisons must be reproducible, read-only and non-adopting."""
from pathlib import Path

import pytest
from d140_periodical_support import inputs
from test_d140_periodical import KIND, OPTIONS, legacy

from creeperman.core import sha
from creeperman.d140 import periodical, query_replay
from creeperman.d140.cli import main
from creeperman.d140.common import database, decode, fingerprint, save, wire


def prepare(root, *, first=None):
    code = periodical.generator()
    key = "c"*64
    query = code.CONSTRAINT + "collection:fixture-news"
    frozen = legacy(root, parent=(key, "ordinary", first or code.url(query, 1)))
    source = inputs(root)
    producer = periodical.Producer(root / "periodical", root / "feeds", kind=KIND, clock=lambda: 10000,
                                  options=OPTIONS, history=frozen, **source)
    proof = {"query_sha256": key, "query_attempt": "fixture", "query_url": code.url(query, 1)}
    with database(producer.path, write=True) as db:
        db.execute("UPDATE searches SET receipt=?,cost=? WHERE id=1",
                   (wire(proof), wire({"attempt_id": "fixture"})))
    part = [40, 36, 16, 240000, 10000]
    test = root / "feedback"
    save(test, {"kind": "periodical", "query_sha256": key, "query_attempt": "fixture",
                "query_receipt": fingerprint(proof), "cohort": [[x*2 for x in part], part, part]})
    receipt = Path(str(test)+".receipt.json")
    save(receipt, {"schema": "d140.selection.v1", "data_kind": KIND, "feedback": "5"*64,
                   "sha256": sha(test), "bytes": test.stat().st_size})
    save(root / "stock", {"fixture-news": 1})
    save(root / "config", {"role": "discovery", "state": ".", "data_kind": KIND,
                           "periodical": {"seed": "seed.json"}})
    return producer, {"measured": test, "receipt_sha256": sha(receipt)}


def proposal(root, *, series="more-news", reviewer="qa", predicate=None):
    evidence = root / "delivery"
    query = predicate or f'year:1999 AND collection:"{series}"'
    evidence.write_text(query + "\nFixture selection for local comparison\n", encoding="utf-8")
    trace = root / "trace"
    save(trace, {"schema": "d140.query-trace.v1", "data_kind": KIND, "asset_sha256": sha(evidence),
                 "author": "research", "reviewer": reviewer, "queries": [
                     {"origin": "agent_script", "line": 1, "basis_line": 2, "series": series, "year": 1999}]})
    return {"trace": trace, "trace_sha256": sha(trace), "asset": evidence}


def compare(root, **kwargs):
    path = root / "comparison"
    query_replay.compare(root / "periodical", KIND, root / "seed.json", root / "stock",
                         path, at=10000, **kwargs)
    return decode(path.read_bytes())


def test_four_arms_share_a_frozen_history_and_never_dispatch_or_adopt(tmp_path):
    producer, measured = prepare(tmp_path)
    trace = proposal(tmp_path)
    prior = sha(producer.path)
    result = compare(tmp_path, **trace, **measured)
    assert result == compare(tmp_path, **trace, **measured)
    arms = result["decisions"]
    assert result["requests"] == 0 and result["winner"] is None and result["net_eed"] is None
    assert arms["d112"]["topic"].startswith("returns106-") and not arms["d112"]["agent_trace"]
    assert arms["agent"]["agent_trace"]["origin"] == "agent_script"
    assert arms["agent"]["topic"].startswith("returns106-agent-")
    assert arms["measured"] == arms["hybrid"]
    assert arms["hybrid"]["page"] == 2 and arms["hybrid"]["topic"].startswith("gain112-")
    assert prior == sha(producer.path) and not list(producer.directory.iterdir())
    with database(producer.path) as db:
        assert not db.execute("SELECT 1 FROM decisions").fetchone()
        choice = producer.program.choose69(db, producer.seed, {}, {}, [], {"fixture-news": 1})
    assert choice == (arms["d112"]["topic"], arms["d112"]["query"])
    assert main(["--config", str(tmp_path / "config"), "compare-discovery", str(tmp_path / "cli"),
                 "--at", "10000", "--stock", str(tmp_path / "stock")]) == 0
    baseline = decode((tmp_path / "cli").read_bytes())["decisions"]
    assert baseline["d112"] == arms["d112"]
    assert all(baseline[k]["state"] == "unavailable" for k in ("agent", "measured", "hybrid"))


def test_tried_query_or_pending_shelf_never_yields_a_second_probe(tmp_path):
    code = periodical.generator()
    query = code.url(code.CONSTRAINT + 'year:1999 AND collection:"more-news"', 1)
    producer, _ = prepare(tmp_path, first=query)
    result = compare(tmp_path, **proposal(tmp_path))
    assert result["decisions"]["agent"] == result["decisions"]["d112"]
    with database(producer.path, write=True) as db:
        db.execute("UPDATE searches SET state='staged',total=1 WHERE id=2")
    with pytest.raises(ValueError, match="staged"):
        compare(tmp_path)


@pytest.mark.parametrize("issue", ["wrong_trace", "same_reviewer", "changed_asset", "unrelated", "restricted"])
def test_untrusted_or_unwitnessed_selection_cannot_become_a_rule(tmp_path, issue):
    prepare(tmp_path)
    trace = proposal(tmp_path, reviewer="Research" if issue == "same_reviewer" else "qa",
                     series="inlibrary" if issue == "restricted" else "more-news",
                     predicate='NOT year:1999 AND collection:"more-news"' if issue == "unrelated" else None)
    if issue == "wrong_trace":
        trace["trace_sha256"] = "0"*64
    if issue == "changed_asset":
        trace["asset"].write_text("changed")
    with pytest.raises(ValueError):
        compare(tmp_path, **trace)
    assert not (tmp_path / "comparison").exists()
