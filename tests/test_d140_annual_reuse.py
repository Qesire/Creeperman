"""Annual projection reuses decisions only within one fully verified origin."""
from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from creeperman.core import YEARS, canonical
from creeperman.d140 import annual_frame as frame, annual_queue as queue, probe, workplan
from creeperman.d140.common import database, decode, wire
from test_d140_short_packet import collected
from test_d140_year_queue import planned


def example(**changes):
    row = dict(job="a"*64, parser_record_line=1, year=1996, hostname="one.com",
               query_url="https://one.com/news", observed_url="https://one.com/news",
               query_assumption=None, record_type="capture_origin", evidence_status="query_hypothesis")
    return {**row, **changes}


@pytest.mark.parametrize("predicate", [frame.exact_reference, queue.eligible])
def test_line_reuse_rechecks_all_nonconstant_inputs_and_year_boundaries(predicate):
    calls = []
    def check(row):
        calls.append(row)
        return predicate(row)
    same = frame.per_line(check)
    assert all(same(example(year=y)) for y in YEARS)
    assert len(calls) == 1
    cases = [dict(year=y) for y in (1995, 2002, 2014, 1999., True, None)]
    cases += [dict(job="b"*64), dict(parser_record_line=2), dict(parser_record_line=False),
              dict(record_type="text"), dict(evidence_status="direct"), dict(hostname="two.com"),
              dict(query_url="ftp://one.com/"), dict(query_url="https://two.com/"),
              dict(observed_url="https://two.com/news"), dict(observed_url="https://one.com/ bad"),
              dict(query_assumption="ocr_exact_host_lookup:literal_name"),
              dict(observed_url=None, query_assumption="ocr_exact_host_lookup:literal_name"),
              dict(observed_url=None, query_assumption="unbound"), dict(observed_url=[])]
    for changes in cases:
        row = example(**changes)
        def outcome(test):
            try:
                return test(row)
            except ValueError:
                return "rejected"
        before = len(calls)
        assert outcome(same) == outcome(predicate)
        assert len(calls) == before + 1
        assert same(example(year=2001))


def test_years_share_no_membership_or_locator_hash():
    rows = [example(year=y) for y in YEARS]
    # An explicit and a lookup-only reference may point at one target.
    rows.append(example(year=1998, observed_url=None, query_assumption="ocr_exact_host_lookup:literal_name"))
    from creeperman.core import bit
    _, _, refs, stats = frame.reconcile(rows, {"a"*64:"b"*64}, {"one.com":bit(1996)}, {"one.com":bit(2001)})
    assert stats == dict(hypotheses=6, in_baseline=1, already_reviewed=1)
    assert [r["year"] for r in refs] == [1997, 1998, 1999, 2000]
    for ref in refs:
        expected = [r for r in rows if r["year"] == ref["year"]]
        assert [o["origin_sha256"] for o in ref["origins"]] == [
            hashlib.sha256(canonical(r)).hexdigest() for r in expected]
        assert [o["literal_web"] for o in ref["origins"]] == [frame.exact_reference(r) for r in expected]


def receipts(inbox):
    with database(inbox.path) as db:
        return [queue._receipt(r[0]) for r in db.execute("SELECT receipt FROM incoming")]


def test_projection_matches_independent_full_file_scan(tmp_path):
    _, inbox, _ = collected(tmp_path)
    root = inbox.root
    authority = decode((root/"authority/frozen.json").read_bytes())["authority"]
    selected = receipts(inbox)
    consumer, kind, items = frame.select_receipts(root, selected)
    full_versions, full = {}, []
    checked = frame.scan(root, consumer, kind, items, authority, full_versions)
    workplan.project_candidates(checked, root/"authority/model.json", kind, lambda r, _: full.append(r))
    versions, events = queue.projection(root, selected, authority)
    assert versions == full_versions and events == full and events
    assert {r["year"] for r in events} == set(YEARS)


def test_corruption_never_leaks_points_or_proofs_including_after_a_cache_hit(tmp_path):
    cfg, inbox, q, prepared = planned(tmp_path)
    target = q.ready(1)[0]
    origin = q.current(target)
    q.prove_before_spend(target, origin)
    q.prove_before_spend(target, origin)
    selected = receipts(inbox)
    parser, review = (prepared.with_name(name+".jsonl") for name in ("parser", "review"))
    raw = parser.read_bytes()
    assert raw.endswith(b"\n") and review.read_bytes().endswith(b"\n")
    lines = raw.splitlines(keepends=True)
    row = decode(lines[-1])
    row["record_line"] = 0
    reordered = b"".join(lines[:-1])+wire(row)+b"\n"
    assert len(reordered) == len(raw)
    signed = decode(prepared.read_bytes())
    altered = dict(signed, full_sha256="f"*64)
    for path, changed in [(parser, reordered), (parser, raw[:-1]+b" "),
                          (review, review.read_bytes()[:-1]+b" "), (prepared, wire(altered)+b"\n")]:
        previous = path.read_bytes()
        path.write_bytes(changed)
        try:
            points = []
            with pytest.raises(ValueError):
                queue.projection(inbox.root, selected, q.authority, points=points)
            assert points == []
            with pytest.raises(ValueError):
                q.prove_before_spend(target, origin)
            with pytest.raises(ValueError):
                queue.verified_origin(inbox.root, q.authority, target, origin)
        finally:
            path.write_bytes(previous)
        q.prove_before_spend(target, origin)
    # Same-length, parseable damage is caught after the last line. It
    # must not allocate any target or cross the commit boundary.
    held = queue.Queue(inbox.root, tmp_path/"held.sqlite")
    parser.write_bytes(raw[:-1]+b" ")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as frozen:
        result = held.project(frozen)
    assert result["created"] == 0 and result["blocked"] == 1
    with database(held.path) as db:
        for table in ("targets", "origins", "issue_points", "resolutions"):
            assert not db.execute(f"SELECT 1 FROM {table}").fetchone()
        assert db.execute("SELECT count(*) FROM held").fetchone()[0] == 1
