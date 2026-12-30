"""Pinned discovery citations are hypotheses, even outside two verified sets."""
from contextlib import closing
import gzip
import hashlib
import json
import sqlite3

import pytest

from creeperman import core
from creeperman.baseline_index import CacheMiss
from creeperman.d140 import probe, proposal_overlap as overlap
from creeperman.d140.common import decode, fingerprint


def entry(host="site.example.com", year=1998, *, line=1, recipe="test-v1"):
    ref = "http://" + host + "/page"
    selector = dict(locator="document", position=[line, 0], hostname=host, reference=ref)
    witness = dict(edition=f"{year}-03-20", date_basis="headline", entry_location=f"a {line}:0",
                   recipe=recipe, source_url="https://library.example.org/week.html", input_sha256="a"*64,
                   original_url=ref, hostname=host)
    return dict(year=year, selector=selector, witness=witness)


def review(tmp_path, data, name="review.json.gz"):
    path = tmp_path / name
    path.write_bytes(gzip.compress(core.canonical(data)))
    return path, fingerprint(data)


def test_identical_replay_counted_once_and_no_inferred_membership(tmp_path, capsys):
    sample = {"first": [entry(), entry(line=2)]}
    old, pin = review(tmp_path, sample)
    new, _ = review(tmp_path, dict(sample, other=[entry(recipe="other"), entry(year=2000, line=9, recipe="other")]),
                    "continued.gz")
    overlap.main(["--review", str(old), pin, "--review", str(new), core.sha(new)])
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "unapproved_proposals" and result["net_eed"] is None
    assert result["baseline_checked"] is False and result["a_snapshot"] is None
    assert result["attempts"] == 2 and result["proposals"] == 4
    assert result["total"]["distinct_pairs"] == 2
    assert result["by_recipe"]["test-v1"]["distinct_pairs"] == 1
    assert result["by_recipe"]["other"]["distinct_pairs"] == 2
    assert result["by_year"]["1998"]["distinct_pairs"] == result["by_year"]["2000"]["distinct_pairs"] == 1
    for key in ("in_b", "in_a", "outside_b", "outside_both", "outside_both_eed_ceiling"):
        assert result["total"][key] is None
    assert "site.example.com" not in json.dumps(result)
    conflict = review(tmp_path, {"first": [entry(year=1999)]}, "other.gz")
    with pytest.raises(ValueError, match="conflicting"):
        overlap.report([(old, pin), conflict])


@pytest.mark.parametrize("edit", [
    lambda r: r.update(year=True), lambda r: r.update(year=2002), lambda r: r.update(approved=True),
    lambda r: r["selector"].update(hostname="example.com"),
    lambda r: r["selector"].update(reference="http://example.com/page"),
    lambda r: r["selector"].update(position=[0, 1]), lambda r: r["selector"].update(position=[1, True]),
    lambda r: r["witness"].update(edition="2000-03-20"), lambda r: r["witness"].update(edition="1998-02-29"),
    lambda r: r["witness"].update(original_url="http://site.example.com/other"),
    lambda r: r["witness"].update(input_sha256="invalid"), lambda r: r["witness"].update(date_basis=" "),
])
def test_reject_inconsistent_entry_even_with_valid_pin(tmp_path, edit):
    row = entry()
    edit(row)
    with pytest.raises(ValueError):
        overlap.report([review(tmp_path, {"attempt": [row]})])


@pytest.mark.parametrize("kind", ["text_url", "literal_www"])
def test_original_visible_reference_preserves_its_position_and_spelling(kind):
    row = entry("www.example.org", recipe="publisher-dated-links-v1")
    raw = "www.example.org/inner" if kind == "literal_www" else "https://www.example.org/inner"
    row["witness"].update(reference_kind=kind, original_url=raw)
    row["selector"].update(reference=raw, position=["visible_character", 0])
    assert overlap._entry(row)[1:] == (("visible_character", 0), (1998, "www.example.org"))
    assert row["selector"]["reference"] == raw
    row["selector"]["position"] = [1, 0]
    with pytest.raises(ValueError):
        overlap._entry(row)
    row["selector"].update(position=["visible_character", 1], hostname="example.org")
    row["witness"].update(hostname="example.org")
    with pytest.raises(ValueError):
        overlap._entry(row)


def test_corrupt_unbounded_mixed_and_duplicate_inputs(tmp_path):
    path, pin = review(tmp_path, {"one": [entry()]})
    with pytest.raises(ValueError, match="digest"):
        overlap.report([(path, "0"*64)])
    with pytest.raises(ValueError, match="max-bytes"):
        overlap.report([(path, pin)], max_bytes=100)
    with pytest.raises(ValueError, match="ambiguous"):
        overlap.report([review(tmp_path, {"one": [entry(), entry()]})])
    with pytest.raises(ValueError, match="mixed"):
        overlap.report([review(tmp_path, {"one": [entry(), entry(recipe="other", line=2)]})])
    path.write_bytes(gzip.compress(b'{"one":[],"one":[]}'))
    with pytest.raises(ValueError, match="duplicate"):
        overlap.report([(path, core.sha(path))])


def baseline(root):
    # Tiny, deliberately artificial test authority, separate from the repository model.
    model, audit, cfg = (root / name for name in ("model.json", "audit.json", "probe.json"))
    core.write_json(model, dict(tld=["com"], lang=["eng"], perc_of_tld=["63.21"]))
    rows = []
    for year in core.YEARS:
        path = root / f"{year}.txt"
        path.write_bytes(b"example.com\n" if year == 1998 else b"unrelated.com\n")
        rows.append(dict(year=year, status="OK", normalized_order_inversions=0,
                         unique_valid_domains=1, sha256=core.sha(path)))
    core.write_json(audit, dict(baseline="test", model_sha256=core.sha(model), years=rows,
                                core_total=dict(equivalent_english_domains="3.7926")))
    owner = core.audit_binding(audit, model)[0]["id"]
    core.write_json(cfg, dict(authority=owner, model=model.name, audit=audit.name,
                              baseline=".", index="index", data_kind="recorded"))
    return cfg, owner


def snapshot(root, owner, host="a.example.com"):
    root.mkdir()
    raw = core.canonical(dict(hostname=host, year=1998, authority=owner, validation_status="verified_web_year"))
    ledger = hashlib.sha256(raw).hexdigest()
    filename = "reviewed-" + ledger + ".jsonl"
    delta = b"{}\n"
    ref = hashlib.sha256(delta).hexdigest()
    name = "reviewed-delta-4-" + ref + ".json"
    pointer = dict(authority=owner, revision=4, sha256=ledger, ledger=filename, host_years=1,
                   delta_sha256=ref, membership_sha256=hashlib.sha256(core.canonical([host, 1998])).hexdigest())
    core.write_json(root / "current-reviewed.json", pointer)
    core.write_json(root / "frozen.json", dict(authority=dict(id=owner), data_kind="recorded"))
    (root / filename).write_bytes(raw)
    (root / name).write_bytes(delta)
    with closing(sqlite3.connect(root / "ledger.sqlite")) as db:
        db.executescript("""
            CREATE TABLE discovery_seen(first_batch,hostname,year);
            CREATE TABLE discovery_reviewed_records(batch_id,hostname,year,record);
            CREATE TABLE source_reviewed_publications(revision,sha256,ledger,host_years);
            CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
            CREATE TABLE discovery_policy_meta(key,value);
            INSERT INTO source_reviewed_publication_batches VALUES ('b',4);
            INSERT INTO discovery_policy_meta VALUES ('source_settlement:published_revision','4');
        """)
        db.execute("INSERT INTO discovery_seen VALUES ('b',?,1998)", (host,))
        db.execute("INSERT INTO discovery_reviewed_records VALUES ('b',?,1998,?)", (host, raw.decode()))
        db.execute("INSERT INTO source_reviewed_publications VALUES (4,?,?,1)", (ledger, filename))
        db.execute("INSERT INTO discovery_policy_meta VALUES ('source_settlement:published_sha256',?)",
                   (json.dumps(ledger),))
        db.commit()
    return ledger


def test_readonly_exact_membership_no_cache_build_no_extra_year_or_www(tmp_path):
    cfg, owner = baseline(tmp_path)
    root = tmp_path / "sealed"
    ledger = snapshot(root, owner)
    data = [review(tmp_path, {"r": [entry("example.com"), entry("example.com", 1999, line=2),
                                     entry("www.example.com", line=3), entry("a.example.com", line=4)]})]
    with pytest.raises(CacheMiss):
        overlap.report(data, baseline=cfg)
    assert not (tmp_path / "index").exists()
    with probe.open_baseline(cfg, prepare=True):
        pass

    def state():
        return {p: (p.stat().st_mtime_ns, core.sha(p)) for p in tmp_path.rglob("*") if p.is_file()}

    before = state()
    b_only = overlap.report(data, baseline=cfg)
    assert b_only["total"]["outside_b"] == 3 and b_only["total"]["outside_both"] is None
    a_only = overlap.report(data, cumulative=root, audit=tmp_path/"audit.json", model=tmp_path/"model.json")
    assert a_only["total"]["in_a"] == 1 and a_only["total"]["in_b"] is None
    result = overlap.report(data, baseline=cfg, cumulative=root, expected_reviewed=ledger)
    assert result["total"] == dict(distinct_pairs=4, in_a=1, in_b=1, outside_b=3, outside_both=2,
                                    gross_eed_ceiling="2.5284", outside_both_eed_ceiling="1.2642")
    assert result["net_eed"] is None and result["a_snapshot"]["revision"] == 4
    assert result["by_year"]["1999"]["in_b"] == 0
    assert state() == before
    with pytest.raises(ValueError, match="different A"):
        overlap.report(data, baseline=cfg, cumulative=root, expected_reviewed="0"*64)


@pytest.mark.parametrize("fault", ["wal", "delta", "old", "content", "membership", "baseline"])
def test_reject_partial_stale_or_incompatible_authority(tmp_path, fault):
    cfg, owner = baseline(tmp_path)
    root = tmp_path / "sealed"
    snapshot(root, owner, "example.com" if fault == "baseline" else "a.example.com")
    with probe.open_baseline(cfg, prepare=True):
        pass
    pointer = root / "current-reviewed.json"
    head = decode(pointer.read_bytes())
    if fault == "wal":
        (root / "ledger.sqlite-wal").touch()
    if fault == "content":
        (root / head["ledger"]).write_bytes(b"")
    if fault == "delta":
        head["ledger"] = next(root.glob("reviewed-delta-*")).name
    if fault == "old":
        head["revision"] -= 1
    if fault == "membership":
        head["membership_sha256"] = "0"*64
    core.write_json(pointer, head)
    with pytest.raises((OSError, ValueError)):
        overlap.report([review(tmp_path, {"id": [entry("example.com")]})], baseline=cfg, cumulative=root)


def test_webby_printed_url_needs_its_native_visible_offset(tmp_path):
    row = entry(recipe="webby-winners-v1")
    with pytest.raises(ValueError, match="printed URL"):
        overlap.report([review(tmp_path, {"a": [row]})])
    row["selector"]["position"] = ["visible_character", 0]
    assert overlap.report([review(tmp_path, {"a": [row]})])["total"]["distinct_pairs"] == 1
    for offset in (-1, True, "7"):
        row["selector"]["position"][1] = offset
        with pytest.raises(ValueError):
            overlap.report([review(tmp_path, {"a": [row]})])
    row["selector"]["position"][1] = 15
    row["witness"]["recipe"] = "ncsa-v1"
    with pytest.raises(ValueError):
        overlap.report([review(tmp_path, {"a": [row]})])
