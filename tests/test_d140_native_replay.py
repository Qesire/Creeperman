"""Reassemble split production output before replay, feedback or source_link handoff."""
from decimal import Decimal

import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, edition, ref, source
from d140_support import cdx, config
from test_d140_catalog import _producer
from test_d140_learning import finish, update
from test_d140_local import start

from creeperman.d140 import links, metrics, replay, trial
from creeperman.d140.common import MIB, Limits, database, decode


@pytest.mark.parametrize("fmt", ["text", "urls", "periodical", "html"])
def test_compare_frozen_native_output_and_current_award(tmp_path, fmt):
    raw = (b"Contact http://one.com/page\nhttps://two.org/home\n" + b" " * 2200 if fmt == "periodical"
           else b"Contact https://example.org/contact\n1997 web archive index https://library.example.org/files/captures.cdxj\n")
    options = {}
    if fmt == "periodical":
        task, metadata = edition(tmp_path, raw)
        task.update(metadata=ref(metadata), input=ref(raw))
        meta = tmp_path / "ia.json"
        meta.write_bytes(metadata)
        options = {"periodical_pages": tmp_path / "pages", "metadata": meta}
    else:
        task = source(fmt, raw)
    original = tmp_path / "raw"
    original.write_bytes(raw)
    job = {"source": task, "provider": "fixture", "contract": "fixture", "output_max_bytes": MIB,
           "transport": "retained"}
    dest = tmp_path / "comparison"
    result = replay.compare(dest, config(tmp_path), job, original, limits=Limits(records=1), **options)
    assert result["format"] == fmt and result["production_contribution"] == "0"
    assert result["batches"] == max(1, result["stats"]["records"])
    assert not Decimal(result["compared_delta_eed"])
    assert (dest / "parser.jsonl").read_bytes() == (
        dest / "reconstructed" / (result["result"]["sha256"] + ".jsonl")).read_bytes()


def test_discovery_handoff_requires_complete_reassembly_and_verified_transfer(tmp_path):
    _, settings, inbox = start(tmp_path, records=1)
    fleet = Documents(tmp_path / "cloud", limits=inbox.limits)
    raw = (b"Contact https://example.org/contact\n"
           b"1997 web archive index https://library.example.org/files/captures.cdxj\n")
    fleet.submit(source("text"))
    produced = fleet.collect(raw)
    assert len(produced["accepted"]) == 4
    finish(fleet, settings, inbox)
    directory = tmp_path / "handoff"
    entry, = links.export(inbox, directory)["emitted"]
    assert links.export(inbox, directory)["emitted"] == []
    receipt = directory / (entry["attempt"] + ".receipt.json")
    assert len(decode(receipt.read_bytes())["item"]["receipts"]) == 4
    producer = _producer(tmp_path / "research")
    with pytest.raises(ValueError, match="untrusted"):
        links.receive(producer, receipt, "0"*64)
    outcome = links.receive(producer, receipt, entry["sha256"], max_records=1)
    assert outcome["complete"] and outcome["new_candidates"] == 1
    assert links.receive(producer, receipt, entry["sha256"]) == outcome
    decision, = producer.tick(lane="project")["decisions"]
    assert decision["reason"] == "target_coverage_unknown"


def test_trial_uses_original_digest_physical_records_and_no_fake_empty_award(tmp_path):
    _, settings, inbox = start(tmp_path, records=1)
    fleet = Documents(tmp_path / "cloud", limits=inbox.limits)
    for raw, fmt in [(b"no hosts", "text"), (cdx() + cdx("example.net"), "cdxj")]:
        fleet.submit(source(fmt))
        produced = fleet.collect(raw)
        assert produced["state"] == "complete"
    result = finish(fleet, settings, inbox)
    assert len(result["batches"]) == 3
    header, learned = update(fleet, inbox, tmp_path / "feedback")
    assert header["status"] == {"settled": 2, "no_observations": 1}
    assert learned["objects"] == {"mature": 2}
    with database(fleet.central.path) as db:
        objects = {r["original"]: (r["input_bytes"], r["net_keys"]) for r in db.execute("SELECT * FROM learned_objects")}
    assert objects[ref(raw)["sha256"]] == (len(raw), 2)
    assert objects[ref(b"no hosts")["sha256"]] == (8, 0)
    export = tmp_path / "attempts.jsonl"
    metrics.attempts(fleet.central, export)
    comparison = trial.report(inbox, export, tmp_path / "trial.json")
    assert comparison["funnel"]["native_objects"] == 2
    assert comparison["funnel"]["unique_observations"] == comparison["authority"]["net_keys"] == 2


@pytest.mark.parametrize("native", [False, True])
def test_cdxj_comparison_accepts_exact_additional_raw_evidence(tmp_path, native):
    import hashlib
    raw = (cdx().strip() + b"\r\n\r\ninvalid\n" + cdx("undated.org", "copyright-1999")
           + cdx("calendar.net", "19990231010101") + cdx("other.net").strip())
    extra = {"checksums": {"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}} if native else {}
    task = source("cdxj", raw, **extra)
    original = tmp_path / "raw"
    original.write_bytes(raw)
    job = {"source": task, "provider": "fixture", "contract": "fixture", "output_max_bytes": MIB,
           "transport": "retained"}
    report = replay.compare(tmp_path / "compare", config(tmp_path), job, original, limits=Limits(records=1))
    assert (report["physical_lines"], report["rejections"], report["blank_lines"]) == (6, 1, 1)
    assert report["retained_undated_references"] == 2
    assert report["qualified_keys"] == 2


def test_cdxj_replay_still_rejects_a_lost_dated_interpretation(tmp_path):
    raw = cdx("conflict.org", timestamp="19981231000000", status="403")
    original = tmp_path / "raw"
    original.write_bytes(raw)
    job = {"source": source("cdxj", raw), "provider": "fixture", "contract": "fixture",
           "output_max_bytes": MIB, "transport": "retained"}
    # Both paths yield zero awards. A valid leading timestamp with conflicting
    # metadata is not a D139 timestamp rejection and must still fail comparison.
    with pytest.raises(ValueError, match="CDXJ observation differs"):
        replay.compare(tmp_path / "compare", config(tmp_path), job, original)
