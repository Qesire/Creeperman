"""Verified downstream receipts feed discovery. Legacy proxy points are not net awards."""
import pytest

pytest.importorskip("zstandard")

from d140_document_support import ROBOTS, edition, ref
from d140_periodical_support import document, page
from d140_support import KIND, responses
from test_d140_catalog import _landing
from test_d140_discovery import factory
from test_d140_learning import finish, update
from test_d140_local import start

from creeperman.d140 import metrics, periodical, selection, trial
from creeperman.d140.common import database, decode


@pytest.mark.parametrize("empty,partial", [(True, False), (False, False), (True, True)])
def test_query_feedback_bound_to_actual_search_and_waits_for_adjudication(tmp_path, empty, partial):
    query = page(document(), document("next-issue")) if partial else page(document())
    content = b" " * 2700 + (b"" if empty else b"\nhttps://undated.com/news")
    root = tmp_path / "cloud"
    fleet, owner, feeder = factory(root, opener=responses(ROBOTS, (200, {}, query)))
    fleet.worker.tick()
    owner.page = 1
    assert owner.tick()["feed"]
    assert feeder.tick()["created"] == 1
    _, metadata = edition(root, content, item=next(
        decode(r)["source"]["edition"]["id"] for f in owner.producer.directory.glob("*.jsonl")
        for r in f.read_bytes().splitlines()))
    assert fleet.collect(metadata, content)["state"] == "complete"
    _, settings, inbox = start(tmp_path)
    finish(fleet, settings, inbox)
    _, summary = update(fleet, inbox, tmp_path / "rewards")
    path = tmp_path / "discovery.jsonl"
    output = selection.export(fleet.central, path)
    row = decode(path.read_bytes())
    assert row["query_sha256"] == ref(query)["sha256"] and row["attempted"] == 1
    assert row["costs"]["discovery_requests"] == 2 and row["costs"]["worker_requests"] == 3
    samples = selection.cohorts(path, output["receipt_sha256"], KIND, owner.producer.root)
    if partial:
        assert not samples and "cohort" in row
        assert owner.producer.tick(lambda _: pytest.fail("staged page"), demand=1)["created"] == 1
        samples = selection.cohorts(path, output["receipt_sha256"], KIND, owner.producer.root)
    if empty:
        assert summary["objects"] == {"mature": 1} and len(samples) == 1
        assert row["cohort"][0][:4] == [1, 1, 0, 0]
        assert periodical.generator(cohorts=samples).stable112(row["cohort"]) == 0
    else:
        assert not samples and not summary["training_keys"] and "cohort" not in row
        assert row["unresolved"] == {"unsettled_or_open": 1}
    attempts = tmp_path / "attempts.jsonl"
    metrics.attempts(fleet.central, attempts)
    report = trial.report(inbox, attempts, tmp_path / "report")
    assert report["discovery"]["periodical"]["known_requests"] == 2
    assert report["acquisition"]["known_requests"] == 3
    with pytest.raises(ValueError, match="unexpected selection receipt"):
        selection.cohorts(path, "0"*64, KIND, owner.producer.root)


def test_catalog_feedback_evidence_does_not_duplicate_events_or_raw_data(tmp_path):
    root = tmp_path / "cloud"
    raw = b"Please see https://one.com/contact\n"
    fleet, owner, feeder = factory(root, "pages", opener=responses(
        (200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
        (200, {"Content-Type": "text/html"}, _landing("source.txt", raw))))
    fleet.worker.tick()
    owner.tick()
    owner.tick()
    feeder.tick()
    assert fleet.collect(raw)["state"] == "complete"
    _, settings, inbox = start(tmp_path)
    finish(fleet, settings, inbox)
    update(fleet, inbox, tmp_path / "rewards")
    path = tmp_path / "feedback"
    output = selection.export(fleet.central, path)
    assert b"one.com" not in path.read_bytes()
    assert selection.apply_catalog(owner.producer, path, output["receipt_sha256"]) == {"outcomes": 1, "costs": 2}
    assert selection.apply_catalog(owner.producer, path, output["receipt_sha256"]) == {"outcomes": 0, "costs": 0}
    with database(owner.producer.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
    path.write_bytes(path.read_bytes().replace(b"source_located", b"forged_outcome"))
    with pytest.raises(ValueError, match="feedback changed"):
        selection.apply_catalog(owner.producer, path, output["receipt_sha256"])
