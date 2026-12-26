"""Private, pinned replay inputs. Only the aggregate expectations live in Git."""
import hashlib
import json
import os
from collections import Counter
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from zipfile import ZipFile

import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, source
from test_d140_delivery import serving
from test_d140_local import start

from creeperman import source_review
from creeperman.d140 import local, material_routes, metrics, trial
from creeperman.d140.common import uid
from creeperman.d140.transport import Client
from creeperman.d140.worker import Worker
from creeperman.parser_factory.workbench import evaluate
from creeperman.source_retained_review import review_bundle

ROOT = Path(__file__).resolve().parents[1]
FACTORY = "Creeperman_parser_factory_recorded_tests.zip"
FACTORY_SHA = "0fd33d7b266c995bb6f3721eb96e4ffdacc3a4555f7eaa356fddfbfa5030de62"


def pinned(path, sha, limit):
    with path.open("rb") as f:
        raw = f.read(limit + 1)
    if len(raw) > limit or hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError("retained input differs from reviewed archive")
    return raw


def test_unpinned_replay_fails_before_opening_zip(tmp_path):
    path = tmp_path / FACTORY
    path.write_bytes(b"not an accepted export")
    with pytest.raises(ValueError, match="differs"):
        pinned(path, FACTORY_SHA, 65536)


def _roundtrip(root, documents):
    """Real role APIs on loopback. Only the private source bytes are recorded.

    Synthetic authority and retained-only transport keep every batch out of
    any real ledger. A two-record frame forces split delivery and reassembly.
    """
    _, settings, inbox = start(root, records=2)
    hosts = sorted({urlsplit(url).hostname for url, _ in documents})
    fleet = Documents(root / "cloud", limits=inbox.limits, hosts=hosts)
    for i, (url, raw) in enumerate(documents):
        fleet.retain(raw)
        task = source("html", raw, source_url=url, source_id=f"fixture:html-{i}")
        assert fleet.submit(task, online=False)["state"] == "READY"
    tokens, reader = {key: uid() for key in ("w", "peer", "pc")}, uid()
    accepted = acked = 0
    with serving(tokens, frontier=fleet.central) as ctrl, serving({"pc": reader}, outbox=fleet.box) as endpoint:
        pc = Client(ctrl, tokens["pc"])
        worker = Worker(fleet.box, Client(ctrl, tokens["w"]), inputs=fleet.inputs, capabilities=["html"],
                        limits=fleet.limits, clock=fleet.clock)
        try:
            for _ in documents:
                result = worker.tick()
                assert result["state"] == "complete" and result["cost"]["requests"] == 0
                accepted += len(result["accepted"])
                while acked < accepted:
                    progress = inbox.pull(pc, {"w": Client(endpoint, reader)})
                    assert progress["acked"] and not progress["errors"]
                    acked += progress["acked"]
            for _ in range(3):
                worker.tick(paused=True)
        finally:
            worker.close()
    assert not fleet.pending() and accepted == acked
    assert metrics.status("worker", fleet.box.root)["pool"]["used"] == 0
    assert len(local.consume(inbox, settings, limit=64, processes=1)["batches"]) == acked
    attempts = root / "attempts.jsonl"
    metrics.attempts(fleet.central, attempts)
    report = trial.report(inbox, attempts, root / "trial.json")
    assert report["authority"]["net_keys"] == 0
    assert report["funnel"]["native_objects"] == len(documents)
    assert report["funnel"]["processed_batches"] == acked
    return report["funnel"]


def test_loopback_retained_html_always_exercises_remote_worker(tmp_path):
    result = _roundtrip(tmp_path, [("https://archive.example.org/index.html",
                                    b'<a href="https://example.org/page">Example</a>')])
    assert result["observations"] and result["observations"] == result["undated"]


@pytest.mark.skipif(not os.getenv("D140_HTML_REPLAY"), reason="private HTML archive not supplied")
def test_recorded_html_oracles_and_split_delivery():
    audit = json.loads((ROOT / "audit/engineering/parser_factory_recorded_holdout_20261207.json").read_bytes())
    raw = pinned(Path(os.environ["D140_HTML_REPLAY"]), FACTORY_SHA, 65536)
    with TemporaryDirectory() as d, ZipFile(BytesIO(raw)) as archive:
        root = Path(d)
        for member in archive.namelist():
            if member.startswith(("train/", "private-release/")):
                archive.extract(member, root)
        train, holdout = root / "train/corpus.json", root / "private-release/corpus.json"
        result = evaluate(json.loads((ROOT / audit["rule_path"]).read_bytes()), train, holdout=holdout)
        assert result["passed"] and result["corpus_digest"] == audit["corpus_digest"]
        assert result["counts"] == audit["counts"] == {"train": 2, "holdout": 1}
        documents = [(case["source_url"], (manifest.parent / case["input"]).read_bytes())
                     for manifest in (train, holdout) for case in json.loads(manifest.read_bytes())["cases"]]
        stats = _roundtrip(root, documents)
        assert (stats["processed_batches"], stats["record_count"], stats["source_links"]) == (34, 65, 28)
        assert stats["undated"] == stats["observations"] == 37 and stats["dated_keys"] == 0


@pytest.mark.skipif(not os.getenv("D140_REVIEW_REPLAY"), reason="private completed jobs not supplied")
def test_recorded_export_all_jobs_and_verified_review_sidecars():
    audit = json.loads((ROOT / "audit/retained_directory_processing_20261206.json").read_bytes())
    spec = ROOT / "config/source_review_specs/luckman_v1_2_1996.json"
    target = json.loads(spec.read_bytes())["source_url"]
    ref = audit["source_bundle"]
    raw = pinned(Path(os.environ["D140_REVIEW_REPLAY"]), ref["sha256"], ref["bytes"])
    counts = Counter()
    with TemporaryDirectory() as d, ZipFile(BytesIO(raw)) as archive:
        root = Path(d)
        bundle = root / ref["name"]
        bundle.write_bytes(raw)
        jobs = [name[:-8] for name in archive.namelist() if name.endswith("/job.json")]
        assert len(jobs) == 5
        routing = material_routes.audit(json.loads(archive.read(prefix + "job.json"))["task"] for prefix in jobs)
        assert routing["states"] == {"pin_match": 1, "unmapped": 4}
        assert routing["unmapped_checks"] == {"dated_pdf_directory": 1, "dated_media_directory": 3}
        for i, prefix in enumerate(jobs):
            job = json.loads(archive.read(prefix + "job.json"))
            parser = json.loads(archive.read(prefix + "result.manifest.json"))["manifest"]
            initial = json.loads(archive.read(prefix + "review.manifest.json"))["manifest"]
            config = root / "review.json"
            config.write_text(json.dumps({
                "audit": str(ROOT / "audit/baseline_summary.json"),
                "model": str(ROOT / "docs/competition/equivalent_english_domain_calculator/q2_tld_top_langs.json"),
                "rule_version": initial["review_policy"]["rule_version"], "data_kind": "recorded"}), encoding="utf-8")
            out = root / str(i)
            match = job["task"]["source_url"] == target
            report = review_bundle(retained_bundle=bundle, job=job["id"], config=config, out=out,
                                   spec=spec if match else None)
            assert not report["diagnostics"] and not report["http_requests"] and not report["original_bytes_read"]
            assert report["baseline_snapshot"] is report["reviewed_snapshot"] is report["local_settlement"] is None
            assert report["qualified_new_eed"] is report["qualified_new_host_years"] is None
            review = json.loads((out / "review.manifest.json").read_bytes())["manifest"]
            assert review["authority"]["id"] == initial["authority"]["id"] == audit["authority_id"]
            checked = source_review.validate_review_manifest(job["task"], parser, review, out / "review.jsonl")
            assert checked["stats"] == report["stats"]
            if match:
                for key in ("source_reviewable_keys", "duplicate_host_year_records", "undated_records"):
                    assert checked["stats"][key] == audit["standard_review_results"]["luckman"][key]
            counts.update(checked["stats"])
        assert counts["reviewed_records"] == audit["input_observations"]
        assert counts["source_reviewable_keys"] == audit["source_results"]["luckman"]["standard_qualified_1996_hosts"]
