"""Exercise the actual retained reader, frozen issue compiler and decision verifier."""
import importlib.util
from pathlib import Path
import socket

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ia_metadata
from d140_periodical_support import witness
from test_d140_local import start
from test_d140_printed_sites import _records
from creeperman.d140 import local, portal, review_store


SPEC = importlib.util.spec_from_file_location("replay_printed",
    Path(__file__).parents[1]/"scripts/d140/replay_printed.py")
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


def _packet(tmp_path, text, prior=()):
    # Keep the same policy for the original freeze and all subsequent reviews.
    _, settings, inbox = start(tmp_path, cold=False, records=256, prior=prior)
    settings["pool_policies"] = True
    fleet = Documents(tmp_path / "fixture", limits=inbox.limits)
    body = "新闻 1999 / 2000\n".encode() + text + b"\n" + b" " * 2200
    fleet.submit(witness(fleet.root))
    assert fleet.collect(ia_metadata("issue-1999", "Weekly news", body),body)["state"] == "complete"
    inbox.pull(fleet.central, {"w": fleet.box})
    batch, = local.consume(inbox, settings, processes=1)["batches"]
    item = audit.edition_awards.packet(inbox, batch["batch_id"], batch["review_version"])
    return local._configuration(inbox, settings), inbox, item


def _samples(item):
    return [dict(host=host, year=1999, batch=item["job"], version=item["version"],
                 offset=row["ocr"]["byte_offset"], line=n, row_sha=key)
            for host, (n,key,row) in _records(item)]


def _offline(monkeypatch, root):
    def fail(*args, **kwargs):
        pytest.fail("unexpected network or live packet access")
    access = review_store.access
    def guarded(path):
        if Path(path).is_relative_to(root):
            fail()
        return access(path)
    monkeypatch.setattr(socket.socket, "connect", fail)
    monkeypatch.setattr(review_store, "access", guarded)
    monkeypatch.setattr(audit.edition_awards, "settle", fail)
    monkeypatch.setattr(audit.printed_schedule, "submit", fail)


def test_decisions_only_at_verified_later_position(tmp_path, monkeypatch):
    settings, inbox, item = _packet(tmp_path,
        b"See https://later.org/abc\nAgain https://same.org/def\nEmail editor@absent.org\n")
    _offline(monkeypatch, inbox.root)
    samples = _samples(item)
    first = samples[0]
    samples.extend([dict(first, offset=0), dict(first, host="changed.org"), dict(first, year=2000),
                    dict(first, line=999), dict(first, row_sha="e"*64), dict(first, offset=None),
                    dict(first, version="e"*64)])
    result = audit.audit(inbox, settings, samples)
    assert result["packets"] == 2
    assert [r["status"] for r in result["rows"]] == ["decision_verified", "baseline",
        "not_literal_website", "different_offset", "different_hostname", "different_year", "missing_line",
        "different_row", "invalid_sample", "packet_error"]
    assert result["rows"][0]["chosen_line"] == first["line"] and result["rows"][1]["in_B"]
    assert audit.audit(inbox, settings, samples)["rows_sha256"] == result["rows_sha256"]
    with portal.readonly(inbox.root/"authority/ledger.sqlite") as db:
        assert not db.execute("SELECT 1 FROM discovery_seen").fetchone()
    def reject(*args):
        raise ValueError("unexportable directory entry")
    monkeypatch.setattr(audit.edition_awards,"decisions",reject)
    held = audit.audit(inbox, settings, samples[:2])["rows"]
    assert held[0]["status"] == "decision_error" and held[1]["status"] == "baseline"


def test_cold_packet_never_reheated_and_prior_separated(tmp_path, monkeypatch):
    settings, inbox, item = _packet(tmp_path, b"Web https://known.org\nWeb https://later.org\n",
                                         prior=(("known.org",1999),))
    samples = _samples(item)
    folder = Path(item["parser_cache"]["path"]).parent
    assert review_store.ingest(inbox.root, floor=0)["inserted"] == 1
    for path in folder.iterdir():
        path.unlink()
    folder.rmdir()
    _offline(monkeypatch, inbox.root)
    def before():
        with portal.readonly(inbox.root/review_store.DB) as db:
            return [tuple(r) for r in db.execute("SELECT * FROM warm")]
    old = before()
    result = audit.audit(inbox, settings, samples)
    assert before() == old and not folder.exists()
    known, fresh = result["rows"]
    assert known["seen_A"] and known["status"] in ("covered","legacy_seen")
    assert fresh["status"] == "decision_verified" and not fresh["seen_A"]
