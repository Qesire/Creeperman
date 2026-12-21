"""Count actual decodes, exercising both direct registration and settlement."""
from contextlib import closing
import io

import pytest

from d140_document_support import Documents, edition, source
from d140_support import Fleet, cdx, config, responses
from test_d140_direct import prepare, staged
from test_d140_local import start
from test_d140_local_baseline import baseline, enable, summary
from creeperman.d140 import direct, history, evidence, local, local_baseline, ocr, task_header
from creeperman.d140.common import decode, save


def no_reparse(*args, **kwargs):
    pytest.fail("a registered producer already extracted this record")


@pytest.mark.parametrize("fmt,raw,route", [
    ("periodical", b"Weekly news\nhttp://www.a.com/story WWW.A.com b.com \n" + b" " * 2100, "periodical"),
    ("periodical", b"plain text" + b" " * 2100, "empty"),
    ("cdxj", cdx("new.org") + cdx("fresh.com") + b"malformed\n", "capture"),
    ("cdx", b" CDX N b a m s\nnet,news)/ 19990511112233 https://news.net/ text/plain 301\ninvalid\n", "capture"),
    ("text", b"ordinary http://www.new.org/ home\n", "text"),
    ("html", b'<a href="https://www.new.com/">link</a> <a href="https://one.com/">next</a>', "catalogue"),
    ("tei", b'<TEI><text><ref target="http://tei.example.org/">here</ref></text></TEI>', "catalogue"),
    ("urls", b"http://example.org/about\r\nbad URL\nhttps://real.org/", "text"),
    ("hosts", b"new.com\n@@@\nnews.co.uk", "text"),
    ("json-metadata", b'{"url":"https://www.news.net/","name":"Example"}', "catalogue"),
])
def test_actor_header_avoids_all_source_replays(tmp_path, monkeypatch, fmt, raw, route):
    _, cfg, box = start(tmp_path, cold=False, records=1)
    cfg.update(pool_policies=True, receipt_only=True)
    f = Documents(tmp_path / "farm", limits=box.limits)
    intake = direct.Intake(f.central, tmp_path/"spool", nodes=["w"], reserve=0)
    materials = [raw]
    if fmt == "periodical":
        task, md = edition(f.root, raw)
        materials.insert(0, md)
    else:
        task = source(fmt)
    f.submit(task)
    def interrupt(*args):
        raise ConnectionError("staged")
    orig, calls = evidence._lines, []
    def record(stream, m, limits):
        calls.append(m["batch_id"])
        yield from orig(stream, m, limits)
    monkeypatch.setattr(evidence, "_lines", record)
    with closing(f.restart(opener=responses((404, {}, b""), *((200, {}, x) for x in materials)))) as worker:
        worker._send = interrupt
        with pytest.raises(ConnectionError, match="staged"):
            worker.tick()
    body = f.box.journal()[1]
    header, length = direct.envelope(body, f.limits)
    payload = b"".join(direct.stream(f.box, body, header))
    monkeypatch.setattr(evidence, "observation", no_reparse)
    monkeypatch.setattr(ocr, "verify_record", no_reparse)
    intake.receive("w", io.BytesIO(payload), length)
    intake.account("w")
    got = direct.absorb(f.central, intake.root, box)
    entries = box.ready(100)
    assert got["acked"] == len(entries) > 0, got
    for e in entries:
        info = decode(box.receipt_path(e["manifest"]["batch_id"]).read_bytes())
        assert info["task_header"]["lane"] == route
        assert task_header.confirmed(e, info, box.limits) == route
    assert calls == []
    rows = local.consume(box, cfg, processes=1)["batches"]
    assert len(rows) == len(entries)
    assert sorted(calls) == sorted(e["manifest"]["batch_id"] for e in entries if route != "empty")
    # Resubmitting the same report, including after the sender has vanished, is a pure receipt.
    intake.receive("w", io.BytesIO(payload), length)
    assert direct.absorb(f.central, intake.root, box)["deposits"] == 0
    assert local.consume(box, cfg, processes=1)["state"] == "idle"
    assert len(calls) == len(set(calls))


def test_physical_cdxj_never_invokes_parser_at_controller(tmp_path, monkeypatch):
    f, intake, inbox = prepare(tmp_path)
    settings = config(tmp_path)
    history.freeze(inbox.root, settings, isolation="retained_only")
    _, raw = staged(f)
    monkeypatch.setattr(evidence, "observation", no_reparse)
    intake.receive("w", io.BytesIO(raw), len(raw))
    assert intake.account("w") == 1
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 2
    e = inbox.ready(2)[0]
    path = inbox.receipt_path(e["manifest"]["batch_id"])
    receipt = decode(path.read_bytes())
    assert receipt["task_header"]["lane"] == "physical_cdxj"
    save(path, dict(receipt, task_header=dict(receipt["task_header"], lane="empty")), replace=True)
    with pytest.raises(ValueError, match="route"):
        local.consume(inbox, settings, processes=1)
    save(path, receipt, replace=True)
    assert len(local.consume(inbox, settings, processes=1)["batches"]) == 2


def test_inline_baseline_never_reads_the_staged_frame(tmp_path, monkeypatch):
    f = Fleet(tmp_path)
    enable(f, baseline(tmp_path))
    monkeypatch.setattr(local_baseline.Local, "screen", no_reparse)
    monkeypatch.setattr(evidence, "_lines", no_reparse)
    f.enqueue(cdx("new.org") * 2 + cdx("same.org") + b"invalid\n")
    with closing(f.restart(baseline_index=tmp_path)) as w:
        assert w.tick()["state"] == "complete"
    assert summary(f)["groups"][0]["record_count"] == 4
