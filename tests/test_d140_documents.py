"""Native D140 tasks use D139's exact parser output and transport identity separately."""
import builtins
import hashlib
import json
from pathlib import Path

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, edition, ref, source
from d140_support import cdx

from creeperman import source_execution as execution
from creeperman.core import canonical
from creeperman.d140 import document, evidence, native, ocr
from creeperman.d140.common import Limits, MIB, database, decode


def unpack(fleet, proof=None):
    outputs = sorted(fleet.pending(), key=lambda item: item["manifest"]["subbatch_index"])
    rows = []
    for entry in outputs:
        task, manifest = entry["task"], entry["manifest"]
        rows.extend(evidence.records(fleet.box.file(manifest["batch_id"]), task, manifest, fleet.limits, proof=proof))
    return rows


@pytest.mark.parametrize("fmt,raw", [
    ("text", b"Web sites 1999: http://www.new.org/catalog and http://abc.example.org/"),
    ("html", b"<html><body><a href='https://archive.org/details/abc'>Web directory</a></body></html>"),
    ("tei", b'<TEI><text><ref target="http://tei.example.org/"><hi>Fixture</hi></ref></text></TEI>'),
    ("urls", b"http://example.org/about\r\nbad URL\nhttps://real.org/"),
    ("hosts", b"new.com\n@@@\nnews.co.uk"),
    ("cdx", b" CDX N b a m s\nnet,news)/ 19990511112233 https://news.net/ text/plain 301\ninvalid\n"),
    ("json-metadata", b'{"url":"https://www.news.net/","name":"Example"}'),
])
def test_unknown_digest_exact_native_parity(tmp_path, fmt, raw, monkeypatch):
    fleet = Documents(tmp_path, limits=Limits(records=1))
    task = source(fmt)
    submitted = fleet.submit(task)

    def repeated_read(*args, **kwargs):
        raise AssertionError("stream parsing repeated the complete original read")

    with monkeypatch.context() as patch:
        patch.setattr(document, "_verify", repeated_read)
        patch.setattr(execution, "_original", repeated_read)
        result = fleet.collect(raw)
    assert result["state"] == "complete", result
    first = fleet.pending()[0]["task"]
    assert first["task_id"] == submitted["task_id"] and first["input"] == {"sha256": None, "bytes": None}
    original = native.execution_task(first, ref(raw), task["source_url"])
    old, lines = execution.parse_bytes(original, raw)
    proof = {}
    assert b"".join(map(canonical, unpack(fleet, proof))) == lines
    assert proof["parser"]["task_sha256"] == hashlib.sha256(canonical(original)).hexdigest()
    assert proof["stream"] == {"schema": "d140-stream-parse-v1", "mode": "in_place_binding",
                               "input_bytes": len(raw)}
    assert result["coverage"] == {"start": 1, "end": 2}
    assert result["cost"]["requests"] == 2 and result["cost"]["bytes"] == len(raw)
    with database(fleet.central.path) as db:
        receipt = db.execute("SELECT * FROM document_receipts").fetchone()
        assert receipt["content"] == ref(raw)["sha256"] != first["object_identity"]
        assert decode(receipt["binding"])["result"] == old["result"]
    assert fleet.submit(task)["created"] == []
    assert not list(fleet.box.scratch.iterdir())


def test_gzip_keeps_the_bounded_legacy_verification_path(tmp_path, monkeypatch):
    import gzip

    raw = gzip.compress(b'{"url":"https://www.news.net/","name":"Example"}')
    fleet = Documents(tmp_path)
    fleet.submit(source("json-metadata"))
    monkeypatch.setattr(document, "_parse_stream", lambda *args: (_ for _ in ()).throw(
        AssertionError("gzip entered the uncompressed streaming path")))
    result = fleet.collect(raw)
    assert result["state"] == "complete", result
    assert fleet.pending()[0]["manifest"]["binding"]["input"] == ref(raw)


def test_two_workers_download_and_parse_one_native_original_once(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from d140_document_support import ROBOTS
    from d140_support import responses

    from creeperman import source_stream_parser
    from creeperman.d140.outbox import Outbox
    from creeperman.d140.worker import Worker

    fleet = Documents(tmp_path, workers={"w": native.FORMATS, "peer": native.FORMATS})
    task = source("text")
    submitted = fleet.submit(task)
    assert fleet.submit(task) == {"task_id": submitted["task_id"], "state": "READY",
                                  "created": [], "existing": [submitted["task_id"]]}
    raw = b"https://www.news.net/one\nhttps://www.news.net/two\n"
    opened, parsed = [], []
    lock = threading.Lock()
    entered, release = threading.Event(), threading.Event()
    upstream = responses(ROBOTS, (200, {}, raw))

    def opener(url, agent, timeout):
        with lock:
            opened.append(url)
        return upstream(url, agent, timeout)

    parse = source_stream_parser.parse_stream_to_file

    def counted(*args, **kwargs):
        with lock:
            parsed.append(args[1])
        entered.set()
        assert release.wait(10)
        return parse(*args, **kwargs)

    monkeypatch.setattr(source_stream_parser, "parse_stream_to_file", counted)
    peer_box = Outbox(tmp_path / "peer-worker", "peer", fleet.box.kind,
                      soft=10 * MIB, hard=15 * MIB, reserve=0)
    peer = Worker(peer_box, fleet.central, limits=fleet.limits, clock=fleet.clock,
                  capabilities=native.FORMATS, opener=lambda *args: pytest.fail("duplicate network acquisition"))
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(fleet.restart(opener=opener).tick)
        try:
            assert entered.wait(10)
            assert peer.tick()["state"] == "waiting"
        finally:
            release.set()
        result = future.result(10)
    assert result["state"] == "complete", result
    assert len(opened) == 2 and opened.count(task["source_url"]) == 1
    assert len(parsed) == 1
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM document_receipts").fetchone()[0] == 1
    assert len(fleet.pending()) == 1


def test_single_pass_measurement_counts_actual_original_bytes(tmp_path, monkeypatch):
    raw = b"https://www.news.net/\n" + b"x" * (1024 * 1024)

    def run(root, streaming):
        fleet = Documents(root)
        fleet.submit(source("text"))
        opened = Path.open
        builtin_open = builtins.open
        counted = {"bytes": 0}

        class Counted:
            def __init__(self, stream):
                self.stream = stream

            def __enter__(self):
                self.stream.__enter__()
                return self

            def __exit__(self, *args):
                return self.stream.__exit__(*args)

            def __getattr__(self, name):
                return getattr(self.stream, name)

            def _count(self, data):
                counted["bytes"] += len(data)
                return data

            def read(self, *args):
                return self._count(self.stream.read(*args))

            def read1(self, *args):
                return self._count(self.stream.read1(*args))

            def readline(self, *args):
                return self._count(self.stream.readline(*args))

            def readinto(self, *args):
                size = self.stream.readinto(*args)
                counted["bytes"] += size or 0
                return size

            def __iter__(self):
                return self

            def __next__(self):
                data = self.readline()
                if not data:
                    raise StopIteration
                return data

        def count(path, stream, args):
            original = (path.parent == fleet.box.scratch and path.name.endswith(".part")
                        and not path.name.endswith(".result.part") and args and args[0] == "rb")
            return Counted(stream) if original else stream

        def measured(path, *args, **kwargs):
            return count(path, opened(path, *args, **kwargs), args)

        def measured_builtin(path, *args, **kwargs):
            stream = builtin_open(path, *args, **kwargs)
            return count(Path(path), stream, args) if isinstance(path, (str, Path)) else stream

        with monkeypatch.context() as patch:
            patch.setattr(Path, "open", measured)
            patch.setattr(builtins, "open", measured_builtin)
            if not streaming:
                patch.setattr(document, "_streamable", lambda *args: False)
            result = fleet.collect(raw)
        assert result["state"] == "complete", result
        return counted["bytes"], b"".join(map(canonical, unpack(fleet)))

    legacy, legacy_rows = run(tmp_path / "legacy", False)
    streamed, streamed_rows = run(tmp_path / "streamed", True)
    assert legacy >= 2 * len(raw)
    assert len(raw) <= streamed <= len(raw) + 2 * document.PROBE_BYTES
    assert streamed_rows == legacy_rows


def test_edition_uses_d139_ocr_and_keeps_exact_literal_offsets(tmp_path):
    raw = b"Weekly news\nhttp://www.a.com/story WWW.A.com b.com \n" + b" " * 2100
    task, metadata = edition(tmp_path, raw)
    fleet = Documents(tmp_path, limits=Limits(records=1))
    fleet.submit(task)
    result = fleet.collect(metadata, raw)
    assert result["state"] == "complete" and len(result["accepted"]) == 2, result
    assert result["cost"]["bytes"] == len(raw) + len(metadata) and result["cost"]["requests"] == 3
    old = ocr.core()
    get = iter([metadata, raw])
    fetched = old.fetch85(task["edition"], ocr.load_labels()[1], lambda *_: next(get))
    rows = [v["record"] for v in unpack(fleet)]
    assert [r["ocr"] for r in rows] == [json.loads(x) for x in old.extract85(*fetched)[1].splitlines()]
    assert rows[0]["original_url"] == "http://www.a.com/story"
    assert rows[1]["original_url"] is None
    assert all(v["observed_year"] is None and v["year_evidence_for_target"] is False
               and v["ocr"]["year"] == 1999 for v in rows)
    assert all(raw.startswith(v["ocr"]["raw_token"].encode(), v["ocr"]["byte_offset"]) for v in rows)
    assert not list(fleet.box.scratch.iterdir())


@pytest.mark.parametrize("fmt", ["periodical", "text"])
def test_empty_has_one_coverage_receipt(tmp_path, fmt):
    raw = b"A periodical with no URLs\n" * 100
    fleet = Documents(tmp_path)
    if fmt == "periodical":
        task, metadata = edition(tmp_path, raw)
        task.update(metadata=ref(metadata), input=ref(raw))
        fleet.retain(metadata)
    else:
        task = source(fmt, raw)
    fleet.retain(raw)
    fleet.submit(task, online=False)
    result = fleet.worker.tick()
    assert result["state"] == "complete" and result["cost"]["requests"] == 0, result
    entry, = fleet.pending()
    m = entry["manifest"]
    assert m["record_count"] == 0 and m["segment"] == ref(b"") and m["next_cursor"] == 2
    assert m["binding"]["input"] == ref(raw)
    assert unpack(fleet) == []


def test_unknown_capture_reparses_raw_lines(tmp_path):
    fleet = Documents(tmp_path)
    raw = cdx(status="404").rstrip() + b"\r\nmalformed\n"
    fleet.submit(source("cdxj", checksums={"md5": hashlib.md5(raw, usedforsecurity=False).hexdigest()}))
    result = fleet.collect(raw)
    assert result["state"] == "complete", result
    observation, rejection = unpack(fleet)
    assert observation["record"]["raw"].endswith("\r\n") and observation["record"]["capture_status"] == "404"
    assert rejection["record_type"] == "rejection"


@pytest.mark.parametrize("fmt", ["cdxj", "periodical", "html", "text"])
def test_native_transport_review_and_original_scoped_rules(tmp_path, fmt):
    from test_d140_local import current, start

    from creeperman.d140 import local

    _, settings, inbox = start(tmp_path, records=1)
    fleet = Documents(tmp_path / "cloud", limits=inbox.limits)
    if fmt == "periodical":
        raw = b"Before https://one.com/ after two.net\n" + b" " * 2200
        task, metadata = edition(fleet.root, raw)
        fleet.submit(task)
        result = fleet.collect(metadata, raw)
    else:
        raw = {"cdxj": cdx("realnew.org") + cdx("new.com"), "text": b"A text with no URLs.",
               "html": b'<a href="https://www.new.com/">link</a> <a href="https://one.com/">next</a>'}[fmt]
        fleet.submit(source(fmt))
        result = fleet.collect(raw)
    assert result["state"] == "complete", result
    settings["source_review"]["rules"][0]["input_sha256"] = ref(raw)["sha256"]
    for _ in range(3):
        inbox.pull(fleet.central, {"w": fleet.box})
        if not fleet.pending():
            break
    assert not fleet.pending()
    summary = local.consume(inbox, settings, processes=1)
    assert summary["batches"] and summary["backup"]
    assert len(list(local.checkpoint_assets(inbox.root, fleet.box.kind))) == len(summary["batches"]) * 5
    for row in summary["batches"]:
        folder = inbox.root / "reviews" / row["batch_id"] / row["review_version"]
        prepared = decode((folder / "prepared.json").read_bytes())
        review = prepared["review"]
        assert review["input"] == ref(raw)
        assert review["original_location"]["worker"] == "w"
        assert review["original_availability"]["state"] == "verified_remote"
        assert ref(raw)["sha256"] != review["original_availability"]["packet_sha256"]
    if fmt == "cdxj":
        assert set(current(inbox.root)) == {("new.com", 1999), ("realnew.org", 1999)}
        assert inbox.locate(ref(raw)["sha256"], line=2)["record"]["record"]["hostname"] == "new.com"
    else:
        assert not current(inbox.root)
    assert not local.consume(inbox, settings, processes=1)["batches"]


@pytest.mark.parametrize("changes", [
    {"dark": True}, {"private": True}, {"sha1": "e"*40}, {"date": "2000-03-15"},
    {"md5": "0"*32}, {"name": "../bad_djvu.txt"}, {"size": "40"},
])
def test_unverified_metadata_never_becomes_an_edition(tmp_path, changes):
    fleet = Documents(tmp_path)
    raw = b"Real content https://news.com/" + b" " * 3000
    task, meta = edition(tmp_path, raw, **changes)
    fleet.submit(task)
    result = fleet.collect(meta, raw)
    assert result["state"] == "blocked", result
    assert not fleet.pending()
    assert result["coverage"] == {"start": 1, "end": 1}
    with database(fleet.central.path) as db:
        assert not db.execute("SELECT 1 FROM document_receipts").fetchone()


@pytest.mark.parametrize("claim,body", [
    ({"checksums": {"sha1": "0"*40}}, b"www.news.com"),
    ({"checksums": {"md5": "a"*32}}, b"www.news.com"),
    ({"checksums": {"sha256": "b"*64}}, b"www.news.com"),
    ({"expected_bytes": 2}, b"www.news.com"), ({}, b"<html>access denied</html>"),
])
def test_mismatched_declared_or_actual_content(tmp_path, claim, body):
    fleet = Documents(tmp_path)
    fleet.submit(source("text", **claim))
    result = fleet.collect(body)
    assert result["state"] == "blocked" and not result["accepted"], result
    assert result["cost"]["requests"] == 2 and result["coverage"]["end"] == 1
    assert not list(fleet.box.scratch.iterdir())


@pytest.mark.parametrize("returned", ['"v2"', None, '"v1"'])
def test_strong_validator_bound_at_acquisition(tmp_path, returned):
    import io
    from contextlib import contextmanager

    @contextmanager
    def opener(url, agent, timeout, *, headers=None):
        if url.endswith("/robots.txt"):
            response = io.BytesIO()
            response.status, response.getheaders = 404, list
        else:
            assert headers == {"If-Match": '"v1"'}
            response = io.BytesIO(b"www.news.com")
            response.status, response.getheaders = 200, lambda: [("ETag", returned)] if returned else []
        yield response

    fleet = Documents(tmp_path)
    with pytest.raises(ValueError):
        fleet.submit(source("text", etag='W/"weak"'))
    fleet.submit(source("text", etag='"v1"'))
    result = fleet.restart(opener=opener).tick()
    if returned == '"v1"':
        assert fleet.pending()[0]["manifest"]["binding"]["etag"] == returned
    else:
        assert not fleet.pending() and result["reason"] == "source_version_changed"


def test_native_preemption_no_partial_coverage(tmp_path, monkeypatch):
    fleet = Documents(tmp_path, limits=Limits(records=1))
    raw = b"www.alpha.com\nwww.beta.com\nwww.third.com"
    fleet.submit(source("hosts"))
    stage = fleet.box.stage

    def interrupted(path, m):
        stage(path, m)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(fleet.box, "stage", interrupted)
        with pytest.raises(KeyboardInterrupt):
            fleet.collect(raw)
    assert not fleet.pending()
    result = fleet.restart().tick()
    assert result["state"] == "retry" and not result["accepted"] and result["coverage"]["end"] == 1
    assert result["cost"]["input_verified_bytes"] == len(raw)
    assert fleet.box.capacity()["used"] == 0
    fleet.now += 31
    result = fleet.collect(raw)
    assert len(result["accepted"]) == 3 and result["state"] == "complete"

    # A full-input repair is unique even if more than one frame was lost.
    a, b, _ = result["accepted"]
    repair = fleet.central.lost(a, "test", recover=True)
    assert repair == fleet.central.lost(b, "test", recover=True)
    changed = fleet.collect(raw + b"\nnew.com")
    assert changed["state"] == "blocked" and changed["reason"] == "recovery_content_changed"
    assert not changed["accepted"]
    fleet.central.resume(repair, "restored representation")
    assert fleet.collect(raw)["state"] == "complete"


def test_native_crash_at_final_publication_preserves_complete_evidence(tmp_path, monkeypatch):
    raw = b"https://www.news.com/hello"
    fleet = Documents(tmp_path)
    fleet.submit(source("text"))
    stage = fleet.box.stage

    def interrupted(path, m):
        stage(path, m)
        if m["next_cursor"] == 2:
            raise KeyboardInterrupt

    monkeypatch.setattr(fleet.box, "stage", interrupted)
    with pytest.raises(KeyboardInterrupt):
        fleet.collect(raw)
    result = fleet.restart().tick()
    assert result["state"] == "complete" and result["accepted"]
    assert result["cost"]["requests"] == 2 and result["cost"]["bytes"] == len(raw)


def test_inspect_requires_native_witness_and_distinguishes_absence(tmp_path):
    from contextlib import closing

    from test_d140_catalog import HOST, ROUTE, _producer
    from test_source_intake import import_files

    from creeperman.d140.supply import Supply
    from creeperman.source_frontier import Frontier

    fleet = Documents(tmp_path)
    producer = _producer(tmp_path / "discovery", route={**ROUTE, "provider": "provider"})
    with closing(Frontier(producer.path)) as metadata:
        import_files(metadata, *({"url": f"https://{HOST}/files/{name}.cdxj",
                                  "description": "Historical web archive"}
                                 for name in ("a", "b")), coverage=None)
        assert producer.project(metadata.db)["feed"]
    feeder = Supply(fleet.central, producer.directory, low=1, high=3,
                    catalog_db=producer.path, isolation="offline_fixture")
    assert feeder.tick()["created"] == 2
    for raw, expected in ((cdx(), "scope_observed"), (cdx(stamp="20150101010101"), "complete_without_scope")):
        result = fleet.collect(raw)
        assert result["state"] == "complete", result
        item, = (e for e in fleet.pending() if e["manifest"]["batch_id"] in result["accepted"])
        assert item["task"]["action"] == "inspect"
        assert item["manifest"]["binding"]["inspection"] == expected
        assert item["task"]["acquisition"]["limit"] <= native.MAX_INSPECT


def test_small_output_and_empty_result_backpressure(tmp_path):
    fleet = Documents(tmp_path, limits=Limits(records=1, page=1))
    fleet.submit(source("hosts"))
    result = fleet.collect(b"www.first.com\nwww.second.com\n")
    assert result["state"] == "blocked" and result["reason"] == "manifest_page_limit"
    assert not fleet.pending() and not fleet.box.capacity()["used"]
    fleet.submit(source("text"), output_max_bytes=8)
    assert fleet.collect(b"zero")["state"] == "blocked" and not fleet.pending()


@pytest.mark.parametrize("variant", ["ok", "no_scope", "changed", "bounds", "ignored", "weak", "short", "tampered"])
def test_versioned_inspection_prefix_never_becomes_a_complete_zero(tmp_path, monkeypatch, variant):
    import io
    from contextlib import closing, contextmanager

    from test_d140_catalog import HOST, ROUTE, _producer
    from test_source_intake import import_files

    from creeperman.d140.supply import Supply
    from creeperman.source_frontier import Frontier

    cap = native.MAX_INSPECT if variant == "ok" else 64 * 1024
    monkeypatch.setattr(native, "MAX_INSPECT", cap)
    first = cdx(stamp="20150101010101" if variant == "no_scope" else "19990601010101")
    unit = 512 * 1024
    padding = b" " * ((cap-len(first)) % unit) + (b"\n" + b" " * (unit-1)) * ((cap-len(first)) // unit)
    raw = first + padding + b"\n" + cdx("two.org")
    producer = _producer(tmp_path / "metadata", route={**ROUTE, "provider": "provider", "requests_max": 3,
                                                      "bytes_max": 10 * 1024**2})
    with closing(Frontier(producer.path)) as ledger:
        import_files(ledger, {"url": f"https://{HOST}/files/one.cdxj", "size": len(raw),
                              "description": "Historical web archive"}, coverage=None)
        assert producer.project(ledger.db)["feed"]
    fleet = Documents(tmp_path)
    feeder = Supply(fleet.central, producer.directory, low=1, high=3,
                    catalog_db=producer.path, isolation="offline_fixture")
    assert feeder.tick()["created"] == 1
    seen = []

    @contextmanager
    def ranged(url, agent, timeout, *, headers=None):
        if url.endswith("/robots.txt"):
            response = io.BytesIO()
            response.status, response.getheaders = 404, lambda: ()
        else:
            seen.append(headers)
            start, end = (0, cap) if len(seen) == 1 else (cap, len(raw))
            assert headers["Range"] == f"bytes={start}-{end-1}"
            if start:
                assert headers["If-Match"] == '"v1"'
                if variant == "tampered":
                    scratch, = fleet.box.scratch.glob("*.part")
                    with scratch.open("r+b") as stream:
                        stream.write(b"x")
            tag = 'W/"v1"' if variant == "weak" else '"v2"' if start and variant == "changed" else '"v1"'
            response = io.BytesIO(raw[start:end-1] if variant == "short" else raw[start:end])
            response.status = 200 if variant == "ignored" else 206
            total = len(raw) + (variant == "bounds")
            response.getheaders = lambda: [("ETag", tag), ("Content-Length", str(end-start)),
                ("Content-Range", f"bytes {start}-{end-1}/{total}")]
        yield response

    result = fleet.restart(opener=ranged).tick()
    if variant == "ok":
        assert result["state"] == "complete", result
        binding = fleet.pending()[0]["manifest"]["binding"]
        assert binding["input"] == ref(raw) and binding["inspection"] == "scope_observed"
        assert result["cost"]["bytes"] == len(raw) and result["cost"]["requests"] == 3
        assert [r["sha256"] for r in result["cost"]["ranges"]] == [ref(raw[:cap])["sha256"], ref(raw[cap:])["sha256"]]
        assert len(unpack(fleet)) == 3 + (cap-len(first)) // unit
    else:
        assert result["state"] == ("retry" if variant == "short" else "blocked"), result
        assert result["coverage"] == {"start": 1, "end": 1} and not fleet.pending()
        assert "input_verified_bytes" not in result["cost"]
        assert len(seen) == (2 if variant in ("changed", "tampered") else 1)
        if variant == "tampered":
            assert result["reason"] == "range_content_changed"
        if variant in ("no_scope", "changed"):
            assert result["cost"]["bytes"] == cap
            assert result["cost"]["ranges"][0]["sha256"] == ref(raw[:cap])["sha256"]
    assert not list(fleet.box.scratch.iterdir())


@pytest.mark.parametrize("prefix", [b"%PDF-1.4", b"PK\x03\x04", b"\x00"*40])
def test_binary_in_place_of_text_is_not_a_legal_empty_source(tmp_path, prefix):
    fleet = Documents(tmp_path)
    fleet.submit(source("text"))
    event = fleet.collect(prefix + b" no text")
    assert event["reason"] == "unexpected_binary_original" and not event["accepted"]


@pytest.mark.parametrize("fmt", ["periodical", "text", "html"])
def test_new_adapter_alone_cannot_reacquire_a_completed_scope(tmp_path, monkeypatch, fmt):
    fleet = Documents(tmp_path)
    if fmt == "periodical":
        body = b"Issue http://new.com/" + b" " * 2700
        original, md = edition(tmp_path, body)
        materials = (md, body)
    else:
        original = source(fmt)
        materials = (b"<html>https://new.com</html>" if fmt == "html" else b"See https://new.com",)
    submitted = fleet.submit(original)
    assert fleet.collect(*materials)["state"] == "complete"
    old = fleet.pending()[0]
    version = native.version
    monkeypatch.setattr(native, "version", lambda f: "0"*64 if f == fmt else version(f))
    assert fleet.submit(original)["existing"] == [submitted["task_id"]]
    assert fleet.restart().tick()["state"] == "waiting"
    assert fleet.pending()[0]["task"] == old["task"]
    assert unpack(fleet)
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
    assert fleet.submit(original, contract="separate-review-scope")["created"]


@pytest.mark.parametrize("variant", [
    "listed", "unlisted", "off", "forged", "different_item", "same_origin_wrong_item", "other_collection", "robots",
    "alternate", "alt_wrong_dir",
])
def test_item_specific_ia_redirects_remain_inside_the_same_grant(tmp_path, variant):
    from d140_document_support import ROBOTS
    from d140_support import responses

    from creeperman.d140.common import wire

    fleet = Documents(tmp_path, item_servers=variant != "off")
    body = b"Editor https://new.com/" + b" "*2800
    hit, metadata = edition(tmp_path, body)
    server = "ia900001.us.archive.org"
    if variant == "forged":
        server += ".not-archive.example.org"
    parsed = decode(metadata)
    parsed["d1"] = server if variant != "unlisted" else "ia123456.us.archive.org"
    if variant.startswith("alt"):
        parsed.pop("d1")
        folder = "/8/items/issue-1999" if variant == "alternate" else "/0/items/issue-1999"
        row = {"server": server, "dir": folder}
        parsed["alternate_locations"] = {"servers": [row], "workable": [row]}
    if variant == "other_collection":
        parsed["metadata"]["collection"] = ["sim_microfilm"]
    if variant == "same_origin_wrong_item":
        server = "archive.org"
    item = "different" if "item" in variant else hit["edition"]["id"]
    redirect = f"https://{server}/8/items/{item}/issue_djvu.txt"
    robots = (302, {"Location": "https://archive.org/robots.txt"}, b"") if variant == "robots" else ROBOTS
    opener = responses(ROBOTS, (200, {}, wire(parsed)), (302, {"Location": redirect}, b""), robots, (200, {}, body))
    fleet.submit(hit)
    event = fleet.restart(opener=opener).tick()
    if variant in ("listed", "alternate"):
        assert event["state"] == "complete" and event["cost"]["requests"] == 5
        assert unpack(fleet)[0]["record"]["hostname"] == "new.com"
        proof = {}
        entry, = fleet.pending()
        manifest = entry["manifest"]
        list(evidence.records(fleet.box.file(manifest["batch_id"]), entry["task"], manifest, fleet.limits, proof=proof))
        assert proof["edition"]["hosts"] == ["archive.org", server]
        assert manifest["binding"]["url"] == "https://archive.org/download/issue-1999/issue_djvu.txt"
    elif variant == "robots":
        assert event["reason"] == "invalid_robots_redirect" and event["cost"]["requests"] == 4
        assert not fleet.pending()
    else:
        before_body = variant == "other_collection"
        assert event["reason"] == ("periodical_collection_excluded" if before_body else "redirect_outside_grant")
        assert event["cost"]["requests"] == (2 if before_body else 3)
        assert not fleet.pending()
    with database(fleet.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == event["cost"]["requests"]


@pytest.mark.parametrize("policy,second", [("yes", False), (True, True)])
def test_ia_item_servers_require_explicit_single_budget(tmp_path, policy, second):
    from d140_support import KIND

    from creeperman.d140.frontier import Frontier

    service = {"requests": 10, "bytes": 10000000, "window_seconds": 3600, "interval_s": 1}
    providers = {"ia": {**service, "hosts": ["archive.org"], "ia_item_servers": policy}}
    if second:
        providers["mirror"] = {**service, "hosts": ["ia900001.us.archive.org"]}
    with pytest.raises(ValueError, match="IA"):
        Frontier(tmp_path, workers={"w": ["periodical"]}, consumer_id="pc", data_kind=KIND, providers=providers)
