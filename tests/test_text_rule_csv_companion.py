"""A text rule accompanies native CSV extraction over one decoded stream."""
from contextlib import closing
from copy import deepcopy
import io
import json

import pytest

from creeperman.core import canonical
from creeperman.media_reader import MediaError
from creeperman.parser_factory import tasks, text_qa, text_rules, workbench
from creeperman.source_execution import _member_parsed, parse_bytes
from creeperman.source_native_trial import inspect
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_text_factory_flow import expected
from test_text_rules_integration import rule, task


def csv_rule():
    spec = rule()
    spec["channel"]["fields"]["url"]["pattern"] = r'"(https?://[^\"]+)"'
    return spec


def document(host="example.org", stamp="1999-01-02", separator=","):
    return separator.join(("url", "capture_date", "status", "mime", "notes")) + "\r\n" + separator.join((
        '"https://' + host + '/path"', stamp, "200", "text/html", '"café www.related.example.net"')) + "\r\n"


class ForwardOnly:
    """A borrowed, bounded reader that cannot rewind or fetch a second copy."""
    def __init__(self, raw, fragment=7, error=None):
        self.raw, self.fragment, self.offset, self.error = raw, fragment, 0, error
        self.closed = False

    def read(self, amount):
        assert amount >= 0
        if self.error is not None and self.offset == len(self.raw):
            raise self.error
        end = min(len(self.raw), self.offset + min(amount, self.fragment))
        value = self.raw[self.offset:end]
        self.offset = end
        return value

    def seek(self, *args):
        raise AssertionError("companion must not seek the original")

    def close(self):
        self.closed = True


def parsed(stream, supplied):
    reports = []
    rows = list(_member_parsed(stream, supplied, lambda phase, value: reports.append(deepcopy(value))))
    return rows, reports


def native(rows):
    return [(kind, row) for kind, row in rows if kind in ("observation", "source_link")
            and row.get("kind") != "text_rule_reference"]


@pytest.mark.parametrize("fmt,separator", [("csv", ","), ("tsv", "\t")])
@pytest.mark.parametrize("encoding,charset", [("utf-8", None), ("utf-16", None), ("cp1252", "windows-1252")])
def test_native_fields_and_rule_offsets_share_one_decoder(fmt, separator, encoding, charset, monkeypatch):
    pytest.importorskip("re2")
    from creeperman import source_csv

    text = document(separator=separator)
    raw = text.encode(encoding)
    supplied = task(raw, source_url=f"https://source.example.org/captures.{fmt}", charset=charset)
    baseline, _ = parsed(io.BytesIO(raw), supplied)
    decode_calls = []
    decoder = source_csv.decoded_chunks

    def counted(stream, *args, **kwargs):
        decode_calls.append(stream)
        yield from decoder(stream, *args, **kwargs)

    monkeypatch.setattr(source_csv, "decoded_chunks", counted)
    stream = ForwardOnly(raw, fragment=1)
    actual, reports = parsed(stream, {**supplied, "text_rule": csv_rule()})
    assert native(actual) == baseline
    assert decode_calls == [stream] and stream.offset == len(raw) and not stream.closed
    capture = next(row for kind, row in actual if row.get("kind") == "capture_index_hint")
    assert capture["observed_year"] == 1999 and capture["capture_status"] == "200"
    assert capture["capture_mimetype"] == "text/html" and capture["csv_record"]["capture_column"] == "capture_date"
    assert capture["csv_record"]["physical_line_start"] == capture["csv_record"]["physical_line_end"] == 2
    references = [row for kind, row in actual if kind == "observation" and row.get("kind") == "csv_reference"]
    assert len(references) == 1 and references[0]["csv_record"]["column_name"] == "notes"
    assert references[0]["observed_year"] is None
    semantic, = [row for kind, row in actual if row.get("kind") == "text_rule_reference"]
    assert semantic["hostname"] == "example.org" and semantic["observed_year"] is None
    assert semantic["year_evidence_for_target"] is False and semantic["dates"][0]["subject"] == "document"
    for evidence in semantic["field_evidence"].values():
        assert text[evidence["character_start"]:evidence["character_end"]] == evidence["raw_value"]
    assert semantic["locator"] == "document:line:2"
    assert not any(row.get("kind") in ("text_url", "literal_www") for _, row in actual)
    metadata = next(value["decode_metadata"] for value in reversed(reports) if "decode_metadata" in value)
    assert metadata["input_bytes"] == len(raw) and metadata["complete"] is True
    assert next(value["csv_metadata"] for value in reversed(reports) if "csv_metadata" in value)["capture_rows"] == 1


@pytest.mark.parametrize("failure,reason", [("invalid", "text_rule_invalid"), ("oversized", "text_rule_input_limit_exceeded"),
    ("scope", "text_rule_scope_mismatch"), ("binding", "text_rule_release_mismatch"),
    ("engine", "text_rule_contract_failure")])
def test_companion_failure_keeps_native_capture_and_literal_evidence(failure, reason, monkeypatch):
    raw = document().encode()
    supplied = task(raw, source_url="https://source.example.org/captures.csv")
    baseline, _ = parsed(io.BytesIO(raw), supplied)
    spec = csv_rule()
    if failure == "invalid":
        spec["channel"]["fields"]["url"]["pattern"] = "("
    elif failure == "oversized":
        spec["limits"] = {"max_input_bytes": 16}
    elif failure == "scope":
        spec["scope"]["origin_family"] = "unrelated-family"
    elif failure == "binding":
        supplied["text_rule_release"] = {"schema": "not-a-release"}
    else:
        monkeypatch.setattr(text_rules, "_linear", None)
    actual, _ = parsed(ForwardOnly(raw), {**supplied, "text_rule": spec})
    assert native(actual) == baseline
    assert any(kind == "rejection" and row["reason"] == reason for kind, row in actual)
    assert not any(row.get("kind") == "text_rule_reference" for _, row in actual)


def test_csv_error_before_eof_never_runs_rule_on_a_partial_body():
    raw = document().encode() + b'"https://broken.example.org/"x,broken\r\n' + b"tail\r\n" * 100
    stream = ForwardOnly(raw, fragment=1)
    rows, reports = parsed(stream, task(raw, source_url="https://source.example.org/captures.csv", text_rule=csv_rule()))
    assert any(row.get("kind") == "capture_index_hint" for _, row in rows)
    reasons = [row["reason"] for kind, row in rows if kind == "rejection"]
    assert "csv_record_unreadable" in reasons and "text_rule_input_incomplete" in reasons
    assert stream.offset < len(raw) and not stream.closed
    assert not any(row.get("kind") == "text_rule_reference" for _, row in rows)
    assert next(value["csv_metadata"] for value in reversed(reports) if "csv_metadata" in value)["complete"] is False


def test_csv_unclosed_record_at_decoded_eof_does_not_run_companion():
    raw = document().encode() + b'"https://unclosed.example.org/path,1999-01-02\r\n'
    rows, reports = parsed(ForwardOnly(raw, fragment=1), task(raw,
        source_url="https://source.example.org/captures.csv", text_rule=csv_rule()))
    assert any(row.get("kind") == "capture_index_hint" for _, row in rows)
    assert not any(row.get("kind") == "text_rule_reference" for _, row in rows)
    assert {"csv_record_unreadable", "text_rule_input_incomplete"} <= {
        row["reason"] for kind, row in rows if kind == "rejection"}
    assert next(value["decode_metadata"] for value in reversed(reports) if "decode_metadata" in value)["complete"] is True
    assert next(value["csv_metadata"] for value in reversed(reports) if "csv_metadata" in value)["complete"] is False


@pytest.mark.parametrize("error_type", [MediaError, ConnectionResetError])
def test_original_transport_errors_propagate_without_rule_flush(error_type):
    raw = document().encode() + b"unfinished"
    failure = error_type("synthetic original interrupted")
    stream = ForwardOnly(raw, fragment=1, error=failure)
    supplied = task(raw, source_url="https://source.example.org/captures.csv", text_rule=csv_rule())
    rows = []
    with pytest.raises(error_type) as caught:
        for row in _member_parsed(stream, supplied, lambda *args: None):
            rows.append(row)
    assert caught.value is failure and not stream.closed
    assert any(row.get("kind") == "capture_index_hint" for _, row in rows)
    assert not any(row.get("kind") == "text_rule_reference" for _, row in rows)


def test_nested_csv_retains_member_path_locator_and_native_inspection():
    pytest.importorskip("re2")
    raw = document(separator="\t").encode()
    spec = csv_rule()
    spec["scope"]["member_pattern"] = "records/*.tsv"
    supplied = task(raw, source_url="https://source.example.org/container.zip", text_rule=spec,
        archive_member={"member_name": "records/captures.tsv"}, record_locator="zip:records/captures.tsv")
    rows, _ = parsed(ForwardOnly(raw), supplied)
    capture = next(row for _, row in rows if row.get("kind") == "capture_index_hint")
    semantic = next(row for _, row in rows if row.get("kind") == "text_rule_reference")
    assert capture["locator"] == "zip:records/captures.tsv:tsv-row:2"
    assert semantic["locator"] == "zip:records/captures.tsv:line:2"
    trial = inspect(io.BytesIO(raw), supplied)
    assert trial["evidence"]["year"] == 1999 and trial["evidence"]["csv_record"] == capture["csv_record"]


def csv_expected(text, hostname, stamp):
    """Adapt independently labeled semantic fields to fixed CSV coordinates."""
    label = expected(hostname, stamp)
    row = label["records"][0]
    row["locator"], row["record_ordinal"] = "document:line:2", 2
    row["dates"][0]["locator"] = row["locator"] + ":field:date"
    for name, field in row["field_evidence"].items():
        start = text.index(field["raw_value"])
        field.update(locator=row["locator"] + ":field:" + name,
                     character_start=start, character_end=start + len(field["raw_value"]))
    url = row["field_evidence"]["url"]
    row["extraction"].update(character_start=url["character_start"], character_end=url["character_end"],
                             fragments=[[url["character_start"], url["character_end"]]])
    label["skipped"] = [{"locator": "document:line:1", "reason": "missing required field: url"}]
    return label


def test_release_adoption_and_claim_keep_native_csv_evidence(tmp_path):
    pytest.importorskip("re2")
    spec, corpora = csv_rule(), {}
    source_url = "https://source.example.org/captures.csv"
    for split, host, stamp in (("train", "example.org", "1999-01-02"), ("holdout", "example.net", "2000-02-03")):
        text = document(host, stamp)
        (tmp_path / (split + ".csv")).write_bytes(text.encode("utf-16"))
        (tmp_path / (split + ".expected.json")).write_bytes(canonical(csv_expected(text, host, stamp)))
        corpora[split] = tmp_path / (split + ".json")
        corpora[split].write_bytes(canonical({"schema": workbench.CORPUS_SCHEMA, "corpus_kind": "synthetic_fixture",
            "labeler": "independent-" + split, "cases": [{"id": split, "group": split + "-independent",
                "split": split, "source_url": source_url, "input": split + ".csv", "expected": split + ".expected.json"}]}))
    release = text_qa.evaluate_release(spec, corpora["train"], corpora["holdout"])
    assert release["passed"]
    raw = (tmp_path / "train.csv").read_bytes()
    supplied = target_task(task(raw, source_url=source_url, data_kind="synthetic_fixture"))
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        job, _ = queue.enqueue(supplied)
        assert tasks.adopt_text(queue, job, spec, release)["adopted"]
        claimed, = queue.claim("csv-companion-worker", 1, ["text"], "csv-companion-claim")["items"]
        manifest, output = parse_bytes(claimed["task"], raw)
        records = [json.loads(line)["record"] for line in output.splitlines()]
        capture, = [row for row in records if row.get("kind") == "capture_index_hint"]
        semantic, = [row for row in records if row.get("kind") == "text_rule_reference"]
        assert capture["observed_year"] == 1999 and capture["csv_record"]["url_column"] == "url"
        assert semantic["observed_year"] is None and semantic["year_evidence_for_target"] is False
        assert manifest["csv_metadata"]["capture_rows"] == 1
        assert manifest["decode_metadata"]["encoding"] == "utf-16"
        assert not any(row.get("reason") == "text_rule_release_mismatch" for row in records)
        stale = {**claimed["task"], "charset": "windows-1252"}
        _, rejected = parse_bytes(stale, raw)
        records = [json.loads(line)["record"] for line in rejected.splitlines()]
        assert any(row.get("kind") == "capture_index_hint" for row in records)
        assert any(row.get("reason") == "text_rule_release_mismatch" for row in records)
        assert not any(row.get("kind") == "text_rule_reference" for row in records)
