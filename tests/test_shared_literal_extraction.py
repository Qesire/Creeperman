"""Golden extraction and cross-path invariants for the reported failures."""
import hashlib
import io
import json
import random

import pytest

from creeperman.extract import References, text_clues
from creeperman.source_execution import _text, parse_bytes
from creeperman.source_frontier import document_links
from creeperman.source_native_trial import inspect
from creeperman.source_text import LiteralScanner, decoded_chunks


def task(raw, fmt="text", **kwargs):
    return {"schema": "source-execution-v1", "source_id": "synthetic-fixture",
            "origin_family": "fixture-family", "source_url": "https://source.example.org/original",
            "format": fmt, "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}, **kwargs}


def parsed(raw, fmt="text", **kwargs):
    manifest, encoded = parse_bytes(task(raw, fmt, **kwargs), raw)
    rows = [json.loads(line) for line in encoded.splitlines()]
    return manifest, rows


@pytest.mark.parametrize("fmt,content,hosts", [
    ("html", '<a href="https://target.example.org/path">entry</a>', ["target.example.org"]),
    ("html", "<p>https://target.example.org/path</p>", ["target.example.org"]),
    ("html", "<p>www.target.example.org/path</p>", ["www.target.example.org"]),
    ("text", "https://target.example.org/path", ["target.example.org"]),
    ("text", "www.target.example.org/path", ["www.target.example.org"]),
    ("text", "<https://split.example.\norg/path>", ["split.example.org"]),
    ("html", "<p>&lt;https://split.example.\norg/path&gt;</p>", ["split.example.org"]),
    ("text", "HTTPS://target.example.org/path", ["target.example.org"]),
    ("text", "https://split.example.org.", ["split.example.org"]),
    ("text", "www.target.example.org/path and https://other.example.org/",
     ["www.target.example.org", "other.example.org"]),
    ("text", " " * 65510 + "https://www.complete.example.org/path", ["www.complete.example.org"]),
    ("html", '<script>var x="https://script.example.org/path";</script>', []),
    ("html", "<p>https://www.<em>joined</em>.example.org/path</p>", ["www.joined.example.org"]),
])
def test_reported_literals_have_one_shared_host_result(fmt, content, hosts):
    raw = content.encode()
    manifest, rows = parsed(raw, fmt)
    observations = [r["record"] for r in rows if r["record_type"] == "observation"]
    links = [r["record"] for r in rows if r["record_type"] == "source_link"]
    assert [r["hostname"] for r in observations] == hosts
    assert len(links) == len(hosts)
    assert all(r["observed_year"] is None and r["year_evidence_for_target"] is False for r in observations)
    assert manifest["qualified_new_eed"] is None
    trial = inspect(io.BytesIO(raw), task(raw, fmt))
    assert sorted(r["hostname"] for r in trial["content_probe"]["leads"]) == sorted(hosts)
    assert [r["url"] for r in document_links(raw, fmt, task(raw)["source_url"])] == [r["url"] for r in links]


@pytest.mark.parametrize("encoding", ["utf-8", "utf-16", "utf-32", "windows-1252", "mac_roman"])
def test_encoding_equivalence_preserves_context_and_host(encoding):
    raw = "Répertoire https://target.example.org/path".encode(encoding)
    manifest, rows = parsed(raw, charset=encoding)
    row = next(r["record"] for r in rows if r["record_type"] == "observation")
    assert row["hostname"] == "target.example.org"
    assert row["context"] == "Répertoire https://target.example.org/path"
    assert manifest["decode_metadata"]["errors"] == 0
    trial = inspect(io.BytesIO(raw), task(raw, charset=encoding))
    assert [r["hostname"] for r in trial["content_probe"]["leads"]] == ["target.example.org"]


def test_bom_decoding_works_without_a_charset_and_reports_conflict():
    raw = "https://bom.example.org/".encode("utf-16")
    manifest, rows = parsed(raw)
    assert [r["record"]["hostname"] for r in rows if r["record_type"] == "observation"] == ["bom.example.org"]
    assert manifest["decode_metadata"]["basis"] == "bom"
    _, rows = parsed(raw, charset="windows-1252")
    assert any(r["record"].get("reason") == "bom_declared_encoding_conflict" for r in rows)


def test_decoder_errors_are_real_errors_not_literal_replacement_characters():
    valid = "literal \ufffd https://valid.example.org/".encode()
    manifest, rows = parsed(valid)
    assert manifest["decode_metadata"]["errors"] == 0
    assert not [r for r in rows if r["record_type"] == "rejection"]
    invalid = b"bad \xff https://valid.example.org/"
    manifest, rows = parsed(invalid)
    error = next(r["record"] for r in rows if r["record_type"] == "rejection")
    assert error["reason"] == "text_decode_errors"
    assert error["byte_spans"] == [[4, 5]]
    assert manifest["decode_metadata"]["errors"] == 1


def scan_chunks(text, cuts):
    scanner, rows, previous = LiteralScanner(), [], 0
    for end in cuts:
        rows.extend(scanner.feed(text[previous:end]))
        previous = end
    rows.extend(scanner.feed(text[previous:]))
    rows.extend(scanner.finish())
    return rows


def test_every_single_cut_and_random_chunk_partition_keeps_locations_and_context():
    text = "Préface <https://split.exam\nple.org/path> and www.target.example.org/x. Tail " + "z" * 140
    expected = scan_chunks(text, [])
    assert [r.get("hostname") for r in expected] == ["split.example.org", "www.target.example.org"]
    for cut in range(len(text) + 1):
        assert scan_chunks(text, [cut]) == expected
    rng = random.Random(19)
    for _ in range(20):
        assert scan_chunks(text, sorted(rng.sample(range(len(text)), 20))) == expected
    assert scan_chunks(text, list(range(len(text)))) == expected


@pytest.mark.parametrize("encoding", ["utf-8", "utf-16", "utf-32"])
def test_incremental_decode_at_every_byte_boundary(encoding):
    text = "目录 https://target.example.org/ 𝄞"
    raw = text.encode(encoding)
    for size in range(1, 8):
        state = {}
        assert "".join(decoded_chunks(io.BytesIO(raw), encoding, chunk_size=size, diagnostics=state)) == text
        assert state["errors"] == 0 and state["complete"]


def test_ambiguous_wrap_suppresses_prefix_and_explains_coverage():
    raw = b"https://partial.exa\nmple.org/path"
    _, rows = parsed(raw)
    assert not [r for r in rows if r["record_type"] in ("observation", "source_link")]
    assert rows[0]["record"]["reason"] == "ambiguous_literal_line_wrap"
    assert rows[0]["record"]["extraction"]["status"] == "ambiguous"
    trial = inspect(io.BytesIO(raw), task(raw))
    assert not trial["content_probe"]["leads"]
    assert trial["coverage_gaps"]["ambiguous_literal_line_wrap"] == 1


@pytest.mark.parametrize("fmt,content", [
    ("text", "Visit https://example.org.\nnews/archive"),
    ("text", "https://split.example.\norg/path"),
    ("text", "https://example.co\nm/path"),
    ("text", "https://example.co\nm"),
    ("text", "<https://example.org/\nCopyright 1999"),
    ("html", "<p>https://example.co<br>m/path</p>"),
    ("html", "<p>https://example.co<br/>m/path</p>"),
])
def test_layout_cannot_invent_a_joined_or_truncated_hostname(fmt, content):
    raw = content.encode()
    _, rows = parsed(raw, fmt)
    assert not [row for row in rows if row["record_type"] in ("observation", "source_link")]
    assert any(row["record"]["reason"] == "ambiguous_literal_line_wrap" for row in rows)
    trial = inspect(io.BytesIO(raw), task(raw, fmt))
    assert not trial["content_probe"]["leads"]
    assert trial["coverage_gaps"]["ambiguous_literal_line_wrap"]
    if fmt == "text":
        expected = scan_chunks(content, [])
        for cut in range(len(content) + 1):
            assert scan_chunks(content, [cut]) == expected


def test_closed_html_uri_envelope_can_reconstruct_across_a_soft_break():
    _, rows = parsed(b"<p>&lt;https://example.co<br>m/path&gt;</p>", "html")
    row, = [row["record"] for row in rows if row["record_type"] == "observation"]
    assert row["hostname"] == "example.com"
    assert row["extraction"]["reconstruction"][0]["basis"] == "angle_delimited_uri"


def test_invalid_prefix_alone_does_not_authorize_a_guessed_hostname():
    _, rows = parsed(b"https://exam.\nple.org/path")
    assert not [row for row in rows if row["record_type"] in ("observation", "source_link")]
    assert rows[0]["record"]["reason"] == "ambiguous_literal_line_wrap"


def test_html_separate_locations_base_binding_and_resource_identifiers():
    raw = b'''<a href="/path">https://same.example.org/path</a>
       <base href="https://same.example.org/">
       <p>ftp://files.example.org/archive.cdx and 10.1234/fixture</p>'''
    _, rows = parsed(raw, "html")
    obs = [r["record"] for r in rows if r["record_type"] == "observation"]
    assert len(obs) == 2 and {r["hostname"] for r in obs} == {"same.example.org"}
    assert len({tuple(r["position"]) for r in obs}) == 2
    links = [r["record"]["url"] for r in rows if r["record_type"] == "source_link"]
    assert "ftp://files.example.org/archive.cdx" in links
    assert "https://doi.org/10.1234/fixture" in links
    assert all(r["hostname"] != "source.example.org" for r in obs)


def test_html_inline_nodes_and_blocks_keep_distinct_boundaries():
    raw = b"<p>https://www.<em>joined</em>.example.org/path</p><p>www.next.example.org</p>"
    expected = None
    for size in (1, 2, 5, 13, len(raw)):
        refs = References()
        for i in range(0, len(raw), size):
            refs.feed(raw[i:i+size].decode())
        refs.close()
        rows = refs.drain_literals()
        if expected is None:
            expected = rows
        assert rows == expected
    assert [r["hostname"] for r in expected] == ["www.joined.example.org", "www.next.example.org"]


def test_transport_interruption_does_not_finalize_partial_host():
    class Broken(io.BytesIO):
        def read(self, size=-1):
            if self.tell() == len(self.getvalue()):
                raise OSError("transport interrupted")
            return super().read(size)
    raw = b"https://unfinished.exam"
    events, rows = [], []
    with pytest.raises(OSError, match="transport interrupted"):
        for row in _text(Broken(raw), task(raw), lambda phase, values: events.append(values)):
            rows.append(row)
    assert rows == []
    status = next(e["extraction_metadata"] for e in events if "extraction_metadata" in e)
    assert status["pending_continuation"] and not status["complete"]


def test_generic_urls_survive_rule_scope_failure_and_byte_limit():
    from test_text_rules_integration import rule
    spec = rule()
    spec["scope"]["origin_family"] = "different-source"
    raw = b"https://generic.example.org/path"
    _, rows = parsed(raw, text_rule=spec)
    assert [r["record"]["hostname"] for r in rows if r["record_type"] == "observation"] == ["generic.example.org"]
    assert any(r["record"].get("reason") == "text_rule_scope_mismatch" for r in rows)
    spec = rule()
    text = "1999-01-02 https://generic.example.org/path"
    spec["limits"] = {"max_input_bytes": len(text) + 1}
    _, rows = parsed(text.encode("utf-16"), charset="utf-16", text_rule=spec)
    assert [r["record"]["hostname"] for r in rows if r["record_type"] == "observation"] == ["generic.example.org"]
    assert any(r["record"].get("reason") == "text_rule_input_limit_exceeded" for r in rows)


def test_literal_www_keeps_observed_scheme_absent_across_projections():
    _, rows = parsed(b"www.target.example.org/path")
    observed = next(r["record"] for r in rows if r["record_type"] == "observation")
    link = next(r["record"] for r in rows if r["record_type"] == "source_link")
    assert observed["original_url"] is None and observed["kind"] == "literal_www"
    assert link["url"] == "http://www.target.example.org/path"
    assert link["observed_url"] is None and link["query_assumption"] == "http_scheme_for_literal_www"
    assert list(text_clues("www.target.example.org/path", None, "fixture"))[0]["original_url"] is None


def test_long_word_after_line_end_does_not_consume_a_completed_url():
    text = "https://complete.example.org/\n" + "z" * 9000 + " tail"
    expected = scan_chunks(text, [])
    assert [r.get("hostname") for r in expected] == ["complete.example.org"]
    assert scan_chunks(text, list(range(0, len(text), 41))) == expected


def test_oversized_uri_never_emits_a_prefix_even_at_eof():
    text = "https://oversized.example.org/" + "a" * 9000
    rows = scan_chunks(text, list(range(0, len(text), 71)))
    assert len(rows) == 1 and rows[0]["reason"] == "literal_url_limit_exceeded"
    assert rows[0]["extraction"]["sample_truncated"]
    assert not rows[0].get("hostname")
