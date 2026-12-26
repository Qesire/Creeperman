"""Public-parser handoff, raster OCR and negative controls. No source fetches."""
from copy import deepcopy
import hashlib
import shutil
import subprocess

import pytest

from creeperman import source_review
from creeperman.d140 import scan_ocr as so
from creeperman.d140.common import decode, wire
from creeperman.source_execution import parse_bytes
from test_source_pdf import bound_task, pdf, review_pdf

URL = "https://example.org/1999/directory.pdf"
HEADER = "level page_num block_num par_num line_num word_num left top width height conf text".replace(" ", "\t")


def original(root, raw=b"%PDF-1.4\n"):
    path = root / "source.pdf"
    path.write_bytes(raw)
    return path, dict(input_sha256=hashlib.sha256(raw).hexdigest(), source_url=URL)


def tsv(words, *, y=100, confidence=95, step=70, lines=False):
    data = [HEADER]
    for n, word in enumerate(words, 1):
        fields = [5, 1, 1, 1, n if lines else 1, n, step*n, y, 64, 20, confidence, word]
        data.append("\t".join(map(str, fields)))
    return ("\n".join(data) + "\n").encode()


def mock_tools(monkeypatch, *, text=b"", first=None, second=None, encrypted=False):
    calls = []

    def run(args, deadline, **opts):
        calls.append(args)
        if opts.get("version"):
            return b"fixture 1.0\n"
        if args[0] == "pdfinfo":
            return b"Pages: 176\nEncrypted: " + (b"yes" if encrypted else b"no") + b"\n"
        if args[0] == "pdftotext":
            return text
        if args[0] == "pdftoppm":
            return b"P5\n900 1200\n255\n" + b"\xff" * (900 * 1200)
        assert args[0] == "tesseract"
        if "--list-langs" in args:
            return b"eng\n"
        assert opts["image"].startswith(b"P5\n900 1200\n255\n")
        return (first if args[-2] == "3" else second) or tsv([])

    monkeypatch.setattr(so, "_run", run)
    return calls


def test_undated_candidates_all_have_native_selectors_pixel_coordinates_and_source_binding(tmp_path, monkeypatch):
    path, args = original(tmp_path)
    table = tsv(["listing", "http://www.sample.org/a", "www", ".", "spaced", ".", "com"])
    mock_tools(monkeypatch, first=table)
    result = so.scan(path, pages=[2], **args)
    assert not result["publication_authorized"] and result["schema"] == so.SCHEMA
    page, = result["pages"]
    assert page["basis"] == "native_empty" and page["status"] == "review_required"
    assert set(page["ocr_hosts"]) == {"www.sample.org", "www.spaced.com"}
    exact, spaced = [hit["record"] for hit in page["candidates"]]
    assert exact["original_url"] == "http://www.sample.org/a" and exact["ocr"]["box_xyxy"] == [140, 100, 204, 120]
    assert spaced["original_url"] is None and spaced["raw_reference"] == "www . spaced . com"
    assert spaced["ocr"]["repair"] == "authority-space-v1" and spaced["ocr"]["word_rows"] == list(range(4, 9))
    for item in page["candidates"]:
        record = item["record"]
        assert item["selector"] == source_review.directory_entry_selector(record)
        assert record["ocr"]["tsv_sha256"] == hashlib.sha256(table).hexdigest()
        assert record["pdf_page"]["container_input"] == result["input"]
        assert record["pdf_page"]["container_source_url"] == URL
        assert record["observed_year"] is None and not record["year_evidence_for_target"]
        assert record["reference_channels"] == ["ocr"]
        assert record["extraction"]["status"] == "review_required"
        assert record["position"][:3] == ["pdf", 2, "ocr"]
        assert record["locator"].startswith("pdf:page:2:ocr:3:tsv:")


def test_native_page_shortcuts_and_corrupt_text_triggers_are_distinct(tmp_path, monkeypatch):
    path, args = original(tmp_path)
    clean = b"Directory http://www.example.org/"
    calls = mock_tools(monkeypatch, text=clean)
    page, = so.scan(path, pages=[1], **args)["pages"]
    assert page["native_hosts"] == ["www.example.org"] and page["status"] == "native_covered"
    assert not page["passes"] and not any(c[0] in ("tesseract", "pdftoppm") for c in calls)
    for raw in (b"\xffabc", clean + b" http://www.example.orgmissingslash", clean + b"\nwww . example . org"):
        mock_tools(monkeypatch, text=raw, first=tsv(["http://www.example.org/"]))
        page, = so.scan(path, pages=[1], **args)["pages"]
        assert page["basis"] in ("native_damaged", "native_unreadable")
        assert page["ocr_hosts"] == ["www.example.org"]
        assert len(page["passes"]) == (2 if b"orgmissingslash" in raw else 1)


@pytest.mark.parametrize("layout,confidence,expected", [
    ("adaptive", 98, [3]), ("adaptive", 32, [3, 11]), ("both", 98, [3, 11]), ("single", 2, [3])])
def test_pass_budget_and_repeated_footer_keeps_every_witness(tmp_path, monkeypatch, layout, confidence, expected):
    path, args = original(tmp_path)
    mock_tools(monkeypatch, text=b"www.a.org", first=tsv(["www.a.org"], confidence=confidence, y=1130),
               second=tsv(["www.a.org", "www.b.org"], y=1130))
    results = so.scan(path, pages=[3, 8], mode="always", layout=layout, **args)["pages"]
    for page in results:
        assert [x["psm"] for x in page["passes"]] == expected
        assert page["support"]["www.a.org"] == {"psms": expected, "native": True}
        assert all(item["repeated_margin"] == "footer" for item in page["candidates"])
    single, = so.scan(path, pages=[3], mode="always", layout=layout, **args)["pages"]
    assert not any("repeated_margin" in item for item in single["candidates"])


def test_never_join_columns_lines_userinfo_or_fabricate_characters():
    _, labels = so.ocr.load_labels()
    for raw in (tsv(["www.", "foo.com"], lines=True), tsv(["www.", "foo.com"], step=180),
                tsv(["http://x.co", ".uk@invalid.example"]), tsv(["w", "w", "w.", "example.com"]),
                tsv(["me@www.sample.com"]), tsv(["http://x.co", ".uk.invalidsuffix"])):
        assert not list(so._candidates(raw, (900, 1200), labels, {"page_number": 1}, 3))
    for raw in (tsv(["www.example.com"], y=1190), tsv(["www.example.com"], confidence=110), b"broken"):
        with pytest.raises(ValueError):
            list(so._candidates(raw, (900, 1200), labels, {"page_number": 1}, 3))


@pytest.mark.parametrize("change", [
    dict(pages=[0]), dict(pages=[True]), dict(pages=[1, 1]), dict(pages=[177]),
    dict(pages=list(range(1, 34))), dict(edge=50000), dict(timeout=0),
    dict(source_url="https://credentials@example.org/x"), dict(source_url=URL+"#anchor"),
    dict(input_sha256="f"*64), dict(language="missing"), dict(language="--help")])
def test_fail_closed_on_scope_digest_resource_and_tool_mismatch(tmp_path, monkeypatch, change):
    path, args = original(tmp_path)
    mock_tools(monkeypatch)
    with pytest.raises(ValueError):
        so.scan(path, **{**args, "pages": [1], **change})


def test_encrypted_changed_or_timed_out_never_publishes_a_result(tmp_path, monkeypatch):
    path, args = original(tmp_path)
    mock_tools(monkeypatch, encrypted=True)
    with pytest.raises(ValueError, match="encrypted"):
        so.scan(path, pages=[1], **args)
    mock_tools(monkeypatch)
    real = so._run

    def mutate(*values, **kw):
        path.write_bytes(b"different")
        return real(*values, **kw)

    monkeypatch.setattr(so, "_run", mutate)
    with pytest.raises(ValueError, match="digest"):
        so.scan(path, pages=[1], **args)
    monkeypatch.undo()
    with pytest.raises(TimeoutError, match="deadline"):
        so._run(["unused"], 0, limit=20)


def test_real_gap_jsonl_and_continuation_keep_the_original_scope(tmp_path, monkeypatch):
    data = pdf(blank=True)
    path, args = original(tmp_path, data)
    task = bound_task(data)
    _, payload = parse_bytes(task, data)
    row = decode(payload)
    assert row["record"]["reason"] == "pdf_page_without_extractable_text_or_links"
    source = tmp_path / "gaps.jsonl"
    source.write_bytes(payload)
    assert so.gap_pages(source, ref=task["input"], source_url=task["source_url"]) == [1]
    with pytest.raises(ValueError, match="different PDF"):
        so.gap_pages(source, ref=task["input"], source_url=URL)
    # Exercise pagination on a 38-page parser stream with duplicates.
    rows = []
    for number in [1] + list(range(38, 0, -1)):
        clone = deepcopy(row)
        record = clone["record"]
        record["pdf_page"].update(page_number=number, page_index=number-1)
        record["locator"] = f"pdf:page:{number}"
        rows.append(wire(clone))
    source.write_bytes(b"\n".join(rows))
    mock_tools(monkeypatch, text=b"http://www.example.org")
    argv = ["--source", str(path), "--sha256", args["input_sha256"], "--source-url", task["source_url"],
            "--gaps", str(source)]
    covered = []
    for n, remaining, more in [(0, 6, 32), (32, 0, None)]:
        out = tmp_path / f"batch{n}.json"
        so.main(argv + ["--gap-after", str(n), "--out", str(out)])
        result = decode(out.read_bytes())
        assert result["gaps"] == dict(after=n, remaining=remaining, total=38, next_after=more)
        covered.extend(p["page_number"] for p in result["pages"])
    assert covered == list(range(1, 39))


@pytest.mark.skipif(not all(shutil.which(k) for k in ("pdftoppm", "pdfinfo", "pdftotext", "tesseract")),
                    reason="local Poppler and Tesseract binaries required")
def test_actual_render_native_skip_and_tesseract(tmp_path):
    if b"eng" not in subprocess.check_output(["tesseract", "--list-langs"]):
        pytest.skip("English OCR data unavailable")
    raw = review_pdf(printed="http://www.example.org/", uri="http://www.example.org/")
    path, args = original(tmp_path, raw)
    native, = so.scan(path, pages=[1], **args)["pages"]
    assert native["status"] == "native_covered"
    page, = so.scan(path, pages=[1], mode="always", layout="both", **args)["pages"]
    assert len(page["passes"]) == 2 and page["image"]["size_px"][-1] == 2800
    assert "www.example.org" in page["ocr_hosts"]


def test_damaged_scheme_requires_whole_observed_host():
    labels = so.ocr.load_labels()[1]
    for raw in ("hutp://guide.example.org", "hitps:/ /guide.example.org"):
        hit, = so._mentions(raw+"/article", labels)
        assert hit == (0, len(raw), raw, "guide.example.org", None, "damaged-scheme-v1")
    for invalid in ("htp://x.org@host.com", "hup://x.org . uk", "hup://bad..org/",
                    "x@hup://x.org", "hup://x.org:pass@host.com", "hup://x.orgjunk",
                    "hup://x.org中", "hup://x.org\n.uk", "hup://x.org_bad"):
        assert not list(so._mentions(invalid, labels))
    assert len(list(so._mentions("hup://www.example.org/a", labels))) == 1


def test_second_read_remaps_boxes_to_original_and_rejects_cross_row(tmp_path, monkeypatch):
    from creeperman.d140 import scan_lines
    path, args = original(tmp_path)
    calls = mock_tools(monkeypatch, first=tsv(["hup://guide.org"]), second=tsv(["www.test.org", "www.b.org"]))
    mapping = [dict(source_box=[30, 10, 70, 30], target_box=[60, 100, 140, 140])]
    def packed(image, size, lines):
        assert size == (900, 1200) and len(list(lines)) == 1
        return image, size, mapping
    pytest.importorskip("PIL")
    monkeypatch.setattr(scan_lines, "prepare", packed)
    page, = so.scan(path, pages=[1], layout="lines", **args)["pages"]
    assert [p["psm"] for p in page["passes"]] == [3, 6]
    assert page["passes"][1]["mappings"] == mapping
    assert page["render_edge"] == 3300 and page["ocr_hosts"] == ["guide.org", "www.test.org"]
    rec = page["candidates"][1]["record"]
    assert rec["ocr"]["box_xyxy"] == [35, 10, 67, 20]
    assert rec["ocr"]["packed_box_xyxy"] == [70, 100, 134, 120]
    assert rec["ocr"]["packed_sha256"] == page["passes"][1]["image_sha256"]
    assert rec["pdf_page"] == page["image"] and not rec["year_evidence_for_target"]
    assert any("-c" in c and "@" in c[-2] for c in calls)
    monkeypatch.setattr(scan_lines, "prepare", lambda *a: None)
    page, = so.scan(path, pages=[1], layout="lines", edge=2050, **args)["pages"]
    assert page["render_edge"] == 2050 and len(page["passes"]) == 1


def test_image_gap_selection_honors_physical_pages_seen_urls_and_text_density(tmp_path, monkeypatch):
    path, args = original(tmp_path)
    ref = dict(sha256=args["input_sha256"], bytes=path.stat().st_size)
    table = (b"page num type width height color\n---\n"
             b"1 0 image 1500 2000 gray\n2 1 image 1500 2000 gray\n"
             b"3 2 image 1500 2000 gray\n4 3 image 300 320 gray\n5 4 mask 2000 2000 gray\n")
    texts = [b"page 1", b"printed 2000", b"x"*257, b"page 4", b"page 5"]
    def run(argv, deadline, **opts):
        if argv[0] == "pdfimages":
            return table
        if argv[0] == "pdfinfo":
            return b"Pages: 5\nEncrypted: no\n"
        assert argv[0] == "pdftotext"
        return b"\f".join(texts) + b"\f"
    monkeypatch.setattr(so, "_run", run)
    assert so.image_gaps(path, ref, {1}, 100) == [2]
    texts.pop()
    with pytest.raises(ValueError, match="text inventory"):
        so.image_gaps(path, ref, {1}, 100)
    with pytest.raises(ValueError, match="digest"):
        so.image_gaps(path, dict(ref, sha256="0"*64), set(), 100)


def test_gap_cli_recovers_only_unobserved_scan_pages_when_opted_in(tmp_path, monkeypatch):
    data = review_pdf(printed="http://www.example.org/", uri="http://www.example.org/")
    path, args = original(tmp_path, data)
    task = bound_task(data)
    _, payload = parse_bytes(task, data)
    gaps = tmp_path / "source.jsonl"
    gaps.write_bytes(payload)
    mock_tools(monkeypatch, text=b"print stamp", first=tsv(["www.example.com"]))
    def extra(source, ref, observed, deadline):
        assert observed == {1} and ref == task["input"]
        return [2, 3]
    monkeypatch.setattr(so, "image_gaps", extra)
    argv = ["--source", str(path), "--sha256", args["input_sha256"], "--source-url", task["source_url"],
            "--gaps", str(gaps), "--gap-limit", "1", "--out", str(tmp_path/"result.json")]
    with pytest.raises(SystemExit):
        so.main(argv)
    so.main(argv+["--image-gaps"])
    result = decode((tmp_path/"result.json").read_bytes())
    assert result["gaps"] == dict(total=2, after=0, remaining=1, next_after=2,
                                  image_gaps=2, selected_image_gaps=[2])
    page, = result["pages"]
    assert page["page_number"] == 2 and page["ocr_hosts"] == ["www.example.com"]
