"""Bounded local second pass on selected retained PDF pages.

Only the operator supplies the original, page scope and digest. The default
worker and its immutable text/annotation evidence stay unchanged. The new
channel produces private, undated review candidates, never automatic awards.
Requires Poppler CLI and Tesseract 5 with the requested language installed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

from ..core import host
from ..source_network import public_url
from ..source_review import directory_entry_selector
from ..source_text import literal_rows
from . import ocr, periodical_v3
from .common import MIB, checked, decode, digest, integer, require, save

SCHEMA = "d140.pdf-scan-ocr.v1"
MAX_PAGES = 32
MAX_CANDIDATES = 4096
MAX_LINE = 8192
_DAMAGED_SCHEME = re.compile(
    r"(?:^|(?<=[\s(]))(?:h[ieu]tp|h[ut]p)s?:/ */ *([a-z0-9.-]{1,253})(?=[/?#]|$|\s(?!\s*[.@:]))",
    re.I | re.ASCII,
)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def gap_pages(path, *, ref, source_url, observed=None):
    """Read the ordinary standalone PDF parser's rejected rows, not media members."""
    selected = set()
    with Path(path).open("rb") as stream:
        for line in iter(lambda: stream.readline(MIB + 1), b""):
            require(len(line) <= MIB, "oversize parser row")
            row = decode(line)
            require(row["input"] == ref and row["source_url"] == source_url, "different PDF parser input")
            if observed is not None and row["record_type"] == "observation":
                binding = row["record"]["pdf_page"]
                require(binding["container_input"] == ref and binding["container_source_url"] == source_url
                        and binding.get("member_locator") is None, "unbound PDF observation")
                observed.add(integer(binding["page_number"], 1, 100000))
            if row["record_type"] != "rejection":
                continue
            record = row["record"]
            if record.get("reason") not in ("pdf_page_without_extractable_text_or_links",
                                            "pdf_page_without_web_references"):
                continue
            binding = record["pdf_page"]
            n = integer(binding["page_number"], 1, 100000)
            require(binding["container_input"] == ref and binding["container_source_url"] == source_url
                    and binding.get("member_locator") is None and record["locator"] == f"pdf:page:{n}"
                    and record["ocr_performed"] is False, "unbound PDF gap")
            selected.add(n)
    return sorted(selected)


def _page_count(source, deadline):
    header = _run(["pdfinfo", source], deadline, limit=128*1024)
    counts = re.findall(rb"(?m)^Pages:[ \t]+(\d+)[ \t]*\r?$", header)
    require(re.findall(rb"(?m)^Encrypted:[ \t]+(\w+)", header) == [b"no"]
            and len(counts) == 1, "encrypted PDF or invalid page")
    return int(counts[0])


def image_gaps(path, ref, observed, deadline):
    """Optional sparse text + large raster probe, including pages with printer slugs."""
    path = Path(path).absolute()
    checked(path, integer(ref["bytes"], 1, 256*MIB), digest(ref["sha256"]))
    source = str(path)
    count = integer(_page_count(source, deadline), 1, 100000)
    inventory = _run(["pdfimages", "-list", source], deadline, limit=4*MIB)
    lines = inventory.splitlines()
    require(lines and lines[0].split()[:5] == [b"page", b"num", b"type", b"width", b"height"],
            "invalid PDF image inventory")
    large = set()
    for line in lines[2:]:
        row = line.split()
        require(len(row) >= 5, "invalid PDF image row")
        if row[2] == b"image" and int(row[3])*int(row[4]) >= 1_000_000:
            large.add(integer(int(row[0]), 1, count))
    large.difference_update(observed)
    if not large:
        return []
    # Poppler emits one form feed per physical page, including blanks.
    # Reject a different page count instead of shifting the OCR locators.
    raw = _run(["pdftotext", "-enc", "UTF-8", "-layout", source, "-"], deadline, limit=8*MIB)
    pages = raw.decode("utf-8").split("\f")
    require(len(pages) == count+1 and not pages[-1].strip(), "unbound PDF text inventory")
    return sorted(n for n in large if sum(not c.isspace() for c in pages[n-1]) <= 256)


def _run(args, deadline, *, limit, image=None, version=False):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("OCR deadline")
    # Never buffer arbitrary Poppler diagnostics or unbounded OCR output in RAM.
    # On Linux limit address space and file writes in the child, without preexec_fn.
    helper = Path(args[0]).name
    if launcher := shutil.which("prlimit"):
        args = [launcher, "--as=" + str(1024*MIB), "--fsize=" + str(limit), "--", *args]
    with tempfile.TemporaryFile() as out:
        try:
            outcome = subprocess.run(args, input=image, stdin=subprocess.DEVNULL if image is None else None,
                                     stdout=out, stderr=subprocess.STDOUT if version else subprocess.DEVNULL,
                                     timeout=remaining,
                                     env=dict(os.environ, LC_ALL="C", OMP_THREAD_LIMIT="1"))
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError("OCR deadline") from exc
        require(outcome.returncode == 0, f"{helper} failed with status {outcome.returncode}")
        require(out.tell() <= limit, "oversize PDF helper response")
        out.seek(0)
        return out.read(limit + 1)


def _mentions(line, labels):
    """Suppress truncated literals inside a split authority, even when repair fails."""
    body = line.encode("utf-8")
    spans = periodical_v3.spans(body, labels)
    starts = dict(zip(spans[::2], spans[1::2]))
    matches = []
    for item in periodical_v3.repairs(body, {"source_file": "tsv"}, labels, ranges=spans):
        pos = item["byte_offset"]
        start = len(body[:pos].decode())
        end = starts[pos]
        if end < len(body) and body[end] >= 128:
            continue
        raw = item["raw_token"]
        matches.append((start, start + len(raw), raw, item["hostname"], None, item["repair"]))
    for item in literal_rows(line, channel="scan_ocr"):
        detail = item["extraction"]
        if (detail["status"] != "accepted" or detail["reconstruction"]
                or item["kind"] not in ("text_url", "literal_www")):
            continue
        start, end = detail["character_start"], detail["character_end"]
        if spans:
            a, b = len(line[:start].encode()), len(line[:end].encode())
            if any(i < b and j > a for i, j in starts.items()):
                continue
        matches.append((start, end, item["raw_reference"], item["hostname"], item["original_url"], None))
    # A misread protocol can hide an intact non-www authority. Keep the
    # original spelling, never invent a scheme, suffix, dot or label.
    for token in _DAMAGED_SCHEME.finditer(line):
        if any(start < token.end() and end > token.start() for start, end, *_ in matches):
            continue
        try:
            name = host(token[1])
        except ValueError:
            continue
        if name.rsplit(".", 1)[-1].encode("ascii") in labels:
            matches.append((token.start(), token.end(), token[0], name, None, "damaged-scheme-v1"))
    yield from sorted(matches)


def _lines(tsv, width, height):
    """Do not reconstruct authorities across OCR lines or large inter-column gaps."""
    prior = None
    words = []
    size = 0
    rows = iter(tsv.decode("utf-8").splitlines())
    require(next(rows, "").split("\t") == [
        "level", "page_num", "block_num", "par_num", "line_num", "word_num",
        "left", "top", "width", "height", "conf", "text"], "invalid OCR TSV schema")
    for n, line in enumerate(rows, 2):
        fields = line.split("\t", 11)
        require(len(fields) == 12, "invalid OCR row")
        if fields[0] != "5" or not fields[11].strip():
            continue
        group = tuple(map(int, fields[1:5]))
        x, y, w, h = map(int, fields[6:10])
        confidence = float(fields[10])
        require(group[0] == 1 and 0 <= x < x+w <= width and 0 <= y < y+h <= height
                and 0 <= confidence <= 100, "invalid OCR coordinates")
        if words and (group != prior or x - words[-1][4] > 2 * h):
            yield words
            words, size = [], 0
        prior = group
        size += bool(words)
        word = fields[11]
        words.append((size, size + len(word), x, y, x+w, y+h, confidence, n, word))
        size += len(word)
        require(size <= MAX_LINE, "oversize OCR line")
    if words:
        yield words


def _candidates(tsv, size, labels, binding, psm):
    page = binding["page_number"]
    tsv_hash = _sha(tsv)
    for words in _lines(tsv, *size):
        line = " ".join(w[-1] for w in words)
        for start, end, raw, hostname, url, repair in _mentions(line, labels):
            hit = [w for w in words if w[0] < end and w[1] > start]
            require(hit and line[start:end] == raw, "different OCR spelling")
            box = [min(w[2] for w in hit), min(w[3] for w in hit),
                   max(w[4] for w in hit), max(w[5] for w in hit)]
            position = ["pdf", page, "ocr", psm, hit[0][7], start, end]
            locator = f"pdf:page:{page}:ocr:{psm}:tsv:{hit[0][7]}:char:{start}"
            witness = dict(tsv_sha256=tsv_hash, word_rows=[w[7] for w in hit], box_xyxy=box,
                           confidence_min=min(w[6] for w in hit), repair=repair, psm=psm)
            record = dict(kind="pdf_ocr_candidate", locator=locator, position=position, hostname=hostname,
                          original_url=url, raw_reference=raw, pdf_page=binding, ocr=witness,
                          context=line[max(0, start-120):end+120], reference_channels=["ocr"],
                          observed_year=None, year_evidence_for_target=False,
                          extraction={"status": "review_required", "channel": SCHEMA})
            yield dict(record=record, selector=directory_entry_selector(record))


def _native(source, number, deadline, labels):
    try:
        raw = _run(["pdftotext", "-enc", "UTF-8", "-layout", "-f", number, "-l", number,
                    source, "-"], deadline, limit=MIB)
        text = raw.decode("utf-8")
    except (ValueError, FileNotFoundError):
        return None, [], "native_unreadable"
    hosts = set()
    damaged = "\ufffd" in text or "\x00" in text
    for line in text.splitlines():
        if len(line) > MAX_LINE:
            damaged = True
            continue
        found = list(_mentions(line, labels))
        if not found and re.search(r"(?i)https?\s*:\s*/|\bwww\s*\.", line):
            damaged = True
        for _, _, _, name, _, repair in found:
            # Unknown suffixes can signal a lost slash in a bad text layer.
            # Keep the observed spelling. Only use the signal to request OCR.
            if name.rsplit(".", 1)[-1].encode("ascii") not in labels:
                damaged = True
            if repair:
                damaged = True
            else:
                hosts.add(name)
    reason = ("native_empty" if not text.strip() else "native_damaged" if damaged
              else "native_covered" if hosts else "native_no_targets")
    return _sha(raw), sorted(hosts), reason


def _page(source, ref, source_url, n, deadline, labels, mode, edge, language, remaining, layout, engines):
    native_hash, native_hosts, basis = _native(source, str(n), deadline, labels)
    info = dict(page_number=n, native_sha256=native_hash, native_hosts=native_hosts,
                basis=basis, candidates=[], passes=[], ocr_hosts=[], support={})
    if basis == "native_covered" and mode == "auto":
        return dict(info, status="native_covered")
    if "tesseract" not in engines:
        available = _run(["tesseract", "--list-langs"], deadline, limit=65536).decode().splitlines()
        require(set(language.split("+")) <= set(available), "requested OCR language unavailable")
        engines["tesseract"] = _run(["tesseract", "--version"], deadline, limit=65536,
                                     version=True).decode().splitlines()[0]
        engines["pdftoppm"] = _run(["pdftoppm", "-v"], deadline, limit=65536,
                                    version=True).decode().splitlines()[0]
    # Avoid throwing away thin strokes on letter-size 300 dpi facsimiles.
    # Keep the cheaper pass on damaged but partially readable text layers.
    if edge is None:
        edge = 3300 if basis in ("native_empty", "native_no_targets", "native_unreadable") else 2800
    info["render_edge"] = edge
    image = _run(["pdftoppm", "-gray", "-scale-to", str(edge), "-f", str(n), "-l", str(n),
                  "-singlefile", source], deadline, limit=edge*edge+128)
    header = re.match(rb"P5\s+(\d+)\s+(\d+)\s+255\s", image)
    require(header, "invalid PGM header")
    w, h = map(int, header.groups())
    require(0 < w <= edge and 0 < h <= edge and len(image) == header.end()+w*h, "invalid page size")
    binding = dict(container_input=ref, container_source_url=source_url, page_number=n, page_index=n-1,
                   image_sha256=_sha(image), size_px=[w, h])
    info["image"] = binding
    size = (w, h)
    for psm in ((3, 6) if layout == "lines" else (3, 11)):
        flags = []
        audit = dict(psm=psm)
        if psm == 6:
            from . import scan_lines
            packed = scan_lines.prepare(image, size, _lines(tsv, *size))
            if packed is None:
                break
            import PIL
            engines["pillow"] = PIL.__version__
            image, size, mappings = packed
            alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789./:~_-@"
            flags = ["-c", "tessedit_char_whitelist="+alphabet]
            audit.update(layout="url-lines-v1", image_sha256=_sha(image), size_px=list(size),
                         mappings=mappings, alphabet=alphabet)
        tsv = _run(["tesseract", "stdin", "stdout", "-l", language, "--psm", str(psm), *flags, "tsv"],
                   deadline, image=image, limit=4*MIB)
        info["passes"].append(dict(audit, tsv_sha256=_sha(tsv)))
        for entry in _candidates(tsv, size, labels, binding, psm):
            if psm == 6:
                witness = entry["record"]["ocr"]
                src_box = scan_lines.remap(witness["box_xyxy"], mappings)
                if src_box is None:
                    continue
                witness.update(packed_box_xyxy=witness["box_xyxy"], box_xyxy=src_box,
                               packed_sha256=audit["image_sha256"])
            require(len(info["candidates"]) < remaining, "OCR candidate limit")
            info["candidates"].append(entry)
            name = entry["record"]["hostname"]
            support = info["support"].setdefault(name, dict(psms=[], native=name in native_hosts))
            if psm not in support["psms"]:
                support["psms"].append(psm)
        if layout == "single":
            break
        if layout == "adaptive" and info["candidates"] and all(
            item["record"]["ocr"]["confidence_min"] >= 65
            and not item["record"]["ocr"]["repair"]
            and item["record"]["hostname"].rsplit(".", 1)[-1].encode("ascii") in labels
            for item in info["candidates"]
        ) and set(native_hosts).issubset(info["support"]):
            break
    info["ocr_hosts"] = sorted(info["support"])
    return dict(info, status="review_required" if info["candidates"] else "no_ocr_targets")


def _margin_hints(pages):
    """Flag repeated running matter by page, never by OCR pass or rank."""
    seen = {}
    hits = []
    for page in pages:
        for entry in page["candidates"]:
            record = entry["record"]
            _, y1, _, y2 = record["ocr"]["box_xyxy"]
            height = record["pdf_page"]["size_px"][1]
            side = "header" if y2 <= 0.08 * height else "footer" if y1 >= 0.92 * height else None
            if side:
                key = side, record["hostname"]
                seen.setdefault(key, set()).add(page["page_number"])
                hits.append((key, entry))
    for key, entry in hits:
        if len(seen[key]) >= 2:
            entry["repeated_margin"] = key[0]


def scan(path, *, pages, input_sha256, source_url, mode="auto", language="eng", edge=None, timeout=90,
         layout="adaptive", deadline=None):
    """Read only explicitly selected pages. Timeout is shared by the whole batch."""
    end = time.monotonic() + integer(timeout, 1, 600)
    deadline = end if deadline is None else min(end, deadline)
    require(mode in ("auto", "always") and re.fullmatch(r"[a-zA-Z0-9_]{1,32}(?:\+[a-zA-Z0-9_]{1,32}){0,2}",
                                                         language), "invalid OCR mode or language")
    require(layout in ("adaptive", "both", "single", "lines"), "invalid layout")
    if edge is not None:
        integer(edge, 800, 4096)
    require(isinstance(pages, (list, tuple)) and 1 <= len(pages) <= MAX_PAGES, "select 1 to 32 PDF pages")
    selected = [integer(n, 1, 100000) for n in pages]
    require(len(set(selected)) == len(selected), "duplicate PDF page")
    require(public_url(source_url) == source_url and len(source_url) <= 4096
            and "\\" not in source_url and source_url.isprintable(), "use exact canonical public source URL")
    path = Path(path).absolute()
    ref = dict(bytes=integer(path.stat().st_size, 1, 256*MIB), sha256=digest(input_sha256))
    checked(path, ref["bytes"], ref["sha256"])
    with path.open("rb") as stream:
        require(stream.read(5) == b"%PDF-", "not a PDF")
    label_hash, labels = ocr.load_labels()
    require(max(selected) <= _page_count(str(path), deadline), "encrypted PDF or invalid page")
    engines = dict(pdfinfo=_run(["pdfinfo", "-v"], deadline, limit=65536,
                                version=True).decode().splitlines()[0])
    if shutil.which("pdftotext"):
        engines["pdftotext"] = _run(["pdftotext", "-v"], deadline, limit=65536,
                                     version=True).decode().splitlines()[0]
    outputs = []
    remaining = MAX_CANDIDATES
    for n in selected:
        result = _page(str(path), ref, source_url, n, deadline, labels, mode, edge, language, remaining,
                       layout, engines)
        remaining -= len(result["candidates"])
        outputs.append(result)
    checked(path, ref["bytes"], ref["sha256"])
    _margin_hints(outputs)
    return dict(schema=SCHEMA, source_url=source_url, input=ref, mode=mode, language=language,
                labels_sha256=label_hash, edge=edge, pages=outputs, publication_authorized=False,
                engines=engines, layout=layout)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--source-url", required=True)
    parser.add_argument("--sha256", required=True)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--pages", type=int, nargs="+")
    choice.add_argument("--gaps", type=Path, help="original PDF parser result JSONL")
    parser.add_argument("--image-gaps", action="store_true",
                        help="with --gaps include large scans containing only sparse print metadata")
    parser.add_argument("--gap-after", type=int, help="resume after this physical page number")
    parser.add_argument("--gap-limit", type=int, help="number of rejected pages in this batch (max 32)")
    parser.add_argument("--layout", choices=("adaptive", "both", "single", "lines"), default="adaptive")
    parser.add_argument("--language", default="eng")
    parser.add_argument("--edge", type=int, help="override automatic longest edge (800 to 4096 pixels)")
    parser.add_argument("--timeout", type=int, default=90)
    parser.add_argument("--mode", choices=("auto", "always"), help="default always for --gaps, auto for --pages")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    deadline = time.monotonic() + integer(args.timeout, 1, 600)
    ref = dict(bytes=args.source.stat().st_size, sha256=digest(args.sha256))
    cursor = None
    pages = args.pages
    if args.gaps:
        after = integer(args.gap_after if args.gap_after is not None else 0, 0, 100000)
        limit = integer(args.gap_limit if args.gap_limit is not None else MAX_PAGES, 1, MAX_PAGES)
        observed = set() if args.image_gaps else None
        gaps = gap_pages(args.gaps, ref=ref, source_url=args.source_url, observed=observed)
        if args.image_gaps:
            additional = set(image_gaps(args.source, ref, observed, deadline)).difference(gaps)
            gaps = sorted(set(gaps) | additional)
        available = [n for n in gaps if n > after]
        pages = available[:limit]
        if not pages:
            parser.error("no remaining PDF gaps" + ("" if args.image_gaps else
                         " (use --image-gaps to also check image pages with sparse text)"))
        cursor = dict(total=len(gaps), after=after, remaining=len(available)-len(pages),
                      next_after=pages[-1] if len(available) > len(pages) else None)
        if args.image_gaps:
            cursor.update(image_gaps=len(additional), selected_image_gaps=sorted(additional.intersection(pages)))
    elif args.gap_after is not None or args.gap_limit is not None or args.image_gaps:
        parser.error("pagination and image gap detection require --gaps")
    result = scan(args.source, pages=pages, input_sha256=args.sha256, source_url=args.source_url,
                  mode=args.mode or ("always" if cursor else "auto"), language=args.language,
                  edge=args.edge, timeout=args.timeout, layout=args.layout, deadline=deadline)
    if cursor:
        result["gaps"] = cursor
    save(args.out, result)
    print(json.dumps(dict(pages=len(pages), gaps=cursor, candidates=sum(len(p["candidates"]) for p in result["pages"]),
                          ocr_pages=sum(bool(p["passes"]) for p in result["pages"]))))


if __name__ == "__main__":
    main()
