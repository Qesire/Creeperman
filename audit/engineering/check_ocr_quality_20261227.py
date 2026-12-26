"""Measure exact (physical page, hostname) coverage on manually read directory pages.

Use D140_OCR_INPUTS with the original PDF and private page-to-host lists.
Read only. No attribution to a year or use of an official credit baseline.
"""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import time

import pypdf

from creeperman import source_execution
from creeperman.core import sha
from creeperman.d140 import scan_ocr
from creeperman.d140.common import require
from creeperman.source_review import directory_entry_selector


def report(root, book, url, expected, splits):
    path = root / book
    require(sha(path) == expected, "different PDF")
    gold, pages, split_info = set(), set(), {}
    for group, (name, digest) in splits.items():
        require(sha(root / name) == digest, "different reference list")
        rows = json.loads((root / name).read_bytes())
        scope = {int(page) for page in rows}
        require(not pages.intersection(scope), "development and test pages overlap")
        pages.update(scope)
        gold.update((int(p), h) for p in rows for h in rows[p])
        split_info[group] = dict(pages=sorted(scope), labels_sha256=digest)
    split_info["all"] = dict(pages=sorted(pages))
    ref = dict(sha256=expected, bytes=path.stat().st_size)
    task = dict(schema=source_execution.SCHEMA, source_id=path.stem, origin_family="ERIC" if book.startswith("ED") else "GovInfo",
                source_url=url, format="pdf", input=ref)
    manifest, output = source_execution.parse_bytes(task, path.read_bytes())
    require(manifest["input"] == ref, "changed parser reference")
    with TemporaryDirectory() as folder:
        sidecar = Path(folder) / "source.jsonl"
        sidecar.write_bytes(output)
        observed = set()
        explicit = scan_ocr.gap_pages(sidecar, ref=ref, source_url=url, observed=observed)
        detected = scan_ocr.image_gaps(path, ref, observed, time.monotonic()+60)
        extra = set(detected)-set(explicit)
        gaps = dict(explicit=len(explicit), image_extra=len(extra), sample_explicit=sorted(pages & set(explicit)),
                    sample_image_extra=sorted(pages & extra))
    native = set()
    for line in output.splitlines():
        row = json.loads(line)
        if row["record_type"] == "observation":
            value = row["record"]
            page = value["pdf_page"]["page_number"]
            if page in pages and (value.get("extraction") or {}).get("status", "accepted") == "accepted":
                native.add((page, value["hostname"]))
    def metrics(keys):
        result = {}
        for group, info in split_info.items():
            observed = {k for k in keys if k[0] in info["pages"]}
            target = {k for k in gold if k[0] in info["pages"]}
            result[group] = dict(tp=len(observed & target), outside_reference=len(observed - target),
                                 missed=len(target - observed), target=len(target))
        return result
    methods = dict(original_pdf=metrics(native))
    trials = {}
    runs = [("single", "always", "single", None), ("auto", "auto", "adaptive", None)]
    if book.startswith("ED"):
        runs.append(("adaptive", "always", "adaptive", None))
    else:
        runs += [("adaptive_2800", "always", "adaptive", 2800), ("lines", "always", "lines", None)]
    for label, mode, layout, edge in runs:
        start = time.perf_counter()
        data = scan_ocr.scan(path, input_sha256=expected, source_url=url, pages=sorted(pages),
                             timeout=480, mode=mode, layout=layout, edge=edge)
        duration = round(time.perf_counter()-start, 4)
        require(not data["publication_authorized"] and data["input"] == ref, "invalid scan")
        boxes, core, consensus, passes = set(), set(), set(), Counter()
        for page in data["pages"]:
            passes.update(p["psm"] for p in page["passes"])
            for candidate in page["candidates"]:
                rec = candidate["record"]
                require(rec["observed_year"] is None and not rec["year_evidence_for_target"]
                        and rec["pdf_page"] == page["image"] and rec["pdf_page"]["container_input"] == ref
                        and candidate["selector"] == directory_entry_selector(rec), "incorrect binding")
                key = page["page_number"], rec["hostname"]
                x, y, r, b = rec["ocr"]["box_xyxy"]
                w, h = page["image"]["size_px"]
                require(0 <= x < r <= w and 0 <= y < b <= h, "off-page box")
                if len(page["support"][rec["hostname"]]["psms"]) > 1:
                    consensus.add(key)
                boxes.add(key)
                if not candidate.get("repeated_margin"):
                    core.add(key)
        trials[label] = dict(seconds=duration, passes=dict(passes), repeated_margin_only=len(boxes-core))
        methods[label+"_ocr"] = metrics(boxes)
        if layout != "single":
            methods[label+"_consensus"] = metrics(consensus)
        methods[label+"_without_repeated_margin"] = metrics(core)
        methods[label+"_union_with_original"] = metrics(boxes | native)
    return dict(input=ref, schema=data["schema"], authorization=False, net_eed=None, pypdf=pypdf.__version__,
                measurements=trials, gap_selection=gaps, engines=data["engines"], samples=split_info, methods=methods)


def main():
    root = Path(os.environ["D140_OCR_INPUTS"])
    result = report(root, "ED455993.pdf", "https://files.eric.ed.gov/fulltext/ED455993.pdf",
                    "5e0f1de6faebafc3fcf99ba6754b342b9f628d8c1b23c9f261d2e2f0f36936bb",
                    dict(development=("gold.json", "677c7954df0a6f0637991349a18efc20a0b5241b0c89b82282ed737beb6b33fa"),
                         heldout=("heldout.json", "27f86d0602a5f71ea9044704cb53a01f1c7f74d3ab39c4744e1d336edbfd4858")))
    other = report(root, "hr67350.pdf",
                   "https://www.govinfo.gov/content/pkg/CHRG-106hhrg67350/pdf/CHRG-106hhrg67350.pdf",
                   "39fcfb7f655ff4510ae78e26f51691bb2f1f2eb3ad5cd87ae91709c80b897cda",
                   dict(development=("hrgold.json", "00852224524aa059eadc083e3a160ba89cc1e7584ca24a70ce6c166c286414f7"),
                        heldout=("hrblind.json", "94bb3983e8eab035bca0877cfcebe49c83ca40947f78526b4f4dc484c9a31f27")))
    print(json.dumps(dict(ERIC=result, GovInfo=other), sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
