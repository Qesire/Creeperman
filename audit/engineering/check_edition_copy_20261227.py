"""Compare a newly located second copy of the same work against prior manual labels.

Matching is for page recognition only. Each source keeps its own provenance.
Do not count these copies as independent corroboration or mix their selectors.
"""
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import time

from creeperman import source_execution
from creeperman.core import sha
from creeperman.d140 import scan_ocr
from creeperman.d140.common import require

URL = "https://files.eric.ed.gov/fulltext/ED440190.pdf"
EXPECTED = "87409808f8461949acb005e5dae740baf6ef579eb4a0a62bdf1d07e8a291bbc4"
ALIGN = {87: 40, 90: 43, 91: 44, 92: 45, 93: 46}


def read_columns(path):
    require(sha(path) == EXPECTED, "different edition")
    start = time.monotonic()
    raw = scan_ocr._run(["pdftotext", "-layout", "-enc", "UTF-8", str(path), "-"],
                        start+60, limit=8*1024**2)
    pages = raw.decode("utf-8").split("\f")
    require(len(pages) == 56 and not pages[-1].strip(), "wrong number of pages")
    for n, heading in ((40, "APPENDIX B"), (41, "APPENDIX C"), (42, "APPENDIX E"),
                       (43, "Mapping The Assets"), (44, "Brain Pop"), (45, "Parents Place.com"),
                       (46, "Consumer Information")):
        require(heading in pages[n-1], "changed page alignment")
    labels = scan_ocr.ocr.load_labels()[1]
    layout = defaultdict(set)
    for i, page in enumerate(pages[:-1], 1):
        for line in page.splitlines():
            for col in re.split(r"\s{4,}", line):
                layout[i].update(item[3] for item in scan_ocr._mentions(col, labels))
    return layout


def main():
    root = Path(os.environ["D140_OCR_INPUTS"])
    path = root / "ED440190.pdf"
    require(sha(path) == EXPECTED, "different edition")
    target = set()
    groups = {}
    for name, checksum in (
            ("hrgold.json", "00852224524aa059eadc083e3a160ba89cc1e7584ca24a70ce6c166c286414f7"),
            ("hrblind.json", "94bb3983e8eab035bca0877cfcebe49c83ca40947f78526b4f4dc484c9a31f27")):
        require(sha(root/name) == checksum, "changed label set")
        rows = json.loads((root/name).read_bytes())
        groups[name] = {ALIGN[int(k)] for k in rows}
        target.update((ALIGN[int(k)], h) for k in rows for h in rows[k])
    groups["all"] = set(ALIGN.values())
    ref = dict(sha256=EXPECTED, bytes=path.stat().st_size)
    task = dict(schema=source_execution.SCHEMA, source_id=path.stem, origin_family="ERIC",
                source_url=URL, format="pdf", input=ref)
    start = time.monotonic()
    manifest, payload = source_execution.parse_bytes(task, path.read_bytes())
    native = defaultdict(set)
    for raw in payload.splitlines():
        row = json.loads(raw)
        if row["record_type"] != "observation":
            continue
        record = row["record"]
        binding = record["pdf_page"]
        require(binding["container_input"] == ref and binding["container_source_url"] == URL
                and not record["year_evidence_for_target"] and record["observed_year"] is None,
                "unexpected provenance")
        if record.get("extraction", {}).get("status", "accepted") == "accepted":
            native[binding["page_number"]].add(record["hostname"])
    require(manifest["input"] == ref, "wrong source")
    native_s = time.monotonic()-start
    start = time.monotonic()
    layout = read_columns(path)
    layout_s = time.monotonic()-start
    def evaluate(source):
        scores = {}
        for name, numbers in groups.items():
            keys = {(p, h) for p in numbers for h in source[p]}
            gold = {(p, h) for p, h in target if p in numbers}
            scores[name] = dict(tp=len(keys & gold), outside_reference=len(keys-gold),
                                missed=len(gold-keys), target=len(gold))
        return dict(sample=scores, full_pdf_distinct=len(set().union(*source.values())),
                    portals_page_41=len(source[41]),
                    examples_pages_42_to_45=len(set().union(*(source[p] for p in range(42, 46)))))
    combined = {i: native[i] | layout[i] for i in range(1,56)}
    result = dict(input=ref, pages=55, hearing_to_copy=ALIGN, native=evaluate(native),
                  layout=evaluate(layout), combined=evaluate(combined),
                  native_seconds=round(native_s, 4), layout_seconds=round(layout_s, 4),
                  same_work=True, approval=None, baseline_delta=None, net_eed=None)
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
