"""Offline cost comparison on every large, sparse-text scan in one retained hearing.

Only page-level measurements are saved. No external links are followed.
This experiment compares orders within one PDF, not a new Frontier policy.
"""
import argparse
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import time

from creeperman import source_execution
from creeperman.core import sha
from creeperman.d140 import scan_ocr
from creeperman.d140.common import require

URL = "https://www.govinfo.gov/content/pkg/CHRG-106hhrg67350/pdf/CHRG-106hhrg67350.pdf"
DIGEST = "39fcfb7f655ff4510ae78e26f51691bb2f1f2eb3ad5cd87ae91709c80b897cda"


def inventory(path):
    require(sha(path) == DIGEST, "changed PDF")
    ref = dict(sha256=DIGEST, bytes=path.stat().st_size)
    task = dict(schema=source_execution.SCHEMA, source_id="hr67350", origin_family="GovInfo",
                source_url=URL, format="pdf", input=ref)
    start = time.perf_counter()
    _, payload = source_execution.parse_bytes(task, path.read_bytes())
    with TemporaryDirectory() as folder:
        stream = Path(folder) / "source.jsonl"
        stream.write_bytes(payload)
        observed = set()
        rejected = scan_ocr.gap_pages(stream, ref=ref, source_url=URL, observed=observed)
        pages = scan_ocr.image_gaps(path, ref, observed, time.monotonic()+60)
        require(not rejected and len(pages) == 62 and not set(pages).intersection(observed),
                "changed page inventory")
    initial = round(time.perf_counter()-start, 6)
    return pages, initial


def read_page(path, number, timeout=120):
    start = time.perf_counter()
    result = scan_ocr.scan(path, input_sha256=DIGEST, source_url=URL, pages=[number],
                           layout="lines", mode="always", timeout=timeout)
    cost = round((time.perf_counter()-start)*1e6)
    page, = result["pages"]
    require(not result["publication_authorized"] and page["page_number"] == number, "changed scope")
    observed = set(page["ocr_hosts"])
    both = {h for h, record in page["support"].items() if len(record["psms"]) == 2}
    return observed, both, cost


def measure(path):
    pages, initial = inventory(path)
    sample = {}
    for number in pages:
        observed, both, cost = read_page(path, number)
        sample[number] = (observed, both, cost)
        print(json.dumps(dict(page=number, hosts=len(observed), agreement=len(both), us=cost)),
              file=sys.stderr, flush=True)
    return sample, initial


def policy(pages, read, *, spread):
    # Begin at the first page. With a hit, try its adjacent unseen pages.
    # On an unproductive frontier, take the page furthest from all tested
    # locations on the physical page axis. Ties favor lower page numbers.
    pending, known, consensus = set(pages), set(), set()
    tried = {}
    elapsed = 0
    trace = []
    while pending:
        if spread and tried:
            def score(page):
                nearby = max(tried.get(page-1, 0), tried.get(page+1, 0))
                distance = min(abs(page-x) for x in tried)
                return nearby, distance, -page
            number = max(pending, key=score)
        else:
            number = min(pending)
        pending.remove(number)
        result = read(number)
        if result is None:
            break
        proposals, both, us = result
        tried[number] = len(proposals - known)
        known.update(proposals)
        consensus.update(both)
        elapsed += us
        trace.append(dict(page=number, elapsed_us=elapsed, unique=len(known), agreement=len(consensus)))
    return trace


def timed(path, seconds):
    # Repeat the experiment in real scheduling order. No access to the full
    # run or to earlier results. Include inventory and all engine startup.
    comparison = {}
    for spread in (False, True):
        start = time.monotonic()
        pages, initial = inventory(path)
        unfinished = []
        def read(n):
            remaining = int(start + seconds - time.monotonic())
            if remaining < 1:
                return None
            try:
                response = read_page(path, n, min(120, remaining))
            except TimeoutError:
                unfinished.append(n)
                return None
            if time.monotonic() > start + seconds:
                unfinished.append(n)
                return None
            return response

        seen = policy(pages, read, spread=spread)
        comparison["spread" if spread else "page_order"] = dict(
            elapsed_s=round(time.monotonic()-start, 6), inventory_s=initial, attempted_unfinished=unfinished,
            completed=len(seen), unique=seen[-1]["unique"] if seen else 0,
            agreement=seen[-1]["agreement"] if seen else 0, order=[r["page"] for r in seen])
    return dict(input_sha256=DIGEST, budget_seconds=seconds, comparison=comparison,
                production=False, net_eed=None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timed", type=int, help="separate wall seconds per live local reading order")
    args = parser.parse_args()
    path = Path(os.environ["D140_OCR_INPUTS"]) / "hr67350.pdf"
    if args.timed is not None:
        require(1 <= args.timed <= 600, "invalid experiment duration")
        print(json.dumps(timed(path, args.timed), indent=2, sort_keys=True))
        return
    sample, initial = measure(path)
    by_page = {n: dict(hosts=len(s), agreement=len(b), us=us) for n, (s, b, us) in sample.items()}
    methods = {}
    for spread in (False, True):
        trail = policy(sample, sample.__getitem__, spread=spread)
        budgets = {}
        for seconds in (30, 60, 120, 180):
            done = [row for row in trail if row["elapsed_us"] <= seconds*1_000_000]
            budgets[seconds] = dict(pages=len(done), unique=done[-1]["unique"] if done else 0,
                                    agreement=done[-1]["agreement"] if done else 0)
        methods["spread" if spread else "page_order"] = dict(
            first_hit_us=next((x["elapsed_us"] for x in trail if x["unique"]), None),
            first_agreement_us=next((x["elapsed_us"] for x in trail if x["agreement"]), None),
            budgets=budgets, order=[r["page"] for r in trail])
    print(json.dumps(dict(sha256=DIGEST, initial_s=initial, pages=by_page, comparison=methods,
                          total_us=trail[-1]["elapsed_us"], unique=trail[-1]["unique"],
                          agreement=trail[-1]["agreement"], used_ocr=True,
                          production=False, approval=None, net_eed=None), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
