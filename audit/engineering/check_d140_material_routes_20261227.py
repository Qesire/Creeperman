"""Reproduce source matching and the retained JISC exercise. No acquisition, publishing or raw outputs."""
from collections import Counter
import gzip
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import platform
from statistics import median
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlsplit
from zipfile import ZipFile

from creeperman.core import YEARS, timestamp_year, url_host
from creeperman.d140 import custodian_awards, material_routes
from creeperman.d140.common import DEFAULT_LIMITS, decode, require, wire
from creeperman.wiki_references import WAYBACK


def reference_hints(rows):
    """Recheck the locator against the cited URL. No capture fetched or inferred."""
    years = Counter()
    for row in rows:
        archive = urlsplit(row["archive_locator"])
        match = WAYBACK.fullmatch(archive.path)
        hint = None
        if archive.hostname == "web.archive.org" and match:
            original = match[2] + ("?" + archive.query if archive.query else "")
            if (original == row["original_url"] == row["url"] and url_host(original) == row["hostname"]
                    and timestamp_year(match[1]) in YEARS):
                hint = match[1]
                years[hint[:4]] += 1
        require(hint == row["archive_timestamp_hint"], "reference locator mismatch")
    return dict(years)


def retained():
    reports = {}
    if path := os.environ.get("D140_DISCOVERY_INTAKE"):
        raw = Path(path).read_bytes()
        require(hashlib.sha256(raw).hexdigest() == "c64b68b59012c78b2091320122e07e500e60ed240368053404d1daa7ce4e891d",
                "different discovery intake")
        # source_review_queue.jsonl in this bundle is the same snapshot as below.
        with ZipFile(BytesIO(raw)) as archive:
            titles = [decode(line) for line in archive.read("archives_unleashed_datacite.jsonl").splitlines()]
            refs = [decode(line) for line in archive.read("wikipedia_historical_references.jsonl").splitlines()]
        require(all(row["historical_year_verified"] is False for row in titles + refs), "unexpected verification")
        reports["datacite"] = dict(
            landing_pages=material_routes.audit({"url": row["landing_url"]} for row in titles),
            content_urls=sum(len(row["publisher_content_urls"]) for row in titles))
        reports["references"] = dict(
            locators=material_routes.audit({"url": row["archive_locator"]} for row in refs),
            exact_url_timestamp_hints=reference_hints(refs))
    if path := os.environ.get("D140_MATERIAL_QUEUE"):
        raw = Path(path).read_bytes()
        require(hashlib.sha256(raw).hexdigest() == "053d96af1b299af45cb9f678ef9569cc2d0a97b8b305841295925c28909e4d7b",
                "different historical queue")
        queue = [decode(line) for line in raw.splitlines()]
        reports["historical_queue"] = {state: {
            "kind": dict(Counter(row["kind"] for row in queue if row["state"] == state)),
            "coverage": material_routes.audit(row for row in queue if row["state"] == state)}
            for state in ("pending", "deferred")}
    if path := os.environ.get("D140_REVIEW_REPLAY"):
        ref = decode((Path(__file__).parents[1]/"retained_directory_processing_20261206.json").read_bytes())
        raw = Path(path).read_bytes()
        require(hashlib.sha256(raw).hexdigest() == ref["source_bundle"]["sha256"], "different parser archive")
        with ZipFile(BytesIO(raw)) as archive:
            reports["completed_jobs"] = material_routes.audit(
                decode(archive.read(name))["task"] for name in archive.namelist() if name.endswith("/job.json"))
    return reports


def graph(root, n):
    # The address is a fixture identity matching the documented host-graph
    # directory and sample filename. Never request it or claim availability.
    path = root/"host-linkage.tsv.gz"
    with path.open("wb") as dest, gzip.GzipFile(filename="", mode="wb", fileobj=dest,
                                               compresslevel=1, mtime=0) as stream:
        for i in range(n):
            stream.write(f"{1996 + i%6}|site{i}.example.org|target{(i*2371)%n}.example.org\t1\n".encode())
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    receipt = dict(url="https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/host-linkage.tsv.gz",
                   bytes=path.stat().st_size, http=200, sha256=sha)
    result = dict(rows=n, gzip_bytes=receipt["bytes"], packet_limit=DEFAULT_LIMITS.compressed, samples={})
    first = [("site0.example.org", 1996)]
    cases = {"first": first, "first_and_last": [*first, (f"site{n-1}.example.org", 1996+(n-1)%6)]}
    for i in range(3):
        for name in (reversed(cases) if i % 2 else cases):
            start = time.perf_counter_ns()
            proof, cert = custodian_awards.extract_jisc(path, receipt, cases[name])
            duration = time.perf_counter_ns() - start
            lines = [row["line"] for row in proof["rows"]]
            require(lines == ([1] if name == "first" else [1, n]), "wrong selected rows")
            result["expanded_bytes"] = proof["expanded"]
            sample = result["samples"].setdefault(name, dict(lines=lines, proof_bytes=len(wire(proof)),
                certificate_bytes=len(wire(cert)), timings_s=[]))
            sample["timings_s"].append(round(duration/1e9, 6))
            sample["median_s"] = median(sample["timings_s"])
    return result


def main():
    grouped = material_routes.coverage()
    counts = Counter(name if name in custodian_awards.DIRECTORIES else "adopted-media"
                     for name, size, hashes in material_routes.fixed().values())
    with TemporaryDirectory() as folder:
        data = dict(schema="d140.material-audit.v1", python=platform.python_version(),
                    system=platform.system(), production=False, net_eed=None, inputs=retained(),
                    recipes={key: sorted(group) for key, group in grouped.items()}, pins=dict(counts),
                    synthetic_graphs=[graph(Path(folder), n) for n in (1_000_000, 2_000_000)])
    print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
