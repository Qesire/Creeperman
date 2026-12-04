#!/usr/bin/env python3
"""Replay finding-aid admission through real isolated discovery and queue DBs.

The default 3,657 is the user's reported page count, used only as synthetic
fixture cardinality. No production database, page body or network is accessed.
The fixed baseline is exported from local Git; current source is snapshotted
before either run. Separate Python processes prevent module-version mixing.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
BASELINE = "729a87538bcd9f689e2d90aa83c0e4f80c694c3f"
FAMILY = "iipc-finding-aids"


def encoded(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


def checksum(value):
    return hashlib.sha256(value).hexdigest()


def source_identity(source):
    files = {path.relative_to(source).as_posix(): checksum(path.read_bytes())
             for path in sorted((source / "creeperman").rglob("*.py"))}
    return {"python_source_tree_sha256": checksum(encoded(files)), "python_source_files": len(files),
            "module_sha256": {name: digest for name, digest in files.items() if Path(name).stem in {
                "source_frontier", "source_pages", "source_page_discovery", "source_candidates",
                "source_intake", "source_queue", "source_queue_relevance", "source_semantics",
                "source_relevance", "source_payloads", "sqlite_runtime"}}}


def deny_network():
    counts = Counter()

    def check(event, arguments):
        if event in ("socket.connect", "socket.getaddrinfo", "socket.gethostbyname"):
            counts[event] += 1
            raise AssertionError("this engineering replay forbids network access")

    sys.addaudithook(check)
    return counts


def finding_aid(number, size):
    url = f"https://institution.example.org/finding-aids/{number:06d}.html"
    prefix = (f"<!doctype html><html><head><title>Synthetic finding aid {number:06d}</title></head>"
              '<body><h1>Web archive finding aids</h1>'
              '<a href="https://institution.example.org/contact">Contact</a><!--').encode()
    suffix = b"--></body></html>\n"
    if len(prefix) + len(suffix) > size:
        raise ValueError("page size is smaller than fixture framing")
    return url, prefix + b"x" * (size - len(prefix) - len(suffix)) + suffix


def evidence_snapshot(frontier):
    counts = {table: frontier.db.execute("SELECT count(*) FROM " + table).fetchone()[0]
              for table in ("documents", "bodies", "source_document_parses", "observations", "resources")}
    counts["retained_discovery_body_bytes"] = frontier.db.execute(
        "SELECT coalesce(sum(length(bytes)),0) FROM bodies").fetchone()[0]
    digest = hashlib.sha256()
    for query in ("SELECT id,sha,source_url,format FROM documents ORDER BY id",
                  "SELECT parent,resource_id,locator,body FROM observations ORDER BY parent,resource_id,locator"):
        digest.update(query.encode())
        for row in frontier.db.execute(query):
            digest.update(encoded(tuple(row)))
    return {**counts, "document_and_observation_sha256": digest.hexdigest()}


def drain(queue):
    replies = []
    while True:
        reply = queue.intake()
        replies.append({key: reply[key] for key in ("enqueued", "retained", "blocked", "more")})
        if not reply["more"]:
            break
    idle = queue.intake()
    if idle["enqueued"] or idle["more"]:
        raise AssertionError("intake did not reach a stable exhausted cursor")
    return {"batches": replies, "drain_calls": len(replies), "idle_enqueued": idle["enqueued"],
            "enqueued_total": sum(reply["enqueued"] for reply in replies)}


def replay_pages(root, count, size):
    from creeperman.source_frontier import Frontier
    from creeperman.source_queue import SourceQueue

    root.mkdir()
    source = root / "source.sqlite"
    fixture_hash, input_bytes = hashlib.sha256(), 0
    began = time.perf_counter()
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            for number in range(count):
                url, raw = finding_aid(number, size)
                fixture_hash.update(encoded({"url": url, "sha256": checksum(raw), "bytes": len(raw), "family": FAMILY}))
                input_bytes += len(raw)
                frontier.import_document_bytes(raw, "html", url, FAMILY)
        import_seconds = time.perf_counter() - began
        before = evidence_snapshot(frontier)
        if before["documents"] != count or before["source_document_parses"] != count or before["observations"] != count:
            raise AssertionError("every synthetic finding aid must have a real stored parse and observation")
        began = time.perf_counter()
        with closing(SourceQueue(root / "hub", source)) as queue:
            progress = drain(queue)
            jobs, represented_bytes = queue.db.execute("""SELECT count(*),
                coalesce(sum(json_extract(task,'$.input.bytes')),0) FROM source_jobs""").fetchone()
            job_states = dict(queue.db.execute("SELECT state,count(*) FROM source_jobs GROUP BY state"))
            leases = queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0]
        intake_seconds = time.perf_counter() - began
        after = evidence_snapshot(frontier)
        if before != after or leases:
            raise AssertionError("admission comparison changed discovery evidence or started a consumer")
        return {"fixture_sha256": fixture_hash.hexdigest(), "fixture_pages": count,
                "fixture_logical_bytes": input_bytes, "original_consumer_jobs": jobs,
                "original_input_bytes_represented_by_jobs": represented_bytes, "job_states": job_states,
                "consumer_leases": leases, "intake": progress, "evidence_before_intake": before,
                "evidence_after_intake": after, "discovery_evidence_unchanged": before == after,
                "wall_seconds": {"import_and_parse": import_seconds, "intake": intake_seconds}}


def replay_mixed(root):
    from creeperman import source_candidates, source_intake, source_semantics
    from creeperman.source_frontier import Frontier
    from creeperman.source_pages import PageFrontier, SCHEMA
    from creeperman.source_queue import SourceQueue

    root.mkdir()
    source = root / "source.sqlite"
    seed = "https://institution.example.org/finding-aids/"
    contact = seed + "contact"
    tool = "https://tools.example.org/metadata"
    collection = "https://archive.example.org/collections/"
    unknown = "https://data.example.org/unknown.cdxj"
    outside = "https://data.example.org/outside.cdxj"
    target = "https://data.example.org/historical.cdxj"
    historical_html = "https://institution.example.org/editions/directory.html"
    page = (f'<h1>Archive finding aids</h1><a href="{contact}">Contact</a>'
            f'<h2>Tools and tutorials</h2><a href="{tool}">Metadata</a>'
            f'<h2>Collections</h2><a href="{collection}">Regional web archive collection</a>').encode()
    cdx = b'org,example,historical)/ 19990102030405 {"url":"http://historical.example.org/","status":"200"}\n'
    descriptors = [{"url": unknown}, {"url": outside, "temporalCoverage": "2015/2019"},
        {"url": target, "format": "cdxj", "temporalCoverage": "1998/2000",
         "size": len(cdx), "declared_sha256": checksum(cdx)}]
    metadata = b"".join(encoded(record) for record in descriptors)
    html = b'<h1>Internet directory edition 1998</h1><a href="http://historic.example.org/">Historic site</a>'
    html_scope_record = {"kind": "file_descriptor", "identity": historical_html, "url": historical_html,
        "title": "Internet directory edition 1998", "metadata_date": "2026-01-01",
        "metadata_locator": "synthetic-fixture:published-2026:edition-1998"}
    fixtures = {"finding_aid": checksum(page), "file_descriptors": checksum(metadata),
                "target_cdxj": checksum(cdx), "historical_html": checksum(html),
                "historical_html_scope": checksum(encoded(html_scope_record))}
    began = time.perf_counter()
    with closing(Frontier(source)) as frontier:
        pages = PageFrontier(frontier)
        pages.init({"schema": SCHEMA, "scopes": [{"host": "institution.example.org", "paths": ["/finding-aids"],
                    "family": FAMILY, "allow_query": False, "seeds": [seed]}]})
        with frontier.db:
            frontier.import_document_bytes(page, "html", seed, FAMILY)
        page_result = pages.reuse_local(max_depth=1)
        page_rows = {row["url"]: row["state"] for row in frontier.db.execute("SELECT url,state FROM page_tasks")}
        if set(page_rows) != {seed, collection} or page_result["attempted_this_run"]:
            raise AssertionError("ordinary navigation escaped or a valid collection stopped discovery")
        scope = source_semantics.describe(html_scope_record)
        with frontier.db:
            frontier.import_document_bytes(metadata, "file-descriptors", "https://metadata.example.org/files", FAMILY)
            frontier.import_document_bytes(html, "html", historical_html, FAMILY, role="original",
                role_basis="synthetic independently identified 1998 directory edition",
                source_scope={"source_semantics": scope})
        # Recreate an old/operator-reopened pending candidate. Current intake
        # must still evaluate the retained object's explicit contrary coverage.
        outside_id = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (outside,)).fetchone()[0]
        source_candidates.set_disposition(frontier, outside_id, "pending", "synthetic pre-upgrade pending candidate replay")
        decisions = {}
        for name, url in (("unknown", unknown), ("outside", outside), ("target", target)):
            identity = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (url,)).fetchone()[0]
            decision = source_intake.candidate_admission(frontier.db, identity)
            decisions[name] = {key: decision[key] for key in ("allowed", "reason", "target_years")}
        with closing(SourceQueue(root / "hub", source)) as queue:
            progress = drain(queue)
            admitted = {json.loads(row[0])["source_url"]: json.loads(row[0]) for row in queue.db.execute("SELECT task FROM source_jobs")}
            if set(admitted) != {target, historical_html}:
                raise AssertionError("mixed intake did not admit exactly the two bound historical originals")
            html_decision = queue.admission(admitted[historical_html])
            claims = queue.claim("synthetic-relevance-worker", 8, ["cdxj", "html"], "mixed-claim")["items"]
            if {item["task"]["source_url"] for item in claims} != {target, historical_html}:
                raise AssertionError("claim must preserve the same final acquisition gate")
            blocker_reasons = sorted(reason for row in queue.db.execute("SELECT body FROM source_blockers")
                                     for reason in json.loads(row[0])["reasons"])
        if (decisions["unknown"]["allowed"] or decisions["unknown"]["reason"] != "target_coverage_unknown"
                or decisions["outside"]["allowed"] or decisions["outside"]["reason"] != "outside_target_years"
                or not decisions["target"]["allowed"] or html_decision["target_years"] != [1998]):
            raise AssertionError("mixed fixture temporal decisions changed")
        return {"fixture_sha256": checksum(encoded(fixtures)), "fixture_component_sha256": fixtures,
                "page_task_states": page_rows, "ordinary_links_observed": frontier.db.execute(
                    "SELECT count(*) FROM observations WHERE json_extract(body,'$.url') IN (?,?)", (contact, tool)).fetchone()[0],
                "ordinary_links_became_page_tasks": False, "ordinary_links_became_original_jobs": False,
                "valid_collection_discovered": collection in page_rows, "candidate_admission": decisions,
                "intake": progress, "persisted_blocker_reasons": blocker_reasons,
                "admitted_original_urls": sorted(admitted), "claimed_originals": len(claims),
                "historical_html": {"allowed": html_decision["allowed"], "target_years": html_decision["target_years"],
                    "scope_time_roles": sorted({claim["time_role"] for claim in scope["assertions"]}),
                    "metadata_publication_date": "2026-01-01", "edition_year": 1998,
                    "retained_input_sha256": admitted[historical_html]["input"]["sha256"],
                    "same_family_as_rejected_finding_aids": admitted[historical_html]["origin_family"] == FAMILY},
                "publisher_requests": frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0],
                "wall_seconds": time.perf_counter() - began}


def worker(source, root, label, count, size):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(source))
    network = deny_network()
    identity = source_identity(source)
    report = {"runtime": identity, "finding_aids": replay_pages(root / "finding-aids", count, size)}
    if label == "current":
        report["mixed"] = replay_mixed(root / "mixed")
    if identity != source_identity(source):
        raise AssertionError("runtime source changed during replay")
    report["network_attempts"] = dict(network)
    return report


def run(count, size, baseline):
    began = time.perf_counter()
    reference = subprocess.check_output(["git", "rev-parse", baseline + "^{commit}"], cwd=ROOT, text=True).strip()
    current_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    implementations = {}
    with tempfile.TemporaryDirectory(prefix="creeperman-relevance-benchmark-") as directory:
        root = Path(directory)
        archive = subprocess.check_output(["git", "archive", "--format=tar", reference, "src/creeperman"], cwd=ROOT)
        with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as stream:
            stream.extractall(root / "baseline", filter="data")
        shutil.copytree(ROOT / "src" / "creeperman", root / "current" / "src" / "creeperman",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        for label in ("baseline", "current"):
            source = root / label / "src"
            state, output = root / (label + "-state"), root / (label + "-report.json")
            state.mkdir()
            subprocess.run([sys.executable, str(Path(__file__).resolve()), "--worker", label,
                "--source-root", str(source), "--state-root", str(state), "--pages", str(count),
                "--bytes-per-page", str(size), "--out", str(output)], check=True,
                env={**os.environ, "PYTHONPATH": str(source), "PYTHONDONTWRITEBYTECODE": "1"})
            implementations[label] = json.loads(output.read_text(encoding="utf-8"))
    old, new = (implementations[label]["finding_aids"] for label in ("baseline", "current"))
    if (old["fixture_sha256"] != new["fixture_sha256"] or old["original_consumer_jobs"] != count
            or old["original_input_bytes_represented_by_jobs"] != count * size
            or new["original_consumer_jobs"] or new["original_input_bytes_represented_by_jobs"]):
        raise AssertionError("baseline/current replay did not reproduce the expected admission boundary")
    return {"schema": "source-relevance-engineering-benchmark-v1", "data_kind": "synthetic_fixture",
        "baseline_commit": reference, "current_base_commit": current_commit,
        "benchmark_script_sha256": checksum(Path(__file__).read_bytes()),
        "python": platform.python_version(), "sqlite": sqlite3.sqlite_version, "platform": platform.system(),
        "fixture": {"pages": count, "bytes_per_page": size, "sha256": old["fixture_sha256"],
            "content": "deterministic distinct HTML finding aids, one ordinary Contact link, comment padding",
            "scale_origin": "3657 is the user's reported production count; this replay constructs new synthetic pages and does not verify that production count"},
        "implementations": implementations,
        "comparison": {"original_jobs_before": old["original_consumer_jobs"],
            "original_jobs_after": new["original_consumer_jobs"],
            "original_input_logical_bytes_before": old["original_input_bytes_represented_by_jobs"],
            "original_input_logical_bytes_after": new["original_input_bytes_represented_by_jobs"],
            "both_runs_keep_discovery_evidence": old["discovery_evidence_unchanged"] and new["discovery_evidence_unchanged"]},
        "production_originals_accessed": 0, "production_requests": 0, "production_eed_measured": None,
        "network_policy": "worker audit hook fails on socket connect and hostname resolution; no network provider is used",
        "limitations": [
            "This is real SQLite import, HTML parsing, intake and mixed-case claim behavior on synthetic fixtures, not a production reproduction",
            "Original-input bytes count consumer task inputs, not allocated disk bytes or observed production savings",
            "Discovery metadata and retained finding-aid bodies remain present; original-consumer retention is tested separately",
            "The large comparison creates no consumer leases; the mixed fixture claims two originals but does not download or settle them",
            "Modern publication date and historical edition are distinct metadata assertions; acquisition admission is not evidence qualification",
            "Wall time describes this run only; no throughput or speedup inference is made",
            "All source snapshots, synthetic originals and SQLite databases are removed by TemporaryDirectory"],
        "wall_seconds_including_cleanup": time.perf_counter() - began}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pages", type=int, default=3657)
    parser.add_argument("--bytes-per-page", type=int, default=1024)
    parser.add_argument("--baseline", default=BASELINE)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--worker", choices=("baseline", "current"), help=argparse.SUPPRESS)
    parser.add_argument("--source-root", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--state-root", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.pages < 1 or args.bytes_per_page < 512 or args.out.exists():
        parser.error("positive page count, at least 512 bytes per page and a new output path are required")
    if args.worker:
        if args.source_root is None or args.state_root is None:
            parser.error("internal worker requires isolated source and state directories")
        report = worker(args.source_root, args.state_root, args.worker, args.pages, args.bytes_per_page)
    else:
        report = run(args.pages, args.bytes_per_page, args.baseline)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("x", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
        output.write("\n")
    if not args.worker:
        print(json.dumps(report["comparison"], sort_keys=True))


if __name__ == "__main__":
    main()
