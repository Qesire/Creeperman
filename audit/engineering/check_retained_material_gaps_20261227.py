"""Read only the two pinned exports. Print aggregate evidence counts, never hostnames."""
from __future__ import annotations

import hashlib
import json
import os
import runpy
import sys
from contextlib import closing
from decimal import Decimal
from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from creeperman import core, source_review
from creeperman.source_directory_rules import load_source

PROCESSED = "retained-processing-20261206/"
LUCKMAN = PROCESSED + "luckman/"
BOOKSHELF = "bookshelf-recovered-20261206/"
CALCULATOR = ROOT / "docs/competition/equivalent_english_domain_calculator"
MODEL = CALCULATOR / "q2_tld_top_langs.json"
AUDIT = ROOT / "audit/baseline_summary.json"


class CheckFailed(Exception):
    """A fixed diagnostic that contains no input details."""


def check(condition, message):
    if not condition:
        raise CheckFailed(message)


def pinned(variable, size, digest):
    path = os.environ.get(variable)
    check(path, f"Set {variable} to the private ZIP file")
    try:
        with Path(path).open("rb") as stream:
            data = stream.read(size + 1)
    except OSError:
        raise CheckFailed(f"Cannot read {variable}") from None
    check(len(data) == size and hashlib.sha256(data).hexdigest() == digest, f"{variable} differs")
    return data


def rows(archive, name, ref):
    digest, size = hashlib.sha256(), 0
    with archive.open(name) as stream:
        for line in stream:
            digest.update(line)
            size += len(line)
            yield json.loads(line)
    check(size == ref["bytes"] and digest.hexdigest() == ref["sha256"], "Member differs from receipt")


def completed(raw, job):
    # The same immutable bytes are used for both the completion check and the parser read.
    item = load_source(job=job, retained_bundle=BytesIO(raw))
    parser = item["parser"]
    task = dict(item["task"], schema="source-execution-v1", input=parser["input"])
    with ZipFile(BytesIO(raw)) as archive:
        records = rows(archive, item["retained_bundle"]["parser_member"], parser["result"])
        rejected = {i: row for i, row in enumerate(records, 1) if row["record_type"] == "rejection"}
    return task, parser["result"], rejected


def luckman(raw, archive, context):
    manifest = json.loads(archive.read(LUCKMAN + "recovery-review.manifest.json"))
    task, parser, rejected = completed(raw, manifest["source_job"])
    check(manifest["input"] == task["input"] and manifest["parent_parser"] == parser
          and manifest["authority"] == context.binding, "Recovery authority or input differs")
    rules = [source_review._prepared_rule(task, r) for r in context.rules if source_review._bound_rule(task, r)]
    check([r["id"] for r in rules] == [manifest["parent_rule_id"]], "Different edition rule")

    standard = set()
    for row in rows(archive, PROCESSED + "review/luckman/review.jsonl", manifest["parent_standard_review"]):
        decision = row["decision"]
        check(row["review_status"] == "verified_web_year" and row["year"] == decision["year"] == 1996
              and row["hostname"] == decision["hostname"] and decision["source_ref"] == task["input"]
              and decision["review_rule_id"] == rules[0]["id"], "Unbound standard decision")
        standard.add(row["hostname"])

    recovered, parents = set(), set()
    observations = rows(archive, LUCKMAN + "root-dot-recovered-observations.jsonl", manifest["recovery_input"])
    decisions = rows(archive, LUCKMAN + "recovery-review.jsonl", manifest["outputs"]["review"])
    for ordinal, (entry, decision) in enumerate(zip(observations, decisions, strict=True), 1):
        record, origin = entry["record"], entry["derivation"]
        proof = decision["provenance"]
        check(origin["parent_parser"] == proof["parent_parser"] == parser
              and origin["source_job"] == proof["source_job"] == manifest["source_job"]
              and origin["parent_record_lines"] == proof["parent_record_lines"]
              and entry["record_line"] == proof["recovery_record_line"] == ordinal
              and entry["input"] == task["input"] and entry["source_url"] == task["source_url"]
              and record == decision["evidence"], "Broken recovery chain")
        uri = record["original_url"]
        hostname = core.url_host(uri)
        check(urlsplit(uri).hostname == hostname + "." and record["raw_reference"] == uri
              and record["hostname"] == decision["hostname"] == hostname, "Not a single DNS root dot")
        for line, reference in zip(origin["parent_record_lines"], record["pdf_references"], strict=True):
            parent = rejected[line]
            source = parent["record"]
            check(line not in parents and parent["record_line"] == line and parent["input"] == task["input"]
                  and parent["source_url"] == task["source_url"] and source["reason"] == "invalid_pdf_link_uri"
                  and source["raw_reference"] == reference["raw_reference"] == uri
                  and source["locator"] == reference["locator"] and source["pdf_page"] == record["pdf_page"]
                  and source["media_member"] == record["media_member"], "Different rejected annotation")
            parents.add(line)
        assessment = source_review.qualification_report(task, record, rules, context)
        check(record["pdf_references"] and assessment["status"] == "qualified"
              and assessment["year"] == decision["year"] == 1996, "Failed edition review")
        recovered.add(hostname)
    check(recovered - standard == set(manifest["additional_source_hostnames"]), "Different additional keys")
    return standard, recovered, len(parents)


class MemoryInput:
    """Supply the official calculator's line reader without creating a hostname file."""
    def __init__(self, hosts):
        self.hosts = hosts

    def open(self, *args, **kwargs):
        return StringIO("\n".join(sorted(self.hosts)))

    def resolve(self):
        return "<memory>"


def weights(standard, recovered):
    audit = json.loads(AUDIT.read_bytes())
    script = CALCULATOR / "equivalent_english_domains.py"
    check(core.sha(script) == audit["calculator_sha256"] and core.sha(MODEL) == audit["model_sha256"],
          "Official calculator or model differs")
    official = runpy.run_path(str(script))
    model = official["load_english_weights"](MODEL)
    check(model == core.weights(MODEL), "Different English weights")

    def gross(hosts):
        result, _ = official["calculate"](MemoryInput(hosts), model)
        check(result["model_matched_records"] == len(hosts), "Invalid or unmatched hostname")
        return Decimal(result["equivalent_english_domains"])

    base, union, extra = gross(standard), gross(standard | recovered), gross(recovered - standard)
    check(union - base == extra, "Inconsistent gross weights")
    return dict(standard=str(base), union=str(union), additional_upper_bound=str(extra))


def bookshelf(raw, archive):
    binding = json.loads(archive.read(PROCESSED + "pdf_and_help/bookshelf-recovery-binding.json"))
    task, parser, rejected = completed(raw, binding["completed_job"])
    extract = json.loads(archive.read(BOOKSHELF + "extraction.json"))
    container = extract["container"]
    check(binding["completed_original"] == task["input"] and binding["completed_parser"] == parser
          and container["url"] == task["source_url"] and container["size"] == task["input"]["bytes"]
          and container["full_container_hash_verified"] is False, "Different Bookshelf association")
    member_row, = rows(archive, BOOKSHELF + "members.jsonl", extract["files"]["members"])
    member = member_row["member"]
    check(any((r["record"].get("media_member") or {}).get("member_path") == member["member_path"]
              for r in rejected.values()), "Missing original rejected member")
    hosts, direct = set(), set()
    count = access = http = 0
    for row in rows(archive, BOOKSHELF + "references.jsonl", extract["files"]["references"]):
        record = row["record"]
        check(record["media_member"]["member_path"] == member["member_path"]
              and record["observed_year"] is None and record["year_evidence_for_target"] is False,
              "Different Bookshelf reference scope")
        count += 1
        hosts.add(record["hostname"])
        if record["reference_role"] == "directory_access":
            access += 1
            url = record["original_url"]
            if url and urlsplit(url).scheme in ("http", "https") and core.url_host(url) == record["hostname"]:
                http += 1
                direct.add(record["hostname"])
    return dict(references=count, hosts=len(hosts), directory_access=access, exact_http=http,
                exact_http_hosts=len(direct), dated_keys=0)


def main():
    raw = pinned("D140_REVIEW_REPLAY", 6629402, "34df0a309a2ea4f61e83ff2ef1923377a1612ec9f962f5d8e635478f927e3bb2")
    processed = pinned("D140_PROCESSING_REPLAY", 2857165, "5e99433986310ca9a3a8a1bf5b265cc97397cc34e72dc8c449decbc08cb9c20e")
    with ZipFile(BytesIO(processed)) as archive, TemporaryDirectory() as temporary:
        review = json.loads(archive.read(PROCESSED + "review/luckman/review.manifest.json"))["manifest"]
        config = dict(audit=AUDIT, model=MODEL, data_kind="recorded", rule_version=review["review_policy"]["rule_version"])
        with closing(source_review.ReviewContext(config, ROOT, temporary)) as context:
            check(not context.diagnostics, "Review context unavailable")
            standard, recovered, parents = luckman(raw, archive, context)
        summary = dict(year=1996, standard=len(standard), parent_rejections=parents, recovered=len(recovered),
                       overlap=len(standard & recovered), additional=len(recovered - standard),
                       union=len(standard | recovered), gross_eed=weights(standard, recovered), net_eed=None)
        print(json.dumps(dict(luckman=summary, bookshelf=bookshelf(raw, archive)), indent=2))


if __name__ == "__main__":
    try:
        main()
    except CheckFailed as error:
        raise SystemExit(str(error)) from None
    except Exception as error:
        # Exceptions from parsers may include individual records or private paths.
        raise SystemExit(f"Retained material verification failed ({type(error).__name__})") from None
