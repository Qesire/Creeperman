"""Compile an explicitly reviewed directory edition from retained parser rows.

No original is read, downloaded or parsed. The edition specification supplies
the historical judgment and exact source identity; this command only binds its
selected entries to a completed result. Without --config, --out receives the
rule and build report. With --config, it receives a new node configuration and
the build summary is printed to stdout. Keep a copied configuration beside its
original when it contains relative paths. A retained worker ZIP can be read in
place; its original producer paths and completion receipt are never rewritten.

Exact entry_selectors are required unless reviewed_all_selected_entries is
explicitly true. That flag approves every structurally eligible reference in
the selected members/pages, including publisher or advertising links if present;
an edition/date check alone does not authorize it. Approved whole ISO members
use the existing compact member rule, without redundant per-entry selectors.
The carrier-independent reviewed_directory profile always requires exact
entry_selectors; it does not use that whole-member exception.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

from .core import YEARS, canonical
from .source_precheck import LENGTHS, checksum, size_value
from .source_queue import SourceQueue
from .source_review import (_bound_rule, _entry_selector_key, _prepared_rule, _qualification,
                            directory_entry_selector)
from .source_review_status import queue_items, worker_items

SCHEMA = "source-directory-rule-build-v1"
PROFILES = {"dated_media_directory": ("iso9660", "reviewed_media_directory_edition"),
            "dated_pdf_directory": ("pdf", "reviewed_pdf_directory_edition"),
            "reviewed_directory": (None, "reviewed_directory_edition")}
_EVIDENCE_FIELDS = ("locator", "record_locator", "position", "hostname", "original_url", "raw_reference",
    "kind", "reference_role", "tag", "attribute", "media_member", "pdf_page", "pdf_references",
    "reference_channels", "context", "installshield_member", "winhelp_topic", "winhelp_control",
    "extraction", "record_ordinal", "reference_value", "dates", "field_evidence")
_PERIODICAL_FIELDS = _EVIDENCE_FIELDS + ("ocr", "publication_year", "publication_date")


def _read(path):
    value = json.loads(Path(path).read_bytes())
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object: " + str(path))
    return value


def _completed(item):
    if item.get("local_cache"):
        job = item.get("committed_source") or {}
        acknowledgement, outbox = job.get("acknowledgement") or {}, job.get("outbox") or {}
        body = outbox.get("body") or {}
        return (job.get("phase") == "finished" and outbox.get("route") == "complete"
                and acknowledgement.get("status") in ("committed", "duplicate")
                and acknowledgement.get("id") == item["job"]
                and body.get("worker") == item.get("worker") and body.get("token") == job.get("token")
                and body.get("manifest") == item.get("parser"))
    return item.get("job_state") == "parsed"


def _bundle_items(path, job):
    """Read exported completion metadata without restoring a worker journal."""
    with ZipFile(path) as bundle:
        for name in bundle.namelist():
            if not name.endswith("/job.json"):
                continue
            committed = json.loads(bundle.read(name))
            if committed.get("id") != job:
                continue
            prefix = name.rsplit("/", 1)[0] + "/"
            manifest_name, parser_name = prefix + "result.manifest.json", prefix + "result.jsonl"
            parser = json.loads(bundle.read(manifest_name))["manifest"]
            outbox = committed.get("outbox") or {}
            body = outbox.get("body") or {}
            worker, producer_path = body.get("worker"), outbox.get("result_path")
            yield {"job": job, "task": committed["task"], "parser": parser, "worker": worker,
                "local_cache": True, "parser_local": True, "committed_source": committed,
                "parser_cache": {"worker": worker, "path": producer_path, **parser.get("result", {})},
                "retained_bundle": {"path": str(path), "job_member": name,
                    "manifest_member": manifest_name, "parser_member": parser_name,
                    "producer": {"worker": worker, "result_path": producer_path}}}


@contextmanager
def _parser_stream(item):
    exported = item.get("retained_bundle")
    if exported is not None:
        with ZipFile(exported["path"]) as bundle, bundle.open(exported["parser_member"]) as stream:
            yield stream
    else:
        with Path(item["parser_cache"]["path"]).open("rb") as stream:
            yield stream


def load_source(*, job, worker_state=None, queue_state=None, retained_bundle=None):
    if sum(value is not None for value in (worker_state, queue_state, retained_bundle)) != 1:
        raise ValueError("select exactly one worker state, queue state or retained bundle")
    source = (_bundle_items(retained_bundle, job) if retained_bundle is not None else
              worker_items(worker_state, jobs=[job]) if worker_state is not None else
              queue_items(queue_state, include_settled=True, jobs=[job]))
    items = list(source)
    if not items:
        raise ValueError("unknown source job: " + job)
    completed = [item for item in items if _completed(item)]
    if len(completed) != 1:
        raise ValueError("source job requires one completed, acknowledged result: " + job)
    return completed[0]


def _source_binding(task, original, spec):
    if not spec.get("source_url") or spec["source_url"] != task["source_url"]:
        raise ValueError("edition specification source_url differs from the completed source")
    sha256 = spec.get("input_sha256")
    declared = spec.get("checksums")
    if sha256 is not None and checksum(sha256, "sha256") != original["sha256"]:
        raise ValueError("edition specification original SHA-256 does not match")
    if spec.get("source_bytes") is not None and size_value(spec["source_bytes"]) != original["bytes"]:
        raise ValueError("edition specification original byte size does not match")
    if declared is not None:
        if not isinstance(declared, dict) or not declared:
            raise ValueError("edition checksums must be a nonempty object")
        known = task.get("checksums") or {}
        for algorithm, value in declared.items():
            if algorithm not in LENGTHS:
                raise ValueError("unsupported edition checksum algorithm: " + str(algorithm))
            expected = checksum(value, algorithm)
            if algorithm not in known or checksum(known[algorithm], algorithm) != expected:
                raise ValueError("edition checksum is not bound by the completed task: " + algorithm)
    if sha256 is None and (spec.get("source_bytes") is None or not declared):
        raise ValueError("edition identity requires input_sha256 or source_bytes plus completed-task checksums")
    return {"method": "input_sha256" if sha256 is not None else "completed_task_checksums_and_size",
            "input": original, "source_url": task["source_url"],
            **({"checksums": declared} if declared is not None else {})}


def _member_path(value, *, prefix=False):
    if prefix and isinstance(value, str):
        value = value.rstrip("/")
    if (not isinstance(value, str) or not value.startswith("/") or value == "/"
            or any(part in ("", ".", "..") for part in value.split("/")[1:])):
        raise ValueError("directory member scope requires an absolute, non-root member path")
    return value


def _specification(task, original, spec):
    if not isinstance(spec, dict):
        raise ValueError("edition specification must be an object")
    for name in ("id", "profile", "reviewer", "reason", "date_locator", "year_semantics"):
        if not isinstance(spec.get(name), str) or not spec[name].strip():
            raise ValueError("edition specification requires " + name)
    if spec["profile"] not in PROFILES:
        raise ValueError("unsupported directory review profile")
    source_format, date_semantics = PROFILES[spec["profile"]]
    generic = spec["profile"] == "reviewed_directory"
    if source_format is not None and task["format"] != source_format:
        raise ValueError("directory profile does not match the completed parser format")
    if type(spec.get("edition_year")) is not int or spec["edition_year"] not in YEARS:
        raise ValueError("edition_year must be an explicitly reviewed core year")
    years = spec.get("issue_years", [spec["edition_year"]])
    if (not isinstance(years, list) or years not in ([spec["edition_year"]],
            [spec["edition_year"], spec["edition_year"] + 1]) or any(value not in YEARS for value in years)):
        raise ValueError("issue_years must retain one edition year or an explicitly reviewed adjacent pair")
    if not generic and "issue_years" in spec:
        raise ValueError("issue_years are specific to the reviewed directory edition contract")
    binding = _source_binding(task, original, spec)
    rule = {name: spec[name] for name in ("id", "profile", "reviewer", "reason", "edition_year", "date_locator", "year_semantics")}
    rule.update(source_id=task["source_id"], origin_family=task["origin_family"],
                input_sha256=original["sha256"], edition_sha256=original["sha256"], date_semantics=date_semantics)
    paths, prefix, pages = None, None, None
    if generic:
        if not isinstance(spec.get("source_authority"), str) or not spec["source_authority"].strip():
            raise ValueError("reviewed_directory requires an explicit source_authority judgment")
        if spec.get("entry_relation") not in ("listed_website_entry", "reviewed_website", "printed_website_address"):
            raise ValueError("reviewed_directory requires a listed or reviewed website relation")
        if not isinstance(spec.get("entry_selectors"), list) or not spec["entry_selectors"]:
            raise ValueError("reviewed_directory requires nonempty exact entry_selectors")
        rule.update(source_format=task["format"], source_url=task["source_url"], source_authority=spec["source_authority"],
                    entry_relation=spec["entry_relation"])
        if "issue_years" in spec:
            rule.update(issue_years=years, publication_year=spec["edition_year"])
    elif source_format == "iso9660":
        if spec.get("iso_namespace") not in ("iso_path", "rr_path", "joliet_path"):
            raise ValueError("edition specification requires an exact ISO namespace")
        if spec.get("entry_format") not in ("html_navigation", "pdf_review_first_page", "winhelp_url_control"):
            raise ValueError("edition specification requires the reviewed ISO entry format")
        if ("member_paths" in spec) == ("member_prefix" in spec):
            raise ValueError("select member_paths or one directory member_prefix")
        if "member_paths" in spec:
            if not isinstance(spec["member_paths"], list) or not spec["member_paths"]:
                raise ValueError("member_paths must be a nonempty list")
            paths = {_member_path(path) for path in spec["member_paths"]}
        else:
            prefix = _member_path(spec["member_prefix"], prefix=True)
        rule.update(iso_namespace=spec["iso_namespace"], entry_format=spec["entry_format"])
        if spec["entry_format"] == "winhelp_url_control":
            if not isinstance(spec.get("installshield_members"), list) or not spec["installshield_members"]:
                raise ValueError("typed WinHelp controls require exact reviewed InstallShield members")
            rule["installshield_members"] = spec["installshield_members"]
    else:
        if (not isinstance(spec.get("page_numbers"), list) or not spec["page_numbers"]
                or any(type(page) is not int or page < 1 for page in spec["page_numbers"])):
            raise ValueError("page_numbers must explicitly select positive PDF pages")
        pages = set(spec["page_numbers"])
    selectors = None
    if "entry_selectors" in spec:
        if not isinstance(spec["entry_selectors"], list):
            raise ValueError("entry_selectors must be a list of exact entries")
        selectors = {_entry_selector_key(row) for row in spec["entry_selectors"]}
        if None in selectors:
            raise ValueError("entry_selectors contain an incomplete locator, position, hostname or reference")
    elif spec.get("reviewed_all_selected_entries") is not True:
        raise ValueError("provide exact entry_selectors or explicitly approve reviewed_all_selected_entries=true")
    return rule, binding, paths, prefix, pages, selectors


def build_rule(item, spec, *, selected_rows=None, row_cache=None):
    """Read a completed parser once and compile its explicitly approved scope."""
    if not _completed(item):
        raise ValueError("directory rule requires a completed, acknowledged parser result")
    if not item.get("parser_local", item.get("local_cache", False)):
        raise ValueError("complete parser is retained on another node; run there instead")
    task, manifest = item["task"], item["parser"]
    original, parser_ref = SourceQueue._validate_result_manifest(task, manifest)
    bound = {**task, "input": original}
    rule, binding, paths, prefix, pages, requested = _specification(bound, original, spec)
    generic = rule["profile"] == "reviewed_directory"
    whole_members = not generic and pages is None and requested is None
    cache = item.get("parser_cache") or {}
    if not cache.get("path") or {key: cache.get(key) for key in ("sha256", "bytes")} != parser_ref:
        raise ValueError("completed source lacks its full retained parser binding")
    counts, skipped = Counter(), Counter()
    selected, members, page_numbers, matched = [], set(), set(), set()
    digest, size = hashlib.sha256(), 0
    with _parser_stream(item) as stream:
        for raw in stream:
            digest.update(raw)
            size += len(raw)
            counts["parser_records"] += 1
            if row_cache is None:
                row = json.loads(raw)
            else:
                # Process-local only. Hashing the actual input still binds every
                # byte to the manifest before any compiled selection is returned.
                ordinal = counts["parser_records"]
                cached = row_cache.get(ordinal)
                if cached and cached[0] == raw:
                    row = cached[1]
                else:
                    row = json.loads(raw)
                    row_cache[ordinal] = raw, row
            if row.get("input") != original or row.get("source_url") != task["source_url"]:
                raise ValueError("retained parser record differs from the completed source binding")
            if row.get("record_type") != "observation":
                continue
            counts["observation_records"] += 1
            record = row.get("record") or {}
            if generic:
                pass  # Exact selectors below bind carrier-independent entries.
            elif pages is not None:
                if (record.get("pdf_page") or {}).get("page_number") not in pages:
                    skipped["outside_selected_pages"] += 1
                    continue
            else:
                member = record.get("media_member") or {}
                path = member.get("member_path")
                if (member.get("iso_namespace") != rule["iso_namespace"] or not isinstance(path, str)
                        or paths is not None and path not in paths
                        or prefix is not None and path != prefix and not path.startswith(prefix + "/")):
                    skipped["outside_selected_members"] += 1
                    continue
            selector = None
            if not whole_members:
                try:
                    selector = directory_entry_selector(record)
                except ValueError:
                    skipped["entry_locator_or_reference_incomplete"] += 1
                    continue
                key = selector["locator"], tuple(selector["position"]), selector["hostname"], selector["reference"]
                if requested is not None and key not in requested:
                    skipped["outside_selected_entries"] += 1
                    continue
                matched.add(key)
            if selected_rows is not None:
                selected_rows.append((counts["parser_records"], hashlib.sha256(raw).hexdigest(), row))
            # Retain the exact byte locator and edition binding for the second
            # qualification pass. A publication date alone grants no selector.
            fields = _PERIODICAL_FIELDS if record.get("kind") == "periodical_reference" else _EVIDENCE_FIELDS
            selected.append((selector, {name: record[name] for name in fields if name in record}))
            if generic:
                pass
            elif pages is None:
                members.add(record["media_member"]["member_path"])
            else:
                page_numbers.add(record["pdf_page"]["page_number"])
    if {"sha256": digest.hexdigest(), "bytes": size} != parser_ref:
        raise ValueError("retained parser SHA-256 or byte size differs from its completion manifest")
    if (counts["parser_records"] != manifest["stats"]["records"]
            or counts["observation_records"] != manifest["stats"]["observations"]):
        raise ValueError("retained parser counts differ from its completion manifest")
    if not selected:
        raise ValueError("no retained directory entries match the explicit edition scope")
    if not generic:
        rule.update({"member_paths": sorted(members)} if pages is None else {"page_numbers": sorted(page_numbers)})
    if not whole_members:
        rule["entry_selectors"] = [selector for selector, _ in selected]
    prepared = _prepared_rule(bound, rule)
    if not _bound_rule(bound, prepared):
        raise ValueError("compiled edition rule does not bind its completed source")
    kept, usable_hosts, usable_members, usable_pages = {}, set(), set(), set()
    for selector, record in selected:
        if _qualification(bound, record, prepared) is None:
            skipped["entry_does_not_meet_directory_structure"] += 1
            continue
        counts["structurally_qualifiable_entries"] += 1
        if selector is not None:
            key = selector["locator"], tuple(selector["position"]), selector["hostname"], selector["reference"]
            kept[key] = selector
        usable_hosts.add(record["hostname"])
        if generic:
            pass
        elif pages is None:
            usable_members.add(record["media_member"]["member_path"])
        else:
            usable_pages.add(record["pdf_page"]["page_number"])
    if not counts["structurally_qualifiable_entries"]:
        raise ValueError("selected rows contain no structurally usable directory entries")
    if not whole_members:
        rule["entry_selectors"] = list(kept.values())
    if not generic:
        rule.update({"member_paths": sorted(usable_members)} if pages is None else {"page_numbers": sorted(usable_pages)})
    counts.update(selected_records=len(selected), selected_unique_hosts=len({record["hostname"] for _, record in selected}),
                  rule_selectors=len(kept), rule_members=len(usable_members), rule_pages=len(usable_pages))
    if requested is not None:
        counts.update(requested_selectors=len(requested), unmatched_selectors=len(requested - matched))
    return {"schema": SCHEMA, "job": item["job"], "rule": rule, "counts": dict(counts),
            "skipped_by_reason": dict(skipped), "binding": {**binding, "parser_result": parser_ref},
            **({"retained_bundle": item["retained_bundle"]} if "retained_bundle" in item else {}),
            "selection_mode": "reviewed_whole_iso_members" if whole_members else "exact_entries",
            "structural_unique_hosts": len(usable_hosts), "parser_bytes_read": size,
            "original_bytes_read": 0, "http_requests": 0, "writes_to_source_state": 0,
            "qualification_scope": "edition judgment supplied by spec; structural checks only; hostname integrity and B/A screening remain in source review and settlement",
            "qualified_new_host_years": None, "qualified_new_eed": None}


def install_rule(config, rule):
    """Return a node configuration copy; same-ID conflicts never overwrite."""
    if not isinstance(config, dict):
        raise ValueError("node configuration must be an object")
    options = config.get("source_review", {})
    if not isinstance(options, dict) or not isinstance(options.get("rules", []), list):
        raise ValueError("node source_review rules must be a list")
    rules, found = [], False
    for existing in options.get("rules", []):
        if isinstance(existing, dict) and existing.get("id") == rule["id"]:
            if existing != rule:
                raise ValueError("configured directory rule ID has different content: " + rule["id"])
            if found:
                continue
            found = True
        rules.append(existing)
    if not found:
        rules.append(rule)
    return {**config, "source_review": {**options, "rules": rules}}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--worker-state", type=Path)
    source.add_argument("--queue-state", type=Path)
    source.add_argument("--retained-bundle", type=Path,
                        help="exported worker ZIP; select by actual job ID and stream its parser without extraction")
    parser.add_argument("--job", required=True)
    parser.add_argument("--spec", required=True, type=Path, help="explicitly reviewed edition identity and entry scope")
    parser.add_argument("--config", type=Path, help="write a new node configuration copy instead of the rule report")
    parser.add_argument("--out", required=True, type=Path, help="new output file; never overwrite configuration or evidence")
    args = parser.parse_args(argv)
    item = load_source(job=args.job, worker_state=args.worker_state, queue_state=args.queue_state,
                       retained_bundle=args.retained_bundle)
    report = build_rule(item, _read(args.spec))
    output = install_rule(_read(args.config), report["rule"]) if args.config else report
    with args.out.open("xb") as destination:
        destination.write(canonical(output))
    print(json.dumps({**{key: value for key, value in report.items() if key != "rule"},
        "rule_id": report["rule"]["id"], "output": str(args.out),
        "output_kind": "node_configuration" if args.config else "rule_build_report"}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
