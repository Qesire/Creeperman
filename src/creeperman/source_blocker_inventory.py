"""Read persisted Hub blockers against their retained metadata observations.

No original bytes are fetched or inspected. Declared sizes and inferred member
families stay metadata claims; a parser binding is not a source-scope decision.
"""
from collections import Counter
import json
from urllib.parse import unquote, urlsplit

from .source_candidates import WITNESSES
from .source_intake import format_binding
from .source_precheck import claims, size_value


def _name(record, url):
    declared = record.get("file_name")
    return (str(declared), "observation.file_name") if declared else (
        unquote(urlsplit(url).path).rsplit("/", 1)[-1], "url_path_fallback")


def _suffix(name):
    pieces = name.casefold().rsplit(".", 2)
    if len(pieces) < 2:
        return "<no_suffix>"
    return "." + ".".join(pieces[-2:] if pieces[-1] in ("gz", "bz2", "xz", "zst")
                           and len(pieces) == 3 else pieces[-1:])


def _inner_hint(name):
    name = name.casefold()
    for family in ("parquet", "auk"):
        if name.endswith(("-" + family + ".tar.gz", "-" + family + ".tgz")):
            return family
    return "<unknown>"


def inventory(source, queue, *, sample_limit=10):
    """Join actual source_blockers, never recompute them from today's bindings."""
    groups, names, unmatched, examples = {}, Counter(), [], []
    joined = rows_seen = 0
    reasons = Counter()
    for cached in queue.execute("SELECT candidate_id,body,updated FROM source_blockers ORDER BY candidate_id"):
        rows_seen += 1
        candidate = source.execute("SELECT * FROM source_candidates WHERE id=?", (cached["candidate_id"],)).fetchone()
        witnesses = list(source.execute(WITNESSES + " WHERE w.candidate_id=?", (cached["candidate_id"],)))
        try:
            cached_body = json.loads(cached["body"])
            cached_reasons = cached_body.get("reasons", [])
        except (ValueError, AttributeError):
            cached_reasons = ["invalid_cached_blocker_body"]
        reasons.update(set(cached_reasons))
        if candidate is None or not witnesses:
            unmatched.append(cached["candidate_id"])
            continue
        joined += 1
        url, kind = candidate["url"], candidate["kind"]
        formats, file_names, sizes, checksums, signatures, origins = set(), set(), set(), set(), set(), set()
        bindings, metadata, invalid_sizes = {}, [], 0
        for witness in witnesses:
            record = json.loads(witness["observation"])
            filename, origin = _name(record, url)
            declaration = record.get("format")
            declaration = declaration if isinstance(declaration, str) else "<undeclared>" if declaration is None else "<invalid_type>"
            formats.add(declaration)
            file_names.add(filename)
            origins.add(origin)
            signatures.add((_suffix(filename), _inner_hint(filename), kind, urlsplit(url).hostname or "", declaration))
            if record.get("size") is not None:
                try:
                    sizes.add(size_value(record["size"]))
                except (TypeError, ValueError):
                    invalid_sizes += 1
            try:
                checksums.add(json.dumps(claims(record), sort_keys=True))
            except (TypeError, ValueError):
                checksums.add(json.dumps({"descriptor_error": "invalid_checksums"}))
            binding = format_binding(record, url)
            if binding:
                bindings[binding["format"]] = binding
            metadata.append({"parent": witness["parent"], "resource_id": witness["resource_id"],
                             "locator": witness["locator"], "source_url": witness["source_url"],
                             "source_sha256": witness["source_sha256"]})
        # A source appears once per observed signature, not once per duplicate
        # witness. Conflicting sizes remain unresolved rather than being summed.
        size = next(iter(sizes)) if len(sizes) == 1 and not invalid_sizes else None
        names["has_observed_file_name" if "observation.file_name" in origins else "url_fallback_only"] += 1
        for signature in signatures:
            group = groups.setdefault(signature, {"candidates": 0, "known_declared_size_candidates": 0,
                "unknown_declared_size_candidates": 0, "conflicting_declared_size_candidates": 0,
                "declared_bytes_sum": 0, "declared_bytes_min": None, "declared_bytes_max": None})
            group["candidates"] += 1
            if size is None:
                group["conflicting_declared_size_candidates" if len(sizes) > 1 or invalid_sizes
                      else "unknown_declared_size_candidates"] += 1
            else:
                group["known_declared_size_candidates"] += 1
                group["declared_bytes_sum"] += size
                group["declared_bytes_min"] = size if group["declared_bytes_min"] is None else min(group["declared_bytes_min"], size)
                group["declared_bytes_max"] = size if group["declared_bytes_max"] is None else max(group["declared_bytes_max"], size)
        if len(examples) < sample_limit:
            examples.append({"candidate_id": cached["candidate_id"], "source_url": url,
                "kind": kind, "candidate_state": candidate["state"], "cached_reasons": cached_reasons,
                "cached_at": cached["updated"], "witness_count": len(witnesses),
                "file_names": sorted(file_names), "filename_origins": sorted(origins),
                "declared_formats": sorted(formats), "declared_size_values": sorted(sizes),
                "declared_size_conflict": len(sizes) > 1 or bool(invalid_sizes),
                "checksums": [json.loads(value) for value in sorted(checksums)],
                "current_parser_bindings": [bindings[k] for k in sorted(bindings)],
                "metadata_witnesses": metadata})
    fields = ("suffix", "inner_format_hint", "kind", "host", "declared_format")
    return {"available": True, "persisted_blockers": rows_seen, "joined_candidates": joined,
            "unmatched_candidates": len(unmatched), "unmatched_examples": unmatched[:sample_limit],
            "cached_blockers_by_reason": dict(sorted(reasons.items())), "filename_sources": dict(names),
            "by_observed_descriptor": [{**dict(zip(fields, key)), **value} for key, value in sorted(groups.items())],
            "examples": examples,
            "semantics": {
                "source": "persisted Hub source_blockers joined through source_candidate_witnesses to observations",
                "sizes": "publisher-declared bytes; not downloaded, expanded, free disk or evidence yield",
                "groups": "candidate/descriptor-signature pairs; differing witnesses can put one candidate in multiple groups",
                "inner_format_hint": "filename hint only; archive members and schemas have not been inspected",
                "current_parser_binding": "capability after code upgrade, not enqueue acknowledgement, scope reopening or qualification",
                "scope_decisions": "explicit candidate states are retained; manuscript-only closures need exact object identity reconciliation"}}
