"""Read persisted Hub blockers against their retained metadata observations.

No original bytes are fetched or inspected. Declared sizes and inferred member
families stay metadata claims; a parser binding is not a source-scope decision.
"""
from collections import Counter
import json
from urllib.parse import unquote, urlsplit

from .source_candidates import WITNESSES
from .source_identity import record_identity_details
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


def _size_totals():
    return {"candidates": 0, "known_declared_size_candidates": 0,
            "unknown_declared_size_candidates": 0, "conflicting_declared_size_candidates": 0,
            "declared_bytes_sum": 0, "declared_bytes_min": None, "declared_bytes_max": None}


def _add_size(totals, size, conflicting):
    totals["candidates"] += 1
    if size is None:
        totals["conflicting_declared_size_candidates" if conflicting
               else "unknown_declared_size_candidates"] += 1
        return
    totals["known_declared_size_candidates"] += 1
    totals["declared_bytes_sum"] += size
    totals["declared_bytes_min"] = size if totals["declared_bytes_min"] is None else min(totals["declared_bytes_min"], size)
    totals["declared_bytes_max"] = size if totals["declared_bytes_max"] is None else max(totals["declared_bytes_max"], size)


def _size_summary(totals):
    complete = not (totals["unknown_declared_size_candidates"] or totals["conflicting_declared_size_candidates"])
    return {**totals, "declared_bytes_complete": complete,
            "declared_bytes_total": totals["declared_bytes_sum"] if complete else None}


def _candidate_record(details):
    """Resolve all retained witnesses; never select the first available ID."""
    keys = sorted({key for detail in details for key in detail["record_keys"]})
    conflicts = {detail["reason"] for detail in details
                 if detail["status"] == "conflicting" and detail["reason"]}
    if len(keys) > 1 and len(details) > 1:
        conflicts.add("inconsistent_witness_records")
    identified = [detail["identity"] for detail in details if detail["identity"] is not None]
    conflicting = len(keys) > 1 or any(detail["status"] == "conflicting" for detail in details)
    flavors = {identity["flavor"] for identity in identified if identity["flavor"] is not None}
    identity = None
    if not conflicting and identified:
        identity = {**identified[0], "flavor": next(iter(flavors)) if len(flavors) == 1 else None}
    return {"identity": identity, "status": "conflicting" if conflicting else "identified" if identity else "unknown",
            "record_keys": keys, "reasons": sorted(conflicts), "flavor_conflict": len(flavors) > 1,
            "unknown_identity_witnesses": sum(detail["status"] == "unknown" for detail in details)}


def _record_summary(records, identity_states, identity_reasons, flavor_conflicts, sizes, unresolved, sample_limit):
    providers, candidate_flavors, record_flavors, combinations = Counter(), Counter(), Counter(), Counter()
    priced = unresolved_sizes = cost = 0
    examples = []
    for record in records.values():
        providers[record["provider"]] += 1
        candidate_flavors.update(record["candidate_flavors"])
        flavors = set(record["candidate_flavors"])
        record_flavors.update(flavors)
        known_flavors = flavors & {"auk", "parquet"}
        combinations["paired_auk_parquet_records" if len(known_flavors) == 2 else
                     "auk_without_parquet_records" if known_flavors == {"auk"} else
                     "parquet_without_auk_records" if known_flavors == {"parquet"} else
                     "unknown_flavor_records"] += 1
        declared = _size_summary(record["declared_sizes"])
        if not declared["declared_bytes_complete"]:
            unresolved_sizes += 1
        smallest = record["smallest_known_candidate"]
        if smallest is not None:
            priced += 1
            cost += smallest["declared_bytes"]
        examples.append({"key": record["key"], "provider": record["provider"], "record_id": record["record_id"],
                         "candidate_flavors": dict(sorted(record["candidate_flavors"].items())),
                         "candidate_states": dict(sorted(record["candidate_states"].items())),
                         "declared_sizes": declared, "smallest_known_candidate": smallest,
                         "minimum_declared_bytes": declared["declared_bytes_min"] if declared["declared_bytes_complete"] else None})
    # This is a price ordering of available declarations, not a decision to
    # skip other files, download a record or treat two derivatives as equivalent.
    examples.sort(key=lambda item: (item["smallest_known_candidate"] is None,
                                   item["smallest_known_candidate"]["declared_bytes"] if item["smallest_known_candidate"] else 0,
                                   item["key"]))
    count = len(records)
    return {"scope": "joined persisted-blocker candidates with unambiguous publisher record identity",
            "identified_candidates": identity_states["identified"],
            "unknown_identity_candidates": identity_states["unknown"],
            "conflicting_identity_candidates": identity_states["conflicting"],
            "identity_conflicts_by_reason": dict(sorted(identity_reasons.items())),
            "conflicting_flavor_candidates": flavor_conflicts,
            "unique_records": count, "records_by_provider": dict(sorted(providers.items())),
            "candidates_by_flavor": dict(sorted(candidate_flavors.items())),
            "records_by_flavor": dict(sorted(record_flavors.items())),
            **{key: combinations[key] for key in ("paired_auk_parquet_records", "auk_without_parquet_records",
                                                "parquet_without_auk_records", "unknown_flavor_records")},
            "declared_sizes": _size_summary(sizes),
            "one_candidate_per_record": {
                "records_with_known_size_candidate": priced,
                "records_without_known_size_candidate": count - priced,
                "records_with_unresolved_candidate_sizes": unresolved_sizes,
                "known_size_choice_bytes_sum": cost,
                "known_size_choice_bytes_total": cost if priced == count else None,
                "minimum_declared_bytes_total": cost if priced == count and not unresolved_sizes else None},
            "cost_order_examples": examples[:sample_limit], "unresolved_identity_examples": unresolved,
            "semantics": {
                "identity": "publisher record versions; not a count of independent evidence or interchangeable files",
                "flavors": "retained filename hints; a pair needs unambiguous AUK and Parquet candidates in the same record",
                "sizes": "exact integer sums of consistent publisher declarations; unknown or conflicting sizes are not zero",
                "known_size_choice": "one smallest known-size candidate per priced record; incomplete coverage and unpriced alternatives remain explicit",
                "minimum": "only determined when all candidates in all identified records have consistent declared sizes",
                "cost_order": "ascending smallest known candidate cost, then records without a known size; only examples are truncated",
                "decisions": "no content-equivalence, file-omission, source qualification or acquisition decision is inferred"}}


def inventory(source, queue, *, sample_limit=10):
    """Join actual source_blockers, never recompute them from today's bindings."""
    groups, names, unmatched, examples = {}, Counter(), [], []
    joined = rows_seen = 0
    reasons = Counter()
    records, identity_states, identity_reasons, unresolved = {}, Counter(), Counter(), []
    candidate_sizes, record_sizes, flavor_conflicts = _size_totals(), _size_totals(), 0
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
        bindings, metadata, invalid_sizes, record_details = {}, [], 0, []
        for witness in witnesses:
            record = json.loads(witness["observation"])
            record_details.append(record_identity_details(record, url))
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
        size_conflict = len(sizes) > 1 or bool(invalid_sizes)
        _add_size(candidate_sizes, size, size_conflict)
        record_info = _candidate_record(record_details)
        identity_states[record_info["status"]] += 1
        identity_reasons.update(record_info["reasons"])
        identity = record_info["identity"]
        if identity is None:
            if len(unresolved) < sample_limit:
                unresolved.append({"candidate_id": cached["candidate_id"], **record_info})
        else:
            flavor_conflicts += record_info["flavor_conflict"]
            _add_size(record_sizes, size, size_conflict)
            group = records.setdefault(identity["key"], {
                "key": identity["key"], "provider": identity["provider"], "record_id": identity["record_id"],
                "candidate_flavors": Counter(), "candidate_states": Counter(),
                "declared_sizes": _size_totals(), "smallest_known_candidate": None})
            group["candidate_flavors"][identity["flavor"] or "<unknown>"] += 1
            group["candidate_states"][candidate["state"]] += 1
            _add_size(group["declared_sizes"], size, size_conflict)
            smallest = group["smallest_known_candidate"]
            if size is not None and (smallest is None or (size, cached["candidate_id"]) < (smallest["declared_bytes"], smallest["candidate_id"])):
                group["smallest_known_candidate"] = {"candidate_id": cached["candidate_id"],
                    "flavor": identity["flavor"], "declared_bytes": size}
        names["has_observed_file_name" if "observation.file_name" in origins else "url_fallback_only"] += 1
        for signature in signatures:
            _add_size(groups.setdefault(signature, _size_totals()), size, size_conflict)
        if len(examples) < sample_limit:
            examples.append({"candidate_id": cached["candidate_id"], "source_url": url,
                "kind": kind, "candidate_state": candidate["state"], "cached_reasons": cached_reasons,
                "cached_at": cached["updated"], "witness_count": len(witnesses),
                "file_names": sorted(file_names), "filename_origins": sorted(origins),
                "declared_formats": sorted(formats), "declared_size_values": sorted(sizes),
                "declared_size_conflict": size_conflict, "record_identity": record_info,
                "checksums": [json.loads(value) for value in sorted(checksums)],
                "current_parser_bindings": [bindings[k] for k in sorted(bindings)],
                "metadata_witnesses": metadata})
    fields = ("suffix", "inner_format_hint", "kind", "host", "declared_format")
    return {"available": True, "persisted_blockers": rows_seen, "joined_candidates": joined,
            "unmatched_candidates": len(unmatched), "unmatched_examples": unmatched[:sample_limit],
            "cached_blockers_by_reason": dict(sorted(reasons.items())), "filename_sources": dict(names),
            "candidate_declared_sizes": _size_summary(candidate_sizes),
            "record_inventory": _record_summary(records, identity_states, identity_reasons, flavor_conflicts,
                                                 record_sizes, unresolved, sample_limit),
            "by_observed_descriptor": [{**dict(zip(fields, key)), **value} for key, value in sorted(groups.items())],
            "examples": examples,
            "semantics": {
                "source": "persisted Hub source_blockers joined through source_candidate_witnesses to observations",
                "sizes": "publisher-declared bytes; not downloaded, expanded, free disk or evidence yield",
                "groups": "candidate/descriptor-signature pairs; differing witnesses can put one candidate in multiple groups",
                "inner_format_hint": "filename hint only; archive members and schemas have not been inspected",
                "current_parser_binding": "capability after code upgrade, not enqueue acknowledgement, scope reopening or qualification",
                "scope_decisions": "explicit candidate states are retained; manuscript-only closures need exact object identity reconciliation"}}
