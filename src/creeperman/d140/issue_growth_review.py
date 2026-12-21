"""Read-only review drafts for previously authenticated D140 issue packets.

The only registered layout here is Power Play's scored website column.
The returned schema is intentionally not an operator approval or a settlement.
"""
from __future__ import annotations

import hashlib
from importlib import resources
from pathlib import Path
from urllib.parse import unquote, urlsplit

from .. import source_review
from . import issue_growth, periodical_lists
from .common import KINDS, decode, digest, fingerprint, integer, require

SCHEMA = "d140.periodical-review-draft.v1"
RELEASE = "d140.periodical-directory-rule.v1"


def _rows(item, edition):
    """Recheck the retained parser segment and keep its packet-local line numbers."""
    task = item["task"]
    manifest = task["d140"]["manifest"]
    expected = item["parser"]["result"]
    require(expected == manifest["segment"], "parser result differs from committed segment")
    sha, size, line = hashlib.sha256(), 0, 0
    records, positions = [], {}
    with Path(item["parser_cache"]["path"]).open("rb") as stream:
        for line, raw in enumerate(stream, 1):
            sha.update(raw)
            size += len(raw)
            row = decode(raw)
            require(row["source_url"] == task["source_url"] and row["input"] == task["input"],
                    "wrong retained issue")
            if row["record_type"] != "observation":
                continue
            r = row["record"]
            if r.get("kind") != "periodical_reference":
                continue
            o = r["ocr"]
            require(o["edition"] == edition["id"] and o["catalogue_sha256"] == edition["query_sha256"]
                    and o["catalogue_row"] == edition["doc_index"] and o["series"] == edition["series"]
                    and r["observed_year"] is None and r["year_evidence_for_target"] is False,
                    "wrong retained issue or date semantics")
            key = source_review._directory_entry_key(r)
            if key is not None:
                records.append(r)
                positions[key] = (line, hashlib.sha256(raw).hexdigest()) if key not in positions else None
    require(expected == {"sha256": sha.hexdigest(), "bytes": size} and line == manifest["record_count"],
            "changed retained parser segment")
    return records, positions


def draft(item, metadata_bytes, body, *, index, prior):
    """Use an edition_awards.packet result and already available original bytes.

    This function does no network I/O, parser execution or policy adoption.
    Unknown layouts never receive a spec. A reviewer still has to authorize
    exact entries under the current frozen edition policy.
    """
    task = item["task"]
    source, manifest = (task["d140"][k] for k in ("task", "manifest"))
    binding, edition = manifest["binding"], source["edition"]
    require(item["job_state"] == "parsed" and source["format"] == "periodical"
            and item["job"] == manifest["batch_id"] and task["source_url"] == binding["url"]
            and task["input"] == binding["input"], "not a retained periodical packet")
    md = decode(metadata_bytes)["metadata"]
    require(md["identifier"] == edition["id"], "wrong issue metadata")
    category = issue_growth.classify(edition["id"], md.get("title", ""))
    packet = dict(schema=SCHEMA, batch=digest(item["job"]), version=digest(item["version"]),
                  source_id=task["source_id"], parser=item["parser"]["result"], category=category,
                  entries=[], spec=None, eligible_for_annual=False)
    if category != "rated-sites":
        return dict(packet, needs="review_editorial_layout" if category else "ordinary_reference")
    require(task["input"] == {"bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()},
            "wrong OCR body")
    records, positions = _rows(item, edition)
    filename = unquote(urlsplit(task["source_url"]).path.rsplit("/", 1)[-1])
    inspection = periodical_lists.inspect(edition, metadata_bytes, body, filename,
                                         index=index, prior=prior, records=records)
    entries = []
    for entry in inspection["entries"]:
        pos = positions.get(source_review._entry_selector_key(entry["selector"]))
        if pos is not None:
            entries.append(dict(entry, line=pos[0], row_sha256=pos[1]))
    packet.update(entries=entries, fields=inspection["fields"], known=inspection["known"],
                  gaps=inspection["gaps"], recipe=inspection["recipe"])
    if entries:
        spec = periodical_lists.spec(task, entries[0])
        packet.update(spec=spec, needs="operator_review")
    else:
        packet.update(needs="verify_fields" if inspection["gaps"] else "no_new_listing")
    return dict(packet, draft_sha256=fingerprint(packet))


def implementation():
    """Keep this recipe independent of the existing publisher recipe pins."""
    from . import directory_bot, native

    root = resources.files("creeperman.d140")
    files = ("issue_growth_review.py", "issue_growth.py", "periodical_lists.py", "periodical_dates.py")
    return fingerprint([RELEASE, periodical_lists.RECIPE, directory_bot.BRIEF, native.LABELS,
                        {file: hashlib.sha256(root.joinpath(file).read_bytes().replace(b"\r\n", b"\n")).hexdigest()
                         for file in files}])


def freeze(*, kind, authority, review, reference, development, holdout, checks):
    """Describe an independent validation, distinct from controller adoption.

    Follow directory_bot.freeze's split and positive/negative controls. Keep
    the data kind explicit. A fixture certificate cannot authorize production.
    No holdout inputs, URLs, candidate rows or executable code enter the rule.
    """
    from . import directory_bot

    impl = implementation()
    dev, test = set(development), set(holdout)
    require(kind in KINDS and digest(reference) != impl and dev and test and dev.isdisjoint(test)
            and all(digest(v) for v in dev | test), "unbound or overlapping review groups")
    facts, outcomes, covered, inputs = [], set(), set(), set()
    for case in checks:
        group, key = case["group"], digest(case["input"])
        expected, actual = case["expected"], case["actual"]
        require(group in test and key not in inputs and case["kind"] == kind and expected == actual
                and (expected is None or digest(expected)), "invalid independent periodical check")
        inputs.add(key)
        covered.add(group)
        outcomes.add(expected is not None)
        facts.append(fingerprint([group, key, expected]))
    require(covered == test and len(outcomes) == 2, "incomplete periodical holdout")
    return dict(schema=RELEASE, kind=kind, recipe=periodical_lists.RECIPE, implementation=impl,
                authority=digest(authority), review=digest(review), reference=reference,
                requirements=directory_bot.BRIEF, train=fingerprint(sorted(dev)), test=fingerprint(sorted(test)),
                cases=fingerprint(sorted(facts)), groups=[len(dev), len(test)], checked=len(facts))


def compile_plan(item, metadata_bytes, body, *, index, context, frozen, registry, history, wall_millis):
    """Build one exact T2 request only under an active operator-owned release.

    No writes or external requests. Use edition_awards.packet and controller
    registries, never worker claims. Keep the previous review cost on replay.
    Mutable A is checked by the single writer, not folded into the plan digest.
    """
    from . import directory_bot, edition_awards

    scope = context.binding["id"], context.policy_sha256, periodical_lists.RECIPE
    approval = directory_bot.active(history, registry).get(scope)
    if not approval:
        return None
    release = registry[approval]
    require(release["schema"] == RELEASE and release["kind"] == context.data_kind
            and release["requirements"] == directory_bot.BRIEF and release["implementation"] == implementation()
            and release["reference"] != release["implementation"] and integer(release["checked"], 2)
            and all(digest(release[k]) for k in ("reference", "train", "test", "cases")),
            "unapproved periodical release")
    review = item["review_manifest"]
    require(review["authority"] == context.binding and review["data_kind"] == context.data_kind
            and review["policy_sha256"] == context.policy_sha256, "wrong review authority")
    index.verify_sources()
    proposal = draft(item, metadata_bytes, body, index=index, prior=())
    index.verify_sources()
    if not proposal["entries"]:
        return None
    require(proposal["recipe"] == release["recipe"] and proposal["needs"] == "operator_review",
            "wrong issue layout")
    entries = [dict(row, witness=dict(row["witness"], adoption=approval, recipe_hash=release["implementation"]))
               for row in proposal["entries"]]
    plan = dict(schema=edition_awards.SCHEMA, kind=context.data_kind, trial="T2",
                authority=context.binding["id"], policy=context.policy_sha256,
                freeze=digest(frozen), rule_version=context.rule_version, adoption=approval, entries=entries,
                review_cost=dict(requests=0, bytes=0, wall_millis=integer(wall_millis)),
                **{k: proposal[k] for k in ("batch", "version", "parser", "source_id", "spec")})
    edition_awards.validate(plan, context, frozen)
    return plan
