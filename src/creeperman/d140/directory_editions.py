"""Compile original-backed, per-entry plans on the private review host.

Inputs are complete edition_awards.packet groups plus independently held
directory bytes. The writer is the only process that may publish a credit.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import hashlib
import json
from math import ceil
import time

from .. import source_directory_rules, source_review
from . import edition_awards, historical_review, native, proposal_overlap
from .common import fingerprint, require


AUTHORITY = {
    "webwatch": "UKOLN WebWatch, survey of links from institutional home pages on 24 October 1997",
    "philweb": "Philippine Web Awards Archives, dated award ceremony and named winner in the printed URL table",
    "sparrow": "Golden House-Sparrow Site of the Day, named daily selections on the dated archive list",
    "birzeit": "Birzeit University Complete Guide to Palestine's Websites, individually dated original reviews preserved by Palestine Online",
    "arsvi": "arsvi.com annual website registration lists, dated sections with a single named site and original address",
    "adminet": "AdmiNet What's New archive, daily single-site homepage listings under a checked calendar heading",
    "botany": "Scott's Botanical Links at the University of Oklahoma, individual dated editorial site selections",
    "ncsa": "NCSA Mosaic What's New, daily named and printed site entries preserved by the Kitchen Closet mirror",
    "djsmap": "DJS Mapping weekly selected websites, date and selected site in a single listing",
    "oxford": "University of Oxford CTI Textual Studies, signed Web Sites of the Month selections",
    "labour": "LabourStart website awards, explicitly dated winning sites",
    "education": "Education World, monthly editorial site reviews with a named website and printed address",
    "edusites": "Education World, Great Sites for Teaching, individual listings with a dated article and printed URL",
    "watchday": "INTERNET Watch, Site of the Day, single featured site with masthead date and printed URL",
    **{k: "Webby Awards, named winners and visible printed URLs in the annual press release"
       for k in ("webby98", "webby00")},
    **{k: "D-Lib Magazine, individually listed Pointers in a dated issue" for k in ("dlib98", "dlib99", "dlib00", "dlib01")},
    **{k: "University of Wisconsin Internet Scout subject report, dated editorial resource listings"
       for k in ("scoutse", "scoutss", "scoutbe")},
}


def _stream(packets):
    rows, refs = [], {}
    native.validate_sequence([p["task"]["d140"]["manifest"] for p in packets])
    for part, item in enumerate(packets):
        task = item["task"]
        m = task["d140"]["manifest"]
        source = task["d140"]["task"]
        require(source == packets[0]["task"]["d140"]["task"] and source["task_id"] == m["task_id"]
                and m["batch_id"] == item["job"] and task["input"] == m["binding"]["input"]
                and m["segment"] == item["parser"]["result"],
                "incomplete or mixed directory packet group")
        check, size = hashlib.sha256(), 0
        with source_directory_rules._parser_stream(item) as fp:
            for line, raw in enumerate(fp, 1):
                check.update(raw)
                size += len(raw)
                row = json.loads(raw)
                rows.append(row)
                if row["record_type"] == "observation":
                    key = source_review._directory_entry_key(row["record"])
                    refs.setdefault(key, []).append((part, line, hashlib.sha256(raw).hexdigest()))
        require(item["parser"]["result"] == dict(sha256=check.hexdigest(), bytes=size),
                "directory packet stream changed")
    return rows, refs


def compile_plans(packets, body, context, frozen, prior, *, reviewer, receipt, calendar=None):
    """Return previews. Never install a rule, enqueue approvals or mutate A."""
    # On Windows a short review can fit inside one GetTickCount64 tick.
    started = time.perf_counter_ns()
    require(packets and reviewer.strip() and context.index and context.binding, "unbound edition review")
    task = packets[0]["task"]
    source = dict(task["d140"]["task"], input=task["input"])
    family = source["origin_family"]
    require(family in AUTHORITY and source["data_kind"] == context.data_kind == "recorded",
            "unsupported directory family")
    daily = family=="watchday" and calendar is not None and body is None and receipt is None
    require(daily or (receipt and receipt.get("provider") == source["provider"]
            and receipt.get("url") == source["source_url"]
            and (receipt.get("sha256") == task["input"]["sha256"] or
                 (family == "philweb" and calendar is not None))
            and receipt.get("bytes") == len(body) and receipt.get("attempt_id")), "unbound original verification")
    rows, refs = _stream(packets)
    if daily:
        from . import watch_retained
        m = task["d140"]["manifest"]
        matches = watch_retained.entries(source,m,rows,calendar)
        receipt = dict(source["input"],url=source["source_url"],provider=source["provider"],
                       attempt_id=m["attempt_id"],kind="verified_worker_input",batch=m["batch_id"])
    elif receipt["sha256"] == task["input"]["sha256"]:
        matches = historical_review.proposals(source, body, rows)
    else:
        from .directory_corroboration import join
        matches, receipt = join(source, rows, task["d140"]["manifest"], body, receipt, calendar)
    stats = Counter(matched=len(matches))
    years = defaultdict(list)
    seen = set()
    context.index.verify_sources()
    for proposal in matches:
        (recipe, url, digest), _, pair = proposal_overlap._entry(proposal)
        year, host = pair
        require(recipe == historical_review.PARSERS[family].RECIPE and url == source["source_url"]
                and digest == source["input"]["sha256"], "wrong directory recipe")
        key = source_review._entry_selector_key(proposal["selector"])
        if len(refs.get(key, ())) != 1:
            stats["ambiguous"] += 1
            continue
        # B and effective A cover a key regardless of the occurrence.
        # An unverified position can never consume that key.
        if pair in seen:
            stats["duplicate"] += 1
            continue
        if context.index.contains(year, host):
            seen.add(pair)
            stats["baseline"] += 1
            continue
        if pair in prior:
            seen.add(pair)
            stats["accepted"] += 1
            continue
        part, line, row_hash = refs[key][0]
        witness = proposal["witness"]
        require(witness.get("listing") and witness.get("date_basis") and witness.get("entry_location"),
                "incomplete site citation")
        years[part, year].append(dict(selector=proposal["selector"], line=line, row_sha256=row_hash,
                                     witness=dict(witness, original_verification=receipt)))
    context.index.verify_sources()
    result = []
    for (part, year), entries in sorted(years.items()):
        item = packets[part]
        recipe = historical_review.PARSERS[family].RECIPE
        spec = dict(id=recipe+"-"+fingerprint([source["source_url"], source["input"], year, part])[:18],
                    profile="reviewed_directory", entry_relation="listed_website_entry",
                    source_url=source["source_url"], input_sha256=source["input"]["sha256"],
                    source_authority=AUTHORITY[family], reviewer=reviewer, edition_year=year,
                    date_locator="Per-entry edition, date_basis and entry_location on the hash-bound directory page",
                    year_semantics="Year of this individual site listing or review, with no carry-forward",
                    reason="Named site and exact navigational address matched to a dated directory entry.")
        if family == "webwatch":
            # T3 accounts for the review. The underlying B3 observation is
            # of a retrieved source page, never of the destination service.
            spec.update(date_locator="Background crawl date and the Linked from cell in Analysis of Links",
                        year_semantics="Year UKOLN retrieved the listed institutional home page",
                        reason="The Linked from address identifies the source of a link measured by WebWatch.")
        elif daily:
            spec.update(date_locator="Paid day index and printed date immediately preceding the selected address",
                        reason="Daily title and date match the editorial calendar, printed URL and navigational anchor.")
        elif calendar is not None:
            spec.update(date_locator="Calendar link, dated award report and exact retained printed URL",
                        reason="Both paid captures agree on all printed URL records. The calendar confirms the ceremony.")
        plan = dict(schema=edition_awards.SCHEMA, trial="T3", kind=context.data_kind,
                    authority=context.binding["id"], freeze=frozen, rule_version=context.rule_version,
                    policy=context.policy_sha256, batch=item["job"], version=item["version"],
                    source_id=item["task"]["source_id"], parser=item["parser"]["result"],
                    entries=entries, spec=spec, review_cost=dict(requests=0, bytes=0, wall_millis=0))
        # Reject individual ineligible names without promoting siblings that
        # haven't also passed the writer's qualification and export checks.
        valid = []
        for entry in entries:
            pair = year,entry["selector"]["hostname"]
            if pair in seen:
                stats["duplicate"] += 1
                continue
            try:
                edition_awards.decisions(item, dict(plan, entries=[entry]), context, frozen)
            except ValueError as exc:
                if str(exc) not in ("failed directory qualification", "unexportable directory entry"):
                    raise
                stats["policy_rejected"] += 1
            else:
                seen.add(pair)
                valid.append(entry)
        if valid:
            plan["entries"] = valid
            result.append(plan)
    # Each approval is independently charged by discovery_policy. Split the
    # measured shared scan once, then measure each plan's qualification.
    shared_ns = (time.perf_counter_ns() - started) / max(1, len(result))
    for plan in result:
        item = next(item for item in packets if item["job"] == plan["batch"])
        tick = time.perf_counter_ns()
        edition_awards.decisions(item, plan, context, frozen)
        elapsed_ns = shared_ns + (time.perf_counter_ns() - tick)
        require(elapsed_ns > 0, "unmeasured directory review")
        plan["review_cost"]["wall_millis"] = ceil(elapsed_ns / 1_000_000)
        decisions = edition_awards.decisions(item, plan, context, frozen)
        require(len(decisions) == len(plan["entries"]), "incomplete directory decisions")
        stats["proposed"] += len(decisions)
    return result, dict(stats)
