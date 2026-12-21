"""Compile a tested directory recipe into exact, replayable operator proposals.

Agent observations may suggest a new parser or scope. They never execute in a
worker or grant the right to settle. The caller provides verified retained bytes,
not an untrusted worker's description of the evidence. Regression checks and
scope changes have separate, content-addressed identities.
"""
from __future__ import annotations

import hashlib
import re
from collections import defaultdict
from importlib import resources

from ..core import YEARS, url_host
from . import publisher_directories as pd
from .common import digest, fingerprint, require
from .edition_awards import SCHEMA

BRIEF = "579f36ac222c435dfdc51230f085aa43f11135c92ddcf8a2311e7fca26884aa4"
RECIPES = {
    "pastinter-v1": ("publisher_directories.py", "T2", "paper_directory_field", "publication"),
    "scout-v1": ("publisher_directories.py", "T3", "curated_directory_field", "issue_date"),
    "lsm-site-v2": ("lsm_directory.py", "T6", "named_site_field", "entry_revision"),
}


def implementation(recipe):
    require(recipe in RECIPES, "unknown directory parser")
    mod = resources.files("creeperman.d140")
    return fingerprint([recipe, RECIPES[recipe], BRIEF, {
        file: hashlib.sha256(mod.joinpath(file).read_bytes().replace(b"\r\n", b"\n")).hexdigest()
        for file in ("directory_bot.py", RECIPES[recipe][0])}])


def freeze(recipe, *, authority, review, reference, development, holdout, checks):
    """Require disjoint *group* IDs, never alternate pages from one query.

    checks is an independent replay over the retained holdout examples. Both
    accepted and rejected cases are required. No generated acceptance rate,
    weight or presumed human signoff is used for permission to publish.
    """
    impl = implementation(recipe)
    require(digest(reference) != impl, "self review")
    dev, test = set(development), set(holdout)
    require(dev and test and not dev.intersection(test), "holdout leakage")
    require(all(digest(k) for k in dev | test), "unbound input groups")
    seen, verdicts, facts = set(), set(), []
    for case in checks:
        c = case["group"]
        expected, actual = case["expected"], case["actual"]
        require(c in test and digest(case["input"]) and expected == actual
                and (expected is None or digest(expected)), "independent replay mismatch")
        seen.add(c)
        verdicts.add(expected is not None)
        facts.append(fingerprint([c, case["input"], expected]))
    require(seen == test and len(verdicts) == 2, "incomplete regression coverage")
    return dict(schema="d140.directory-rule.v1", recipe=recipe, implementation=impl, authority=digest(authority),
                review=digest(review), reference=reference, requirements=BRIEF,
                train=fingerprint(sorted(dev)), test=fingerprint(sorted(test)),
                cases=fingerprint(sorted(facts)), groups=[len(dev), len(test)], checked=len(facts))


def active(history, registry):
    """Replay a per-scope adoption or rollback; a switch never edits A."""
    selected, parent = {}, None
    for item in history:
        require(item["previous"] == parent and item["reason"].strip(), "broken recipe history")
        scope = (item["authority"], item["review"], item["recipe"])
        value = item["release"]
        require(selected.get(scope) == item["from"], "changed recipe head")
        if value is not None:
            rule = registry[value]
            require(value == fingerprint(rule) and scope == (rule["authority"], rule["review"], rule["recipe"]),
                    "foreign recipe")
        selected[scope] = value
        parent = fingerprint(item)
    return selected


def publisher(task, raw, *, catalog=None):
    require(hashlib.sha256(raw).hexdigest() == task["input"]["sha256"] and len(raw) == task["input"]["bytes"]
            and task["format"] == "html", "wrong publisher original")
    books = pd.books(pd.PRINT + "/books", catalog) if catalog is not None else None
    return pd.entries(task["source_url"], raw, catalog=books)


def compile_plans(slices, decisions, release, *, approval, reviewer, wall_millis=0):
    """Join on original, byte hash, position, reference and exact host.

    Permit a selector to appear in two independently dated editions. Do not
    expand a year interval or guess missing sites. An observed year is a
    listing year, never the launch date or implied continuity.
    """
    recipe = release["recipe"]
    require(approval == fingerprint(release) and implementation(recipe) == release["implementation"]
            and reviewer.strip() and type(wall_millis) is int and wall_millis >= 0, "inactive directory recipe")
    trial = RECIPES[recipe][1]
    refs = defaultdict(list)
    for packet in slices:
        require(release["authority"] == packet["authority"] and release["review"] == packet["policy"],
                "rule for a different frozen policy")
        task = packet["source"]
        for line, row_hash, selector, status in packet["rows"]:
            if status == "accepted":
                refs[(task["source_url"], task["input"]["sha256"], fingerprint(selector))].append(
                    (packet, line, digest(row_hash)))
    grouped, unique = {}, set()
    for decision in decisions:
        selector, witness, year = (decision[k] for k in ("selector", "witness", "year"))
        host = selector["hostname"]
        require(type(year) is int and year in YEARS and (year, host) not in unique
                and witness["recipe"] == recipe and witness["hostname"] == host
                and selector["reference"] == witness["original_url"]
                and re.match(r"(?i)^https?://", selector["reference"])
                and url_host(selector["reference"]) == host and year == int(witness["edition"][:4]),
                "wrong website or year")
        matches = refs[(witness["source_url"], witness["input_sha256"], fingerprint(selector))]
        require(len(matches) == 1, "missing or ambiguous directory observation")
        packet, line, row_hash = matches[0]
        unique.add((year, host))
        task = packet["source"]
        k = packet["batch"], year
        if k not in grouped:
            if recipe == "lsm-site-v2":
                from .lsm_directory import AUTHORITY, TEMPLATE
                spec = dict(id="lsm-record-" + str(year) + "-" + packet["batch"][:16], profile="reviewed_directory",
                            source_url=task["source_url"], input_sha256=task["input"]["sha256"], edition_year=year,
                            entry_relation="listed_website_entry", source_authority=AUTHORITY,
                            date_locator="Exact Entered-date in the named LSM block; field definition " + TEMPLATE,
                            year_semantics="Entry revision year, no transfer from archive storage or adjacent editions",
                            reason="Explicit web site in an individually dated distribution directory field.")
            else:
                spec = pd.spec(task, decision)
            spec["reviewer"] = reviewer
            grouped[k] = {**{key: packet[key] for key in
                              ("batch", "version", "parser", "authority", "policy", "freeze", "rule_version")},
                          "schema": SCHEMA, "kind": task["data_kind"], "source_id": task["source_id"],
                          "spec": spec, "trial": trial, "entries": [], "adoption": approval,
                          "review_cost": dict(requests=0, bytes=0, wall_millis=wall_millis)}
        grouped[k]["entries"].append(dict(line=line, row_sha256=row_hash, selector=selector,
                                           witness={**witness, "adoption": approval, "recipe_hash": release["implementation"]}))
    return [grouped[k] for k in sorted(grouped)]
