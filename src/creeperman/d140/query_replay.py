"""Frozen, read-only D112 next-turn comparisons. No requests, predictions or adoption."""
from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

from ..core import sha
from . import periodical, selection
from .common import (
    MIB,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    require,
    save,
    wire,
)


def _trace(program, kind, path, expected, asset):
    """Compile exact series/year predicates from a pinned private selection record.

    No evaluation of scripts or free-form expressions. Each supporting line
    must be present before a rule can occupy an existing D106 probe turn.
    """
    if path is None:
        require(expected is None and asset is None, "missing Agent trace")
        return []
    require(asset is not None and expected is not None, "pin the trace and supply its source")
    periodical._stat(path, 256*1024)
    raw = path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == digest(expected), "untrusted Agent trace")
    manifest = decode(raw)
    require(set(manifest) == {"schema", "data_kind", "author", "reviewer", "asset_sha256", "queries"}
            and manifest["schema"] == "d140.query-trace.v1" and manifest["data_kind"] == kind
            and identifier(manifest["author"]).casefold() != identifier(manifest["reviewer"]).casefold(),
            "wrong Agent trace or missing independent review")
    queries = manifest["queries"]
    require(isinstance(queries, list) and 1 <= len(queries) <= 64, "expected a bounded list of queries")
    needed = {integer(row[k], 1) for row in queries for k in ("line", "basis_line")}
    lines, checksum = {}, hashlib.sha256()
    periodical._stat(asset, 64*MIB)
    with asset.open("rb") as stream:
        for ordinal, line in enumerate(iter(lambda: stream.readline(MIB+1), b""), 1):
            require(len(line) <= MIB and stream.tell() <= 64*MIB, "oversize selection asset")
            checksum.update(line)
            if ordinal in needed:
                lines[ordinal] = line.decode("utf-8").strip()
    require(checksum.hexdigest() == digest(manifest["asset_sha256"]) and needed == lines.keys()
            and all(lines.values()), "changed or missing selection evidence")
    rules, seen = [], set()
    for row in queries:
        require(set(row) == {"origin", "line", "basis_line", "series", "year"}
                and row["origin"] in ("subagent", "agent_selected", "agent_script")
                and program.valid_series(row["series"]), "unsupported Agent query")
        year = integer(row["year"], 1996, 2001)
        predicate = f'year:{year} AND collection:"{row["series"]}"'
        url = program.url(program.CONSTRAINT + predicate, 1)
        value = lines[row["line"]]
        require(value in (predicate, url, program.CONSTRAINT + predicate) and row["basis_line"] != row["line"]
                and url not in seen,
                "unwitnessed or duplicate Agent query")
        seen.add(url)
        rules.append({"url": url, "origin": row["origin"], "witness": fingerprint([expected, row]),
                      "basis_sha256": fingerprint(lines[row["basis_line"]])})
    return rules


def _choose(db, at, seed, scores, live, hints, stock, samples, rules):
    # generator() isolates the legacy globals for one arm. Always let the
    # original chooser decide eligibility, cadence, retry windows and gain112.
    program = periodical.generator(lambda: at, cohorts=samples)
    probe = program.proposed106
    match = None

    def prioritize(rows, tried):
        nonlocal match
        choice = probe(rows, tried)
        if choice:
            for rule in rules:
                if rule["url"] not in tried:
                    match = rule
                    return "returns106-agent-" + rule["witness"][:16], rule["url"]
        return choice

    if rules:
        program.proposed106 = prioritize
    choice = program.choose69(db, seed, scores, live, hints, stock)
    choice = periodical.periodical_windows.choose(program, db, choice, at)
    if choice is None:
        return {"state": "sources_exhausted"}
    topic, url = choice
    return {"state": "selected", "topic": topic, "query": url, "page": periodical._query_page(url),
            "query_url_sha256": fingerprint(url), "agent_trace": match}


def _snapshot(db):
    checksum = hashlib.sha256()
    for sql in ("SELECT id,at,topic,url,sha,found,received,added,state,elapsed,hex(cost) FROM searches ORDER BY id",
                "SELECT seq,id,series,query_sha256,doc_index,year,date,hex(alias),projection FROM catalogue ORDER BY seq",
                "SELECT k,v FROM settings ORDER BY k"):
        checksum.update(wire(sql))
        for row in db.execute(sql):
            checksum.update(wire(list(row)) + b"\n")
    return checksum.hexdigest()


def compare(state, kind, seed_path, stock_path, output, *, at, feedback=None, measured=None,
            receipt_sha256=None, trace=None, trace_sha256=None, asset=None):
    """Read one existing discovery snapshot. Never start an owner, advance a cursor or invoke fetch."""
    at = integer(at)
    require((measured is None) == (receipt_sha256 is None), "pin measured query feedback")
    seed = decode(seed_path.read_bytes())
    periodical._stat(stock_path, MIB)
    stock = decode(stock_path.read_bytes())
    require(isinstance(stock, dict), "invalid stock snapshot")
    for series, n in stock.items():
        require(periodical._SERIES.fullmatch(series), "invalid stock series")
        integer(n)
    program = periodical.generator(lambda: at)
    rules = _trace(program, kind, trace, trace_sha256, asset)
    uri = (Path(state) / "discovery.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        require(db.execute("""SELECT 1 FROM identity WHERE name='d140.d112.v1'
                    AND json_extract(value,'$[0]')=? AND json_extract(value,'$[1]')=?""",
                           (kind, fingerprint(seed))).fetchone(), "unrelated discovery seed or data kind")
        require(not db.execute("""SELECT 1 FROM searches WHERE state='acquired' OR total>sent
                UNION ALL SELECT 1 FROM catalogue WHERE projection='shelf64'
                    AND id NOT IN (SELECT id FROM legacy_items) LIMIT 1""").fetchone(),
                "resume the staged page before comparing the next query")
        past = db.execute("SELECT at,state,elapsed FROM searches ORDER BY id DESC LIMIT 16").fetchall()
        require(not past or at >= past[0]["at"], "decision time precedes the snapshot")
        due = periodical.retry_epoch(db, program)
        scores, live, hints = periodical.ranking(program, db, at, seed, feedback, kind)
        samples = selection.measured_queries(db, measured, receipt_sha256, kind) if measured else {}
        context = {"release": periodical._MANIFEST, "at": at, "snapshot": _snapshot(db),
                   "seed": fingerprint(seed), "live": fingerprint(live), "hints": fingerprint(hints),
                   "stock": fingerprint(stock), "trace": trace_sha256, "feedback": receipt_sha256,
                   "measured_queries": len(samples), "agent_queries": len(rules)}
        arms = {}
        for name, learned, agent in (("d112", False, False), ("measured", True, False),
                                     ("agent", False, True), ("hybrid", True, True)):
            missing = []
            if learned and not samples:
                missing.append("no_measured_queries")
            if agent and not rules:
                missing.append("missing_agent_trace")
            if missing:
                arms[name] = {"state": "unavailable", "reasons": missing}
            elif due > at:
                arms[name] = {"state": "cooldown", "retry_after_s": due-at}
            else:
                arms[name] = _choose(db, at, seed, scores, live, hints, stock,
                                     samples if learned else None, rules if agent else [])
    result = {"schema": "d140.query-comparison.v1", "data_kind": kind, "context": context,
              "decisions": arms, "requests": 0, "net_eed": None, "winner": None}
    save(Path(output), result)
    return {"sha256": sha(Path(output)), "context": fingerprint(context), "requests": 0,
            "states": {k: v["state"] for k, v in arms.items()}}
