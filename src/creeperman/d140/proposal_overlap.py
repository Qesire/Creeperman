"""Offline, aggregate-only overlap of pinned, unapproved directory proposals.

Supply one --review PATH DIGEST per capture. DIGEST is either SHA-256 of
the gzip file or D140's canonical JSON fingerprint. An optional --baseline
uses an already prepared probe config. --cumulative accepts a sealed D140
daily ledger directory, never a live writer or an incremental publication.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import date
from decimal import Decimal
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import sqlite3

from .. import core
from . import probe, windows_ledger
from .common import DEFAULT_LIMITS, decode, digest, fingerprint, identifier, integer, require


def _entry(row):
    require(isinstance(row, dict) and set(row) == {"year", "selector", "witness"}, "invalid proposal")
    year, selector, w = row["year"], row["selector"], row["witness"]
    require(type(year) is int and year in core.YEARS and isinstance(w, dict)
            and isinstance(selector, dict) and selector.get("locator") == "document", "invalid proposal identity")
    name, ref = selector.get("hostname"), selector.get("reference")
    require(isinstance(name, str) and isinstance(ref, str) and not re.search(r"[\s<>\\]", ref),
            "invalid directory reference")
    kind = w.get("reference_kind")
    visible = w.get("recipe") == "publisher-dated-links-v1" and kind in ("text_url", "literal_www")
    address = ref
    if visible:
        from ..source_text import query_url, trim_url
        address = query_url(dict(raw_reference=ref, hostname=name)) if kind == "literal_www" else trim_url(ref)
    require(address and w.get("original_url") == ref and w.get("hostname") == name == core.url_host(address),
            "different reference or hostname")
    pos = selector.get("position")
    require(isinstance(pos, list) and len(pos) == 2, "missing document position")
    if visible or w.get("recipe") in ("webby-winners-v1", "philweb-printed-winners-v1"):
        # The award is a printed URL matched by the native text_url scanner.
        # Its location is a visible-text offset, never a hyperlink line number.
        require(pos[0] == "visible_character", "missing printed URL position")
    else:
        integer(pos[0], 1)
    integer(pos[1])
    for key in ("source_url", "entry_location", "date_basis", "edition"):
        require(isinstance(w.get(key), str) and w[key].strip(), "missing citation field")
    core.url_host(w["source_url"])
    stamp = w["edition"]
    require(re.fullmatch(r"[0-9]{4}(?:-[0-9]{2}(?:-[0-9]{2})?)?", stamp)
            and date.fromisoformat(stamp + {4: "-01-01", 7: "-01", 10: ""}[len(stamp)]).year == year,
            "incorrect proposal year")
    source = identifier(w.get("recipe")), w["source_url"], digest(w.get("input_sha256"))
    return source, tuple(pos), (year, name)


def _read(inputs, max_bytes):
    recipes = defaultdict(set)
    attempts, pins = {}, []
    rows = 0
    for path, expected in inputs:
        digest(expected)
        raw = Path(path).read_bytes()
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            body = stream.read(max_bytes + 1)
        require(len(body) <= max_bytes, "review exceeds --max-bytes")
        data = decode(body)
        pin = dict(sha256=hashlib.sha256(raw).hexdigest(), fingerprint=fingerprint(data))
        require(expected in pin.values(), "unmatched proposal digest")
        pins.append(pin)
        for aid, entries in data.items():
            identifier(aid)
            require(isinstance(entries, list), "invalid attempt entries")
            token = fingerprint(entries)
            if aid in attempts:
                require(attempts[aid] == token, "conflicting proposal attempt")
                continue
            attempts[aid] = token
            origin, positions = None, set()
            for entry in entries:
                source, pos, pair = _entry(entry)
                require((origin is None or origin == source) and pos not in positions,
                        "mixed originals or ambiguous position")
                origin = source
                positions.add(pos)
                recipes[source[0]].add(pair)
            rows += len(entries)
    require(pins, "missing review files")
    return recipes, pins, len(attempts), rows


def _baseline(config, binding, keys):
    with probe.open_baseline(config, prepare=False) as frozen:
        require(frozen.authority == binding["id"] and frozen.kind == "recorded", "unexpected baseline")
        with frozen.lock:
            frozen.index.verify_sources()
            hits = {key for key in sorted(keys) if frozen.index.contains(*key)}
            frozen.index.verify_sources()
    return hits


def _accepted(folder, binding, keys, expected):
    # Immutable SQLite ignores a WAL. Only use the sealed copy that can
    # reproduce the *full* publication from its per-website receipt table.
    root = Path(folder).resolve(strict=True)
    pointer = root / "current-reviewed.json"
    before = pointer.read_bytes()
    head = decode(before)
    if expected is not None:
        require(head["sha256"] == digest(expected), "different A snapshot")
    sidecars = [root / ("ledger.sqlite" + ext) for ext in ("-wal", "-shm", "-journal")]
    require(not any(p.exists() for p in sidecars), "requires sealed A snapshot")
    proof = windows_ledger.verify(root, binding["id"])
    require(proof["published"] == head["sha256"] and proof["revision"] == head["revision"],
            "A changed during verification")
    with closing(sqlite3.connect((root / "ledger.sqlite").as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        require(db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == integer(head["host_years"]),
                "incomplete cumulative publication")
    checksum, hits, prior = hashlib.sha256(), set(), None
    with (root / head["ledger"]).open("rb") as stream:
        for raw in stream:
            checksum.update(raw)
            item = decode(raw)
            name, year = item["hostname"], item["year"]
            require(item["authority"] == binding["id"] and item["validation_status"] == "verified_web_year"
                    and type(year) is int and year in core.YEARS and core.host(name) == name
                    and (prior is None or prior < (name, year)), "invalid A decision")
            prior = name, year
            if (year, name) in keys:
                hits.add((year, name))
    require(checksum.hexdigest() == head["sha256"] and pointer.read_bytes() == before
            and not any(p.exists() for p in sidecars), "A changed during screening")
    return hits, dict(revision=head["revision"], sha256=head["sha256"], host_years=head["host_years"])


def report(inputs, *, baseline=None, cumulative=None, expected_reviewed=None, audit=None, model=None,
           max_bytes=DEFAULT_LIMITS.uncompressed):
    recipes, pins, attempts, count = _read(inputs, integer(max_bytes, 1))
    keys = set().union(*recipes.values())
    require((audit is None) == (model is None), "supply both audit and model")
    require(cumulative is not None or expected_reviewed is None, "missing A directory")
    if baseline is not None and audit is None:
        path = Path(baseline).resolve()
        cfg = decode(path.read_bytes())
        audit, model = path.parent / cfg["audit"], path.parent / cfg["model"]
    if audit is None:
        repo = Path(__file__).resolve().parents[3]
        audit = repo / "audit/baseline_summary.json"
        model = repo / "docs/competition/equivalent_english_domain_calculator/q2_tld_top_langs.json"
        if not audit.exists() and not model.exists():
            audit = model = None
    require(audit is not None or (baseline is None and cumulative is None), "missing authority")
    binding = values = None
    if audit is not None:
        binding, _ = core.audit_binding(Path(audit), Path(model))
        values = core.weights(Path(model))
        require(core.sha(Path(model)) == binding["model_sha256"], "model changed")
    b = _baseline(baseline, binding, keys) if baseline is not None else None
    a = snapshot = None
    if cumulative is not None:
        a, snapshot = _accepted(cumulative, binding, keys, expected_reviewed)
    if b is not None and a is not None:
        require(not a.intersection(b), "overlap between A and B")

    def ceiling(group):
        if values is None or group is None:
            return None
        return str(sum((core.score(core.bit(y), h, values) for y, h in group), Decimal(0)))

    def counts(group):
        remaining = group - b - a if b is not None and a is not None else None
        return dict(distinct_pairs=len(group), gross_eed_ceiling=ceiling(group),
                    in_b=len(group & b) if b is not None else None,
                    in_a=len(group & a) if a is not None else None,
                    outside_b=len(group - b) if b is not None else None,
                    outside_both=len(remaining) if remaining is not None else None,
                    outside_both_eed_ceiling=ceiling(remaining))

    def annual(group):
        return {str(year): counts({p for p in group if p[0] == year}) for year in core.YEARS}

    return dict(schema="d140.proposal-overlap.v1", status="unapproved_proposals", net_eed=None,
                inputs=pins, attempts=attempts, proposals=count,
                authority=binding["id"] if binding else None, baseline_checked=b is not None, a_snapshot=snapshot,
                total=counts(keys), by_year=annual(keys),
                by_recipe={k: dict(**counts(v), by_year=annual(v)) for k, v in recipes.items()})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--review", action="append", nargs=2, metavar=("PATH", "DIGEST"), required=True)
    parser.add_argument("--baseline", type=Path, help="prepared D140 probe config")
    parser.add_argument("--cumulative", type=Path, help="sealed daily A snapshot directory")
    parser.add_argument("--expected-reviewed", help="pin the expected current A publication SHA-256")
    parser.add_argument("--audit", type=Path)
    parser.add_argument("--model", type=Path)
    parser.add_argument("--max-bytes", default=DEFAULT_LIMITS.uncompressed, type=int, help="per expanded input")
    args = vars(parser.parse_args(argv))
    inputs = args.pop("review")
    try:
        result = report(inputs, **args)
    except (ValueError, KeyError, TypeError, OSError, EOFError, LookupError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
