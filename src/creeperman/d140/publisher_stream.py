"""Incrementally project publisher receipts onto a fixed B and rule release.

The cache holds discovery and lookup results only. Its entries are never
settlement receipts. A changed source, catalogue, parser, or B invalidates
exactly the affected key. Omit prior A from the projection: A is mutable
and must still be checked when the authoritative writer awards each tuple.
"""
from __future__ import annotations

from collections import Counter
from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3
from time import monotonic_ns

from . import directory_bot, publisher_directories as pd
from .common import decode, digest, fingerprint, integer, mkdir, require, wire

SCHEMA = "d140.publisher.projection.v1"


class Projection:
    def __init__(self, path, baseline, *, years, catalog=None):
        self.catalog = catalog
        self.index = baseline
        self.identity = fingerprint(dict(schema=SCHEMA, years={str(y): digest(s) for y, s in years.items()},
                                         catalog=fingerprint(catalog)))
        self.versions = {recipe: directory_bot.implementation(recipe) for recipe in ("pastinter-v1", "scout-v1")}
        path = Path(path)
        mkdir(path.parent)
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS pages (id TEXT PRIMARY KEY, payload BLOB, digest TEXT)")
        self.stats = Counter()

    def close(self):
        self.db.close()

    def _key(self, url, sha256):
        recipe = "pastinter-v1" if url.startswith(pd.PRINT + "/") else "scout-v1"
        return fingerprint([self.identity, self.versions[recipe], url, digest(sha256)])

    def _load(self, key):
        item = self.db.execute("SELECT payload,digest FROM pages WHERE id=?", (key,)).fetchone()
        if not item:
            return None
        value = decode(item[0])
        require(value["key"] == key and fingerprint(value) == item[1], "damaged publisher projection")
        return value

    def reuse(self, url, sha256, key):
        """Lookup for the compiler after it has verified the original bytes."""
        require(self._key(url, sha256) == key, "different publisher release or input")
        value = self._load(key)
        require(value is not None, "missing publisher projection")
        return value["outside"]

    def project(self, url, sha256, raw):
        require(hashlib.sha256(raw).hexdigest() == sha256, "changed publisher original")
        key = self._key(url, sha256)
        saved = self._load(key)
        if saved is not None:
            self.stats["hits"] += 1
            return saved
        task = dict(source_url=url, input=dict(sha256=sha256))
        keys, outside, flags = [], [], {}
        for entry in pd.entries(url, raw, catalog=self.catalog):
            pd.spec(task, entry)
            y, host = entry["year"], entry["selector"]["hostname"]
            keys.append([y, host])
            if (y, host) not in flags:
                flags[y, host] = not self.index.contains(y, host)
            if flags[y, host]:
                outside.append(entry)
        value = dict(key=key, keys=keys, outside=outside)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO pages VALUES(?,?,?)", (key, wire(value), fingerprint(value)))
            require(self._load(key) == value, "inconsistent publisher parser")
        self.stats["parsed"] += 1
        return value


def _accepted(slices):
    """Use the compiler's exact join. Multiple accepted rows are ambiguous."""
    matches = {}
    for packet in slices:
        task = packet["source"]
        require(task["format"] == "html", "expected publisher HTML packet")
        for line, row_hash, selector, status in packet["rows"]:
            if status == "accepted":
                integer(line, 1)
                digest(row_hash)
                key = task["source_url"], digest(task["input"]["sha256"]), fingerprint(selector)
                matches[key] = integer(task["input"]["bytes"], 1) if key not in matches else None
    return matches


def select(rows, *, prior, settled=(), prefer=(), integrity=None, reserved=(), slices=None):
    """Chronological first credit for scheduling, stable attribution for delivery.

    Yield is counted once per real key regardless of the number of queries
    containing a page. Prefer a retained detail page for evidence if present.
    With parser slices, choose among uniquely joinable alternatives only. This
    does not replace compile_plans' frozen policy or approval checks.
    """
    matches = _accepted(slices) if slices is not None else None
    seen, listed, credits, unique, delivery = set(), {}, {}, set(), {}
    settled = set(settled)
    reserved = set(reserved)
    excluded = {}
    counts = Counter()
    for issued, receipt, projected in sorted(rows, key=lambda v: (v[0], v[1]["url"])):
        url = receipt["url"]
        require(url not in credits, "duplicate publisher page")
        counts["pages"] += 1
        counts["entries"] += len(projected["keys"])
        counts["no_entry_pages"] += int(not projected["keys"])
        unique.update(map(tuple, projected["keys"]))
        units = 0
        for e in projected["outside"]:
            key = e["year"], e["selector"]["hostname"]
            require(e["witness"]["source_url"] == url and e["witness"]["input_sha256"] == receipt["sha256"],
                    "foreign publisher binding")
            if integrity is not None:
                from .publisher_integrity import classify
                reason = classify(integrity, *key)
                if reason is not None:
                    require(reason == "unrecognized_terminal_tld", "invalid publisher hostname")
                    require(key not in settled, "published hostname contradicts frozen rules")
                    excluded.setdefault(key, (reason, projected["key"]))
                    if key not in reserved:
                        continue
            if key not in seen and key not in prior and key not in excluded:
                units += 1
            seen.add(key)
            if key not in settled and key not in prior:
                if matches is not None:
                    ref = url, receipt["sha256"], fingerprint(e["selector"])
                    expected = matches.get(ref)
                    if expected is None or expected != receipt.get("bytes"):
                        continue
                rank = (url not in prefer, "/url/" not in url, url)
                if key not in listed or rank < listed[key]:
                    listed[key] = rank
                    delivery[key] = (receipt, e, projected["key"])
        credits[url] = dict(sha256=receipt["sha256"], units=units)
        if "elapsed_ms" in receipt:
            credits[url]["elapsed_ms"] = integer(receipt["elapsed_ms"], 1)
    result = dict(credits=credits, entries=[delivery[k] for k in sorted(delivery)])
    if matches is not None:
        result["unmatched"] = [list(key) for key in sorted(seen - prior - settled - delivery.keys())]
        counts["unmatched"] = len(result["unmatched"])
    if integrity is not None:
        counts["excluded_hosts"] = len(excluded)
        result["exclusions"] = [[y, name, *excluded[y, name]] for y, name in sorted(excluded)]
    result["counts"] = dict(counts, unique=len(unique), b_outer=len(seen), prior_hits=len(seen & prior),
                            covered=len(seen & settled), pending=len(delivery))
    return result


def project_all(path, index, *, years, catalog, inputs, prior, settled=(), prefer=(),
                integrity=None, reserved=(), slices=None):
    """Consume input iterators lazily. No write transaction spans parsing or index I/O."""
    with closing(Projection(path, index, years=years, catalog=catalog)) as cache:
        def pages():
            for at, receipt, raw in inputs:
                if slices is not None:
                    require(receipt.get("bytes", len(raw)) == len(raw), "changed publisher size")
                    receipt = dict(receipt, bytes=len(raw))
                yield at, receipt, cache.project(receipt["url"], receipt["sha256"], raw)
        result = select(pages(), prior=prior, settled=settled, prefer=prefer,
                        integrity=integrity, reserved=reserved, slices=slices)
        return dict(result, performance=dict(cache.stats), projection=cache.identity)


def project_retained(path, index, *, root, state, years, prior, settled=(), prefer=(),
                     integrity=None, reserved=(), slices=None):
    """Connect a discovery checkpoint to local projection without issuing GETs."""
    from . import publisher_discovery as discovery

    catalog = None
    if any(page["kind"] == "search" for page in state["pages"].values()):
        url = pd.PRINT + "/books"
        raw = discovery.retained(root)("print", url)
        require(raw, "missing retained publisher catalogue")
        catalog = pd.books(url, raw)
        require(catalog, "unrecognized publisher catalogue")
    return project_all(path, index, years=years, catalog=catalog, inputs=discovery.retained_inputs(root, state),
                       prior=prior, settled=settled, prefer=prefer, integrity=integrity,
                       reserved=reserved, slices=slices)


def _review_slice(item, context, freeze):
    """Extract selectors from the original authenticated, packet-local JSONL."""
    from .. import source_review

    task, review = item["task"], item["review_manifest"]
    expected = item["parser"]["result"]
    manifest = task["d140"]["manifest"]
    require(review["authority"] == context.binding and review["policy_sha256"] == context.policy_sha256
            and review["data_kind"] == context.data_kind and expected == manifest["segment"]
            and task["format"] == "html", "foreign publisher packet")
    rows, checksum, size, n = [], hashlib.sha256(), 0, 0
    with Path(item["parser_cache"]["path"]).open("rb") as stream:
        for n, raw in enumerate(stream, 1):
            checksum.update(raw)
            size += len(raw)
            row = decode(raw)
            require(row["source_url"] == task["source_url"] and row["input"] == task["input"],
                    "different publisher input")
            if row["record_type"] != "observation":
                continue
            record = row["record"]
            if (record.get("kind") != "html_reference" or not record.get("hostname")
                    or (record.get("extraction") or {}).get("status", "accepted") != "accepted"
                    or source_review._directory_entry_key(record) is None):
                continue
            rows.append((n, hashlib.sha256(raw).hexdigest(), source_review.directory_entry_selector(record),
                         "accepted"))
    require(expected == dict(bytes=size, sha256=checksum.hexdigest()) and n == manifest["record_count"],
            "changed publisher parser segment")
    return dict(source=task, rows=rows, parser=expected, authority=context.binding["id"],
                policy=context.policy_sha256, rule_version=context.rule_version, freeze=freeze,
                batch=item["job"], version=item["version"])


def compile_retained(path, *, root, state, inbox, batches, context, index, history, registry, reviewer,
                     prior=(), settled=(), integrity=None, reserved=()):
    """Compile only active, authority-owned publisher recipes. Never queue or approve.

    Batches are pairs of committed inbox batch and review version. Derive all
    packet metadata and row digests locally. Duplicated observations stay
    ambiguous. B is verified around the projection; the writer rechecks B/A.
    """
    from . import edition_awards
    from .common import sha
    from .material_routes import edition

    active = directory_bot.active(history, registry)
    scope = context.binding["id"], context.policy_sha256
    releases = {name: active[(*scope, name)] for name in ("pastinter-v1", "scout-v1")
                if active.get((*scope, name))}
    frozen = sha(inbox.root / "authority/frozen.json")
    slices = []
    for batch, version in dict.fromkeys(batches):
        item = edition_awards.packet(inbox, batch, version)
        url = item["task"]["source_url"]
        if any(edition(url, directory_bot.RECIPES[r][1]) == r for r in releases):
            slices.append(_review_slice(item, context, frozen))
    index.verify_sources()
    years = {y: index.annual[y]["sha256"] for y in index.years}
    result = project_retained(path, index, root=root, state=state, years=years, prior=set(prior), settled=settled,
                              integrity=integrity, reserved=reserved, slices=slices)
    index.verify_sources()
    plans = []
    for name, approval in releases.items():
        decisions = [e for _, e, _ in result["entries"] if e["witness"]["recipe"] == name]
        release = registry[approval]
        require(release["schema"] == "d140.directory-rule.v1" and release["requirements"] == directory_bot.BRIEF
                and integer(release["checked"], 2), "unexpected publisher release")
        plans.extend(directory_bot.compile_plans(slices, decisions, release, approval=approval, reviewer=reviewer))
    require(sum(len(p["entries"]) for p in plans) == len(result["entries"]), "missing publisher plan")
    # The ledger rejects all-zero feedback. Time only the independent direct
    # review, outside the cache transaction. Bind its first measurement to the
    # exact proposal so a retry cannot create a new approval from clock noise.
    with closing(sqlite3.connect(path)) as costs:
        costs.execute("""CREATE TABLE IF NOT EXISTS publisher_review_cost(
                       draft TEXT PRIMARY KEY, wall_millis INTEGER NOT NULL CHECK(wall_millis>0))""")
        for plan in plans:
            draft = fingerprint(plan)
            item = edition_awards.packet(inbox, plan["batch"], plan["version"])
            started = monotonic_ns()
            edition_awards.decisions(item, plan, context, frozen)
            elapsed = max(1, (monotonic_ns() - started + 999999) // 1000000)
            with costs:
                costs.execute("INSERT OR IGNORE INTO publisher_review_cost VALUES(?,?)", (draft, elapsed))
                measured, = costs.execute("SELECT wall_millis FROM publisher_review_cost WHERE draft=?",
                                          (draft,)).fetchone()
            plan["review_cost"]["wall_millis"] = integer(measured, 1)
    return dict(result, plans=plans, active=sorted(releases))
