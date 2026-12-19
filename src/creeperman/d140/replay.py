"""Compare one retained whole original against D139 with an immutable B/A pair."""
from __future__ import annotations

import sqlite3
import time
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from ..core import YEARS, canonical, jsonl
from ..local_transfer import current_snapshot
from ..settle import settle
from ..source_execution import SCHEMA, parse_to_file
from ..source_review import close_contexts, review_to_file, validate_review_manifest
from .common import DEFAULT_LIMITS, digest, integer, require, save
from .frontier import Frontier
from .history import freeze
from .inbox import Inbox
from .local import consume
from .outbox import Outbox
from .protocol import parser_version
from .vault import _copy
from .worker import Worker


def _legacy(root, config, source, original, prior):
    """Use the actual D139 parser, reviewer and settle --reviewed."""
    task = {**source, "schema": SCHEMA}
    parsed, sidecar = root / "parser.jsonl", root / "review.jsonl"
    manifest = parse_to_file(task, original, parsed)
    try:
        review = review_to_file(task, manifest, parsed, original, sidecar, worker="reference",
                                config=config, cache=root / "cache")
        validate_review_manifest(task, manifest, review, sidecar)
    finally:
        close_contexts()
    save(root / "reference.json", {"parser": manifest, "review": review})
    decisions = root / "decisions.jsonl"
    with decisions.open("xb") as out:
        for _, row in jsonl(sidecar):
            if row.get("decision"):
                out.write(canonical({**row["decision"], "source_path": original.relative_to(root).as_posix()}))
    return settle(*(Path(config[k]) for k in ("baseline", "audit", "model")), decisions, root / "delta",
                  reviewed=prior, rule_version=config["source_review"]["rule_version"])


def _compare_sets(root, consumer, current, prior):
    """Check all Q, the physical witnesses and Δ independently of any EED tie."""
    with closing(sqlite3.connect(root / "comparison.sqlite")) as db, db:
        for table in ("legacy", "packets"):
            db.execute(f"CREATE TABLE {table}(h TEXT,y INTEGER,loc TEXT,PRIMARY KEY(h,y,loc)) WITHOUT ROWID")
        for _, row in jsonl(root / "decisions.jsonl"):
            db.execute("INSERT INTO legacy VALUES(?,?,?)", (row["hostname"], row["year"], row["record_locator"]))
        for path in (consumer / "reviews").glob("*/*/review.jsonl"):
            for _, row in jsonl(path):
                if d := row.get("decision"):
                    db.execute("INSERT OR IGNORE INTO packets VALUES(?,?,?)",
                               (d["hostname"], d["year"], d["record_locator"]))
        # Multiple subbatches can retain more witnesses for the same key.
        # Every D139 selected witness must still be present at its exact line.
        require(not db.execute("SELECT * FROM legacy EXCEPT SELECT * FROM packets LIMIT 1").fetchone(),
                "D140 lost a qualified key or its original locator")
        require(not db.execute("SELECT h,y FROM packets EXCEPT SELECT h,y FROM legacy LIMIT 1").fetchone(),
                "D140 gained an unexpected qualification")
        db.execute("CREATE TABLE expected(h TEXT,y INTEGER,PRIMARY KEY(h,y)) WITHOUT ROWID")
        db.executemany("INSERT INTO expected VALUES(?,?)", ((r["hostname"], r["year"]) for _, r in jsonl(prior)))
        for year in YEARS:
            with (root / "delta" / f"{year}.txt").open(encoding="ascii") as stream:
                db.executemany("INSERT INTO expected VALUES(?,?)", ((line.strip(), year) for line in stream))
        for _, row in jsonl(current):
            require(db.execute("DELETE FROM expected WHERE h=? AND y=?",
                               (row["hostname"], row["year"])).rowcount, "unexpected cumulative key")
        require(not db.execute("SELECT 1 FROM expected LIMIT 1").fetchone(), "missing cumulative keys")
        return db.execute("SELECT count(*) FROM legacy").fetchone()[0]


def compare(output, config, admission, original, *, limits=DEFAULT_LIMITS, source_db=None):
    """No network and no shared writer. Refuse reuse even after an interrupted run."""
    require(admission["transport"] == "retained" and admission.get("start", 1) == 1
            and admission.get("end") is None, "replay requires the complete retained original")
    require(admission.get("durability", "local-durable") == "local-durable",
            "offline replay only supports local-durable evidence")
    source, kind = admission["source"], config["data_kind"]
    root = Path(output).resolve()
    root.mkdir(parents=True, exist_ok=False)
    control = Frontier(root / "frontier", workers={"replay": ["cdxj"]}, consumer_id="offline",
                       data_kind=kind, limits=limits, lease_seconds=86400)
    budget = integer(admission["output_max_bytes"], 1)
    task = control.enqueue(source, provider=admission["provider"], contract=admission["contract"],
                           transport="retained", output_max_bytes=budget, source_db=source_db)
    ref = source["input"]
    copy = root / "inputs" / digest(ref["sha256"])
    _copy(Path(original), copy, ref)
    inbox = Inbox(root / "consumer", "offline", kind, disk_reserve=0, backlog_bytes=budget, limits=limits)
    frozen = freeze(inbox.root, config, isolation="retained_only")
    assets = {**config, "reviewed_pointer": str(inbox.root / "authority" / "current-reviewed.json"),
              "baseline_index": str(root / "baseline-index")}
    _, initial = current_snapshot(assets)
    prior = root / "prior.jsonl"
    _copy(initial, prior, {"sha256": frozen["sha256"], "bytes": initial.stat().st_size})
    started = time.monotonic()
    legacy = _legacy(root, assets, source, copy, prior)
    legacy_s = time.monotonic() - started
    box = Outbox(root / "outbox", "replay", kind, soft=budget, hard=budget, reserve=0)
    worker = Worker(box, control, inputs=copy.parent, limits=limits)
    started = time.monotonic()
    total, batches, count = Decimal(0), 0, 0
    while True:
        attempt = worker.tick()
        require(attempt["state"] in ("complete", "partial") and not attempt["late"],
                "replay did not finish its range: " + attempt["reason"])
        remaining = len(attempt["accepted"])
        while remaining:
            result = inbox.pull(control, {"replay": box})
            require(not result.get("errors") and result["state"] in ("pull", "idle"),
                    "incomplete replay transfer")
            remaining -= result["acked"]
        while True:
            result = consume(inbox, assets, processes=1)
            require(result["state"] in ("idle", "consumed"), "replay resource pressure")
            for batch in result["batches"]:
                total += Decimal(batch["net_eed"])
                count += batch["new_count"]
                batches += 1
            if not inbox.ready(1):
                break
        for _ in range(2):
            worker.tick(paused=True)
        require(not box.capacity()["used"], "uncleaned replay Outbox")
        if attempt["state"] == "complete":
            break
    elapsed = time.monotonic() - started
    current, ledger = current_snapshot(assets)
    qualified = _compare_sets(root, inbox.root, ledger, prior)
    require(total == Decimal(legacy["local_reviewed_new_eed"]) and count == sum(legacy["new_by_year"].values()),
            "replay net delta mismatch")
    report = {"schema": "d140.offline-comparison.v1", "data_kind": kind, "task_id": task["task_id"],
              "parser_version": parser_version(), "frozen": frozen, "source_sha256": ref["sha256"],
              "qualified_keys": qualified, "compared_delta_keys": count, "compared_delta_eed": str(total),
              "batches": batches, "production_contribution": "0", "legacy_s": legacy_s, "d140_s": elapsed,
              "checked_ledger_sha256": current["reviewed_sha256"]}
    save(root / "comparison.json", report)
    return report
