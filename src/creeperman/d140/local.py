"""Parallel validation and review, followed by one existing settlement writer."""
from __future__ import annotations

import hashlib
import math
import multiprocessing
import os
import shutil
import sqlite3
import tempfile
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from .. import source_execution as execution
from ..a_sync import delta_name
from ..core import canonical, sha
from ..local_transfer import current_snapshot
from ..locking import collector_lock
from ..runtime_resources import available_memory, parser_slots
from ..source_review import (
    INTERPRETATION_REVISION,
    close_contexts,
    include_adopted_rules,
    review_to_file,
    validate_review_manifest,
)
from ..source_settlement import Coordinator, _directory
from . import native, policies, transport_receipt, transported
from .common import (
    SCHEMA,
    checked,
    database,
    decode,
    digest,
    fingerprint,
    integer,
    mkdir,
    publish,
    require,
    save,
    sync_dir,
    uid,
    wire,
)
from .evidence import records
from .vault import finish_checkpoint, snapshot_sqlite
from .workplan import build_workplan

_GROUP_LINKS = os.name != "nt"


def _configuration(inbox, config):
    root = inbox.root.resolve() / "authority"
    frozen = decode((root / "frozen.json").read_bytes())
    review = config["source_review"]
    require(frozen["data_kind"] == config["data_kind"] == review["data_kind"] == inbox.kind
            and frozen["rule_version"] == review["rule_version"], "authority or review kind/version mismatch")
    initialized = root / "initialized.json"
    ledger = root / "ledger.sqlite"
    if initialized.exists():
        require(decode(initialized.read_bytes()) == {"freeze": sha(root / "frozen.json")}
                and ledger.is_file() and ledger.stat().st_size and not ledger.is_symlink(),
                "settlement database or frozen authority missing")
        with closing(sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True)) as db:
            require(db.execute("SELECT 1 FROM discovery_policy_meta WHERE key='binding'").fetchone(),
                    "unbound replacement ledger")
    else:
        pointer = decode((root / "current-reviewed.json").read_bytes())
        require(pointer["sha256"] == frozen["sha256"], "uninitialized ledger differs from frozen A")
    # An operator may pin the same already built sparse index on a cloud
    # consumer. Its identity and source metadata are still checked by B.
    index = inbox.root.resolve() / "cache" / "baseline"
    if config.get("shared_frozen_index"):
        index = Path(config["baseline"]).resolve() / "index"
        require(index.is_dir() and not index.is_symlink(), "missing frozen index")
    # Never inherit the D139 Hub, ledger, pointer or queue paths for writing.
    return {"state": str(root), "source_db": str(root / "ledger.sqlite"),
            "reviewed_pointer": str(root / "current-reviewed.json"),
            "audit": str(root / "audit.json"), "model": str(root / "model.json"),
            "baseline": str(Path(config["baseline"]).resolve()),
            "baseline_index": str(index), "pool_policies": bool(config.get("pool_policies")),
            "data_kind": inbox.kind, "source_review": review,
            "source_settlement": {"data_kind": inbox.kind, "snapshot_retention": 2}}


def _parser(entry, file, destination, limits, *, rows=None, accounted=False):
    """Use the retained packet as the verified input, never claim custody of a remote object.

    A source-specific rule bound solely to a whole-original digest cannot match
    an individual packet. Trusted capture rules still check origin and path.
    """
    source, m = entry["task"], entry["manifest"]
    task = {k: source[k] for k in ("source_id", "source_url", "origin_family", "format")}
    task.update(schema=execution.SCHEMA, input={"sha256": m["payload_sha256"], "bytes": m["compressed_bytes"]},
                source_locator="sha256:" + source["object_identity"], evidence_schema=SCHEMA,
                d140={"task": source, "manifest": m})
    before = execution._fingerprint(file.stat())
    hosts = set()

    def read(report, space):
        for row in records(file, source, m, limits, accounted=accounted):
            kind = row.pop("type")
            raw = row.pop("raw")
            if kind == "observation":
                hosts.add(row["hostname"])
            row["source_record_id"] = fingerprint([source["source_id"], source["source_url"],
                                                     source["object_identity"], row["locator"], raw])
            if rows is not None:
                value = ({**row, "source_id": task["source_id"], "origin_family": task["origin_family"]}
                         if kind == "observation" else row)
                rows.append(dict(record_type=kind, record=value, record_line=1 + len(rows),
                                 input=task["input"], source_url=task["source_url"],
                                 source_locator=task["source_locator"]))
            yield kind, row

    report, metadata = execution._reporter(None)
    manifest = execution._write_result(
        task, destination, hashlib.sha256(canonical(task)).hexdigest(), task["input"], False,
        record_source=read, verified_source=lambda: (file, before), report=report, metadata=metadata,
        progress=None, verification=None, workspace_reserve=None)
    manifest.update(evidence_schema=SCHEMA, unique_hosts=len(hosts))
    return task, manifest


def _prepare(root, entry, config, limits, version, consumer, acked, group_links=False):
    """Process-pool entry point. No worker opens the writable award database."""
    m = entry["manifest"]
    bid = digest(m["batch_id"])
    from .review_store import access
    access(root / "reviews" / bid / version / "prepared.json")
    path = mkdir(root / "reviews" / bid / version)
    prepared = path / "prepared.json"
    file = mkdir(root / "evidence") / (bid + ".ndjson.zst")
    incoming = root / "incoming" / file.name
    delivery = root / "receipts" / "received" / (bid + ".json")
    receipt = decode(delivery.read_bytes())
    require(receipt["consumer_id"] == consumer and receipt["entry"] == entry
            and receipt["file"] == incoming.relative_to(root).as_posix()
            and receipt["receipt"]["sha256"] == m["payload_sha256"]
            and wire(receipt["receipt"]) == acked, "unbound received evidence receipt")
    if not file.exists():
        if group_links:
            # The consumer only retires the old names once all workers
            # have verified their targets and the directory is durable.
            os.link(incoming, file)
        else:
            publish(incoming, file)
    checked(file, m["compressed_bytes"], m["payload_sha256"])
    if not group_links and incoming.exists():  # Recovery after a link but before unlink.
        checked(incoming, m["compressed_bytes"], m["payload_sha256"])
        incoming.unlink()
        sync_dir(incoming.parent)
    if not prepared.exists():
        parsed, sidecar = path / "parser.jsonl", path / "review.jsonl"
        from . import task_header
        route = task_header.confirmed(entry, receipt, limits)
        accounted = bool(route and native.compatible(entry["task"]))
        rows = []
        with execution._protected_original(file):
            packet = None
            if (route or task_header.lane(entry)) == "physical_cdxj":
                task, manifest = _parser(entry, file, parsed, limits, rows=rows, accounted=accounted)
            else:
                task, manifest, packet = transported.stage(entry, file, parsed, limits, delivery, consumer,
                                                           rows=rows, accounted=accounted)
            review = review_to_file(task, manifest, parsed, file, sidecar, worker=consumer,
                                    config=config, cache=root / "cache" / "reviews", transported=packet,
                                    short_packet=config.get("pool_policies", False), input_rows=rows)
        require(review["authority"] and review["baseline_snapshot"] and review["reviewed_snapshot"],
                "incomplete local review assets")
        # The single writer checks this immutable output at _settle.
        sync_dir(path)
        item = {"job": bid, "task": task, "parser": manifest, "review": review,
                "worker": consumer, "producer": m["node_id"], "version": version}
        if config.get("pool_policies"):
            policies.store(root, prepared, item)
        else:
            save(prepared, item)
    return prepared


def _retained(path, *, known=None):
    """Locate only consumer-owned artifacts. The caller validates both streams."""
    item = policies.load(path, known=known)
    parsed, sidecar = path.parent / "parser.jsonl", path.parent / "review.jsonl"
    require(not path.is_symlink() and not parsed.is_symlink() and not sidecar.is_symlink(),
            "unexpected symlink in review artifacts")
    return {**item, "parser_local": True, "parser_cache": {"path": str(parsed)},
            "review_manifest": item["review"], "review_path": sidecar, "sidecar_path": sidecar}


def _item(path, *, known=None):
    item = _retained(path, known=known)
    parser = item["parser"]["result"]
    checked(Path(item["parser_cache"]["path"]), parser["bytes"], parser["sha256"])
    validate_review_manifest(item["task"], item["parser"], item["review"], item["sidecar_path"])
    return item


def _settle(coordinator, prepared, entry, acked, *, known=None):
    """Reuse verified sidecars, exact staging, current-A checks and policy receipts."""
    item = _item(prepared, known=known)
    bid, review = item["job"], item["review"]
    m, source = entry["manifest"], entry["task"]
    original = (m["binding"]["input"] if native.is_native(source) else
                {"bytes": m["compressed_bytes"], "sha256": m["payload_sha256"]})
    require(item["task"]["d140"] == {"task": source, "manifest": m} and bid == m["batch_id"]
            and review["input"] == original
            and review["policy_sha256"] == coordinator.review.policy_sha256
            and review["authority"] == coordinator.binding, "wrong review binding")
    if native.is_native(source):
        require(review["original_availability"]["receipt_id"] == decode(acked)["receipt_id"],
                "prepared evidence differs from acknowledged receipt")
    qualified = coordinator._admit_review(review)
    stats = review["stats"]
    result = {"batch_id": bid, "review_version": item["version"], "review_sha256": review["result"]["sha256"],
              "policy_sha256": review["policy_sha256"], "authority": coordinator.binding["id"],
              "reviewed_sha256": review["reviewed_snapshot"]["sha256"],
              "observations": item["parser"]["stats"]["observations"],
              "rejected": item["parser"]["stats"]["rejected"], "unique_hosts": item["parser"]["unique_hosts"],
              "dated_keys": stats["unique_host_years"], "baseline_keys": stats["baseline_keys"],
              "review_snapshot_keys": stats["already_reviewed_keys"], "pending_keys": stats["pending_keys"],
              "qualified_keys": stats["source_reviewable_keys"], "undated": stats["undated_records"],
              "gaps": stats["unresolved_evidence_gap_records"], "review_s": review["timings"]["active_seconds"],
              "state": "review_pending", "new_count": 0, "net_eed": "0"}
    if native.is_native(source):
        result["source_links"] = item["parser"]["stats"]["source_links"]
        if (not result["observations"] and not result["rejected"]
                and m["binding"]["inspection"] != "complete_without_scope"):
            result["state"] = "no_observations"
    if not qualified:
        return result
    version = fingerprint({"batch": bid, "policy": review["policy_sha256"], "sidecar": result["review_sha256"]})
    directory = _directory(coordinator.state / "receipts", version, coordinator._records(item),
                           coordinator.binding, coordinator.rule_version, coordinator.model,
                           result["reviewed_sha256"])
    node = "d140:" + source["task_id"]
    with coordinator.f.db:
        coordinator.f.policy.register(node, kind="artifact", family=source["origin_family"],
                                      url=source["source_url"], operator="d140-" + source["format"], state="reviewed")
    # Import recomputes marginal awards in the same write transaction as
    # discovery_seen. Do not infer a net key from the parallel review's A.
    pointer = Path(coordinator.assets["reviewed_pointer"])
    with collector_lock(pointer, wait=True):
        current = decode(pointer.read_bytes())
        require(current["sha256"] == coordinator._meta("published_sha256")
                and current["authority"] == coordinator.binding["id"], "external reviewed pointer changed")
        receipt = coordinator.f.policy.import_settlement(
            directory, coordinator.model, node_id=node, scope_id="adjudicated:" + version,
            complete=True, learn_zero=False, metric_node=item["worker"],
            cost={"bytes": m["compressed_bytes"], "requests": 0,
                  "wall_millis": math.ceil(result["review_s"] * 1000)})
    return {**result, "state": "settled", "settlement_id": receipt["batch_id"],
            "idempotent": receipt["idempotent"],
            "new_count": receipt["new_count"], "net_eed": receipt["net_eed"]}


def _review_dir(inbox, bid, version):
    return inbox.root / "reviews" / digest(bid) / digest(version)


def workplan(inbox, out):
    def items():
        with database(inbox.path) as db:
            # One read snapshot selects immutable versions without holding the writer lock.
            for bid, entry, raw in db.execute("""SELECT batch_id,entry,result FROM incoming
                                                WHERE state='PROCESSED' ORDER BY batch_id"""):
                result = decode(raw)
                if result["gaps"]:
                    selected = decode(entry)
                    # The scanner verifies the sidecar with its row observer and
                    # the parser while projecting it. Avoid two extra full reads.
                    item = _retained(_review_dir(inbox, bid, result["review_version"]) / "prepared.json")
                    require(item["job"] == bid == selected["manifest"]["batch_id"] == result["batch_id"]
                            and item["version"] == result["review_version"] and item["worker"] == inbox.consumer
                            and item["review"]["result"]["sha256"] == result["review_sha256"]
                            and item["review"]["policy_sha256"] == result["policy_sha256"]
                            and item["task"]["d140"] == {k: selected[k] for k in ("manifest", "task")},
                            "workplan differs from selected D140 review")
                    yield item
    return build_workplan(items(), model=inbox.root / "authority" / "model.json", out=out,
                          data_kind=inbox.kind)


class ReviewPool:
    """Reuse spawned reviewers only across adjacent rounds of the same width."""

    def __init__(self):
        self.executor = None
        self.width = 0

    def close(self):
        if self.width == 1:
            close_contexts()
        if self.executor:
            self.executor.shutdown(wait=True, cancel_futures=True)
        self.executor, self.width = None, 0

    def prepare(self, calls, lanes):
        if lanes != self.width or not calls:
            self.close()
        if not calls:
            return []
        if lanes == 1:
            # The shared ReviewContext verifies its inputs and snapshots
            # the authority pointer on every call, just as a spawned worker
            # does. Do not reopen B merely because a page boundary passed.
            self.width = 1
            try:
                return [_prepare(*call) for call in calls]
            except BaseException:
                self.close()
                raise
        if not self.executor:
            self.executor = ProcessPoolExecutor(lanes, mp_context=multiprocessing.get_context("spawn"))
            self.width = lanes
        try:
            jobs = [self.executor.submit(_prepare, *call) for call in calls]
            return [job.result() for job in jobs]
        except BaseException:
            # No orphaned child may still write a prepared sidecar after the
            # settlement lock has passed to a recovering writer.
            self.close()
            raise


def _retire_inputs(inbox, entries):
    """A crash on either side of a directory flush leaves a recoverable name."""
    destination = inbox.root / "evidence"
    sync_dir(destination)
    for entry in entries:
        m = entry["manifest"]
        original = inbox.file(m["batch_id"])
        archived = destination / original.name
        if original.exists():
            require(not original.is_symlink() and not archived.is_symlink(), "unexpected evidence symlink")
            if not original.samefile(archived):
                # A restore can materialize two independent copies. Both
                # must still match the acknowledged payload before unlink.
                for path in (original, archived):
                    checked(path, m["compressed_bytes"], m["payload_sha256"])
            original.unlink()
    sync_dir(inbox.incoming)


def _acknowledged(inbox, entries):
    """Read just the confirmed receipts, once for the whole review group."""
    if not entries:
        return {}
    ids = wire([entry["manifest"]["batch_id"] for entry in entries]).decode()
    with database(inbox.path) as db:
        receipts = dict(db.execute("""SELECT i.batch_id,i.receipt FROM json_each(?) AS b
                            CROSS JOIN incoming AS i ON i.batch_id=b.value
                            WHERE i.state='ACKED' AND i.receipt IS NOT NULL""", (ids,)))
    require(len(receipts) == len(entries), "missing acknowledged evidence receipt")
    return receipts


def _prepare_many(inbox, entries, config, version, processes, receipts, pool=None):
    root = inbox.root.resolve()
    group_links = _GROUP_LINKS and len(entries) > 1
    calls = [(root, entry, config, inbox.limits, version, inbox.consumer,
              receipts[entry["manifest"]["batch_id"]], group_links) for entry in entries]
    if pool is not None:
        prepared = pool.prepare(calls, processes)
    else:
        with closing(ReviewPool()) as transient:
            prepared = transient.prepare(calls, processes)
    if group_links:
        _retire_inputs(inbox, entries)
    return prepared


def consume(inbox, config, *, limit=16, processes=2, pool=None):
    """One coalesced publication. Replaying a prepared scope cannot award it twice."""
    with collector_lock(inbox.root / "settlement"):
        settings = _configuration(inbox, config)
        fast = bool(config.get('receipt_only') and not inbox.vault)
        configured = settings["source_review"].get("rules") or []
        try:
            rules = include_adopted_rules(settings, configured)
        except (OSError, ValueError, KeyError):
            # ReviewContext reports policy diagnostics independently. A
            # missing queue hint cannot grant or deny a qualification.
            rules = configured
        entries = inbox.selection(limit, compact=fast, rules=rules)
        memory = available_memory()
        lanes = min(integer(processes, 1), parser_slots())
        if not fast:
            lanes = min(lanes, len(entries))
        if memory is not None:
            lanes = min(lanes, max(0, (memory - inbox.memory_reserve) // (2 * inbox.limits.uncompressed)))
        if pool is not None and (not entries or pool.width != lanes):
            pool.close()
        if entries and not lanes:
            return {"state": "memory_pressure"}
        if entries and shutil.disk_usage(inbox.root).free < inbox.reserve + sum(
                e["manifest"]["uncompressed_bytes"] * 4 for e in entries):
            if pool is not None:
                pool.close()
            return {"state": "disk_pressure"}
        with closing(Coordinator(settings)) as coordinator:
            authority = inbox.root / "authority"
            frozen = decode((authority / "frozen.json").read_bytes())
            require(coordinator.binding == frozen["authority"], "different authority from frozen A")
            if not (authority / "initialized.json").exists():
                save(authority / "initialized.json", {"freeze": sha(authority / "frozen.json")})
            current, _ = current_snapshot(settings)
            require(current["reviewed_sha256"] == coordinator._meta("published_sha256"),
                    "authority changed outside settlement")
            require(coordinator.review.data_kind == inbox.kind, "settlement data kind mismatch")
            version = fingerprint([coordinator.review.policy_sha256, coordinator.binding,
                                   INTERPRETATION_REVISION])
            if entries:
                if inbox.vault:
                    with database(inbox.path) as db:
                        outstanding = db.execute("SELECT 1 FROM reviews WHERE backup IS NULL LIMIT 1").fetchone()
                        head, request = db.execute("SELECT version,request FROM cold_checkpoint").fetchone()
                    if outstanding or request:
                        _backup(inbox, coordinator)
                    else:
                        # A different mount or an older restored copy must never
                        # compete with the current writer for the next award.
                        latest = inbox.vault.latest()
                        require((latest and fingerprint(latest)) == head, "cold checkpoint diverged")
                inbox.begin_round(entries, version)
            quick = (transport_receipt.prepare(inbox, entries, coordinator, version)
                     if entries and fast else {})
            pending = [e for e in entries if e["manifest"]["batch_id"] not in quick]
            receipts = _acknowledged(inbox, pending)
            prepared = _prepare_many(inbox, pending, settings, version, lanes, receipts, pool) if pending else []
            known = policies.snapshot(coordinator.review.policy) if settings.get("pool_policies") else None
            full = iter(prepared)
            results = [quick[entry["manifest"]["batch_id"]] if entry["manifest"]["batch_id"] in quick else
                       _settle(coordinator, next(full), entry, receipts[entry["manifest"]["batch_id"]],
                               known=known) for entry in entries]
            require(next(full, None) is None, "extra review sidecar")
            coordinator.publish_reviewed()
            if results:
                inbox.finish_round(results)
            for result in results:
                # Store the immutable historical receipt, but report zero
                # *current* credit on replay, including post-commit recovery.
                if result.get("idempotent"):
                    result.update(receipt_count=result["new_count"], receipt_eed=result["net_eed"],
                                  new_count=0, net_eed="0")
            backup = _backup(inbox, coordinator) if inbox.vault else None
            return {"state": "consumed" if entries else "idle", "batches": results,
                    "data_kind": inbox.kind, "published_sha256": coordinator._meta("published_sha256"),
                    "backup": backup}


def _backup(inbox, coordinator):
    """Coalesce authority snapshots and upload only new immutable review assets."""
    vault = inbox.vault
    require(vault.identity["data_kind"] == inbox.kind, "backup data kind mismatch")
    with database(inbox.path) as db:
        require(not db.execute("SELECT 1 FROM settlement_round").fetchone(), "publication still in progress")
        dirty = db.execute("SELECT 1 FROM reviews WHERE backup IS NULL LIMIT 1").fetchone()
        head, request = db.execute("SELECT version,request FROM cold_checkpoint").fetchone()
    root = inbox.root
    authority = root / "authority"
    pointer = decode((authority / "current-reviewed.json").read_bytes())
    require(pointer["sha256"] == coordinator._meta("published_sha256"), "unpublished award")
    latest = vault.latest()
    if (latest and fingerprint(latest)) != head:
        # Power loss after HEAD publication, before the local receipt. Only
        # finish our own exact operation, never bless a rollback or a fork.
        require(request and latest and latest["previous"] == head
                and latest["metadata"]["request_id"] == request
                and latest["metadata"]["freeze"] == sha(authority / "frozen.json")
                and latest["metadata"]["sha256"] == pointer["sha256"]
                and latest["metadata"]["revision"] == pointer["revision"], "cold checkpoint diverged")
        return finish_checkpoint(inbox.path, latest)
    if head and not dirty and not request:
        return None
    if not request:
        request = uid()
        with database(inbox.path, write=True) as db:
            db.execute("UPDATE cold_checkpoint SET request=?", (request,))
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp)
        snapshot_sqlite(authority / "ledger.sqlite", stage / "ledger.sqlite")
        snapshot_sqlite(inbox.path, stage / "inbox.sqlite")
        with database(stage / "inbox.sqlite", write=True) as db:
            # Pending deliveries have their own durability grade. A restore of
            # the award checkpoint must not assert receipt of absent files.
            # Compact negotiation records reference incoming. Prune the same
            # pending subset in the snapshot only, before its parent rows.
            db.execute("""DELETE FROM wire_receipts WHERE batch_id IN
                          (SELECT batch_id FROM incoming WHERE result IS NULL)""")
            db.execute("DELETE FROM incoming WHERE result IS NULL")
            db.execute("UPDATE pull SET request=NULL,cursor=''")
            db.execute("UPDATE reviews SET backup='checkpoint' WHERE backup IS NULL")
        with database(stage / "ledger.sqlite") as db:
            totals = db.execute("SELECT weight,count(*) FROM discovery_seen GROUP BY weight").fetchall()
        count = sum(n for _, n in totals)
        total = sum((Decimal(w)*n for w, n in totals), Decimal(0))
        require(count == pointer["host_years"], "inconsistent authority checkpoint")
        metadata = {"authority": coordinator.binding, "sha256": pointer["sha256"], "request_id": request,
                    "freeze": sha(authority / "frozen.json"),
                    "revision": pointer["revision"], "data_kind": inbox.kind, "host_years": count,
                    "eed": str(total), "rule_version": coordinator.rule_version,
                    "policy_sha256": coordinator.review.policy_sha256}
        save(stage / "policy.json", coordinator.review.policy)
        files = {"authority/ledger.sqlite": stage / "ledger.sqlite",
                 "authority/policy.json": stage / "policy.json", "inbox.sqlite": stage / "inbox.sqlite"}
        delta = delta_name(pointer["revision"], digest(pointer["delta_sha256"]))
        require(sha(authority / delta) == pointer["delta_sha256"], "award delta changed")
        assets = decode((authority / "frozen.json").read_bytes())["prior_assets"]
        for name, ref in assets.items():
            checked(authority / name, ref["bytes"], ref["sha256"])
        for name in ("model.json", "audit.json", "frozen.json", "initialized.json",
                     "current-reviewed.json", pointer["ledger"], delta, *assets):
            files["authority/" + name] = authority / name
        for path in checkpoint_assets(root, inbox.kind, pending_only=True):
            files[path.relative_to(root).as_posix()] = path
        unit = vault.commit(files.items(), metadata, predecessor=head, scratch=stage, reserve=inbox.reserve)
        return finish_checkpoint(inbox.path, unit)


def checkpoint_assets(root, kind, *, pending_only=False):
    """Cross-check custody, sidecars and awards before backup and after restore."""
    seen = set()
    query = """SELECT r.batch_id,r.version,r.result,i.entry,i.receipt
               FROM reviews r LEFT JOIN incoming i USING(batch_id)"""
    if pending_only:
        query += " WHERE r.backup IS NULL"
    ledger = root / "authority" / "ledger.sqlite"
    authority = decode((root / "authority/frozen.json").read_bytes())["authority"]["id"]
    with (database(root / "inbox.sqlite") as db,
          closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as awards):
        for bid, version, result, entry, receipt in db.execute(query):
            bid, version = digest(bid), digest(version)
            summary = decode(result)
            if "transport" in summary:
                require(bid == summary["batch_id"] and version == summary["review_version"],
                        "different transport identity")
                yield from transport_receipt.delivery(root, decode(entry), decode(receipt), summary,
                                                      kind=kind, authority=authority)
                continue
            directory = root / "reviews" / bid / version
            prepared = directory / "prepared.json"
            item = _item(prepared)
            delivery = root / "receipts" / "received" / (bid + ".json")
            body = decode(delivery.read_bytes())
            require(entry and receipt and body["entry"] == decode(entry) and body["receipt"] == decode(receipt),
                    "backup receipt differs from inbox")
            task, m = body["entry"]["task"], body["entry"]["manifest"]
            result = decode(result)
            require(task["data_kind"] == kind == item["review"]["data_kind"]
                    and body["receipt"]["sha256"] == m["payload_sha256"]
                    and body["consumer_id"] == item["worker"]
                    and item["review"]["original_location"]["worker"] == (
                        m["node_id"] if native.is_native(task) else item["worker"])
                    and (not native.is_native(task) or item["review"]["original_availability"]["receipt_id"]
                         == body["receipt"]["receipt_id"])
                    and item["producer"] == m["node_id"]
                    and item["task"]["d140"] == {"task": task, "manifest": m}
                    and m["batch_id"] == item["job"] == result["batch_id"] == bid
                    and item["version"] == result["review_version"] == version
                    and item["review"]["result"]["sha256"] == result["review_sha256"],
                    "unbound checkpoint evidence")
            review = item["review"]
            stats = review["stats"]
            require(result["authority"] == review["authority"]["id"]
                    and result["policy_sha256"] == review["policy_sha256"]
                    and result["review_s"] == review["timings"]["active_seconds"]
                    and result["rejected"] == item["parser"]["stats"]["rejected"]
                    and result["observations"] == item["parser"]["stats"]["observations"]
                    and result["dated_keys"] == stats["unique_host_years"]
                    and result["qualified_keys"] == stats["source_reviewable_keys"]
                    and (not native.is_native(task) or result["source_links"] == item["parser"]["stats"]["source_links"])
                    and result["undated"] == stats["undated_records"]
                    and result["gaps"] == stats["unresolved_evidence_gap_records"]
                    and result["pending_keys"] == stats["pending_keys"]
                    and bool(result.get("settlement_id")) == bool(stats["source_reviewable_keys"]),
                    "review summary differs from validated evidence")
            if result.get("settlement_id"):
                scope = fingerprint({"batch": bid, "policy": review["policy_sha256"],
                                     "sidecar": result["review_sha256"]})
                award = awards.execute("""SELECT b.new_count,b.net_eed FROM discovery_batches b
                    JOIN discovery_batch_receipts r ON b.id=r.batch_id
                    WHERE b.id=? AND b.node_id=? AND b.scope_id=? AND b.complete=1 AND b.prior=0""",
                    (result["settlement_id"], "d140:" + task["task_id"], "adjudicated:" + scope)).fetchone()
                require(award == (result["new_count"], result["net_eed"]), "missing or divergent award receipt")
            yield checked(root / "evidence" / (bid + ".ndjson.zst"), m["compressed_bytes"], m["payload_sha256"])
            yield delivery
            if "full_sha256" in decode(prepared.read_bytes()) and review["policy_sha256"] not in seen:
                seen.add(review["policy_sha256"])
                yield policies.reference(root / "policies", review["policy_sha256"])
            yield prepared
            yield directory / "parser.jsonl"
            yield directory / "review.jsonl"
