"""Freeze a real cumulative A and inventory old ledgers without mutating D139."""
from __future__ import annotations

import hashlib
import json
import os
import stat
import sqlite3
import tempfile
import time
from contextlib import ExitStack, closing, contextmanager
from decimal import Decimal
from pathlib import Path

from ..a_sync import delta_name
from ..baseline_index import BaselineIndex
from ..core import YEARS, audit_binding, canonical, host, jsonl, sha, weights
from ..local_transfer import current_snapshot
from ..locking import collector_lock
from ..source_review import review_policy_identity
from .common import (
    KINDS,
    checked,
    decode,
    digest,
    identifier,
    mkdir,
    require,
    save,
    sync,
    sync_dir,
)
from .vault import _copy, snapshot_sqlite


def _measure(ledger, authority, rules, model, *, database=None, kind=None, baseline=None):
    """An exact set comparison, not just a count from a prior delta report."""
    values = weights(model)
    count, total = 0, Decimal(0)
    with closing(sqlite3.connect("")) as keys:
        keys.execute("CREATE TABLE seen(h TEXT,y INTEGER,PRIMARY KEY(h,y)) WITHOUT ROWID")
        for line, row in jsonl(ledger):
            name, year = row["hostname"], row["year"]
            require(host(name) == name and type(year) is int and year in YEARS
                    and row["authority"] == authority["id"] and row["rule_version"] == rules
                    and row["validation_status"] == "verified_web_year" and row["evidence_id"]
                    and row["reviewer"] and row["reason"], f"invalid prior decision at {line}")
            if baseline is not None:
                require(not baseline.contains(year, name), "cumulative A overlaps the frozen baseline")
            keys.execute("INSERT INTO seen VALUES(?,?)", (name, year))
            count += 1
            total += values.get(name.rsplit(".", 1)[1], Decimal(0))
        if database:
            keys.execute("ATTACH DATABASE ? AS old", (str(database),))
            old = keys.execute("""SELECT value FROM old.discovery_policy_meta
                WHERE key='competition_data_kind'""").fetchone()
            require(old and json.loads(old[0]) == kind, "prior ledger data kind mismatch")
            require(keys.execute("SELECT count(*) FROM old.discovery_seen").fetchone()[0] == count
                    and not keys.execute("""SELECT 1 FROM seen s WHERE NOT EXISTS
                        (SELECT 1 FROM old.discovery_seen d WHERE d.hostname=s.h AND d.year=s.y)
                        LIMIT 1""").fetchone(), "snapshot differs from cumulative A")
            for h, weight in keys.execute("SELECT hostname,weight FROM old.discovery_seen"):
                require(Decimal(weight) == values.get(h.rsplit(".", 1)[1], Decimal(0)),
                        "prior ledger weight mismatch")
    return {"host_years": count, "eed": str(total)}


def check_snapshot(root, metadata):
    authority = Path(root) / "authority"
    config = {"model": authority / "model.json", "audit": authority / "audit.json",
              "reviewed_pointer": authority / "current-reviewed.json"}
    binding, _ = audit_binding(config["audit"], config["model"])
    pointer, ledger = current_snapshot(config)
    require(binding == metadata["authority"] and pointer["reviewed_sha256"] == metadata["sha256"],
            "snapshot authority or SHA mismatch")
    database = authority / "ledger.sqlite"
    if "revision" in metadata:
        require(database.is_file() and (Path(root) / "inbox.sqlite").is_file(),
                "missing settlement database")
        publication = decode(config["reviewed_pointer"].read_bytes())
        delta = digest(publication["delta_sha256"])
        require(sha(authority / delta_name(publication["revision"], delta)) == delta, "award delta changed")
        require(publication["revision"] == metadata["revision"]
                and sha(authority / "frozen.json") == metadata["freeze"]
                and decode((authority / "initialized.json").read_bytes()) == {"freeze": metadata["freeze"]},
                "authority checkpoint version mismatch")
        policy = decode((authority / "policy.json").read_bytes())
        require(hashlib.sha256(canonical(policy)).hexdigest() == metadata["policy_sha256"],
                "checkpoint policy mismatch")
    frozen = decode((authority / "frozen.json").read_bytes())
    for name, ref in frozen.get("prior_assets", {}).items():
        require(name in ("prior-receipts.jsonl", "prior-witnesses.jsonl"), "unexpected history asset")
        checked(authority / name, ref["bytes"], ref["sha256"])
    actual = _measure(ledger, binding, metadata["rule_version"], config["model"],
                      database=database if database.is_file() else None, kind=metadata["data_kind"])
    require(actual["host_years"] == metadata["host_years"]
            and Decimal(actual["eed"]) == Decimal(metadata["eed"]), "snapshot totals mismatch")
    return actual


def inventory(root, databases, *, assets=None, data_kind=None):
    """Versioned read-only source/queue/sender snapshots, including failed scopes and permits."""
    require(data_kind is None or data_kind in KINDS, "invalid inventory kind")
    require(not databases.keys() & (assets or {}).keys(), "duplicate asset and database label")
    root = Path(root)
    root.mkdir(parents=True, exist_ok=False)
    files, missing = {}, {}
    for label, value in {**databases, **(assets or {})}.items():
        identifier(label)
        require(":" not in label, "invalid snapshot label")
        path = Path(value)
        dst = root / (label + (".sqlite" if label in databases else ".asset"))
        try:
            if label in databases:
                snapshot_sqlite(path, dst)
            else:
                _copy(path, dst, {"bytes": path.stat().st_size, "sha256": sha(path)})
            files[label] = {"name": dst.name, "sha256": sha(dst), "bytes": dst.stat().st_size}
        except (OSError, ValueError, sqlite3.Error) as exc:
            missing[label] = type(exc).__name__
    if "queue" in files:
        with closing(sqlite3.connect((root / "queue.sqlite").resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            for table, fields in (
                ("source_jobs", "id,state,task,manifest,error,available,attempts"),
                ("source_leases", "job,worker,started,until_epoch,ended,status"),
                ("source_failures", "id,phase,reason,at,next_epoch"),
                ("source_network_hosts", "host,last_started,next_epoch,interval"),
                ("source_network_job_backoff", "job,host,failures,next_epoch"),
                ("source_network_grants", "id,permit_id,granted,recovered"),
                ("source_network_permits", "id,host,started,ended,http_status,bytes,error")):
                if not db.execute("SELECT 1 FROM sqlite_schema WHERE name=?", (table,)).fetchone():
                    missing[table] = "missing_table"
                    continue
                path = root / (table + ".jsonl")
                with path.open("xb") as out:
                    count = 0
                    for row in db.execute(f"SELECT {fields} FROM {table}"):
                        data = dict(row)
                        for key in ("task", "manifest"):
                            if data.get(key):
                                data[key] = json.loads(data[key])
                        out.write(canonical(data))
                        count += 1
                    sync(out)
                files[table] = {"name": path.name, "sha256": sha(path), "bytes": path.stat().st_size,
                                "records": count}
    report = {"schema": "d140.inventory.v1", "at": time.time(), "files": files, "missing": missing,
              "data_kind": data_kind}
    save(root / "inventory.json", report)
    return report


def _snapshot_identity(path):
    """Use the Linux inode change time, including replacement and restored mtime."""
    st = path.lstat()
    require(stat.S_ISREG(st.st_mode), "non-regular historical snapshot")
    return [st.st_dev, st.st_ino, st.st_ctime_ns, st.st_mtime_ns, st.st_size]


def _open_history(path, ref, cache):
    """Serialize the first full hash per boot for the two local immutable readers.

    The receipt belongs to the private state directory, never to the imported
    inventory. On unsupported filesystems or without local state, always hash.
    """
    boot = Path("/proc/sys/kernel/random/boot_id")
    if cache is None or os.name != "posix" or not boot.is_file():
        return checked(path, ref["bytes"], ref["sha256"])
    require(not cache.is_symlink() and path.parent.resolve() == path.parent, "unsafe verification directory")
    directory = mkdir(cache)
    status = directory.stat()
    if status.st_uid != os.geteuid() or status.st_mode & 0o022:
        return checked(path, ref["bytes"], ref["sha256"])
    marker = directory / (path.name + ".verified.json")
    with collector_lock(marker, wait=True):
        identity = _snapshot_identity(path)
        ticket = dict(file=str(path), boot=boot.read_text().strip(), sha256=digest(ref["sha256"]),
                      length=ref["bytes"], identity=identity)
        require(identity[-1] == ref["bytes"] and not marker.is_symlink(), "invalid history size or receipt")
        if marker.is_file() and marker.read_bytes() == canonical(ticket):
            return path
        checked(path, ref["bytes"], ref["sha256"])
        require(_snapshot_identity(path) == identity, "snapshot changed during verification")
        save(marker, ticket, replace=True)
        return path


@contextmanager
def inventory_databases(directory, *, kind=None, cache=None):
    """The source ledger owns discovery witnesses. The queue owns completions and permits."""
    if directory is None:
        yield None, None, None
        return
    path = Path(directory).resolve()
    report = decode((path / "inventory.json").read_bytes())
    require(report["schema"] == "d140.inventory.v1", "unknown history inventory")
    require(not kind or report.get("data_kind") in (None, kind), "history inventory kind mismatch")
    files = report["files"]
    with ExitStack() as stack:
        def open_snapshot(label):
            if label not in files:
                return None
            ref = files[label]
            name = label + ".sqlite"
            require(ref["name"] == name, "invalid snapshot label")
            before = _snapshot_identity(path / name)
            file = _open_history(path / name, ref, cache)
            db = stack.enter_context(closing(sqlite3.connect(file.as_uri() + "?mode=ro&immutable=1", uri=True)))
            require(before == _snapshot_identity(file), "history changed while opening")
            db.row_factory = sqlite3.Row
            return db

        queue = open_snapshot("queue")
        source = open_snapshot("source" if "source" in files else "authority")
        require(queue is not None or source is not None, "no queue or source snapshot found")
        if kind and source is not None and source.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='discovery_policy_meta'").fetchone():
            bound = source.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_data_kind'").fetchone()
            require(not bound or json.loads(bound[0]) == kind, "discovery history kind mismatch")
        yield source, queue, files["queue"]["sha256"] if queue is not None else None


def _prior_assets(snapshot, stage):
    """Preserve compact receipts and accepted witnesses if the old ledger has them."""
    files, missing = {}, {}
    if snapshot is None:
        return files, {"prior_db": "not_supplied"}
    with closing(sqlite3.connect(snapshot.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        for name, table, order in (
                ("prior-receipts.jsonl", "discovery_batch_receipts", "batch_id"),
                ("prior-witnesses.jsonl", "discovery_reviewed_records", "batch_id,hostname,year,evidence_id")):
            if table not in tables:
                missing[table] = "missing_table"
                continue
            db.row_factory = sqlite3.Row
            path = stage / name
            with path.open("xb") as out:
                count = 0
                for row in db.execute(f"SELECT * FROM {table} ORDER BY {order}"):
                    out.write(canonical(dict(row)))
                    count += 1
                sync(out)
            files[name] = {"records": count, "sha256": sha(path), "bytes": path.stat().st_size}
        if not missing:
            unbound = db.execute("""SELECT count(*) FROM discovery_seen s
                WHERE NOT EXISTS (SELECT 1 FROM discovery_batch_receipts r WHERE r.batch_id=s.first_batch)
                   OR NOT EXISTS (SELECT 1 FROM discovery_reviewed_records w
                       WHERE w.batch_id=s.first_batch AND w.hostname=s.hostname AND w.year=s.year)""").fetchone()[0]
            if unbound:
                missing["keys_without_receipt_or_witness"] = unbound
    return files, missing


def freeze(root, config, *, prior_db=None, isolation):
    """Seed a fresh local authority, never overwrite an existing writer or A.

    The caller supplies the old publication, matching audit/model and rule
    identity. When provided, compare the actual database with every prior key.
    """
    root = mkdir(root)
    kind = config["data_kind"]
    require(kind in KINDS and config["source_review"]["data_kind"] == kind,
            "review and authority kinds must agree")
    require(isolation in ("retained_only", "separate_quota", "old_provider_paused"),
            "record the provider isolation used for this trial")
    dest = root / "authority"
    with collector_lock(root / "settlement"), tempfile.TemporaryDirectory(dir=root) as tmp:
        require(not dest.exists(), "authority already initialized")
        stage = mkdir(Path(tmp) / "authority")
        pointer_path = Path(config["reviewed_pointer"])
        with collector_lock(pointer_path, wait=True):
            pointer = decode(pointer_path.read_bytes())
            snapshot, ledger = current_snapshot(config)
            binding, annual = audit_binding(Path(config["audit"]), Path(config["model"]))
            require(kind != "recorded" or binding["baseline_id"] != "synthetic-baseline",
                    "synthetic baseline cannot initialize recorded data")
            policy = review_policy_identity(config, cache=Path(tmp) / "policy")
            require(policy["authority"] == binding and policy["baseline_snapshot"]
                    and policy["hostname_semantics_available"], "incomplete review assets")
            require(pointer.get("data_kind", kind) == kind, "snapshot kind mismatch")
            rules = config["source_review"]["rule_version"]
            name = "reviewed-" + digest(snapshot["reviewed_sha256"]) + ".jsonl"
            _copy(ledger, stage / name, {"bytes": ledger.stat().st_size, "sha256": snapshot["reviewed_sha256"]})
            for key in ("audit", "model"):
                path = Path(config[key])
                _copy(path, stage / (key + ".json"), {"bytes": path.stat().st_size, "sha256": sha(path)})
            prior = None
            if prior_db:
                prior = Path(tmp) / "prior.sqlite"
                snapshot_sqlite(prior_db, prior)
        # The old publication lock is released before potentially expensive
        # baseline indexing. Only the copies are read from here on.
        with BaselineIndex(Path(config["baseline"]), annual, root / "cache" / "baseline") as baseline:
            totals = _measure(stage / name, binding, rules, stage / "model.json",
                              database=prior, kind=kind, baseline=baseline)
        if kind == "recorded":
            require(totals["host_years"] and (prior or "host_years" in pointer),
                    "recorded initialization needs the complete, nonempty prior publication")
        require(pointer.get("host_years", totals["host_years"]) == totals["host_years"],
                "incomplete cumulative A")
        assets, missing = _prior_assets(prior, stage)
        # The new writer starts its own revision sequence over exactly the old
        # A. Never point local delta synchronization at the old writer's chain.
        save(stage / "current-reviewed.json", {"authority": binding["id"], "ledger": name,
            "sha256": snapshot["reviewed_sha256"], "data_kind": kind, "host_years": totals["host_years"]})
        report = {"schema": "d140.freeze.v1", "data_kind": kind, "authority": binding,
                  "rule_version": rules, "policy_sha256": policy["policy_sha256"],
                  "isolation": isolation, "sha256": snapshot["reviewed_sha256"], **totals,
                  "prior_assets": assets, "missing": missing, "prior_revision": pointer.get("revision"),
                  "prior_delta_sha256": pointer.get("delta_sha256"),
                  "prior_db_sha256": sha(prior) if prior else None, "at": time.time()}
        save(stage / "frozen.json", report)
        check_snapshot(Path(tmp), report)
        stage.rename(dest)
        sync_dir(root)
        return report


def _same_acquisition(previous, task):
    """An old candidate ID, filename, series or URL alone cannot close a scope."""
    from ..source_identity import acquisition_identity
    if previous.get("acquisition_key") != task["object_identity"]:
        return False
    # Never trust the opaque key alone, even in a historical queue.
    prior = acquisition_identity(previous["source_url"], previous.get("expected_bytes"),
                                 previous.get("checksums") or {}, previous.get("acquisition_qualifiers") or {})
    return prior == task["object_identity"]


def prior_scope(db, task):
    """Match a verified D139 whole-object completion on this exact binding.

    A formerly unpinned descriptor has a real digest in the completion
    manifest. Keep that measured reference separate from the new request.
    """
    from ..source_equivalence import parser_code
    from ..source_queue import SourceQueue
    from . import native
    from .protocol import provenance
    document = native.is_native(task)
    if document:
        if task["format"] == "periodical" or task["action"] != "consume":
            return None
    elif task["scope"] != {"kind": "lines", "start": 1, "end": None}:
        return None
    claims = task["input"]
    # Keep the exact URL/format lookup as the outer loop. With an index on
    # (status, ended) SQLite can otherwise walk every committed lease just
    # to preserve date order on a miss. CROSS JOIN fixes loop order while
    # preserving both join conditions and the newest-first tie break.
    sql = """SELECT j.id,j.task,j.manifest,j.result_sha,l.ended FROM source_jobs j
        CROSS JOIN source_leases l ON l.token=j.token AND l.job=j.id
        WHERE j.state='parsed' AND l.status='committed' AND l.ended IS NOT NULL
        AND json_extract(j.task,'$.source_url')=? AND json_extract(j.task,'$.format')=?"""
    params = [task["source_url"], task["format"]]
    if claims["sha256"]:
        sql += " AND coalesce(json_extract(j.task,'$.input.sha256'),json_extract(j.manifest,'$.input.sha256'))=?"
        params.append(claims["sha256"])
    for job, raw_task, raw_manifest, result, ended in db.execute(sql + " ORDER BY l.ended DESC,j.id", params):
        previous, manifest = decode(raw_task), decode(raw_manifest)
        if (previous.get("source_id") != task["source_id"] or previous.get("origin_family") != task["origin_family"]
                or previous.get("contract", previous.get("schema")) != task["contract"]
                or previous.get("data_kind", task["data_kind"]) != task["data_kind"]
                or previous.get("scope") or previous.get("partial") or previous.get("record_locator")
                or previous.get("operation_id") or previous.get("member_name")
                or set(previous.get("required_formats", ())) - {task["format"]}
                or manifest.get("parser_code") != parser_code()
                or manifest.get("stats", {}).get("rejected") or manifest.get("partial")):
            continue
        old_keys, keys = provenance(previous), task.get("provenance", {})
        options = {k: previous[k] for k in native.OPTIONS if k in previous}
        if document and task.get("lineage"):
            # Older queue receipts put this locator inside metadata_witness.
            # Only the very same candidate and retained page may supply it.
            witness = previous.get("metadata_witness") or {}
            if ("source_locator" not in old_keys and witness.get("locator") == keys["source_locator"]
                    and all(witness.get(k) == task["lineage"][k] for k in ("parent", "resource_id", "source_sha256"))):
                old_keys["source_locator"] = witness["locator"]
            # Intake's candidate version is not a parser option in D140.
            if "version" not in task["options"] and previous.get("acquisition_key"):
                options.pop("version", None)
        if old_keys != keys or document and options != task["options"]:
            continue
        if not claims["sha256"] and not _same_acquisition(previous, task):
            continue
        ref, reference = SourceQueue._validate_result_manifest(previous, manifest)
        if any(claims[k] not in (None, ref[k]) for k in ("sha256", "bytes")):
            continue
        require(reference["sha256"] == result, "old parser receipt conflict")
        receipt = {"job": job, "parser_code": manifest["parser_code"], "result": result, "committed_at": ended}
        if not claims["sha256"]:
            receipt.update(input=ref, acquisition_key=task["object_identity"])
        return receipt


def _charge_provider_history(db, queue, provider, policy, now):
    window = int(now // policy["window_seconds"])
    start = window * policy["window_seconds"]
    # Include IA's historical item servers in the same service budget
    # even if the current edition uses a different replica. An exact
    # hostname and a delegated hostname must never be counted twice.
    owner = "host IN (SELECT value FROM json_each(:hosts))"
    if policy.get("ia_item_servers"):
        owner = f"({owner} OR host GLOB '*.archive.org')"
    args = {"hosts": json.dumps(policy["hosts"]), "start": start}
    next_epoch, gap, latest = queue.execute(f"""SELECT max(next_epoch),max(interval),max(last_started)
        FROM source_network_hosts WHERE {owner}""", args).fetchone()
    interval = max(gap or 0, policy["interval_s"])
    backoff = queue.execute(f"""SELECT max(next_epoch) FROM source_network_job_backoff
        WHERE {owner}""", args).fetchone()[0]
    delay = max(next_epoch or 0, latest + interval if latest is not None else 0, backoff or 0)
    requests, size, pending = queue.execute(f"""SELECT count(*),coalesce(sum(bytes),0),
        count(*) FILTER(WHERE ended IS NULL OR bytes IS NULL)
        FROM source_network_permits WHERE {owner} AND started>=:start""", args).fetchone()
    reissued = queue.execute(f"""SELECT 1 FROM source_network_grants g
        JOIN source_network_permits p ON p.id=g.permit_id WHERE {owner} AND g.granted>=:start
        AND g.recovered=1 LIMIT 1""", args).fetchone()
    if pending or reissued:
        # A missing old outcome is not free unused quota.
        if policy["requests"] is None or policy["bytes"] is None:
            delay = max(delay, start + policy["window_seconds"])
        requests = max(requests, policy["requests"] or 0)
        size = max(size, policy["bytes"] or 0)
    db.execute("""UPDATE providers SET window=?,requests=?,bytes=?,next_epoch=max(next_epoch,?),
                  interval=max(interval,?) WHERE provider=?""",
               (window, requests, size, delay, interval, provider))


def charge_registered_provider(db, queue, snapshot_sha, provider, policy, now):
    row = db.execute("SELECT value FROM identity WHERE name='legacy-queue'").fetchone()
    require(row and row[0] == digest(snapshot_sha), "directory service history is not bound")
    _charge_provider_history(db, queue, provider, policy, now)


def seed_provider_history(frontier, queue, snapshot_sha):
    """Charge an old provider's current window once before the first grant."""
    from .common import database
    with database(frontier.path, write=True) as db:
        row = db.execute("SELECT value FROM identity WHERE name='legacy-queue'").fetchone()
        if row:
            require(row[0] == digest(snapshot_sha), "already bound to a different history")
            return
        require(not db.execute("SELECT 1 FROM attempts UNION ALL SELECT 1 FROM discovery_attempts LIMIT 1").fetchone(),
                "grants already issued")
        now = frontier.clock()
        for provider, policy in frontier.providers.items():
            _charge_provider_history(db, queue, provider, policy, now)
        db.execute("INSERT INTO identity VALUES('legacy-queue',?)", (digest(snapshot_sha),))
