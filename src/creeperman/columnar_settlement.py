"""Parquet micro-batches and DuckDB exact difference for settlement shadow mode.

The authoritative award stays with the existing Coordinator/Decimal path.  This
module materializes verified decisions as compact columnar batches and compares
a DuckDB ANTI JOIN difference against exact SQLite/BaselineIndex membership on
the same keys and the same current A.  Adoption requires sustained agreement.
"""
from __future__ import annotations

import hashlib
import json
import os
from decimal import Decimal
from pathlib import Path
import tempfile

from .core import YEARS, canonical, host, sha, weights

BATCH_SCHEMA = "source-settlement-batch-v1"
SHADOW_SCHEMA = "columnar-settlement-shadow-v1"
BUCKETS = 16


def _bucket(hostname):
    return int(hashlib.sha256(hostname.encode("ascii")).hexdigest()[:8], 16) % BUCKETS


def write_batch(directory, decisions, *, authority, rule_version, review_policy_sha256, scope_id):
    """Atomically publish one verified micro-batch partitioned by year/bucket."""
    directory = Path(directory)
    if directory.exists():
        raise FileExistsError("settlement batch directory already exists")
    keys = {}
    for row in decisions:
        h, year = row.get("hostname"), row.get("year")
        if (not isinstance(h, str) or host(h) != h or type(year) is not int or year not in YEARS
                or row.get("validation_status") != "verified_web_year"
                or row.get("review_policy_sha256") != review_policy_sha256
                or not all(row.get(key) for key in ("reviewer", "reason", "evidence_id"))):
            raise ValueError("invalid verified decision for columnar batch")
        keys[(year, h)] = row
    parent = directory.parent
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".settlement-batch-", dir=parent) as temporary:
        stage = Path(temporary) / "ready"
        stage.mkdir()
        import pyarrow as pa
        import pyarrow.parquet as pq
        schema = pa.schema([("hostname", pa.string()), ("year", pa.int16()),
                            ("evidence_id", pa.string()), ("source_sha256", pa.string())])
        files, counts = {}, {}
        for (year, h), row in sorted(keys.items()):
            name = f"year={year}/bucket={_bucket(h):02d}.parquet"
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            bucket = files.setdefault(name, [])
            bucket.append((h, year, str(row["evidence_id"]), str(row.get("source_sha256") or "")))
            counts[year] = counts.get(year, 0) + 1
        digests = {}
        for name, rows in files.items():
            table = pa.Table.from_pylist([dict(zip(schema.names, r)) for r in rows], schema=schema)
            pq.write_table(table, stage / name, compression="zstd")
            digests[name] = sha(stage / name)
        manifest = {"schema": BATCH_SCHEMA, "authority": authority, "rule_version": rule_version,
                    "review_policy_sha256": review_policy_sha256, "scope_id": scope_id,
                    "unique_host_years": len(keys),
                    "by_year": {str(year): counts.get(year, 0) for year in YEARS},
                    "buckets": BUCKETS, "files": digests}
        (stage / "manifest.json").write_bytes(canonical(manifest))
        stage.rename(directory)
    return {**manifest, "path": str(directory)}


def read_batch(directory):
    """Validate a published batch and return its sorted unique keys and manifest."""
    directory = Path(directory)
    manifest = json.loads((directory / "manifest.json").read_bytes())
    if manifest.get("schema") != BATCH_SCHEMA:
        raise ValueError("invalid settlement batch manifest")
    keys = []
    import pyarrow.parquet as pq
    for name, digest in manifest["files"].items():
        path = directory / name
        if sha(path) != digest:
            raise ValueError(f"settlement batch file changed: {name}")
        # Read exactly this file. Dataset discovery would infer Hive columns
        # from the partition path and conflict with the in-file `year` type.
        table = pq.ParquetFile(path).read()
        year = int(name.split("/")[0].split("=")[1])
        for h, y in zip(table.column("hostname").to_pylist(), table.column("year").to_pylist(), strict=True):
            if y != year or host(h) != h:
                raise ValueError("settlement batch key differs from its partition")
            keys.append((y, h))
    keys = sorted(set(keys))
    if len(keys) != manifest["unique_host_years"]:
        raise ValueError("settlement batch unique key count differs")
    return keys, manifest


def shadow_difference(batch_dir, *, baseline_dir, annual, cache, reviewed_db, model, years=None):
    """Compare DuckDB ANTI JOIN against exact membership on the same current A."""
    import duckdb
    from .baseline_index import BaselineIndex
    from .parquet_difference import load_target_hits

    keys, manifest = read_batch(batch_dir)
    if not keys:
        return {"schema": SHADOW_SCHEMA, "batch_keys": 0, "match": True,
                "exact_new": 0, "columnar_new": 0, "exact_eed": "0", "columnar_eed": "0"}
    years = tuple(sorted({y for y, _ in keys}))
    hosts = sorted({h for _, h in keys})
    exact_new = []
    with BaselineIndex(baseline_dir, annual, cache, years=years) as index:
        for year, h in keys:
            if index.contains(year, h):
                continue
            if reviewed_db.execute("SELECT 1 FROM discovery_seen WHERE hostname=? AND year=?", (h, year)).fetchone():
                continue
            exact_new.append((year, h))
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='900MB'")
        db.execute("CREATE TEMP TABLE q(year INTEGER, hostname VARCHAR)")
        db.executemany("INSERT INTO q VALUES (?,?)", keys)
        db.execute("CREATE TEMP TABLE a(year INTEGER, hostname VARCHAR)")
        for start in range(0, len(hosts), 400):
            chunk = hosts[start:start + 400]
            rows = reviewed_db.execute("SELECT hostname,year FROM discovery_seen WHERE hostname IN ("
                                       + ",".join("?" for _ in chunk) + ")", chunk).fetchall()
            if rows:
                db.executemany("INSERT INTO a VALUES (?,?)", [(y, h) for h, y in rows])
        db.execute("CREATE TEMP TABLE targets AS SELECT * FROM q")
        db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
        load_target_hits(db, Path(baseline_dir), annual, cache)
        columnar_new = [(int(y), h) for y, h in db.execute("""SELECT q.year,q.hostname FROM q
            ANTI JOIN hits h ON q.year=h.year AND q.hostname=h.hostname
            ANTI JOIN a ON q.year=a.year AND q.hostname=a.hostname
            ORDER BY q.year,q.hostname""").fetchall()]
    w = weights(Path(model))

    def eed(pairs):
        return sum((w.get(h.rsplit(".", 1)[-1], Decimal(0)) for _, h in pairs), Decimal(0))

    exact_set, columnar_set = set(exact_new), set(columnar_new)
    return {"schema": SHADOW_SCHEMA, "batch_keys": len(keys), "authority": manifest["authority"],
            "scope_id": manifest["scope_id"], "match": exact_set == columnar_set,
            "exact_new": len(exact_new), "columnar_new": len(columnar_new),
            "exact_eed": str(eed(exact_new)), "columnar_eed": str(eed(columnar_new)),
            "only_exact": sorted(exact_set - columnar_set)[:64],
            "only_columnar": sorted(columnar_set - exact_set)[:64]}
