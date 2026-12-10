"""Shared CDXJ key projection, exact hub selection and lossless row packing."""
import gzip
import io
from itertools import islice
from pathlib import Path
import tempfile

from .core import YEARS, audit_binding
from .parquet_difference import load_reviewed, load_target_hits
from .runtime_resources import available_memory
from .sources import records

MAX_SHARD = 16 * 1024**2


def captures(source, *, rejected=None, on_reject=None):
    reject = on_reject if on_reject is not None else (rejected.append if rejected is not None else None)
    for ordinal, row, error in records(source, "cdxj"):
        if error or row["observed_year"] not in YEARS:
            reason = error or "outside the core years"
            if reject is None:
                raise ValueError(f"CDXJ line {ordinal}: {reason}")
            reject({"line": ordinal, "reason": reason})
            continue
        yield ordinal, (row["observed_year"], row["hostname"])


def key_message(keys):
    return gzip.compress(b"".join(f"{y}\t{h}\n".encode("ascii") for y, h in sorted(keys)),
                         compresslevel=6, mtime=0)


def _offered_keys(message):
    with gzip.GzipFile(fileobj=io.BytesIO(message)) as body, io.TextIOWrapper(body, encoding="ascii") as rows:
        for line in rows:
            year, hostname = line.rstrip("\r\n").split("\t")
            yield int(year), hostname


def read_keys(message):
    return set(_offered_keys(message))


def configure_residual(db, scratch=None):
    memory = available_memory()
    mib = min(900, max(32, memory // (3 * 1024**2))) if memory is not None else 256
    db.execute("SET threads = ?", [1 if mib < 192 else 2])
    db.execute("SET memory_limit = ?", [f"{mib}MiB"])
    if scratch is not None:
        db.execute("SET temp_directory = ?", [str(Path(scratch) / "duckdb-spill")])


def hub_select(offers, baseline, audit, model, reviewed):
    import duckdb

    with tempfile.TemporaryDirectory() as scratch, duckdb.connect() as db:
        configure_residual(db, scratch)
        db.execute("CREATE TEMP TABLE target_input(year INTEGER, hostname VARCHAR)")
        rows = (row for offer in offers for row in _offered_keys(offer))
        while batch := list(islice(rows, 16_384)):
            years, hosts = zip(*batch)
            db.execute("INSERT INTO target_input SELECT unnest(?::INTEGER[]), unnest(?::VARCHAR[])",
                       [list(years), list(hosts)])
        db.execute("CREATE TEMP TABLE targets AS SELECT DISTINCT year,hostname FROM target_input")
        db.execute("DROP TABLE target_input")
        snapshot = select_residual(db, baseline, audit, model, reviewed, configured=True)
        return set(db.execute("SELECT * FROM residual").fetchall()), snapshot


def select_residual(db, baseline, audit, model, reviewed, *, baseline_index=None, configured=False):
    binding, annual = audit_binding(audit, model)
    if baseline.name != binding["baseline_id"]:
        raise ValueError("baseline name mismatch")
    if not configured:
        configure_residual(db)
    db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
    load_target_hits(db, baseline, annual, baseline_index)
    db.execute("CREATE TEMP TABLE reviewed_raw(year INTEGER, hostname VARCHAR)")
    prior = load_reviewed(db, reviewed, binding["id"])
    db.execute("""CREATE TEMP TABLE residual AS SELECT * FROM targets
                  EXCEPT SELECT * FROM hits EXCEPT SELECT * FROM reviewed""")
    return {"authority": binding["id"], "reviewed_sha256": prior}


def requested_rows(source, wanted, *, rejected=None):
    # Send every matching original line, even if several support one year and host.
    # The ordinal and the immutable shard digest locate it in the retained source.
    positions = ((n, key) for n, key in captures(source, rejected=rejected) if key in wanted)
    current = next(positions, None)
    found = set()
    rows = 0
    output = io.BytesIO()
    # Match the CDXJ adapter's universal line numbering, retaining CR/LF bytes.
    with source.open(encoding="utf-8", newline="") as raw, gzip.GzipFile(fileobj=output, mode="wb", compresslevel=6, mtime=0) as packed:
        for ordinal, line in enumerate(raw, 1):
            if current is not None and ordinal == current[0]:
                found.add(current[1])
                packed.write(f"{ordinal}\t{line}".encode("utf-8"))
                rows += 1
                current = next(positions, None)
    if current is not None or found != wanted:
        raise ValueError("the source no longer covers the requested keys")
    return output.getvalue(), rows
