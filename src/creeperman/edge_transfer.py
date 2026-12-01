"""Shared CDXJ key projection, exact hub selection and lossless row packing."""
import gzip
import io

from .core import YEARS, audit_binding
from .parquet_difference import load_hits, load_reviewed
from .sources import records

MAX_SHARD = 16 * 1024**2


def captures(source, *, rejected=None):
    for ordinal, row, error in records(source, "cdxj"):
        if error or row["observed_year"] not in YEARS:
            reason = error or "outside the core years"
            if rejected is None:
                raise ValueError(f"CDXJ line {ordinal}: {reason}")
            rejected.append({"line": ordinal, "reason": reason})
            continue
        yield ordinal, (row["observed_year"], row["hostname"])


def key_message(keys):
    return gzip.compress(b"".join(f"{y}\t{h}\n".encode("ascii") for y, h in sorted(keys)),
                         compresslevel=6, mtime=0)


def read_keys(message):
    result = set()
    for line in gzip.decompress(message).decode("ascii").splitlines():
        year, hostname = line.split("\t")
        result.add((int(year), hostname))
    return result


def hub_select(offers, baseline, audit, model, reviewed):
    import duckdb

    binding, annual = audit_binding(audit, model)
    if baseline.name != binding["baseline_id"]:
        raise ValueError("baseline name mismatch")
    union = set()
    for offer in offers:
        union.update(read_keys(offer))
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='900MB'")
        db.execute("CREATE TEMP TABLE targets(year INTEGER, hostname VARCHAR)")
        if union:
            db.executemany("INSERT INTO targets VALUES (?,?)", sorted(union))
        db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
        for year in sorted({y for y, _ in union}):
            load_hits(db, baseline, year, annual[year])
        db.execute("CREATE TEMP TABLE reviewed_raw(year INTEGER, hostname VARCHAR)")
        prior = load_reviewed(db, reviewed, binding["id"])
        residual = set(db.execute("""SELECT * FROM targets
                                     EXCEPT SELECT * FROM hits
                                     EXCEPT SELECT * FROM reviewed""").fetchall())
    return residual, {"authority": binding["id"], "reviewed_sha256": prior}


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
