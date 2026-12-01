"""Compare observed exact host-years with a frozen baseline and a chosen review ledger."""
import argparse
import json
from decimal import Decimal
from pathlib import Path

from .core import HOST, YEARS, audit_binding, host, jsonl, sha, weights


def load_source(db, name, path):
    # Both formats occur in the archived experiments. Only the observation year
    # and canonical identity travel across the join; weights and decisions can change.
    digest = sha(path)
    size = path.stat().st_size
    data = db.read_parquet(str(path))
    types = dict(zip(data.columns, map(str, data.types)))
    year_columns = set(types).intersection(("year", "source_year"))
    if types.get("hostname") != "VARCHAR" or len(year_columns) != 1:
        raise ValueError(f"{path}: expected hostname and exactly one of year or source_year")
    year, = year_columns
    if types[year] not in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"):
        raise ValueError(f"{path}: expected integer years")
    db.execute(f"INSERT INTO input_rows SELECT DISTINCT ?, {year}, hostname FROM read_parquet(?)", [name, str(path)])
    if sha(path) != digest:
        raise ValueError(f"{path}: source changed while reading")
    return {"source": name, "path": str(path), "bytes": size, "sha256": digest}


def load_reviewed(db, path, authority):
    digest = sha(path)
    # Stream and batch the usual reviewed.jsonl schema, including ledgers with
    # several legitimate evidence records for the same hostname-year.
    years, hosts = [], []
    insert = "INSERT INTO reviewed_raw SELECT unnest(?::INTEGER[]), unnest(?::VARCHAR[])"
    for line, record in jsonl(path):
        h, y = record["hostname"], record["year"]
        if (record.get("authority") != authority or record.get("validation_status") != "verified_web_year"
                or type(y) is not int or y not in YEARS or host(h) != h):
            raise ValueError(f"{path}:{line}: invalid reviewed host-year or authority")
        # DuckDB unnests the equally sized columns side by side in source order.
        years.append(y)
        hosts.append(h)
        if len(years) == 1000:
            db.execute(insert, [years, hosts])
            years.clear()
            hosts.clear()
    if years:
        db.execute(insert, [years, hosts])
    if sha(path) != digest:
        raise ValueError("review ledger changed while reading")
    db.execute("CREATE TEMP TABLE reviewed AS SELECT DISTINCT year,hostname FROM reviewed_raw")
    return digest


def load_hits(db, directory, year, expected):
    parquet = directory / f"baseline-{year}.parquet"
    use_parquet = parquet.exists()
    if use_parquet:
        receipt = json.loads(parquet.with_suffix(".json").read_bytes())
        if receipt["source_sha256"] != expected["sha256"] or sha(parquet) != receipt["sha256"]:
            raise ValueError(f"{parquet}: baseline projection fingerprint mismatch")
        rows, dated = db.execute("SELECT count(*), count(*) FILTER (WHERE year=?) FROM read_parquet(?)",
                                 [year, str(parquet)]).fetchone()
        if rows != expected["unique_valid_domains"] or dated != rows:
            raise ValueError(f"{parquet}: wrong baseline year or row count")
        source = "SELECT hostname FROM read_parquet(?)"
        params = [str(parquet)]
    else:
        text = directory / f"{year}.txt"
        if sha(text) != expected["sha256"]:
            raise ValueError(f"{text}: baseline fingerprint mismatch")
        # The audited ASCII format permits any str.strip() whitespace around a
        # hostname, including tabs and CR. A pipe cannot occur in a valid host
        # or its padding. Non-strict newline handling also accepts mixed LF/CRLF.
        ascii_whitespace = " \t\n\r\v\f\x1c\x1d\x1e\x1f"
        source = """SELECT lower(trim(hostname, ?)) AS hostname FROM read_csv(?,
                    header=false, auto_detect=false, delim='|', quote='', strict_mode=false,
                    columns={'hostname':'VARCHAR'})"""
        params = [ascii_whitespace, str(text)]
    query = f"""INSERT INTO hits SELECT DISTINCT ?, b.hostname FROM ({source}) b
                SEMI JOIN (SELECT hostname FROM targets WHERE year=?) t USING(hostname)"""
    if use_parquet:
        db.execute(query, [year, *params, year])
        return
    # The text scan can be underestimated by millions of rows. Build the hash
    # table on the requested hosts and stream the frozen annual file past it.
    previous = db.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    disabled = set(filter(None, previous.split(','))) | {'join_order', 'build_side_probe_side'}
    db.execute("SET disabled_optimizers = ?", [','.join(sorted(disabled))])
    try:
        db.execute(query, [year, *params, year])
    finally:
        db.execute("SET disabled_optimizers = ?", [previous])


# A new annual index costs a full validated pass. Build on demand for the
# existing small-batch path, and only consider prepared indexes above it.
INDEXED_TARGET_LIMIT = 512
MAX_PLANNED_TARGETS = 32_768


def _indexed_hits(db, directory, annual, cache, year, count):
    from .baseline_index import BaselineIndex, CacheMiss

    if count > MAX_PLANNED_TARGETS or cache is None or not (directory / f"{year}.txt").is_file():
        return False
    small = count <= INDEXED_TARGET_LIMIT
    try:
        with BaselineIndex(directory, annual, cache, years=[year], build_if_missing=small) as index:
            names = [h for h, in db.execute(
                "SELECT DISTINCT hostname FROM targets WHERE year=? ORDER BY hostname", [year]).fetchall()]
            # A verified Parquet projection can scan cheaply. An all-text
            # scan must normalize every baseline row, even when most rows
            # are irrelevant. Prefer it only when the candidate population
            # and the fraction of original bytes to be probed are both large.
            prefer_scan_if_dense = (len(names) * 3 >= annual[year]["unique_valid_domains"]
                                    or (directory / f"baseline-{year}.parquet").is_file())
            if not small and prefer_scan_if_dense:
                _, touched, total = index.probe_footprint(year, names)
                if touched * 2 > total:
                    return False
            found = [h for h in names if index.contains(year, h)]
    except CacheMiss:
        return False
    if found:
        db.execute("INSERT INTO hits SELECT ?, unnest(?::VARCHAR[])", [year, found])
    return True


def load_target_hits(db, directory, annual, baseline_index=None):
    sizes = db.execute("SELECT year, count(*) FROM targets GROUP BY year ORDER BY year").fetchall()
    for year, count in sizes:
        if not _indexed_hits(db, directory, annual, baseline_index, year, count):
            load_hits(db, directory, year, annual[year])


SUMMARY = """
SELECT t.source, t.year, count(*) AS exact_hosts, count(h.hostname) AS baseline_hits,
       count(*) - count(h.hostname) AS outside_baseline,
       count(*) FILTER (WHERE h.hostname IS NULL AND r.hostname IS NOT NULL) AS already_reviewed_outside,
       count(*) FILTER (WHERE h.hostname IS NULL AND r.hostname IS NULL) AS unsettled_candidates,
       coalesce(sum(w.units) FILTER (WHERE h.hostname IS NULL AND r.hostname IS NULL),0) AS unsettled_weight_units
FROM targets t
LEFT JOIN hits h USING(year,hostname)
LEFT JOIN reviewed r USING(year,hostname)
LEFT JOIN tld_weights w ON w.tld=regexp_extract(t.hostname,'([^.]+)$',1)
GROUP BY t.source,t.year ORDER BY t.source,t.year
"""


PORTFOLIO_SUMMARY = """
SELECT count(*) AS exact_host_years,
       count(*) FILTER (WHERE baseline_hit) AS baseline_hits,
       count(*) FILTER (WHERE NOT baseline_hit) AS outside_baseline,
       count(*) FILTER (WHERE reviewed_outside) AS already_reviewed_outside,
       count(*) FILTER (WHERE unsettled) AS unsettled_candidates,
       coalesce(sum(weight_units) FILTER (WHERE unsettled),0) AS unsettled_weight_units,
       count(*) FILTER (WHERE unsettled AND source_count>1) AS shared_unsettled_candidates,
       coalesce(sum(weight_units) FILTER (WHERE unsettled AND source_count>1),0) AS shared_unsettled_weight_units
FROM portfolio_keys
"""


def result_rows(result):
    names = [c[0] for c in result.description]
    rows = [dict(zip(names, row)) for row in result.fetchall()]
    for row in rows:
        for name in list(row):
            if name.endswith("_weight_units"):
                row[name.removesuffix("_weight_units") + "_eed_ceiling"] = str(Decimal(row.pop(name)).scaleb(-4))
    return rows


def compare(sources, baseline_dir, reviewed, model, audit, *, baseline_index=None):
    import duckdb

    binding, annual = audit_binding(audit, model)
    fixed = []
    for tld, weight in weights(model).items():
        units = weight * 10000
        if units != units.to_integral_value():
            raise ValueError("model has weights finer than 1/10,000 EED")
        fixed.append((tld, int(units)))

    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='900MB'")
        db.execute("CREATE TEMP TABLE input_rows(source VARCHAR, year BIGINT, hostname VARCHAR)")
        source_inputs, seen_inputs = [], set()
        for name, path in sources:
            path = Path(path).resolve(strict=True)
            if (name, path) not in seen_inputs:
                source_inputs.append(load_source(db, name, path))
                seen_inputs.add((name, path))
        db.execute("CREATE TEMP TABLE targets AS SELECT DISTINCT * FROM input_rows")
        invalid = db.execute("""SELECT 1 FROM targets WHERE year IS NULL OR year NOT BETWEEN ? AND ?
                             OR hostname IS NULL OR length(hostname)>253 OR NOT regexp_full_match(hostname,?)
                             OR regexp_full_match(hostname,'www[.][a-z]+') LIMIT 1""",
                             [min(YEARS), max(YEARS), HOST.pattern.removesuffix(r"\Z")]).fetchone()
        if invalid:
            raise ValueError("source contains invalid or noncanonical hostname/year; inspect the source extraction")
        db.execute("CREATE TEMP TABLE reviewed_raw(year INTEGER, hostname VARCHAR)")
        ledger_sha = load_reviewed(db, reviewed, binding["id"])
        db.execute("CREATE TEMP TABLE hits(year INTEGER, hostname VARCHAR)")
        load_target_hits(db, baseline_dir, annual, baseline_index)
        db.execute("CREATE TEMP TABLE tld_weights(tld VARCHAR PRIMARY KEY, units INTEGER)")
        db.executemany("INSERT INTO tld_weights VALUES (?,?)", fixed)
        rows = result_rows(db.execute(SUMMARY))
        # Reuse the loaded baseline hits. A key shared by several source labels
        # contributes once to capacity and belongs to no source-exclusive subtotal.
        db.execute("""CREATE TEMP TABLE portfolio_keys AS
            SELECT p.*, h.hostname IS NOT NULL AS baseline_hit,
                   h.hostname IS NULL AND r.hostname IS NOT NULL AS reviewed_outside,
                   h.hostname IS NULL AND r.hostname IS NULL AS unsettled,
                   coalesce(w.units,0) AS weight_units
            FROM (SELECT year,hostname,count(*) AS source_count,min(source) AS only_source
                  FROM targets GROUP BY year,hostname) p
            LEFT JOIN hits h USING(year,hostname)
            LEFT JOIN reviewed r USING(year,hostname)
            LEFT JOIN tld_weights w ON w.tld=regexp_extract(p.hostname,'([^.]+)$',1)""")
        portfolio = result_rows(db.execute(PORTFOLIO_SUMMARY))[0]
        exclusive = {row["source"]: row for row in result_rows(db.execute("""
            SELECT only_source AS source,count(*) AS unsettled_candidates,
                   sum(weight_units) AS unsettled_weight_units
            FROM portfolio_keys WHERE unsettled AND source_count=1
            GROUP BY only_source ORDER BY only_source"""))}
        portfolio["source_exclusive"] = [exclusive.get(name, {
            "source": name, "unsettled_candidates": 0, "unsettled_eed_ceiling": "0.0000"
        }) for name in sorted({item["source"] for item in source_inputs})]
    return {"authority": binding["id"], "reviewed_sha256": ledger_sha,
            "source_inputs": source_inputs, "rows": rows, "portfolio": portfolio, "qualified_new_eed": None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", nargs=2, action="append", metavar=("LABEL", "PARQUET"), required=True,
                        help="repeat for each source or shard; shards with the same label are combined")
    parser.add_argument("--baseline-dir", type=Path, required=True)
    parser.add_argument("--reviewed", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--audit", type=Path, default=Path("audit/baseline_summary.json"))
    parser.add_argument("--baseline-index", type=Path, help="reuse an exact local index for sparse annual text queries")
    args = parser.parse_args()
    print(json.dumps(compare(args.source, args.baseline_dir, args.reviewed, args.model, args.audit,
                             baseline_index=args.baseline_index), indent=2))


if __name__ == "__main__":
    main()
