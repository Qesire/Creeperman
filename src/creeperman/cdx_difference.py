"""Exact disk-backed anti-join for a local unsorted capture index."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .baseline_index import cache_dir, matching_masks
from .core import YEARS, audit_binding, bit, canonical, sha
from .parquet_difference import load_hits, load_reviewed
from .sources import records


def batches(path, fmt, rejected=None):
    batch = []
    for n, row, error in records(path, fmt):
        if error is not None:
            if rejected is not None:
                rejected.write(canonical({"record": n, "reason": error}))
        elif row["observed_year"] in YEARS:
            batch.append(row)
            if len(batch) == 8192:
                yield batch
                batch = []
    if batch:
        yield batch


def key_columns(rows):
    import pyarrow as pa
    return pa.table({"year": [r["observed_year"] for r in rows],
                     "hostname": [r["hostname"] for r in rows],
                     "position": range(len(rows))})


def difference(path, fmt, baseline, reviewed, audit, model, source_id, family, out):
    import duckdb

    if fmt not in ("cdx", "cdxj") or not source_id.strip() or not family.strip():
        raise ValueError("CDX format and source identity required")
    if "commoncrawl" in family.lower().replace("-", "").replace(" ", ""):
        raise ValueError("Common Crawl candidate corpus excluded")
    authority, annual = audit_binding(audit, model)
    if out.exists():
        raise FileExistsError(out)
    source_sha = sha(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out.parent,prefix=".cdx-difference-") as tmp:
        stage = Path(tmp)
        output = stage / "result"
        output.mkdir()
        count = emitted = 0
        with closing(duckdb.connect(str(stage / "join.db"))) as db:
            db.execute("SET threads=2")
            db.execute("SET memory_limit='900MB'")
            db.execute("CREATE TABLE targets(year INTEGER, hostname VARCHAR, PRIMARY KEY (year,hostname))")
            with (output/"rejected.jsonl").open("wb") as rejected:
                for group in batches(path,fmt,rejected):
                    db.register("chunk",key_columns(group))
                    db.execute("INSERT OR IGNORE INTO targets SELECT DISTINCT year,hostname FROM chunk").fetchall()
                    count += len(group)
            db.execute("CREATE TEMP TABLE reviewed_raw(year INTEGER,hostname VARCHAR)")
            reviewed_sha = load_reviewed(db,reviewed,authority["id"])
            db.execute("CREATE TEMP TABLE hits(year INTEGER,hostname VARCHAR)")
            years = [r[0] for r in db.execute("SELECT DISTINCT year FROM targets ORDER BY year").fetchall()]
            cache = cache_dir(audit, authority)
            target_count = db.execute("SELECT count(*) FROM targets").fetchone()[0]
            if (0 < target_count <= 8192 and (cache / "baseline-manifest.json").is_file()
                    and not any((baseline / f"baseline-{year}.parquet").exists() for year in years)):
                wanted = {year: set() for year in years}
                for year, hostname in db.execute("SELECT year, hostname FROM targets").fetchall():
                    wanted[year].add(hostname)
                masks = matching_masks(baseline, annual, authority, cache, wanted, years=years)
                hits = [(year, hostname) for year in years for hostname in wanted[year]
                        if masks.get(hostname, 0) & bit(year)]
                if hits:
                    db.executemany("INSERT INTO hits VALUES (?, ?)", hits)
            else:
                for year in years:
                    load_hits(db,baseline,year,annual[year])
            db.execute("""CREATE TABLE remaining AS SELECT t.* FROM targets t
                          ANTI JOIN hits USING(year,hostname) ANTI JOIN reviewed USING(year,hostname)""")
            total, baseline_hits, pending = db.execute("""SELECT
                (SELECT count(*) FROM targets), (SELECT count(*) FROM hits),
                (SELECT count(*) FROM remaining)""").fetchall()[0]
            with (output/"candidates.jsonl").open("wb") as stream:
                if pending:
                    for group in batches(path,fmt):
                        db.register("chunk",key_columns(group))
                        positions = db.execute("""SELECT position FROM chunk SEMI JOIN remaining
                                                  USING(year,hostname) ORDER BY position""").fetchall()
                        for (i,) in positions:
                            stream.write(canonical({**group[i], "source_id":source_id, "origin_family":family,
                                                    "source_sha256":source_sha}))
                        emitted += len(positions)
        if sha(path) != source_sha:
            raise ValueError("source changed during difference")
        report = {"source_id":source_id,"origin_family":family,"input_sha256":source_sha,
                  "authority":authority["id"],"reviewed_sha256":reviewed_sha,"observed_years":years,
                  "core_capture_rows":count,"exact_host_years":total,"baseline_hits":baseline_hits,
                  "already_reviewed_outside_baseline":total-baseline_hits-pending,
                  "remaining_host_years":pending,"remaining_capture_rows":emitted,"qualified_new_eed":None,
                  "outputs":{name:sha(output/name) for name in ("candidates.jsonl","rejected.jsonl")}}
        (output/"report.json").write_bytes(canonical(report))
        output.rename(out)
    return report
