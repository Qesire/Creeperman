"""Prescreen a small catalogue's exact hostname/year keys against frozen B."""
import argparse
import csv
from datetime import datetime
import hashlib
import io
import json
from pathlib import Path
import time

from creeperman.baseline_index import BaselineIndex
from creeperman.core import YEARS, audit_binding, url_host


def screen(path, url_column, time_column, years, baseline, index, audit, model, *,
           timestamps=False, columns=None):
    started = time.monotonic()
    with path.open("rb") as stream:
        raw = stream.read(32 * 1024 * 1024 + 1)
    if len(raw) > 32 * 1024 * 1024:
        raise ValueError("expected a metadata sample of at most 32 MiB")
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), fieldnames=columns)
    if not reader.fieldnames or not {url_column, time_column} <= set(reader.fieldnames):
        raise ValueError("metadata is missing the selected URL or year column")
    keys = {year: set() for year in years}
    rows = outside = unusable = 0
    for row in reader:
        rows += 1
        try:
            value = row[time_column]
            labels = datetime.fromisoformat(value).year if timestamps else json.loads(value)
            if type(labels) is int:
                labels = [labels]
            if not isinstance(labels, list) or any(type(year) is not int for year in labels):
                raise ValueError("expected numeric year labels")
            applicable = keys.keys() & set(labels)
            if not applicable:
                outside += 1
                continue
            hostname = url_host(row[url_column])
        except (TypeError, ValueError):
            unusable += 1
            continue
        for year in applicable:
            keys[year].add(hostname)
    binding, annual = audit_binding(audit, model)
    results = {}
    residual_sample = []
    with BaselineIndex(baseline, annual, index, years=[year for year in keys if keys[year]],
                       build_if_missing=False) as base:
        for year, hosts in keys.items():
            hits = 0
            for hostname in sorted(hosts):
                if base.contains(year, hostname):
                    hits += 1
                elif len(residual_sample) < 10:
                    residual_sample.append({"hostname": hostname, "year": year})
            results[year] = {"keys": len(hosts), "in_B": hits}
    total = sum(result["keys"] for result in results.values())
    hits = sum(result["in_B"] for result in results.values())
    decision = ("insufficient_metadata" if not total else
                "defer_bulk" if hits * 100 > total * 98 else "consider_native_sample")
    return {"metadata_sha256": hashlib.sha256(raw).hexdigest(), "size_bytes": len(raw), "rows": rows,
            "outside_selected_years": outside, "unusable_rows": unusable, "baseline": binding["baseline_id"],
            "years": results, "unique_keys": total, "in_B": hits,
            "overlap": hits / total if total else None, "decision": decision,
            "outside_B_sample": residual_sample, "scope": "metadata_labels_only",
            "elapsed_seconds": round(time.monotonic() - started, 3)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metadata", type=Path)
    parser.add_argument("--url-column", required=True)
    dates = parser.add_mutually_exclusive_group(required=True)
    dates.add_argument("--year-column", help="column containing a year or JSON array of years")
    dates.add_argument("--timestamp-column", help="column containing an ISO timestamp")
    parser.add_argument("--columns", nargs="+", help="names for a CSV without a header")
    parser.add_argument("--year", choices=YEARS, type=int, action="append", required=True)
    for option in ("baseline", "index", "audit", "model"):
        parser.add_argument("--" + option, type=Path, required=True)
    args = parser.parse_args()
    result = screen(args.metadata, args.url_column, args.year_column or args.timestamp_column,
                    sorted(set(args.year)), args.baseline, args.index, args.audit, args.model,
                    timestamps=bool(args.timestamp_column), columns=args.columns)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
