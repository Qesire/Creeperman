"""Describe comparable measured work. No claim, replayed request, causal inference or ledger change."""

from __future__ import annotations

import argparse
from collections import defaultdict
from pathlib import Path
from statistics import median

from .common import KINDS, decode, integer, require, save, seconds, wire
from .portal import MAX_ATTEMPTS, decode_identity, readonly


def summarize(rows):
    finished = [r for r in rows if r["reported"] is not None]
    timed = [r for r in finished if r["measured_ns"] is not None]
    service = [r["measured_ns"] / 1e6 for r in timed]
    changes = sum(r["reference"] != r["proposed"] for r in rows)
    applied = sum(r["task_id"] != r["reference"] for r in rows)
    return dict(
        attempts=len(rows),
        reported=len(finished),
        measured=len(timed),
        proposed_changes=changes,
        applied_changes=applied,
        fallback=sum(r["fallback"] for r in rows),
        complete=sum(r["outcome"] == "complete" for r in finished),
        unknown=sum(bool(r["unknown"]) for r in finished),
        late=sum(bool(r["late"]) for r in finished),
        reported_requests=sum(r["requests"] for r in finished),
        reported_bytes=sum(r["bytes"] for r in finished),
        measured_requests=sum(r["requests"] for r in timed),
        measured_bytes=sum(r["bytes"] for r in timed),
        median_service_ms=median(service) if service else None,
        total_service_ms=sum(service) if service else None,
        median_attempt_ms=median(r["elapsed_ms"] for r in timed) if timed else None,
        workers=sorted({r["node"] for r in rows}),
    )


def report(db, begin, end, *, kind, limit):
    """Current v1 placements only. Bound the work before joining against the task table."""
    require(kind in KINDS and seconds(begin) < seconds(end), "invalid measurement interval")
    samples = db.execute(
        """SELECT p.node,p.task_id,p.provider,p.measured_ns,p.fallback,c.mode,c.policy,
        c.kind,c.reference,c.proposed,a.reported,a.unknown,a.late,a.requests,a.bytes,a.elapsed_ms,a.outcome,
        t.parser_version,json_extract(t.description,'$.format') AS format,
        json_extract(t.description,'$.contract') AS contract,h.model
        FROM placements p INDEXED BY placement_time
        JOIN placement_comparison c USING(attempt_id)
        JOIN attempts a USING(attempt_id) JOIN tasks t ON t.task_id=p.task_id
        LEFT JOIN choices h ON h.attempt_id=p.attempt_id
        WHERE p.issued>=? AND p.issued<? ORDER BY p.issued DESC,p.rowid DESC LIMIT ?""",
        (begin, end, integer(limit, 1, MAX_ATTEMPTS) + 1),
    ).fetchall()
    bins = defaultdict(lambda: defaultdict(list))
    labels = ("provider", "format", "contract", "kind", "parser_version", "policy", "model")
    for row in samples[:limit]:
        require(
            row["mode"] in ("observe", "active")
            and row["task_id"] == row["reference" if row["mode"] == "observe" else "proposed"],
            "placement mismatch",
        )
        bins[tuple(row[k] for k in labels)][row["mode"]].append(row)
    groups = []
    for key, arms in bins.items():
        values = {mode: summarize(rows) for mode, rows in arms.items()}
        groups.append(
            dict(
                **dict(zip(labels, key)),
                modes=values,
                both_measured=all(values.get(m, {}).get("measured") for m in ("observe", "active")),
            )
        )
    return dict(
        schema="d140.path-report.v1",
        data_kind=kind,
        begin=begin,
        end=end,
        truncated=len(samples) > limit,
        count=min(limit, len(samples)),
        groups=groups,
        diagnostic_only=True,
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("config", type=Path)
    ap.add_argument("output", type=Path)
    ap.add_argument("--begin", required=True, type=float)
    ap.add_argument("--end", required=True, type=float)
    ap.add_argument("--limit", type=int, default=512)
    opts = ap.parse_args(argv)
    config = decode(opts.config.read_bytes())
    require(config["role"] == "frontier", "authority only")
    with readonly(opts.config.resolve().parent / config["state"] / "frontier.sqlite") as db:
        require(
            decode_identity(db) == [config["data_kind"], config["frontier"]["consumer_id"]], "wrong authority"
        )
        result = report(db, opts.begin, opts.end, kind=config["data_kind"], limit=opts.limit)
    save(opts.output, result)
    print(wire({k: v for k, v in result.items() if k != "groups"}).decode())


if __name__ == "__main__":
    main()
