from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any


def _json_print(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def _load_baseline(path: Path | None) -> list[Any]:
    if path is None:
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError("baseline must be an array of {host, year} objects")
    records: list[Any] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError("each inherited host-year must be an object")
        record = dict(item)
        record["host"] = str(record.get("host", "")).lower()
        record["year"] = int(record.get("year"))
        records.append(record)
    return records


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="creeperman")
    subparsers = parser.add_subparsers(dest="command", required=True)

    process = subparsers.add_parser("process", help="read one local material and update a trial ledger")
    process.add_argument("material", type=Path)
    process.add_argument("--db", type=Path, required=True)
    process.add_argument("--out", type=Path)
    process.add_argument("--baseline", type=Path)
    process.add_argument("--baseline-version", default="frozen-B")
    process.add_argument("--revision", type=int, default=1)
    process.add_argument("--published-at")
    process.add_argument("--documented-tld", action="append", default=[])

    export = subparsers.add_parser("export", help="read a trial ledger and generate frozen outputs")
    export.add_argument("db", type=Path)
    export.add_argument("out", type=Path)

    replay = subparsers.add_parser("replay", help="compare a trial ledger with frozen outputs")
    replay.add_argument("db", type=Path)
    replay.add_argument("frozen", type=Path)

    verify = subparsers.add_parser("verify", help="run all offline and isolated-drill acceptance tests")
    verify.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    verify.add_argument("--out", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "process":
            from .export import export_snapshot
            from .ledger import Ledger
            from .model import load_material, stable_id
            from .reader import read

            material = load_material(args.material)
            args.db.parent.mkdir(parents=True, exist_ok=True)
            ledger = Ledger(args.db)
            baseline = _load_baseline(args.baseline)
            if baseline:
                ledger.load_baseline(baseline, args.baseline_version)
            published_at = args.published_at or datetime.now(timezone.utc).isoformat()
            results = []
            total_eed = Decimal("0")
            for verdict in read(material, documented_tlds=args.documented_tld):
                request_id = stable_id("trial", material.source.id, material.source.version, verdict.id)
                result = ledger.apply(
                    verdict,
                    request_id=request_id,
                    published_at=published_at,
                    revision=args.revision,
                )
                record = result.to_dict()
                record["replayed"] = result.replayed
                results.append(record)
                if not result.replayed:
                    total_eed += result.eed
            summary = {
                "mode": "trial",
                "run_state": "FULL_STOP",
                "material": material.source.id,
                "results": results,
                "new_host_years": sum(
                    len(result["added"]) for result in results if not result["replayed"]
                ),
                "new_eed": format(total_eed, "f"),
            }
            if args.out:
                summary["export"] = export_snapshot(args.db, args.out)
            _json_print(summary)
            return 0
        if args.command == "export":
            from .export import export_snapshot

            _json_print(export_snapshot(args.db, args.out))
            return 0
        if args.command == "replay":
            from .export import replay

            differences = replay(args.db, args.frozen)
            _json_print(differences)
            return 1 if differences.get("differences") else 0
        if args.command == "verify":
            from .acceptance import verify_acceptance

            report = verify_acceptance(args.root, args.out)
            _json_print(report["summary"])
            return 0 if report["summary"]["complete"] else 1
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"creeperman: {error}", file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
