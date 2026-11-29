#!/usr/bin/env python3
"""Calculate the equivalent-English total for a hostname list."""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path


HOST_RE = re.compile(
    r"(?=.{1,253}\Z)"
    r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+"
    r"[a-z]{2,63}\Z"
)
DEFAULT_MODEL = Path(__file__).with_name("q2_tld_top_langs.json")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Estimate the equivalent-English total of a domain list by applying "
            "CC-MAIN-2024-10 TLD English-share weights."
        )
    )
    parser.add_argument("input", type=Path, help="UTF-8 text file, one hostname per line")
    parser.add_argument(
        "--model",
        type=Path,
        default=DEFAULT_MODEL,
        help="Common Crawl TLD-language JSON file bundled with this program",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        help="Output directory (default: a results directory beside the input file)",
    )
    return parser.parse_args()


def load_english_weights(path: Path) -> dict[str, Decimal]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    required = ("tld", "lang", "perc_of_tld")
    if any(key not in raw for key in required):
        raise ValueError(f"Model JSON must contain: {', '.join(required)}")

    weights: dict[str, Decimal] = {}
    for tld, language, percentage in zip(
        raw["tld"], raw["lang"], raw["perc_of_tld"], strict=True
    ):
        if tld and language == "eng":
            weights[str(tld).lower()] = Decimal(str(percentage)) / Decimal("100")
    if not weights:
        raise ValueError("The model contains no English TLD weights")
    return weights


def read_unique_values(path: Path) -> set[str]:
    values: set[str] = set()
    with path.open("r", encoding="utf-8", errors="replace", newline="") as source:
        for line in source:
            value = line.strip().lower()
            if value:
                values.add(value)
    return values


def calculate(input_path: Path, weights: dict[str, Decimal]) -> tuple[dict, list[dict]]:
    values = read_unique_values(input_path)
    tld_counts: Counter[str] = Counter()
    invalid_records = 0

    for value in values:
        if HOST_RE.fullmatch(value):
            tld_counts[value.rsplit(".", 1)[-1]] += 1
        else:
            invalid_records += 1

    rows: list[dict] = []
    equivalent_total = Decimal("0")
    matched_records = 0
    for tld, count in sorted(tld_counts.items(), key=lambda item: (-item[1], item[0])):
        weight = weights.get(tld, Decimal("0"))
        equivalent = Decimal(count) * weight
        if tld in weights:
            matched_records += count
        equivalent_total += equivalent
        rows.append(
            {
                "tld": f".{tld}",
                "unique_valid_domains": count,
                "english_share": format(weight, "f"),
                "english_share_percent": format(weight * Decimal("100"), "f"),
                "equivalent_english_domains": format(equivalent, "f"),
                "model_status": "matched" if tld in weights else "unmatched",
            }
        )

    valid_records = len(values) - invalid_records
    summary = {
        "method": (
            "Each unique normalized valid hostname contributes the English primary-page-"
            "language share of its right-most TLD from the CC-MAIN-2024-10 model. "
            "Invalid and unmatched records contribute zero."
        ),
        "input_file": str(input_path.resolve()),
        "unique_nonempty_records": len(values),
        "unique_valid_domains": valid_records,
        "invalid_records": invalid_records,
        "model_matched_records": matched_records,
        "model_unmatched_valid_records": valid_records - matched_records,
        "model_coverage_percent_of_valid_records": format(
            Decimal("100") * Decimal(matched_records) / Decimal(valid_records)
            if valid_records
            else Decimal("0"),
            ".6f",
        ),
        "equivalent_english_domains": format(equivalent_total, "f"),
    }
    return summary, rows


def write_outputs(output_dir: Path, summary: dict, rows: list[dict]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    with (output_dir / "tld_breakdown.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as destination:
        fieldnames = list(rows[0]) if rows else [
            "tld",
            "unique_valid_domains",
            "english_share",
            "english_share_percent",
            "equivalent_english_domains",
            "model_status",
        ]
        writer = csv.DictWriter(destination, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    args = parse_args()
    output_dir = args.output_dir or args.input.with_name(f"{args.input.stem}_equivalent_english_results")
    try:
        if not args.input.is_file():
            raise FileNotFoundError(f"Input file not found: {args.input}")
        if not args.model.is_file():
            raise FileNotFoundError(f"Model file not found: {args.model}")
        weights = load_english_weights(args.model)
        summary, rows = calculate(args.input, weights)
        write_outputs(output_dir, summary, rows)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1

    print(f"Unique non-empty records: {summary['unique_nonempty_records']:,}")
    print(f"Unique valid domains: {summary['unique_valid_domains']:,}")
    print(f"Invalid records: {summary['invalid_records']:,}")
    print(f"Model-matched records: {summary['model_matched_records']:,}")
    print(f"Model coverage: {summary['model_coverage_percent_of_valid_records']}%")
    print(f"Equivalent-English domains: {summary['equivalent_english_domains']}")
    print(f"Results: {output_dir.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
