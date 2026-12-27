"""Optional, read-only check of what frozen aggregate counts can establish.

Requires the private review pack and the original audited workbook. Marginal
feature counts overlap. Never add bounds from different features of one group.
"""
from collections import Counter, defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path

from openpyxl import load_workbook

from check_annual_review_20261227 import CITATIONS, PREVIOUS
from creeperman.d140 import proposal_overlap
from creeperman.d140.common import DEFAULT_LIMITS, require

AUDIT = Path(__file__).resolve().parents[1]
FEATURES = {
    "www. 前缀": lambda s: s.startswith("www."),
    "首标签含连字符": lambda s: "-" in s.split(".")[0],
    "首标签含数字": lambda s: any(c in "0123456789" for c in s.split(".")[0]),
    "首标签全是数字": lambda s: s.split(".")[0].isascii() and s.split(".")[0].isdigit(),
    "首标签至少 24 字符": lambda s: len(s.split(".")[0]) >= 24,
}


def load(path):
    pin = json.loads((AUDIT/"workbook_coverage_20261211.json").read_bytes())["source_workbook"]["sha256"]
    require(sha256(path.read_bytes()).hexdigest() == pin, "unexpected workbook")
    source = json.loads((AUDIT/"baseline_summary.json").read_bytes())["years"]
    years = tuple(v["year"] for v in source)
    book = load_workbook(path, data_only=True, read_only=True)
    try:
        rows = book["口径与核对"].iter_rows(min_row=7, max_row=12, max_col=3, values_only=True)
        require([(int(y), n, h) for y, n, h in rows] == [(r["year"], r["bytes"], r["sha256"]) for r in source],
                "input mismatch")
        totals, flags = Counter(), defaultdict(Counter)
        for title in ("末级标签全集", "特征底表"):
            for row in book[title].iter_rows(min_row=6, max_col=8, values_only=True):
                label, feature = row[:2]
                if not label or (title == "特征底表" and feature not in FEATURES):
                    continue
                counts = totals if title == "末级标签全集" else flags[feature]
                for year, value in zip(years, row[2:]):
                    key = year, str(label)
                    require(key not in counts and (value is None or type(value) is int), "invalid stratum")
                    counts[key] = value or 0
        expected = {row[0]: row[1:] for row in book["来源特征"].iter_rows(
            min_row=7, max_row=16, max_col=7, values_only=True) if row[0] in FEATURES}
        require(set(expected) == set(flags) == set(FEATURES), "feature missing")
        for feature, counts in flags.items():
            require(all(0 <= n <= totals[k] for k, n in counts.items()), "feature exceeds group")
            require(tuple(sum(n for (y, _), n in counts.items() if y == year) for year in years)
                    == tuple(n or 0 for n in expected[feature]), "feature total mismatch")
        for r in source:
            require(sum(n for (y, _), n in totals.items() if y == r["year"]) == r["unique_valid_domains"],
                    "incomplete label table")
    finally:
        book.close()
    require(sha256(path.read_bytes()).hexdigest() == pin, "workbook changed")
    return pin, totals, flags


def bounds(pairs, totals, flags):
    groups = defaultdict(set)
    for year, host in pairs:
        require(host.isascii() and host == host.lower() and "." in host, "unexpected hostname form")
        groups[year, host.rsplit(".", 1)[1]].add(host)
    simple = refined = 0
    for key, group in groups.items():
        size, capacity = len(group), totals[key]
        simple += max(0, size-capacity)
        bounds = []
        for f, match in FEATURES.items():
            marked = sum(map(match, group))
            available = flags[f][key]
            bounds.append(max(0, marked-available) + max(0, (size-marked)-(capacity-available)))
        refined += max(bounds)
    return dict(pairs=len(pairs), groups=len(groups), by_label_lower_bound=simple,
                best_per_group_lower_bound=refined, in_b=None, outside_b=None)


def main():
    pin, totals, flags = load(Path(os.environ["D140_ANNUAL_WORKBOOK"]))
    root = Path(os.environ["D140_ANNUAL_REVIEW"])

    def keys(name, digest):
        recipes, *_ = proposal_overlap._read([(root/name, digest)], DEFAULT_LIMITS.uncompressed)
        return set().union(*recipes.values())

    current = keys("review.json.gz", CITATIONS)
    previous = keys("previous/review.json.gz", PREVIOUS)
    print(json.dumps(dict(workbook=pin, features=sorted(FEATURES), annual=bounds(current, totals, flags),
                          previous=bounds(previous, totals, flags), combined=bounds(previous | current, totals, flags)),
                     sort_keys=True, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
