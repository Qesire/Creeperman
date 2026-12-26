"""Check candidate spellings after selection against another copy of the same work.

Uses only the frozen completed-page prefixes in the timed audit. No copy
information is visible to either scheduler. An exact agreement anywhere
in the other copy is neither a page label nor independent year evidence.
"""
import json
import os
from pathlib import Path

from check_edition_copy_20261227 import EXPECTED, read_columns
from check_scan_queue_20261227 import DIGEST, inventory, policy, read_page
from creeperman.d140.common import require


def main():
    root = Path(os.environ["D140_OCR_INPUTS"])
    hearing = root / "hr67350.pdf"
    audit = Path(__file__).parent
    timed = json.loads((audit/"scan_queue_timed_20261227.json").read_text())
    sweep = json.loads((audit/"scan_queue_20261227.json").read_text())
    require(timed["input_sha256"] == DIGEST == sweep["sha256"]
            and timed["budget_seconds"] == 120, "unrelated timing")
    pages, _ = inventory(hearing)
    sample = {}
    for n in pages:
        proposed, both, us = read_page(hearing, n)
        previous = sweep["pages"][str(n)]
        require((len(proposed), len(both)) == (previous["hosts"], previous["agreement"]),
                f"changed recognition on page {n}")
        sample[n] = proposed, both, us
    plans = {"all": pages}
    for mode in ("page_order", "spread"):
        trail = policy(pages, sample.__getitem__, spread=mode == "spread")
        recorded = timed["comparison"][mode]
        order = [r["page"] for r in trail]
        require(order == sweep["comparison"][mode]["order"] and
                order[:recorded["completed"]] == recorded["order"], "changed selection")
        plans[mode] = recorded["order"]

    # Use only the PDF's extracted columns, after both orders have been checked.
    other = set().union(*read_columns(root/"ED440190.pdf").values())
    result = {}
    for mode, chosen in plans.items():
        proposed = set().union(*(sample[n][0] for n in chosen))
        both = set().union(*(sample[n][1] for n in chosen))
        expected = sweep if mode == "all" else timed["comparison"][mode]
        require(len(proposed) == expected["unique"] and len(both) == expected["agreement"]
                and both.issubset(proposed), "changed candidate totals")

        def summary(pool):
            return dict(unique=len(pool), in_other_copy=len(pool & other), unmatched=len(pool - other))

        result[mode] = dict(pages=len(chosen), proposed=summary(proposed), agreement=summary(both),
                            no_agreement=summary(proposed - both))
    print(json.dumps(dict(hearing_sha256=DIGEST, copy_sha256=EXPECTED, copy_unique=len(other),
                          same_work=True, comparison=result, budget_seconds=120,
                          production=False, approval=None, net_eed=None), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
