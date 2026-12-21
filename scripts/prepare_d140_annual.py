"""Prepare the offline branch of the D140 incremental capture planner."""
import argparse
import json
from pathlib import Path

from creeperman.d140.annual_frame import (
    checked_reader, exact_reference, lines, prepare, received, reconcile, reviewed_masks, scan,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("consumer-root", "baseline-config", "selection", "out"):
        parser.add_argument("--" + option, type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(args.consumer_root, args.baseline_config, args.selection, args.out), sort_keys=True))


if __name__ == "__main__":
    main()
