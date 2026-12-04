"""Local learned-ranking controls and overhead; no HTTP or production evidence."""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
from statistics import median
import time

from creeperman.discovery_feedback import record_outcome, select_unconfigured, summary
from creeperman.discovery_rank import batch_features
from creeperman.source_frontier import Frontier, spec


def benchmark(repeats=30):
    with closing(Frontier(":memory:")) as f:
        model_start = time.perf_counter()
        with f.db:
            for index in range(106):
                text = "platform catalogue collection available online" if index < 100 else "capture"
                node = f.policy.register("artifact:fixture-" + str(index), kind="artifact", family="training",
                                         operator="fixture", context=text)
                record_outcome(f.policy, "fixture-" + str(index), node,
                    facts={"core_year_content": index < 90 or index >= 100}, scope="fixture-" + str(index))
        train_seconds = time.perf_counter() - model_start
        with f.db:
            generic = f.enqueue(spec("ia", "search", "platform catalogue collection available online"),
                                "heldout", 0, 10, "seed", "fixture")
            relevant = f.enqueue(spec("ia", "search", "capture"), "heldout", 0, 10, "seed", "fixture")
            for index in range(126):
                f.enqueue(spec("ia", "search", "unmeasured candidate " + str(index)),
                          "heldout", 0, 1, "seed", "fixture")
        rows = f.db.execute("SELECT * FROM tasks ORDER BY priority DESC,created,id").fetchall()
        pairs = [(row, f.policy._register_row("catalog", row)) for row in rows]
        values = batch_features(f.policy, pairs)

        def old_key(item):
            position, (_, _, features) = item
            return (-features["temporal_priority"], -features["eed_per_active_second"],
                    -features["eed_per_gib"], -features["arm_yield"],
                    -features["evidence_path_score"], -features["core_path_score"],
                    -features["source_yield"], -features["source_path_score"], position)

        old_choice = min(enumerate(values), key=old_key)[1][0]["id"]
        new_choice = select_unconfigured(f.policy, "catalog", rows)["id"]
        if old_choice != generic or new_choice != relevant:
            raise AssertionError("class/length-bias negative control did not distinguish the implementations")
        by_id = {row["id"]: features for row, _, features in values}
        times, statements = [], []
        for _ in range(repeats):
            calls = []
            f.db.set_trace_callback(calls.append)
            started = time.perf_counter()
            choice = f.choose(["ia"], None)
            times.append(time.perf_counter() - started)
            f.db.set_trace_callback(None)
            statements.append(len(calls))
            if choice["id"] != relevant:
                raise AssertionError("real eligible-frontier selection diverged")
        paths = ("src/creeperman/discovery_learning.py", "src/creeperman/discovery_feedback.py",
                 "src/creeperman/discovery_rank.py", "src/creeperman/discovery_policy.py")
        return {"schema": "source-learning-engineering-v1", "data_kind": "synthetic_fixture",
                "training_units": 106, "candidate_count": 128, "repeats": repeats,
                "training_seconds": train_seconds,
                "frontier_choice_median_seconds": median(times), "frontier_sql_statements": median(statements),
                "negative_control": {"old_selected": "generic-platform-words", "new_selected": "capture-term",
                    "generic_old_core_path_score": by_id[generic]["core_path_score"],
                    "relevant_old_core_path_score": by_id[relevant]["core_path_score"],
                    "generic_new_core_model_score": by_id[generic]["core_model_score"],
                    "relevant_new_core_model_score": by_id[relevant]["core_model_score"],
                    "scope": "constructed class-imbalance/correlated-path control; not a production quality estimate"},
                "learning": summary(f.policy)["learning"],
                "code_sha256": {path: hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in paths},
                "network_requests": 0, "production_net_eed": 0}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=30)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    encoded = json.dumps(benchmark(args.repeats), ensure_ascii=False, indent=2) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(encoded, encoding="utf-8")
    print(encoded)
