"""Offline change-point audit. From the repository in a configured test environment:

    old=$(mktemp -d)
    git archive d739e10 src | tar -x -C "$old"
    audit=audit/engineering/check_dispatch_drift_20261227.py
    PYTHONPATH="$old/src:tests:scripts" python "$audit" > "$old/before.json"
    cmp "$old/before.json" audit/engineering/dispatch_drift_20261227.json
    PYTHONPATH=src:tests:scripts python "$audit" > "$old/current.json"
    diff -u "$old/before.json" "$old/current.json"

The checked-in dispatch_drift_20261227.json is the d739e10 reference. Keep the
same audit and fixture code for both source trees. Local worker cost is measured,
so on a slow machine close scores can change even on the reference revision.

Both arms have equal supply before and after a swap. Every original is ready on
disk before the first lease. The second cohort becomes due at the swap with
equal priority above the leftovers on both arms. Check every actual lease and
every local B report. No production data, settlement, or network requests.

The rotation-off control disables only post-swap fair turns, keeping the
pre-swap history identical. The expired control advances the fixture clock
by a day before repricing. Each grant advances this clock by one second.
"""
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from creeperman.d140 import potential, source_price
from creeperman.d140.common import database, decode, require
from creeperman.d140.frontier import Frontier
from d140_support import KIND, Fleet, cdx
from test_d140_local_baseline import baseline


BEFORE, AFTER, REFRESH = 24, 64, 8
LOW, HIGH = 4, 32
NAMES = ("geocities", "pandora")


def trial(root, old, gap, rotate):
    cfg = baseline(root)
    cfg["canaries"] = []
    fleet = Fleet(root)
    front = fleet.central = Frontier(root / "trial", workers=fleet.central.workers, consumer_id="pc",
        data_kind=KIND, providers=fleet.central.providers, baseline=cfg, clock=fleet.clock,
        publisher=dict(reserve_bytes=0))
    with database(front.path, write=True) as db:
        potential.activate(db, "rank", fleet.now)
    tasks = {}
    for phase, count in enumerate((BEFORE, AFTER)):
        for arm, name in enumerate(NAMES):
            novel = HIGH if arm == (old ^ phase) else LOW
            for page in range(count):
                tag = f"{phase}-{arm}-{page}"
                raw = b"".join(cdx(f"a{tag}-{i}.example.org") for i in range(novel))
                raw += cdx("example.com", "19960101000000") * (HIGH - novel)
                key = fleet.enqueue(raw, name=f"{name}-{tag}", priority=phase,
                                    not_before=fleet.now + phase * BEFORE)
                require(key not in tasks, "overlapping drift samples")
                tasks[key] = (phase, arm, novel)

    def refresh():
        stats = source_price.refresh(root / "price.sqlite", front.path, cfg["authority"], KIND,
                                     baseline=cfg["authority"], now=fleet.now, consumer="pc")
        require(stats["arms"] == 2 and not stats["deferred"] and not stats["conflicts"],
                "incomplete source refresh")

    issued = []

    def run(worker, phase, count):
        for i in range(1, count + 1):
            outcome = worker.tick()
            require(outcome["state"] == "complete" and not outcome["cost"]["requests"], "bad attempt")
            key = outcome["task_id"]
            require(tasks[key][0] == phase, "wrong cohort")
            issued.append(key)
            fleet.now += 1
            if i % REFRESH == 0:
                refresh()

    with closing(fleet.restart(baseline_index=root)) as worker:
        refresh()
        run(worker, 0, BEFORE)
        fleet.now += gap
        refresh()
        with database(front.path) as db:
            retained = sum(decode(row[0])["facts"].get("screened", 0)
                           for row in db.execute("SELECT evidence FROM source_arms"))
        require(retained == (0 if gap else BEFORE), "wrong active evidence window")
        period = potential.EXPLORE_EVERY if rotate else BEFORE + AFTER + 1
        with patch.object(potential, "EXPLORE_EVERY", period):
            run(worker, 1, AFTER)

    with database(front.path) as db:
        reports = db.execute("""SELECT a.task_id,b.record_count,b.novel_vs_b_count
            FROM attempts a JOIN baseline_reports b USING(attempt_id)
            WHERE b.eligible=1 AND b.authority=? ORDER BY a.rowid""", (cfg["authority"],)).fetchall()
    require([r[0] for r in reports] == issued and len(set(issued)) == BEFORE + AFTER,
            "missing, repeated or unordered report")
    require(all(total == HIGH and novel == tasks[key][2] for key, total, novel in reports),
            "unexpected fixture B measurement")
    seq = "".join(str(tasks[key][1]) for key in issued)
    tail = seq[BEFORE:]
    new = str(1 - old)
    ranked = [i for i, arm in enumerate(tail, 1) if (BEFORE + i) % period and arm == new]
    measured = sum(row[2] for row in reports[BEFORE:])
    return dict(old_best=old, gap_seconds=gap, rotation_after=rotate, retained_reports=retained,
                issued_before=seq[:BEFORE], issued_after=tail,
                outside_B_before=sum(row[2] for row in reports[:BEFORE]), outside_B_after=measured,
                regret_after=HIGH * AFTER - measured, new_best_grants=tail.count(new),
                first_new_best=tail.index(new) + 1 if new in tail else None,
                first_new_best_ranked=ranked[0] if ranked else None,
                new_best_ranked_grants=len(ranked), new_best_per_8=[
                    tail[i:i + REFRESH].count(new) for i in range(0, AFTER, REFRESH)])


def main():
    require(potential.EXPLORE_EVERY == 8, "audit assumes one fair turn per eight grants")
    runs = []
    for old in (0, 1):
        for gap, rotate in ((0, True), (0, False), (86400, True), (86400, False)):
            with TemporaryDirectory() as folder:
                runs.append(trial(Path(folder), old, gap, rotate))
        require(len({run["issued_before"] for run in runs[-4:]}) == 1, "unmatched histories")
    print(json.dumps(dict(schema="d140.dispatch-drift.v1", production=False, data_kind=KIND,
        net_eed=None, arms=NAMES, candidates_per_arm=[BEFORE, AFTER], rows_per_task=HIGH,
        outside_fixture_B_per_task=dict(weak=LOW, strong=HIGH), refresh_every=REFRESH,
        fair_every=potential.EXPLORE_EVERY, first_grant_index=1,
        analytical_outside_B_after=dict(always_old=LOW * AFTER, oracle=HIGH * AFTER,
            old_except_every_eighth=LOW * AFTER + (HIGH - LOW) * (AFTER // 8)),
        trials=runs), indent=2))


if __name__ == "__main__":
    main()
