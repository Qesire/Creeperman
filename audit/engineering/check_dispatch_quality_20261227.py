"""Offline, generated CDXJ only. Reproduce with each revision's src on PYTHONPATH before tests.

Run this same script twice. First use 282e17a's source directory, then the
candidate source directory. The audit JSON records both outputs under before
and after. No ledger or production receipts participate. The oracle sees all
answers in advance and bounds this fixed number of equal-row-count tasks.

The issued string contains one arm number per successful request. Arm 0 has
the stronger initial ranking. In the migration case only arm 1 entered the
queue before rank activation. The worker measures real local elapsed times
so marginal score ties can differ across replays.
"""
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from creeperman.d140 import potential, source_price
from creeperman.d140.common import database, require
from creeperman.d140.frontier import Frontier
from d140_support import KIND, Fleet, cdx
from test_d140_local_baseline import baseline


def trial(root, *, migration=False, novel=(4, 32), window=24, update=8):
    cfg = baseline(root)
    cfg["canaries"] = []  # Explicitly compare two strata without a canary pause.
    fleet = Fleet(root)
    front = fleet.central = Frontier(root / "trial", workers=fleet.central.workers, consumer_id="pc",
        data_kind=KIND, providers=fleet.central.providers, baseline=cfg, clock=fleet.clock,
        publisher=dict(reserve_bytes=0))
    tasks = {}

    def load(arm):
        for page in range(window):
            # Four or 32 distinct B-outer captures. Fill with exact baseline hits.
            raw = b"".join(cdx(f"a{arm}-{page}-{i}.example.org") for i in range(novel[arm]))
            raw += cdx("example.com", "19960101000000") * (32 - novel[arm])
            key = fleet.enqueue(raw, name=("geocities" if arm == 0 else "pandora") + f"-{page}")
            tasks[key] = arm

    def refresh():
        source_price.refresh(root / "price.sqlite", front.path, cfg["authority"], KIND,
                             baseline=cfg["authority"], now=fleet.now, consumer="pc")

    if migration:
        load(1)
    with database(front.path, write=True) as db:
        potential.activate(db, "rank", fleet.now)
    load(0)
    if not migration:
        load(1)
    refresh()
    history = []
    with closing(fleet.restart(baseline_index=root)) as worker:
        for i in range(1, window+1):
            outcome = worker.tick()
            require(outcome["state"] == "complete" and not outcome["cost"]["requests"], "bad attempt")
            history.append(tasks[outcome["task_id"]])
            fleet.now += 1
            if i % update == 0:
                refresh()
    with database(front.path) as db:
        measured, total = db.execute("""SELECT sum(novel_vs_b_count),sum(record_count)
            FROM baseline_reports WHERE eligible=1""").fetchone()
        require(total == 32*window and measured == sum(novel[k] for k in history), "incomplete feedback")
    return dict(before_activation=migration, novel_per_task=novel, feedback_every=update, tasks=window,
                issued="".join(map(str, history)), outside_fixture_B=measured,
                oracle=window*max(novel), total_rows=total)


def main():
    with TemporaryDirectory() as folder:
        cases = dict(existing=dict(migration=True), delayed=dict(), accurate_prior=dict(novel=(32, 4)),
                     frequent=dict(update=1), static=dict(update=100), longer=dict(window=64))
        print(json.dumps({key: trial(Path(folder) / key, **case) for key, case in cases.items()},
                         sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
