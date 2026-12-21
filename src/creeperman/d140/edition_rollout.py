"""Checkpointed parser upgrades. Resume by eligibility, never repeat a download.

Run on the Frontier host. --apply revalidates the live queue per short page.
Processed, leased, possibly paid body requests and retained inputs stay put.
An interrupted run can be repeated even after a restore to a previous epoch.
"""
from __future__ import annotations

from collections import Counter
import json
import sqlite3
from pathlib import Path
from time import monotonic, sleep

from . import edition_upgrade, native
from .common import fingerprint, integer, require, save


def rollout(frontier, *, apply=False, retained_ids=(), source="v1", limit=32, journal=None):
    require(source in ("v1", "v2") and type(apply) is bool, "unsupported edition migration")
    require(not isinstance(retained_ids, (str, bytes)), "expected retained id collection")
    retained = frozenset(retained_ids)
    require(all(isinstance(x, str) and x and x.strip() == x for x in retained), "invalid retained id")
    limit = integer(limit, 1, 512)
    migrate = getattr(edition_upgrade, "migrate_v3" if source == "v2" else "migrate_v2")
    version = native.version("periodical")
    counts = Counter()
    start = monotonic()
    after, width, pause = 0, limit, 0.0
    waited = 0.0
    busy_since = None
    durations = []
    while True:
        started = monotonic()
        try:
            step = migrate(frontier, apply=apply, after=after, limit=width, retained_ids=retained)
        except sqlite3.OperationalError as exc:
            if (getattr(exc, "sqlite_errorcode", 0) & 255) != sqlite3.SQLITE_BUSY:
                raise
            # The database context rolls the entire page back. Never retry
            # individual mutations within it. No provider I/O is possible here.
            busy_since = started if busy_since is None else busy_since
            if monotonic() - busy_since >= getattr(frontier, "lease_seconds", 120):
                raise
            counts["busy"] += 1
            width = max(1, width // 2)
            durations.clear()
            pause = min(1.0, max(0.01, pause*2))
            sleep(pause)
            waited += pause
            continue
        busy_since = None
        used = monotonic() - started
        # Short adaptive pages yield the writer to claims and reports between
        # imports. Long-running migrations use less service if the WAL is busy.
        if apply:
            # Use a short robust history here. Per-call elapsed time also
            # includes another writer's queue and opening two DB handles.
            # A single slow page must not permanently reduce this to one
            # commit per item on a busy host with >100ms fixed overhead.
            durations.append(used)
            if len(durations) == 5:
                typical = sorted(durations)[2]
                if typical > 1.0:
                    width = max(1, width // 2)
                elif typical < 0.75:
                    width = min(limit, width+1)
                durations.clear()
            pause = min(1.0, max(pause / 2, used / 4))
        require(step["version"] == version, "running adapter changed")
        counts.update({k: step[k] for k in ("eligible", "replaced", "previously_blocked", "skipped_retained",
                                           "paid_requests", "paid_bytes")})
        counts["pages"] += 1
        cursor = step["next_after"]
        require(cursor is None or cursor > after, "handoff cursor stopped")
        result = dict(schema="d140.edition-rollout.v1", apply=apply, source=source, target=version,
                      retained=fingerprint(sorted(retained)), counts=dict(counts), after=cursor,
                      finished=cursor is None, elapsed=monotonic()-start, page_width=width, yielded_s=waited)
        if journal is not None:
            # A progress receipt is diagnostic, never a second ownership database.
            save(journal, result, replace=True)
        if cursor is None:
            return result
        after = cursor
        if apply and pause:
            sleep(pause)
            waited += pause


def main(argv=None):
    from argparse import ArgumentParser
    from .cli import Node

    ap = ArgumentParser(description=__doc__)
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--source", choices=("v1", "v2"), default="v1")
    ap.add_argument("--retained", type=Path)
    ap.add_argument("--page-size", type=int, default=32)
    ap.add_argument("--apply", action="store_true")
    opt = ap.parse_args(argv)
    retained = [] if not opt.retained else json.loads(opt.retained.read_bytes())
    require(isinstance(retained, list), "expected JSON id list")
    node = Node(opt.config)
    journal = (node.root / "edition-rollout" / native.version("periodical")
               / (opt.source + ("-apply.json" if opt.apply else "-preview.json")))
    print(json.dumps(rollout(node.frontier(), apply=opt.apply, retained_ids=retained, source=opt.source,
                             limit=opt.page_size, journal=journal), sort_keys=True))


if __name__ == "__main__":
    main()
