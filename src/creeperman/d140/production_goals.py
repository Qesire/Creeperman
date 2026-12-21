"""Read-only per-worker targets and the independent grant-time window.

The publisher records claim_samples on first execution, before any report.
These samples include empty claims and exclude renewals and discoveries.
Older installations may have no samples. Only attempts defines a grant.
For large live stores the operator can add, outside the portal process:

    CREATE INDEX IF NOT EXISTS d140_attempts_issued ON attempts(issued)

No dashboard setting here controls admission, budgets or scheduling.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import json


DEFAULTS = {
    "cp-spot-e1b": 10_000, "cp-spot-w1b": 10_000, "cp-spot-w4a": 10_000,
    "win-heavy": 20_000,
}


def targets(nodes, configured=None):
    """Only publish positive integral targets for known public node names.

    controller.worker_hourly_targets overrides individual node defaults.
    Null explicitly disables a goal. Never expose unmatched configuration.
    """
    settings = configured if isinstance(configured, dict) else {}
    result = {}
    for node in nodes:
        name = node["node_id"]
        value = settings.get(name, DEFAULTS.get(name))
        if type(value) is int and value > 0:
            result[name] = value
    return result


def _issued_index(db):
    for _, name, _, _, partial in db.execute("PRAGMA index_list('attempts')"):
        if not partial:
            first = db.execute("SELECT name FROM pragma_index_info(?) WHERE seqno=0", (name,)).fetchone()
            if first and first[0] == "issued":
                return '"' + name.replace('"', '""') + '"'
    return None


def _tail(db, edge, end):
    # Legacy publisher. The single writer appends in claim order. A recent
    # sample count makes the backwards walk cross interleaved older entries
    # even if clocks slipped. It is never itself used as an issued count.
    expected = 0
    if db.execute("""SELECT 1 FROM sqlite_master WHERE type='index'
                     AND tbl_name='claim_samples' AND name='sample_time'""").fetchone():
        expected = db.execute("""SELECT coalesce(sum(granted),0) FROM claim_samples
                                INDEXED BY sample_time WHERE at>=?""", (edge,)).fetchone()[0]
    for key, when in db.execute("""SELECT rowid,issued FROM attempts NOT INDEXED
                                    WHERE rowid<=? ORDER BY rowid DESC""", (end,)):
        if when is not None and when >= edge:
            yield key
            expected -= 1
        elif expected <= 0:
            break


class Issued:
    """Cache immutable grant facts only, independently of later outcomes."""
    def __init__(self):
        self.tip = self.at = self.index = None
        self.groups = {}

    def collect(self, db, now):
        edge = now - 3600
        index = _issued_index(db)
        tip = db.execute("SELECT rowid,attempt_id FROM attempts ORDER BY rowid DESC LIMIT 1").fetchone()
        if not tip:
            self.__init__()
            return {}
        if (self.tip and self.at <= now and self.index == index and db.execute(
                "SELECT 1 FROM attempts WHERE rowid=? AND attempt_id=?", self.tip).fetchone()):
            # New attempts can have tied or earlier timestamps than the
            # previous poll. Rowids, not the last timestamp, are the cursor.
            groups = {key: row for key, row in self.groups.items() if row[0] >= edge}
            keys = [i for i, in db.execute("""SELECT rowid FROM attempts NOT INDEXED
                      WHERE rowid>? AND rowid<=? AND issued>=?""", (self.tip[0], tip[0], edge))]
        else:
            groups = {}
            if index is not None:
                keys = [i for i, in db.execute(
                    f"SELECT rowid FROM attempts INDEXED BY {index} WHERE issued>=?", (edge,))]
            else:
                keys = list(_tail(db, edge, tip[0]))
                keys.reverse()
        # The covering by_task index knows the full history, including
        # a previous attempt on another worker, before this hour. One
        # lookup per new grant, never per refresh. Keep future grants in
        # the cache but do not display them until their issue time.
        for start in range(0, len(keys), 400):
            for key, when, node, first in db.execute("""
                SELECT a.rowid,a.issued,a.node_id,
                    a.rowid=(SELECT b.rowid FROM attempts b INDEXED BY by_task
                             WHERE b.task_id=a.task_id ORDER BY b.issued,b.rowid LIMIT 1)
                FROM attempts a NOT INDEXED WHERE a.rowid IN (SELECT value FROM json_each(?))
                """, (json.dumps(keys[start:start+400]),)):
                groups[key] = when, node, first
        self.tip, self.at, self.index, self.groups = tuple(tip), now, index, groups
        result = defaultdict(Counter)
        for when, node, first in groups.values():
            if edge <= when <= now:
                item = result[node]
                item["issued"] += 1
                item["first"] += first
                item["reissued"] += 1 - first
                item["issued_5m"] += int(when >= now-300)
        return dict(result)
