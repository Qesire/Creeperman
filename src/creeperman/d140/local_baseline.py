"""Optional read-only B screening and transactional controller counters. No settlement authority."""

from __future__ import annotations

from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from ..core import YEARS, host, timestamp_year, url_host
from . import potential, probe
from .common import database, decode, digest, fingerprint, identifier, integer, require, wire

DDL = """
CREATE TABLE IF NOT EXISTS baseline_reports(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts,authority TEXT NOT NULL,provider TEXT NOT NULL,
 family TEXT NOT NULL,contract TEXT NOT NULL,format TEXT NOT NULL,record_count INTEGER NOT NULL,
 dated_count INTEGER NOT NULL,novel_vs_b_count INTEGER NOT NULL,y_null_count INTEGER NOT NULL,
 other_count INTEGER NOT NULL,lookup_ns INTEGER NOT NULL,eligible INTEGER NOT NULL,reported REAL NOT NULL);
CREATE INDEX IF NOT EXISTS baseline_window ON baseline_reports(authority,reported);
CREATE TABLE IF NOT EXISTS baseline_faults(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts, fault TEXT NOT NULL, reported REAL NOT NULL);
CREATE TABLE IF NOT EXISTS baseline_canary_pauses(
 id TEXT PRIMARY KEY,scope BLOB NOT NULL,authority TEXT NOT NULL,attempt_id TEXT NOT NULL,
 reason TEXT NOT NULL,paused REAL NOT NULL,cleared REAL);
"""
SCOPE = ("provider", "origin_family", "contract", "format")
METRICS = ("record_count", "dated_count", "novel_vs_b_count", "y_null_count", "other_count", "lookup_ns")


def configuration(opts):
    if opts is None:
        return None
    require(isinstance(opts, dict) and set(opts) <= {"authority", "nodes", "canaries"}, "unknown baseline option")
    names = opts["nodes"]
    require(isinstance(names, list) and names and len(names) == len(set(names)), "invalid local B nodes")
    canaries = {}
    for trial in opts.get("canaries", []):
        require(set(trial) == {"id", *SCOPE} and trial["format"] in ("cdx", "cdxj")
                and trial["contract"] != "member-range-v1", "only explicitly dated capture trials may pause")
        scope = tuple(trial[k] for k in SCOPE)
        require(all(isinstance(x, str) and x for x in scope) and scope not in canaries
                and trial["id"] not in canaries.values(), "ambiguous B canary")
        canaries[scope] = identifier(trial["id"])
    return dict(authority=digest(opts["authority"]), nodes={identifier(n) for n in names}, canaries=canaries)


def candidate(row):
    """Classify physical parser rows, never interpreting a carrier date as a capture date."""
    if row.get("record_type", row.get("type")) != "observation":
        return "other_count"
    record = row["record"] if "record_type" in row else row
    year = record.get("observed_year")
    if record.get("kind") != "capture_index_hint" or record.get("year_evidence_for_target") is False:
        return "y_null_count"
    try:
        name = host(record["hostname"], candidate=False)
        if (type(year) is not int or timestamp_year(record["capture_timestamp"]) != year
                or name != record["hostname"] or url_host(record["original_url"]) != name):
            return "y_null_count"
    except (ValueError, TypeError, KeyError, AttributeError):
        return "y_null_count"
    return (year, name) if year in YEARS else "other_count"


class RollingScreen:
    """Attach the B funnel to the ordered frame list while the encoder owns each row.

    A split or interrupted attempt commits only the prefix for which an
    immutable manifest exists. The network never runs with the index locked.
    """
    def __init__(self, index, kind):
        self.index = index
        require(index.kind == kind, "different B data kind")
        self.counts = dict.fromkeys(METRICS, 0)
        self.pending = Counter()
        self.frames = []
        with index.lock:
            index.index.verify_sources()

    def _flush(self):
        import time

        started = time.perf_counter_ns()
        with self.index.lock:
            for (year, name), n in sorted(self.pending.items()):
                if not self.index.index.contains(year, name):
                    self.counts["novel_vs_b_count"] += n
        self.counts["lookup_ns"] += time.perf_counter_ns() - started
        self.pending.clear()

    def add(self, key):
        self.counts["record_count"] += 1
        if isinstance(key, str):
            self.counts[key] += 1
        else:
            self.pending[key] += 1
            self.counts["dated_count"] += 1
            if len(self.pending) == 4096:
                self._flush()

    def staged(self, manifest, keys):
        """Transfer only the accepted prefix, never count an encode retry."""
        n = manifest["record_count"]
        require(n <= len(keys), "missing B projection")
        for key in keys[:n]:
            self.add(key)
        del keys[:n]
        self.frames.append(manifest)

    def finish(self, manifests):
        if self.pending:
            self._flush()
        with self.index.lock:
            self.index.index.verify_sources()
        require(self.counts["record_count"] == sum(m["record_count"] for m in manifests), "incomplete B input")
        return dict(authority=self.index.authority, manifests=fingerprint(manifests), **self.counts)


def summarize(index, kind, manifests, rows):
    screen = RollingScreen(index, kind)
    for row in rows:
        screen.add(candidate(row))
    return screen.finish(manifests)


class EncoderScreen:
    """Failure of optional local lookup must never interrupt acquisition or lose a packet."""
    def __init__(self, baseline, kind):
        self.screen = None
        self.keys = []
        self.error = None
        try:
            self.screen = RollingScreen(baseline.frozen, kind)
        except Exception as exc:
            self.error = exc

    def row(self, value):
        if self.error is None:
            try:
                self.keys.append(candidate(value))
            except Exception as exc:
                self.error = exc

    def staged(self, m):
        if self.error is None:
            try:
                self.screen.staged(m, self.keys)
            except Exception as exc:
                self.error = exc

    def finish(self, manifests):
        if self.error is not None:
            raise self.error
        require(self.screen.frames == manifests, "different staged manifest sequence")
        return self.screen.finish(manifests)


class Local:
    def __init__(self, directory, kind, *, authority=None):
        self.context = ExitStack()
        try:
            self.frozen = self.context.enter_context(probe.open_baseline(Path(directory) / "baseline.json"))
            require(self.frozen.kind == kind and (authority is None or self.frozen.authority == digest(authority)),
                    "wrong local B identity")
        except BaseException:
            self.close()
            raise

    def close(self):
        self.context.close()

    def screen(self, box, limits, manifests):
        from . import evidence

        def rows():
            for m in manifests:
                with box.file(m["batch_id"]).open("rb") as stream:
                    task = next(evidence._lines(stream, m, limits))["task"]
                yield from evidence.records(box.file(m["batch_id"]), task, m, limits)

        return summarize(self.frozen, box.kind, manifests, rows())


def validate(frontier, task, node, body):
    """Check before publishing a direct deposit as well as on legacy reports."""
    if "baseline_error" in body:
        require("baseline" not in body and frontier.baseline and node in frontier.baseline["nodes"]
                and body["batches"], "invalid B fault report")
        identifier(body["baseline_error"])
        return
    if "baseline" not in body:
        return
    cfg, sample, manifests = frontier.baseline, body["baseline"], body["batches"]
    require(cfg and node in cfg["nodes"] and manifests and type(sample) is dict
            and set(sample) == {"authority", "manifests", *METRICS}
            and sample["authority"] == cfg["authority"] and sample["manifests"] == fingerprint(manifests),
            "unbound B report")
    n, dated, novel, missing, other, elapsed = [integer(sample[k], 0, 2**63-1) for k in METRICS]
    require(n == sum(m["record_count"] for m in manifests) == dated + missing + other
            and novel <= dated and (not dated or task["format"] in ("cdx", "cdxj")),
            "invalid B totals")


def accept(frontier, db, task, node, body, late, now):
    """Executed once within the transaction after validate_report."""
    if "baseline_error" in body:
        db.execute("INSERT INTO baseline_faults VALUES(?,?,?)",
                   (body["attempt_id"], identifier(body["baseline_error"]), now))
    if "baseline" not in body:
        return
    cfg, sample = frontier.baseline, body["baseline"]
    n, dated, novel, missing, other, elapsed = (sample[k] for k in METRICS)
    eligible = not late and body["outcome"] == "complete" and not task.get("recovery_of")
    scope = tuple(task[k] for k in SCOPE)
    db.execute("INSERT INTO baseline_reports VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
               (body["attempt_id"], cfg["authority"], *scope, n, dated, novel, missing, other, elapsed,
                int(eligible), now))
    trial = cfg["canaries"].get(scope)
    # No decision on a partial continuation, a recovery, an empty file or a parse-only failure.
    if not trial or not eligible or novel or not (dated or missing) or body["coverage"]["start"] != task["scope"]["start"]:
        return
    db.execute("INSERT OR IGNORE INTO baseline_canary_pauses VALUES(?,?,?,?,?,?,NULL)",
               (trial, wire(dict(zip(SCOPE, scope))), cfg["authority"], body["attempt_id"],
                "all_dated_in_b" if dated else "missing_capture_years", now))
    hold(db)


def hold(db):
    """Only READY siblings of an explicitly configured, already triggered trial may be parked."""
    for row in db.execute("SELECT id,scope FROM baseline_canary_pauses WHERE cleared IS NULL"):
        scope = decode(row["scope"])
        db.execute("""UPDATE tasks SET state='BLOCKED',reason=? WHERE state='READY' AND recovery_of IS NULL
            AND provider=? AND json_extract(description,'$.origin_family')=?
            AND json_extract(description,'$.contract')=? AND json_extract(description,'$.format')=?""",
            ("baseline_canary:" + row["id"], *(scope[k] for k in SCOPE)))


def clear(frontier, key, attempt):
    """Compare the triggering attempt. Re-arming requires a different explicit trial id."""
    key, attempt = identifier(key), identifier(attempt)
    with database(frontier.path, write=True) as db:
        now = frontier.clock()
        changed = db.execute("UPDATE baseline_canary_pauses SET cleared=? WHERE id=? AND attempt_id=? AND cleared IS NULL",
                             (now, key, attempt)).rowcount
        require(changed == 1, "stale trial or wrong trigger")
        release = """UPDATE tasks SET state='READY',reason=NULL,ready_at=max(?,not_before)
            WHERE state='BLOCKED' AND reason=?"""
        params = (now, "baseline_canary:" + key)
        if frontier.publisher and potential.enabled(db) != "off":
            # SQLite buffers RETURNING rows. Return only the changed integer
            # keys, then restore their slots without rescanning the backlog.
            n = 0
            for (rid,) in db.execute(release + " RETURNING rowid", params):
                raw = db.execute("SELECT description FROM tasks WHERE rowid=?", (rid,)).fetchone()[0]
                potential.register(db, decode(raw))
                n += 1
        else:
            n = db.execute(release, params).rowcount
    return dict(trial=key, released=n)


def report(db, authority, start=0):
    sql = """SELECT r.provider,r.family,r.contract,r.format,a.node_id,count(*) samples,
        sum(r.record_count) record_count,sum(r.dated_count) dated_count,sum(r.novel_vs_b_count) novel_vs_b_count,
        sum(r.y_null_count) y_null_count,sum(r.other_count) other_count,sum(r.lookup_ns) lookup_ns
        FROM baseline_reports r JOIN attempts a USING(attempt_id)
        WHERE r.authority=? AND r.reported>=? AND r.eligible=1 GROUP BY 1,2,3,4,5 ORDER BY 1,2,3,4,5"""
    groups = [dict(row) for row in db.execute(sql, (digest(authority), start))]
    for row in groups:
        row["novel_rate"] = row["novel_vs_b_count"] / row["dated_count"] if row["dated_count"] else None
    pauses = [dict(r) for r in db.execute(
        "SELECT id,attempt_id,reason,paused FROM baseline_canary_pauses WHERE cleared IS NULL ORDER BY id")]
    faults = [dict(r) for r in db.execute(
        "SELECT a.node_id,b.fault,count(*) samples FROM baseline_faults b JOIN attempts a USING(attempt_id) "
        "WHERE b.reported>=? GROUP BY 1,2 ORDER BY 1,2", (start,))]
    return dict(groups=groups, pauses=pauses, faults=faults, authority=authority, diagnostic_only=True)
