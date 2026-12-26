"""A disposable, transactionally maintained projection over series.sqlite.

A closed edition has one winning trial. Changes to either input invalidate
that edition. Moving the review horizon can also change which failed trials
have closed, even if no new trial was added for those editions.
"""
from __future__ import annotations

from collections import Counter, defaultdict


SCHEMA = """
CREATE INDEX IF NOT EXISTS issue_last ON issues(reported);
CREATE INDEX IF NOT EXISTS trial_pick ON trials(edition,terminal DESC,reported DESC,id)
    WHERE terminal<>0;
CREATE TABLE IF NOT EXISTS series_head(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), through REAL);
CREATE TABLE IF NOT EXISTS series_dirty(edition TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS closed_editions(
    edition TEXT NOT NULL PRIMARY KEY, id TEXT NOT NULL, series TEXT NOT NULL, year INTEGER NOT NULL,
    seconds REAL NOT NULL CHECK(seconds>=0), terminal INTEGER NOT NULL CHECK(terminal IN (-1,1)),
    reported REAL NOT NULL, units INTEGER NOT NULL, urls INTEGER NOT NULL, url_units INTEGER NOT NULL,
    CHECK(0<=url_units AND url_units<=units AND (terminal=1 OR (units=0 AND urls=0))));
CREATE INDEX IF NOT EXISTS closed_order ON closed_editions(terminal,reported DESC,id);
CREATE TABLE IF NOT EXISTS series_history(
    series TEXT NOT NULL, year INTEGER NOT NULL, attempts INTEGER NOT NULL, success INTEGER NOT NULL,
    url_editions INTEGER NOT NULL, PRIMARY KEY(series,year)) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS closed_add AFTER INSERT ON closed_editions BEGIN
    INSERT INTO series_history VALUES(NEW.series,NEW.year,1,NEW.terminal=1,NEW.urls>0)
    ON CONFLICT(series,year) DO UPDATE SET attempts=attempts+1,success=success+excluded.success,
                                           url_editions=url_editions+excluded.url_editions;
END;
CREATE TRIGGER IF NOT EXISTS closed_remove AFTER DELETE ON closed_editions BEGIN
    UPDATE series_history SET attempts=attempts-1,success=success-(OLD.terminal=1),
        url_editions=url_editions-(OLD.urls>0) WHERE series=OLD.series AND year=OLD.year;
    DELETE FROM series_history WHERE series=OLD.series AND year=OLD.year AND attempts=0;
END;
"""
# Both input tables are private to the projector. Triggers keep the dirty set
# current across a restart, a skipped publication, or a rollback to a v1 producer.
for _table in ("trials", "issues"):
    for _event, _prefixes in (("insert", ("NEW",)), ("delete", ("OLD",)), ("update", ("OLD", "NEW"))):
        SCHEMA += f"CREATE TRIGGER IF NOT EXISTS dirty_{_table}_{_event} AFTER {_event} ON {_table} BEGIN\n"
        for _src in _prefixes:
            SCHEMA += f" INSERT OR IGNORE INTO series_dirty VALUES({_src}.edition);\n"
        SCHEMA += "END;\n"


# Keep the same by_document index traversal as the v1 GROUP BY task. SQLite
# sums REAL seconds in input order. Accumulating deltas in Python would drift
# when a task with many retries was reopened or when a segment was withdrawn.
# All issue lookups below are scoped to a single task. In particular, a
# backwards walk of issue_last for MAX can visit the entire history for a
# missing or old task. Reserve issue_last for the global horizon in sync().
# Use a closed, single-key range on these NOT NULL text keys. With stale
# fan-out statistics SQLite 3.45 can scan even an INDEXED BY equality.
# Two equal endpoints keep both ends of the B-tree lookup bounded.
_REPLACE = """
INSERT INTO closed_editions(edition,id,series,year,seconds,terminal,reported,units,urls,url_units)
SELECT t.edition,t.id,t.series,t.year,
       (SELECT sum(seconds) FROM trials INDEXED BY by_document WHERE task=t.task),
       t.terminal,t.reported,
       coalesce((SELECT sum(units) FROM issues INDEXED BY by_issue WHERE task BETWEEN t.task AND t.task),0),
       coalesce((SELECT sum(urls) FROM issues INDEXED BY by_issue WHERE task BETWEEN t.task AND t.task),0),
       coalesce((SELECT sum(url_units) FROM issues INDEXED BY by_issue WHERE task BETWEEN t.task AND t.task),0)
FROM series_dirty d CROSS JOIN trials t ON t.rowid=(
    SELECT c.rowid FROM trials c INDEXED BY trial_pick
    WHERE c.edition=d.edition AND c.terminal<>0 AND c.reported<=?
      AND ((c.terminal=1 AND c.reported=(SELECT max(reported) FROM issues INDEXED BY by_issue WHERE task BETWEEN c.task AND c.task))
        OR (c.terminal=-1 AND NOT EXISTS(SELECT 1 FROM issues INDEXED BY by_issue WHERE task BETWEEN c.task AND c.task)))
    ORDER BY c.terminal DESC,c.reported DESC,c.id LIMIT 1)
"""


def sync(db):
    """Run inside the series cache write transaction with all source snapshots released."""
    through = db.execute("SELECT max(reported) FROM issues").fetchone()[0]
    head = db.execute("SELECT through FROM series_head WHERE singleton=1").fetchone()
    if not head or through is None or head[0] is None:
        # First publication after upgrade, or a horizon reset. Materialize
        # only terminal candidates. An empty issues table has no winners.
        if not head or head[0] != through:
            db.execute("DELETE FROM closed_editions")
            db.execute("DELETE FROM series_dirty")
            if through is not None:
                db.execute("""INSERT INTO series_dirty SELECT DISTINCT edition FROM trials
                              INDEXED BY trial_pick WHERE terminal<>0""")
    elif head[0] != through:
        low, high = sorted((head[0], through))
        db.execute("""INSERT OR IGNORE INTO series_dirty
                      SELECT edition FROM trials INDEXED BY by_final
                      WHERE terminal=-1 AND reported>? AND reported<=?""", (low, high))
    if db.execute("SELECT 1 FROM series_dirty LIMIT 1").fetchone():
        if through is not None:
            db.execute("DELETE FROM closed_editions WHERE edition IN (SELECT edition FROM series_dirty)")
            db.execute(_REPLACE, (through,))
        db.execute("DELETE FROM series_dirty")
    if not head or head[0] != through:
        db.execute("INSERT OR REPLACE INTO series_head VALUES(1,?)", (through,))
    return through


def ranked(db, interval):
    """Yield the original cumulative gates and just the latest closed scoring interval."""
    totals, counts, history = defaultdict(Counter), defaultdict(Counter), defaultdict(Counter)
    successes = 0
    for name, year, n, ok, urls in db.execute(
            "SELECT series,year,attempts,success,url_editions FROM series_history"):
        totals[name]["attempts"] += n
        totals[name]["success"] += ok
        totals[name]["url_editions"] += urls
        history[name][year] += ok
        successes += ok
    closed = None
    for name, n, units, url_units, first in db.execute("""
            SELECT series,count(*),sum(min(units,200000)),sum(min(url_units,50000)),min(reported)
            FROM (SELECT series,units,url_units,reported FROM closed_editions
                  WHERE terminal=1 ORDER BY reported DESC,id LIMIT ?)
            GROUP BY series""", (interval,)):
        counts[name].update(attempts=n, success=n, capped_units=units, capped_url_units=url_units)
        closed = first if closed is None else min(first, closed)
    if closed:
        for name, n in db.execute("""SELECT series,count(*) FROM closed_editions
                                     WHERE terminal=-1 AND reported>=? GROUP BY series""", (closed,)):
            counts[name]["attempts"] += n
    return totals, counts, history, successes, closed if closed is not None else 0


def recent_rows(db, now, recent):
    """Match the v1 heap order, including every tie at each terminal's cutoff."""
    for sign in (1, -1):
        cursor = db.execute("""SELECT reported,edition,series,terminal,urls,url_units,seconds
                   FROM closed_editions WHERE terminal=? AND reported<=? AND reported>=?
                   ORDER BY reported DESC,id""", (sign, now, now-86400))
        seen, edge = 0, None
        for row in cursor:
            when = row[0]
            if seen >= recent and when < edge:
                break
            if 0 <= now-when < 86400:
                seen += 1
                edge = when
                yield tuple(row)
