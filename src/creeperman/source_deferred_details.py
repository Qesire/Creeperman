"""Keep the small set of as-yet-unadmitted catalogue detail edges indexed."""
from heapq import merge
from itertools import islice

from .sqlite_runtime import initialize_schema


_INSERT = """INSERT OR IGNORE INTO source_deferred_details
    (proposal,provider,family,priority,depth,child,parent)
    SELECT p.rowid,json_extract(p.spec,'$.provider'),p.family,p.priority,p.depth,p.child,p.parent
    FROM proposals p WHERE json_extract(p.spec,'$.action')='detail'
    AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id=p.child)"""

DDL = """CREATE TABLE source_deferred_details(
    proposal INTEGER PRIMARY KEY,provider TEXT NOT NULL,family TEXT NOT NULL,
    priority INTEGER NOT NULL,depth INTEGER NOT NULL,child TEXT NOT NULL,parent TEXT NOT NULL);
CREATE INDEX source_deferred_details_rank
    ON source_deferred_details(provider,priority DESC,depth,child,parent,proposal,family);
CREATE INDEX source_deferred_details_child ON source_deferred_details(child);
CREATE TABLE source_deferred_details_checkpoint(id INTEGER PRIMARY KEY, after_rowid INTEGER NOT NULL,
    through_rowid INTEGER NOT NULL);
CREATE TRIGGER source_deferred_details_add AFTER INSERT ON proposals BEGIN
    """ + _INSERT + """ AND p.rowid=NEW.rowid;
END;
CREATE TRIGGER source_deferred_details_remove AFTER DELETE ON proposals BEGIN
    DELETE FROM source_deferred_details WHERE proposal=OLD.rowid;
END;
CREATE TRIGGER source_deferred_details_update AFTER UPDATE ON proposals BEGIN
    DELETE FROM source_deferred_details WHERE proposal=OLD.rowid;
    """ + _INSERT + """ AND p.rowid=NEW.rowid;
END;
CREATE TRIGGER source_deferred_details_admit AFTER INSERT ON tasks BEGIN
    DELETE FROM source_deferred_details WHERE child=NEW.id;
END;
CREATE TRIGGER source_deferred_details_restore AFTER DELETE ON tasks BEGIN
    """ + _INSERT + """ AND p.child=OLD.id;
END;
INSERT INTO source_deferred_details_checkpoint
    SELECT 1,0,coalesce(max(rowid),0) FROM proposals;
"""


def initialize(db):
    initialize_schema(db, "catalog-deferred-details", DDL)


def backfill(db, *, limit=1024):
    """Resume a small historical slice, yielding the writer between calls."""
    before, through = db.execute("""SELECT after_rowid,through_rowid
        FROM source_deferred_details_checkpoint WHERE id=1""").fetchone()
    if before >= through:
        return True
    edge = db.execute("""SELECT max(rowid) FROM
        (SELECT rowid FROM proposals WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?)""",
        (before, through, limit)).fetchone()[0]
    after = edge if edge is not None else through
    with db:
        # Only claim this slice if another backfill has not advanced it.
        changed = db.execute("""UPDATE source_deferred_details_checkpoint SET after_rowid=?
            WHERE id=1 AND after_rowid=?""", (after, before)).rowcount
        if not changed:
            return False
        if edge is not None:
            db.execute(_INSERT + " AND p.rowid>? AND p.rowid<=?", (before, after))
    return after == through


def ranked(db, providers, families, now, max_depth, *, limit=128):
    """Seek each provider's ordered index, then merge the bounded shortlists."""
    families = tuple(families) if families is not None else None
    family_clause = " AND family IN (" + ",".join("?" for _ in families) + ")" if families is not None else ""
    depth_clause = " AND depth<=?" if max_depth is not None else ""
    filters = (*(families or ()), *((max_depth,) if max_depth is not None else ()))
    groups = []
    for provider in dict.fromkeys(providers):
        cooldown = db.execute("SELECT until_epoch FROM cooldown WHERE provider=?", (provider,)).fetchone()
        if cooldown and cooldown[0] > now:
            continue
        groups.append(db.execute(f"""SELECT proposal,priority,depth,child,parent
            FROM source_deferred_details INDEXED BY source_deferred_details_rank
            WHERE provider=? {family_clause} {depth_clause}
            ORDER BY priority DESC,depth,child,parent,proposal LIMIT ?""", (provider, *filters, limit)).fetchall())
    return [row[0] for row in islice(merge(*groups,
        key=lambda row: (-row[1], row[2], row[3], row[4], row[0])), limit)]


def rows(db, proposals):
    for proposal in proposals:
        row = db.execute("SELECT * FROM proposals WHERE rowid=?", (proposal,)).fetchone()
        if row is not None:
            yield row
