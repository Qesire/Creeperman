"""Incremental exploration counts with the same current-node JOIN semantics.

The choice ledger remains the audit record. These small aggregates replace a
full history scan on every exploration turn; they do not limit eligible nodes.
Node counts let a changed family/year/operator move its whole history in O(1).
"""
from __future__ import annotations


MARKER = "choice-counts-v1"
TABLES = (
    """CREATE TABLE IF NOT EXISTS discovery_choice_total(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),choices INTEGER NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS discovery_choice_nodes(
        node_id TEXT PRIMARY KEY,choices INTEGER NOT NULL) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS discovery_choice_arms(
        family TEXT NOT NULL,year_is_null INTEGER NOT NULL,year INTEGER NOT NULL,
        operator TEXT NOT NULL,choices INTEGER NOT NULL,
        PRIMARY KEY(family,year_is_null,year,operator)) WITHOUT ROWID""",
)


def _add_choice(node):
    return f"""
        INSERT INTO discovery_choice_nodes VALUES({node},1)
            ON CONFLICT(node_id) DO UPDATE SET choices=choices+1;
        INSERT INTO discovery_choice_arms
            SELECT family,year IS NULL,coalesce(year,0),operator,1 FROM discovery_nodes WHERE id={node}
            ON CONFLICT(family,year_is_null,year,operator) DO UPDATE SET choices=choices+1;
    """


def _remove_choice(node):
    where = f"""(family,year_is_null,year,operator) IN
        (SELECT family,year IS NULL,coalesce(year,0),operator FROM discovery_nodes WHERE id={node})"""
    return f"""
        UPDATE discovery_choice_nodes SET choices=choices-1 WHERE node_id={node};
        DELETE FROM discovery_choice_nodes WHERE node_id={node} AND choices=0;
        UPDATE discovery_choice_arms SET choices=choices-1 WHERE {where};
        DELETE FROM discovery_choice_arms WHERE {where} AND choices=0;
    """


def _add_node(row):
    return f"""
        INSERT INTO discovery_choice_arms
            SELECT {row}.family,{row}.year IS NULL,coalesce({row}.year,0),{row}.operator,choices
            FROM discovery_choice_nodes WHERE node_id={row}.id AND choices>0
            ON CONFLICT(family,year_is_null,year,operator) DO UPDATE SET choices=choices+excluded.choices;
    """


def _remove_node(row):
    where = f"family={row}.family AND year_is_null=({row}.year IS NULL) AND year=coalesce({row}.year,0) AND operator={row}.operator"
    return f"""
        UPDATE discovery_choice_arms SET choices=choices-coalesce(
            (SELECT choices FROM discovery_choice_nodes WHERE node_id={row}.id),0) WHERE {where};
        DELETE FROM discovery_choice_arms WHERE {where} AND choices=0;
    """


TRIGGERS = (
    """CREATE TRIGGER IF NOT EXISTS discovery_choice_count_insert AFTER INSERT ON discovery_choices BEGIN
        UPDATE discovery_choice_total SET choices=choices+1 WHERE singleton=1;
    """ + _add_choice("NEW.node_id") + "END",
    """CREATE TRIGGER IF NOT EXISTS discovery_choice_count_delete AFTER DELETE ON discovery_choices BEGIN
        UPDATE discovery_choice_total SET choices=choices-1 WHERE singleton=1;
    """ + _remove_choice("OLD.node_id") + "END",
    """CREATE TRIGGER IF NOT EXISTS discovery_choice_count_rebind AFTER UPDATE OF node_id ON discovery_choices
        WHEN OLD.node_id IS NOT NEW.node_id BEGIN
    """ + _remove_choice("OLD.node_id") + _add_choice("NEW.node_id") + "END",
    """CREATE TRIGGER IF NOT EXISTS discovery_choice_node_insert AFTER INSERT ON discovery_nodes BEGIN
    """ + _add_node("NEW") + "END",
    """CREATE TRIGGER IF NOT EXISTS discovery_choice_node_delete AFTER DELETE ON discovery_nodes BEGIN
    """ + _remove_node("OLD") + "END",
    """CREATE TRIGGER IF NOT EXISTS discovery_choice_node_rebind
        AFTER UPDATE OF id,family,year,operator ON discovery_nodes
        WHEN OLD.id IS NOT NEW.id OR OLD.family IS NOT NEW.family
          OR OLD.year IS NOT NEW.year OR OLD.operator IS NOT NEW.operator BEGIN
    """ + _remove_node("OLD") + _add_node("NEW") + "END",
)


def initialize(db):
    """One atomic old-ledger backfill, serialized with actual choice writes.

    Frontier already holds its schema file lock while constructing LivePolicy.
    Use SQLite's writer transaction here rather than taking that lock twice.
    A second initializer rechecks the marker after acquiring the writer.
    """
    if db.execute("SELECT 1 FROM discovery_policy_meta WHERE key=?", (MARKER,)).fetchone():
        return
    if db.in_transaction:
        raise ValueError("initialize choice counts before beginning a transaction")
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM discovery_policy_meta WHERE key=?", (MARKER,)).fetchone():
            return
        for statement in (*TABLES, *TRIGGERS):
            db.execute(statement)
        # No choices/nodes are changed by migration. Install triggers and
        # backfill under one writer transaction so older writers cannot slip
        # a choice between the snapshot and the new incremental maintenance.
        db.execute("DELETE FROM discovery_choice_nodes")
        db.execute("DELETE FROM discovery_choice_arms")
        db.execute("""INSERT INTO discovery_choice_nodes
            SELECT node_id,count(*) FROM discovery_choices GROUP BY node_id""")
        db.execute("""INSERT OR REPLACE INTO discovery_choice_total
            SELECT 1,coalesce(sum(choices),0) FROM discovery_choice_nodes""")
        db.execute("""INSERT INTO discovery_choice_arms
            SELECT n.family,n.year IS NULL,coalesce(n.year,0),n.operator,sum(c.choices)
            FROM discovery_choice_nodes c JOIN discovery_nodes n ON n.id=c.node_id
            GROUP BY n.family,n.year IS NULL,coalesce(n.year,0),n.operator""")
        db.execute("INSERT INTO discovery_policy_meta VALUES(?,?)", (MARKER, "1"))


def total(db):
    return db.execute("SELECT choices FROM discovery_choice_total WHERE singleton=1").fetchone()[0]


def for_nodes(db, nodes):
    """Read only the unique arms in this full eligible-node population."""
    groups = sorted({(node["family"], int(node["year"] is None), node["year"] if node["year"] is not None else 0,
                      node["operator"]) for node in nodes})
    counts = {}
    # This chunks SQL bind parameters, never candidates or the search space.
    for start in range(0, len(groups), 200):
        chunk = groups[start:start + 200]
        query = "WITH requested(family,year_is_null,year,operator) AS (VALUES " + ",".join("(?,?,?,?)" for _ in chunk) + """
            ) SELECT a.* FROM requested r JOIN discovery_choice_arms a
            ON a.family=r.family AND a.year_is_null=r.year_is_null AND a.year=r.year AND a.operator=r.operator"""
        for row in db.execute(query, [value for group in chunk for value in group]):
            counts[row["family"], None if row["year_is_null"] else row["year"], row["operator"]] = row["choices"]
    return counts
