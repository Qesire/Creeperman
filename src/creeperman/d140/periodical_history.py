"""D112 query context and exact historical item dispositions, never a second work queue."""
from __future__ import annotations

import gzip
import sqlite3
from contextlib import closing
from pathlib import Path

from ..core import sha
from .common import (
    MIB,
    bind,
    checked,
    decode,
    digest,
    fingerprint,
    integer,
    require,
    seconds,
)

# The two read-only projections are the chooser's native SQL interface.
# There is no D64 route, worker reservation, lease, network grant or pulse.
SCHEMA = """
CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS searches(
    id INTEGER PRIMARY KEY, at INTEGER, topic TEXT, url TEXT, sha TEXT, found INTEGER,
    received INTEGER, added INTEGER, state TEXT, elapsed REAL, receipt BLOB, decision TEXT,
    cost BLOB, diagnostics BLOB, total INTEGER, sent INTEGER DEFAULT 0, emitting INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS by_search_state ON searches(state,id);
CREATE INDEX IF NOT EXISTS unissued ON searches(id) WHERE total>sent;
CREATE TABLE IF NOT EXISTS decisions(digest TEXT PRIMARY KEY, features BLOB) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS measured_cohorts(digest TEXT PRIMARY KEY, samples BLOB) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS catalogue(
    seq INTEGER PRIMARY KEY, id TEXT UNIQUE COLLATE NOCASE NOT NULL, series TEXT,
    query_sha256 TEXT, doc_index INTEGER, year INTEGER, date TEXT, alias BLOB,
    origin TEXT, origin_seq INTEGER, search INTEGER REFERENCES searches,
    projection TEXT GENERATED ALWAYS AS (
        CASE WHEN origin='win64' THEN 'win64'
             WHEN origin='shelf64' AND search IS NULL THEN 'shelf64'
             ELSE 'editions' END) VIRTUAL,
    UNIQUE(origin,origin_seq), UNIQUE(query_sha256,doc_index));
CREATE INDEX IF NOT EXISTS by_search ON catalogue(search,seq);
CREATE INDEX IF NOT EXISTS by_alias ON catalogue(alias);
-- Keep tail71 and the series/year counts off the full catalogue sort path.
CREATE INDEX IF NOT EXISTS by_projection ON catalogue(projection,seq);
CREATE INDEX IF NOT EXISTS assigned_series ON catalogue(projection,series,year);
CREATE VIEW IF NOT EXISTS editions AS SELECT * FROM catalogue WHERE projection='editions';
CREATE VIEW IF NOT EXISTS win64 AS SELECT * FROM catalogue WHERE projection='win64';
CREATE TABLE IF NOT EXISTS reserved(tag BLOB PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS legacy_items(
    id TEXT COLLATE NOCASE PRIMARY KEY, disposition TEXT, outcome TEXT) WITHOUT ROWID;
"""


def _snapshots(history, kind):
    if history is None:
        return {}
    path = Path(history)
    if not path.is_dir():
        # An explicitly supplied frozen D112 queue, never an active WAL file.
        require(path.is_file() and not path.is_symlink(), "expected D112 snapshot")
        return {"d112": (path, sha(path))}
    report = decode((path / "inventory.json").read_bytes())
    require(report["schema"] == "d140.inventory.v1" and report["data_kind"] == kind
            and "d112" in report["files"], "invalid D112 inventory")
    snapshots = {}
    for name in ("d112", "registry"):
        require(name not in report["missing"], "missing periodical history")
        if name in report["files"]:
            info = report["files"][name]
            require(isinstance(info, dict) and info["name"] == name + ".sqlite", "unexpected inventory path")
            file = checked(path / info["name"], integer(info["bytes"]), digest(info["sha256"]))
            snapshots[name] = file, info["sha256"]
    return snapshots


def _copy_queue(db, old, program):
    for row in old.execute("""SELECT id,at,topic,url,sha,found,received,added,state,elapsed
            FROM searches ORDER BY id"""):
        integer(row[0], 1)
        integer(row[1])
        program.parse(row[3])
        if row[9] is not None:
            seconds(row[9])
        if row[8] == "ok":
            digest(row[4])
            integer(row[5])
            integer(row[6], 0, 2500)
            integer(row[7], 0, row[6])
        db.execute("""INSERT INTO searches(id,at,topic,url,sha,found,received,added,state,elapsed)
                      VALUES(?,?,?,?,?,?,?,?,?,?)""", row)
    for table in ("editions", "win64", "shelf64"):
        query = f"SELECT seq,id,series,query_sha256,doc_index,year,date,alias FROM {table} ORDER BY seq"
        for row in old.execute(query):
            seq, item, series, checksum, index, year, stamp, alias = row
            integer(seq, 1)
            digest(checksum)
            integer(index, 0, 2499)
            require(program.publication_year(stamp) == integer(year, 1996, 2001)
                    and item and series and (alias is None or len(alias) == 16),
                    "invalid historical edition")
            db.execute("""INSERT INTO catalogue(origin_seq,id,series,query_sha256,doc_index,year,date,alias,origin)
                          VALUES(?,?,?,?,?,?,?,?,?)""", (*row, table))
    for name, value in old.execute("""SELECT k,v FROM settings
            WHERE k IN ('recent','ranking69','diagnostics69')"""):
        db.execute("INSERT INTO settings VALUES(?,?)", (name, value))


def _copy_registry(db, old):
    # Transfer no sightings, outstanding reviews, OCR text or synthetic awards.
    db.executemany("INSERT INTO legacy_items VALUES(?,'allocated',NULL)", old.execute("SELECT id FROM jobs"))
    db.executemany("""INSERT INTO legacy_items VALUES(?,'returned',?) ON CONFLICT(id)
                      DO UPDATE SET disposition='returned',outcome=excluded.outcome""",
                   old.execute("SELECT id,outcome FROM done"))


def initialize(db, *, kind, seed, reserved, history, program, options):
    inputs = _snapshots(history, kind)
    digest(seed["hash"])
    require(not reserved.is_symlink() and reserved.is_file() and sha(reserved) == seed["hash"],
            "reservation hash mismatch")
    ready = db.execute("SELECT 1 FROM settings WHERE k='imported'").fetchone()
    bind(db, "d140.d112.v1", [kind, fingerprint(seed), fingerprint(options),
                             {name: key for name, (_, key) in inputs.items()}])
    if ready:
        return
    with gzip.open(reserved, "rb") as stream:
        total = 0
        while part := stream.read(65536):
            total += len(part)
            require(len(part) % 16 == 0 and total <= 64*MIB, "invalid reservation size")
            db.executemany("INSERT OR IGNORE INTO reserved VALUES(?)",
                           ((part[i:i + 16],) for i in range(0, len(part), 16)))
    require(sha(reserved) == seed["hash"], "changed reservation list")
    for name, (path, checksum) in inputs.items():
        require(not any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-journal")),
                "use a consistent offline snapshot")
        uri = path.resolve().as_uri() + "?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as old:
            old.execute("PRAGMA trusted_schema=OFF")
            if name == "d112":
                _copy_queue(db, old, program)
            else:
                _copy_registry(db, old)
        require(sha(path) == checksum, "changed D112 snapshot")
    db.execute("INSERT INTO settings VALUES('imported','true')")
