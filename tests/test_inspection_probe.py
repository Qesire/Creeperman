import csv
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "creeperman_inspection_probe.py"
spec = importlib.util.spec_from_file_location("inspection_probe", SCRIPT)
probe_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe_module)


def initialize(db):
    db.executescript("""
        CREATE TABLE source_jobs(id TEXT PRIMARY KEY,state TEXT,worker TEXT,token TEXT,lease_until REAL);
        CREATE TABLE source_inspections(job TEXT PRIMARY KEY,state TEXT,custodian TEXT,updated REAL,
            bytes_read INTEGER,requests INTEGER,uncertain_bytes INTEGER);
        CREATE TABLE source_leases(token TEXT PRIMARY KEY,job TEXT,worker TEXT,started REAL,
            until_epoch REAL,ended REAL,status TEXT);
        CREATE TABLE source_inspection_ranges(job TEXT,request_id TEXT,url TEXT,reconciled INTEGER);
        CREATE INDEX pending_ranges ON source_inspection_ranges(job,reconciled);
        CREATE TABLE source_queue_settings(key TEXT PRIMARY KEY,value TEXT);
    """)


def add_job(db, job, worker, until, *, inspection_state="inspect"):
    token = "SECRET_TOKEN_" + job
    db.execute("INSERT INTO source_jobs VALUES(?,?,?,?,?)", (job, "leased", worker, token, until))
    db.execute("INSERT INTO source_inspections VALUES(?,?,?,?,?,?,?)", (job, inspection_state, worker, 990, 1234, 3, 200))
    db.execute("INSERT INTO source_leases VALUES(?,?,?,?,?,?,?)", (token, job, worker, 900, until, None, "leased"))


class InspectionProbeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "queue.sqlite3"

    def test_all_global_holders_expiry_cohort_and_redaction(self):
        with sqlite3.connect(self.path) as db:
            initialize(db)
            add_job(db, "historical", "aws1", 1100)
            add_job(db, "outside_cohort", "gcp", 1200)
            add_job(db, "expired", "sy2", 999)
            add_job(db, "consuming", "aws1", 1300, inspection_state="consume")
            db.execute("INSERT INTO source_queue_settings VALUES('inspection_policy',?)", (json.dumps({"max_concurrency": 8}),))
            db.execute("INSERT INTO source_inspection_ranges VALUES(?,?,?,?)", ("outside_cohort", "PRIVATE_REQUEST", "https://PRIVATE.example/body", 0))
        cohort = self.root / "cohort.csv"
        with cohort.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["job_id"])
            writer.writerow(["historical"])
        result = probe_module.probe(self.path, cohort=cohort, now=1000)
        self.assertEqual(result["global_slot_holder_count"], 2)
        self.assertEqual(result["cohort_slot_holder_count"], 1)
        self.assertEqual(result["free_slots_from_persisted_limit"], 6)
        self.assertEqual(result["lease_consistency_warning_count"], 0)
        rows = {row["job"]: row for row in result["holders"]}
        self.assertFalse(rows["outside_cohort"]["in_cohort"])
        self.assertEqual(rows["outside_cohort"]["unreconciled_ranges"], 1)
        self.assertEqual(rows["historical"]["lease_remaining_seconds"], 100)
        serialized = json.dumps(result)
        self.assertNotIn("SECRET_TOKEN", serialized)
        self.assertNotIn("PRIVATE", serialized)

    def test_missing_policy_is_unknown_not_default_eight(self):
        with sqlite3.connect(self.path) as db:
            initialize(db)
            add_job(db, "job1", "aws1", 1100)
        result = probe_module.probe(self.path, now=1000)
        self.assertEqual(result["policy"]["status"], "missing_persisted_policy")
        self.assertIsNone(result["policy"]["max_concurrency"])
        self.assertIsNone(result["free_slots_from_persisted_limit"])
        self.assertIsNone(result["cohort_slot_holder_count"])

    def test_unknown_schema_never_initialized(self):
        with sqlite3.connect(self.path) as db:
            db.execute("CREATE TABLE unrelated(id INTEGER)")
        before = self.path.read_bytes()
        with self.assertRaises(probe_module.ProbeError) as raised:
            probe_module.probe(self.path, now=1000)
        self.assertEqual(raised.exception.code, "unsupported_schema")
        self.assertEqual(self.path.read_bytes(), before)
        with sqlite3.connect(self.path) as db:
            tables = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")]
        self.assertEqual(tables, ["unrelated"])

    def test_live_wal_is_read_without_database_or_wal_change(self):
        db = sqlite3.connect(self.path)
        self.addCleanup(db.close)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        initialize(db)
        add_job(db, "wal_job", "gcp", 1100)
        db.commit()
        wal = Path(str(self.path) + "-wal")
        before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in (self.path, wal)}
        result = probe_module.probe(self.path, now=1000)
        self.assertEqual(result["global_slot_holder_count"], 1)
        self.assertEqual(result["holders"][0]["job"], "wal_job")
        after = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in (self.path, wal)}
        self.assertEqual(before, after)
        self.assertEqual(db.execute("SELECT count(*) FROM source_jobs").fetchone()[0], 1)

    def test_report_cannot_replace_database_or_create_future_sidecar(self):
        with sqlite3.connect(self.path) as db:
            initialize(db)
        for suffix in ("", "-wal", "-shm", "-journal"):
            with self.subTest(suffix=suffix), self.assertRaises(probe_module.ProbeError) as raised:
                probe_module.safe_report_path(str(self.path) + suffix, self.path)
            self.assertEqual(raised.exception.code, "unsafe_output_path")


if __name__ == "__main__":
    unittest.main()
