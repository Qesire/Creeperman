from __future__ import annotations

import json
import shutil
import sqlite3
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from creeperman.export import CORE_YEARS, export_snapshot, replay
from creeperman.ledger import Ledger
from creeperman.scoring import weight_for_host
from tests.support import acceptance
from tests.test_ledger import verdict


class ExportTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.db = self.root / "trial.sqlite"
        self.ledger = Ledger(self.db)
        self.out = self.root / "frozen"

    def tearDown(self):
        self.temporary.cleanup()

    def populate(self):
        self.ledger.load_baseline([("baseline.org", 1996)], "B-2026")
        self.ledger.apply(
            verdict("alpha-proof", "alpha.org", (1999, 2002)),
            "r-alpha",
            "1999-07-01",
            revision=2,
        )
        self.ledger.apply(
            verdict("zero-proof", "zero.unmatchedtld", (2001,)),
            "r-zero",
            "2001-01-01",
        )
        self.ledger.apply(
            verdict("accepted-candidate", "alpha.org", (), kind="candidate", page=10),
            "r-accepted-candidate",
            "2026-01-01",
        )
        self.ledger.apply(
            verdict("pending-a", "pending.org", (), kind="candidate", page=20),
            "r-pending-a",
            "2026-01-01",
        )
        self.ledger.apply(
            verdict("pending-b", "pending.org", (), kind="candidate", source_id="other", page=30),
            "r-pending-b",
            "2026-01-01",
        )
        self.ledger.apply(
            verdict("isc-observation", "isc.org", (), kind="candidate", channel="isc"),
            "r-isc",
            "2026-01-01",
        )
        self.ledger.apply(
            verdict(
                "cc-observation", "crawl.org", (), kind="candidate", channel="common_crawl"
            ),
            "r-common",
            "2026-01-01",
        )
        self.ledger.apply(
            verdict(
                "bad-string", "bad..host", (), kind="exclusion", raw="bad..host", page=99
            ),
            "r-exclusion",
            "2026-01-01",
        )

    @acceptance("E02", "E04", "E05")
    def test_complete_snapshot_is_read_back_and_replays(self):
        self.populate()
        generated = export_snapshot(self.db, self.out)
        self.assertEqual(generated["status"], "generated")
        self.assertFalse(generated["submitted"])
        self.assertTrue(generated["read_back"])
        expected_files = {f"{year}.txt" for year in CORE_YEARS} | {
            "extended_years/2002.txt",
            "candidate_pool.txt",
            "candidate_evidence.jsonl",
            "isc_survey_hostnames.txt",
            "common_crawl_review.jsonl",
            "evidence.jsonl",
            "exclusions.jsonl",
            "manifest.json",
            "eed_summary.json",
        }
        self.assertEqual(set(generated["files"]), expected_files)
        for relative in expected_files:
            self.assertTrue((self.out / relative).is_file(), relative)

        self.assertEqual((self.out / "1996.txt").read_text().splitlines(), ["baseline.org"])
        self.assertEqual((self.out / "1999.txt").read_text().splitlines(), ["alpha.org"])
        self.assertEqual((self.out / "2002.txt").exists(), False)
        self.assertEqual(
            (self.out / "extended_years/2002.txt").read_text().splitlines(), ["alpha.org"]
        )
        self.assertEqual((self.out / "candidate_pool.txt").read_text().splitlines(), ["pending.org"])
        self.assertEqual((self.out / "isc_survey_hostnames.txt").read_text().splitlines(), ["isc.org"])
        common = [json.loads(line) for line in (self.out / "common_crawl_review.jsonl").read_text().splitlines()]
        self.assertEqual([record["host"] for record in common], ["crawl.org"])
        candidates = [json.loads(line) for line in (self.out / "candidate_evidence.jsonl").read_text().splitlines()]
        self.assertEqual(len(candidates), 1)
        self.assertEqual(len(candidates[0]["evidence"]), 2)

        exclusions = [json.loads(line) for line in (self.out / "exclusions.jsonl").read_text().splitlines()]
        required = {
            "raw",
            "host",
            "year_or_scope",
            "source_file",
            "location",
            "normalization",
            "reason",
            "evidence_ref",
        }
        self.assertTrue(required <= set(exclusions[0]))
        manifest = json.loads((self.out / "manifest.json").read_text())
        self.assertEqual(manifest["status"], "generated")
        self.assertIs(manifest["submitted"], False)
        self.assertEqual(manifest["revision"], 2)
        self.assertEqual(len(manifest["model"]["sha256"]), 64)
        self.assertEqual(len(manifest["first_publications"]), 4)

        expected_eed = weight_for_host("alpha.org") * Decimal("2")
        self.assertEqual(Decimal(generated["eed_summary"]["original_eed_total"]), expected_eed)
        self.assertEqual(Decimal(generated["eed_summary"]["current_eed_total"]), expected_eed)
        checked = replay(self.db, self.out)
        self.assertTrue(checked["ok"], checked["differences"])
        self.assertEqual(checked["checked"]["annual_keys"], 4)

    @acceptance("E02")
    def test_replay_reports_key_field_differences_without_repairing(self):
        self.ledger.apply(verdict(), "r-one", "1999-07-01")
        export_snapshot(self.db, self.out)
        connection = sqlite3.connect(self.db)
        try:
            before = connection.execute("SELECT * FROM annual").fetchall()
        finally:
            connection.close()
        for field, value in (
            ("source_file", "tampered.txt"),
            ("location", {"page": 404}),
            ("year", 2000),
            ("first_weight", "999"),
            ("first_eed", "999"),
        ):
            with self.subTest(field=field):
                target = self.root / f"tampered-{field}"
                shutil.copytree(self.out, target)
                evidence_path = target / "evidence.jsonl"
                records = [json.loads(line) for line in evidence_path.read_text().splitlines()]
                records[0][field] = value
                evidence_path.write_text(
                    "".join(json.dumps(record, sort_keys=True) + "\n" for record in records),
                    encoding="utf-8",
                )
                result = replay(self.db, target)
                self.assertFalse(result["ok"])
                self.assertTrue(result["differences"])
                self.assertTrue(any(item.get("path") == "evidence.jsonl" for item in result["differences"]))
                self.assertFalse(evidence_path.read_text() == (self.out / "evidence.jsonl").read_text())
        connection = sqlite3.connect(self.db)
        try:
            after = connection.execute("SELECT * FROM annual").fetchall()
        finally:
            connection.close()
        self.assertEqual(after, before)
        untouched = (self.out / "evidence.jsonl").read_text()
        replay(self.db, self.out)
        self.assertEqual((self.out / "evidence.jsonl").read_text(), untouched)

    @acceptance("E05", "E06")
    def test_isolated_history_stays_out_of_current_delivery_without_clawback(self):
        self.ledger.load_baseline(
            [
                {
                    "host": "legacy.org",
                    "year": 1998,
                    "ledger": "A",
                    "state": "isolated",
                    "weight": "0.5",
                    "eed": "0.5",
                    "published_at": "1998-01-01",
                    "revision": 8,
                }
            ],
            "historic-cut",
        )
        self.ledger.apply(
            verdict("new-legacy-proof", "legacy.org", (1998,), source_id="new", version="v2"),
            "r-new-legacy",
            "2026-01-01",
        )
        generated = export_snapshot(self.db, self.out)
        self.assertEqual((self.out / "1998.txt").read_text(), "")
        self.assertEqual(generated["eed_summary"]["original_eed_total"], "0.5")
        self.assertEqual(generated["eed_summary"]["current_eed_total"], "0")
        self.assertEqual(generated["eed_summary"]["isolated_eed"], "0.5")
        self.assertTrue(replay(self.db, self.out)["ok"])

    @acceptance("E05")
    def test_year_lists_are_sorted_deduplicated_and_accepted_hosts_leave_pool(self):
        self.ledger.apply(verdict("z-proof", "zeta.org"), "r-zeta", "1999-01-01")
        self.ledger.apply(verdict("a-proof", "alpha.org"), "r-alpha", "1999-01-01")
        self.ledger.apply(
            verdict("z-proof-other", "zeta.org", source_id="other", page=10),
            "r-zeta-other",
            "1999-01-02",
        )
        self.ledger.apply(
            verdict("z-candidate", "zeta.org", (), kind="candidate"),
            "r-zeta-candidate",
            "2026-01-01",
        )
        export_snapshot(self.db, self.out)
        self.assertEqual(
            (self.out / "1999.txt").read_text().splitlines(), ["alpha.org", "zeta.org"]
        )
        self.assertEqual((self.out / "candidate_pool.txt").read_text(), "")
        self.assertEqual((self.out / "candidate_evidence.jsonl").read_text(), "")
        self.assertTrue(replay(self.db, self.out)["ok"])


if __name__ == "__main__":
    unittest.main()
