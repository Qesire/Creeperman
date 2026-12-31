from __future__ import annotations

import hashlib
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

from creeperman.ledger import FaultInjected, Ledger
from creeperman.model import Source, Verdict
from creeperman.scoring import weight_for_host
from tests.support import acceptance


def source(source_id="magazine", version="v1", channel="ordinary"):
    return Source(
        id=source_id,
        sha256=hashlib.sha256(f"{source_id}:{version}".encode()).hexdigest(),
        version=version,
        kind="magazine",
        channel=channel,
        origin_url=None,
        custodian="offline-test",
        license=None,
        extraction_method="manual-in-place",
        metadata={"content_complete": False},
    )


def verdict(
    verdict_id="v-1",
    host="alpha.org",
    years=(1999,),
    *,
    kind="annual",
    source_id="magazine",
    version="v1",
    channel="ordinary",
    page=9,
    raw=None,
):
    raw = raw or (f"https://{host}/archive" if host else "unresolved")
    location = {"source_file": f"{source_id}.txt", "page": page, "line": page * 10}
    evidence = {
        "type": "contemporaneous_web_listing" if kind == "annual" else "in_place_observation",
        "source_id": source_id,
        "source_version": version,
        "location": location,
    }
    if host:
        evidence["host"] = host
    if years:
        evidence["years"] = list(years)
    return Verdict(
        id=verdict_id,
        kind=kind,
        source=source(source_id, version, channel),
        mention_id=f"mention-{verdict_id}",
        raw=raw,
        host=host,
        location=location,
        years=years,
        scope="candidate" if kind == "candidate" else None,
        missing=("year",) if kind == "candidate" and not years else (),
        reason="unresolved hostname" if kind == "exclusion" else None,
        normalization={"lowercase": True},
        evidence=evidence,
    )


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.db = Path(self.temporary.name) / "trial.sqlite"
        self.ledger = Ledger(self.db)

    def tearDown(self):
        self.temporary.cleanup()

    def rows(self, sql, parameters=()):
        connection = sqlite3.connect(self.db)
        connection.row_factory = sqlite3.Row
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    @acceptance("A06", "E04")
    def test_first_account_and_exact_request_replay(self):
        item = verdict()
        first = self.ledger.apply(item, "request-1", "1999-07-01T00:00:00Z", revision=3)
        self.assertEqual(first.status, "accepted")
        self.assertEqual(first.added, (("alpha.org", 1999),))
        self.assertEqual(first.eed, weight_for_host("alpha.org"))
        replay = self.ledger.apply(item, "request-1", "1999-07-02T00:00:00Z", revision=3)
        self.assertEqual(replay, first)
        self.assertEqual(replay.to_dict(), first.to_dict())
        self.assertFalse(first.replayed)
        self.assertTrue(replay.replayed)
        self.assertEqual(len(self.rows("SELECT * FROM annual")), 1)
        self.assertEqual(len(self.rows("SELECT * FROM evidence")), 1)
        with self.assertRaises(ValueError):
            self.ledger.apply(item, "request-1", "1999-07-02T00:00:00Z", revision=4)

    @acceptance("A06", "E06")
    def test_frozen_baseline_only_acquires_evidence(self):
        self.ledger.load_baseline([("alpha.org", 1999)], "B-freeze-1")
        result = self.ledger.apply(verdict(), "r-baseline", "1999-07-01")
        self.assertEqual(result.status, "covered")
        self.assertEqual(result.eed, Decimal("0"))
        row = self.rows("SELECT * FROM annual")[0]
        self.assertEqual(row["ledger"], "B")
        self.assertEqual(row["original_eed"], "0")
        self.assertEqual(len(self.rows("SELECT * FROM annual_evidence")), 2)

    @acceptance("A06")
    def test_concurrent_same_key_has_at_most_one_first_account(self):
        item = verdict()
        requests = [f"concurrent-{number}" for number in range(12)]

        def submit(request_id):
            return Ledger(self.db).apply(item, request_id, "1999-07-01")

        with ThreadPoolExecutor(max_workers=12) as executor:
            results = list(executor.map(submit, requests))
        self.assertEqual(sum(result.status == "accepted" for result in results), 1)
        self.assertEqual(sum(result.eed for result in results), weight_for_host("alpha.org"))
        self.assertEqual(len(self.rows("SELECT * FROM annual")), 1)
        self.assertEqual(len(self.rows("SELECT * FROM annual_evidence")), 1)

    @acceptance("A06")
    def test_before_commit_rolls_back_then_recovers(self):
        item = verdict()
        with self.assertRaises(FaultInjected):
            self.ledger.apply(item, "r-before", "1999-07-01", fail_at="before_commit")
        self.assertEqual(self.rows("SELECT * FROM annual"), [])
        self.assertEqual(self.rows("SELECT * FROM requests"), [])
        result = self.ledger.apply(item, "r-before", "1999-07-01")
        self.assertEqual(result.status, "accepted")
        self.assertEqual(len(self.rows("SELECT * FROM annual")), 1)

    @acceptance("A06", "E02")
    def test_after_commit_and_before_feedback_only_restore_feedback(self):
        for fail_at in ("after_commit", "before_feedback"):
            with self.subTest(fail_at=fail_at):
                item = verdict(f"v-{fail_at}", f"{fail_at.replace('_', '-')}.org")
                request_id = f"r-{fail_at}"
                with self.assertRaises(FaultInjected):
                    self.ledger.apply(item, request_id, "1999-07-01", fail_at=fail_at)
                pending = self.rows(
                    "SELECT feedback_persisted FROM requests WHERE request_id = ?", (request_id,)
                )[0][0]
                self.assertEqual(pending, 0)
                original = self.rows("SELECT result_json FROM requests WHERE request_id = ?", (request_id,))[0][0]
                recovered = self.ledger.apply(item, request_id, "1999-07-01")
                self.assertEqual(recovered.status, "accepted")
                self.assertEqual(
                    self.rows("SELECT result_json FROM requests WHERE request_id = ?", (request_id,))[0][0],
                    original,
                )
                self.assertEqual(
                    self.rows("SELECT feedback_persisted FROM requests WHERE request_id = ?", (request_id,))[0][0],
                    1,
                )
                self.assertEqual(
                    len(self.rows("SELECT * FROM annual WHERE host = ?", (item.host,))), 1
                )

    @acceptance("A06", "E02", "E06")
    def test_replacement_evidence_does_not_restate_first_account(self):
        first_item = verdict(version="v1")
        first = self.ledger.apply(first_item, "r-original", "1999-07-01", revision=4)
        replacement = verdict("v-replacement", version="v2", source_id="archive", page=12)
        second = self.ledger.apply(replacement, "r-replacement", "2000-01-01", revision=5)
        self.assertEqual(second.status, "covered")
        self.assertEqual(second.eed, Decimal("0"))
        row = self.rows("SELECT * FROM annual")[0]
        self.assertEqual(row["first_published_at"], "1999-07-01")
        self.assertEqual(row["first_revision"], 4)
        self.assertEqual(row["original_eed"], format(first.eed, "f"))
        self.assertEqual(row["original_evidence_ref"], first.detail["evidence_ref"])
        self.assertEqual(row["current_evidence_ref"], second.detail["evidence_ref"])
        self.assertEqual(row["evidence_version"], "v2")
        self.assertEqual(len(self.rows("SELECT * FROM annual_evidence")), 2)

    @acceptance("E04")
    def test_unmatched_zero_weight_host_is_still_accepted(self):
        item = verdict(host="valid.unmatchedtld")
        result = self.ledger.apply(item, "r-zero", "1999-07-01")
        self.assertEqual(result.status, "accepted")
        self.assertEqual(result.eed, Decimal("0"))
        self.assertEqual(weight_for_host(item.host), Decimal("0"))
        row = self.rows("SELECT * FROM annual")[0]
        self.assertEqual(row["original_weight"], "0")
        replay = self.ledger.apply(item, "r-zero", "1999-07-01")
        self.assertEqual(replay, result)

    @acceptance("A05", "E04")
    def test_different_entry_same_fact_preserves_first_and_adds_provenance(self):
        first = self.ledger.apply(verdict(page=9), "r-entry-a", "1999-07-01")
        other = verdict("v-other-entry", source_id="book", version="2026", page=4001)
        second = self.ledger.apply(other, "r-entry-b", "1999-08-01")
        self.assertEqual(second.status, "covered")
        self.assertEqual(second.added, ())
        row = self.rows("SELECT * FROM annual")[0]
        self.assertEqual(row["original_evidence_ref"], first.detail["evidence_ref"])
        self.assertEqual(len(self.rows("SELECT * FROM evidence")), 2)
        self.assertEqual(len(self.rows("SELECT * FROM annual_evidence")), 2)

    @acceptance("A05")
    def test_candidate_and_exclusion_replays_keep_every_original_position(self):
        candidate = verdict("candidate-1", "pending.org", (), kind="candidate")
        first = self.ledger.apply(candidate, "r-candidate-a", "2026-01-01")
        again = self.ledger.apply(candidate, "r-candidate-a", "2026-01-01")
        duplicate = self.ledger.apply(candidate, "r-candidate-b", "2026-01-01")
        self.assertEqual(first, again)
        self.assertFalse(duplicate.detail["evidence_added"])
        exclusion = verdict(
            "exclusion-1", "bad..host", (), kind="exclusion", raw="bad..host", page=88
        )
        self.ledger.apply(exclusion, "r-exclusion-a", "2026-01-01")
        self.ledger.apply(exclusion, "r-exclusion-a", "2026-01-01")
        self.assertEqual(len(self.rows("SELECT * FROM evidence WHERE kind = 'candidate'")), 1)
        self.assertEqual(len(self.rows("SELECT * FROM evidence WHERE kind = 'exclusion'")), 1)

    @acceptance("A05", "E02")
    def test_new_context_updates_only_the_affected_relation(self):
        unrelated = verdict("unrelated", "other.org")
        self.ledger.apply(unrelated, "r-unrelated", "1999-01-01")
        before = self.rows("SELECT current_evidence_ref FROM annual WHERE host = 'other.org'")[0][0]
        candidate = verdict("pending-context", "context.org", (), kind="candidate")
        self.ledger.apply(candidate, "r-context-candidate", "2026-01-01")
        annual = verdict("context-proof", "context.org", (1999, 2000), version="v2")
        result = self.ledger.apply(annual, "r-context-annual", "2000-01-01")
        self.assertEqual(result.added, (("context.org", 1999), ("context.org", 2000)))
        self.assertEqual(
            self.rows("SELECT current_evidence_ref FROM annual WHERE host = 'other.org'")[0][0],
            before,
        )
        self.assertEqual(len(self.rows("SELECT * FROM evidence WHERE kind = 'candidate'")), 1)
        bad = verdict("bad-binding", "binding.org")
        bad.evidence["host"] = "someone-else.org"
        with self.assertRaises(ValueError):
            self.ledger.apply(bad, "r-bad-binding", "1999-01-01")
        self.assertEqual(self.rows("SELECT * FROM annual WHERE host = 'binding.org'"), [])

    @acceptance("E06")
    def test_historical_isolation_is_not_automatically_lifted_or_charged_back(self):
        historical = {
            "host": "legacy.org",
            "year": 1998,
            "ledger": "A",
            "state": "isolated",
            "weight": "0.5",
            "eed": "0.5",
            "published_at": "1998-01-01",
            "revision": 7,
            "attribution": "historic-owner",
            "model_digest": "original-model-digest",
        }
        self.ledger.load_baseline([historical], "historic-cut")
        new_proof = verdict("legacy-new-proof", "legacy.org", (1998,), source_id="new", version="v9")
        result = self.ledger.apply(new_proof, "r-legacy", "2026-01-01", revision=9)
        self.assertEqual(result.status, "covered")
        row = self.rows("SELECT * FROM annual")[0]
        self.assertEqual(row["state"], "isolated")
        self.assertEqual(row["original_eed"], "0.5")
        self.assertEqual(row["first_published_at"], "1998-01-01")
        self.assertEqual(row["first_revision"], 7)
        self.assertEqual(row["attribution"], "historic-owner")
        self.assertEqual(row["model_digest"], "original-model-digest")
        self.assertEqual(row["current_evidence_ref"], result.detail["evidence_ref"])


if __name__ == "__main__":
    unittest.main()
