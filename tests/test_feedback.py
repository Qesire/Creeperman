from __future__ import annotations

import unittest
from datetime import datetime, timezone
from decimal import Decimal

from creeperman.execution import DrillExecutor, ExecutionPlan, handle_sufficient
from creeperman.feedback import Feedback
from tests.support import acceptance


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


class FeedbackTests(unittest.TestCase):
    @acceptance("A01")
    def test_offline_a01_stable_source_and_single_direct_publication(self):
        feedback = Feedback()
        feedback.register_source(
            "source-stable",
            display_name="Original",
            publisher_id="publisher-1",
            first_seen_at="2026-01-01T00:05:00+00:00",
        )
        feedback.register_source(
            "source-stable",
            display_name="Renamed after download",
            first_seen_at="2026-01-01T00:09:00+00:00",
        )
        feedback.record_execution(
            source_id="source-stable", execution_id="download-1", actual_requests=1, cost=2
        )
        feedback.record_execution(
            source_id="source-stable",
            execution_id="download-1",
            actual_requests=99,
            cost=99,
            receipt_at="2026-01-02T00:00:00+00:00",
        )
        feedback.record_execution(
            source_id="source-stable",
            execution_id="download-2",
            actual_requests=1,
            cost=1,
            duplicate=True,
        )
        feedback.record_execution(
            source_id="source-stable", execution_id="local-read", actual_requests=0, cost=0
        )
        direct = handle_sufficient({"id": "p9", "sufficient": True})
        feedback.record_publication(
            host="alpha.example",
            year=1999,
            source_id="source-stable",
            execution_id="local-read",
            eed=1,
            first_published_at=T0,
        )
        report = feedback.report()
        self.assertEqual(direct.request_count, 0)
        self.assertEqual(report["independent_sources"], 1)
        self.assertEqual(report["executions"], 3)
        self.assertEqual(report["known_cost"], Decimal("3"))
        self.assertEqual(report["lifetime_net_eed"], Decimal("1"))
        self.assertEqual(
            feedback.register_source("source-stable", display_name="Again").first_seen_at,
            "2026-01-01T00:05:00+00:00",
        )

    @acceptance("A03")
    def test_drill_a03_trigger_cost_and_first_publication_do_not_move(self):
        feedback = Feedback()
        feedback.record_execution(
            source_id="source-a",
            execution_id="paid-trigger",
            channel="catalog",
            actual_requests=1,
            cost="2.50",
            triggered_by="worker-a",
        )
        first = feedback.record_publication(
            host="alpha.example",
            year=1999,
            source_id="source-a",
            execution_id="paid-trigger",
            eed="1.5",
            first_published_at="2026-01-01T01:00:00+00:00",
        )
        feedback.record_execution(
            source_id="source-b",
            execution_id="late-strong-proof",
            channel="archive",
            actual_requests=1,
            cost=4,
            triggered_by="worker-b",
        )
        late = feedback.record_publication(
            host="alpha.example",
            year=1999,
            source_id="source-b",
            execution_id="late-strong-proof",
            eed=99,
            first_published_at="2026-01-01T02:00:00+00:00",
        )
        feedback.record_evidence(
            "late_evidence", host="alpha.example", year=1999, evidence_id="stronger"
        )
        self.assertIs(late, first)
        self.assertEqual(first.source_id, "source-a")
        self.assertEqual(first.eed, Decimal("1.5"))
        self.assertEqual(feedback.execution("source-a", "paid-trigger").cost, Decimal("2.50"))
        self.assertEqual(feedback.report()["known_cost"], Decimal("6.50"))
        self.assertEqual(feedback.report()["lifetime_net_eed"], Decimal("1.5"))

    @acceptance("D08")
    def test_drill_d08_publisher_host_version_and_authorization_are_not_conflated(self):
        feedback = Feedback()
        feedback.register_source("mag:v1", display_name="Magazine", publisher_id="same-publisher")
        feedback.register_source("mag:v2", display_name="Magazine", publisher_id="same-publisher")
        feedback.record_execution(source_id="mag:v1", execution_id="read-v1")
        feedback.record_execution(source_id="mag:v2", execution_id="read-v2")
        feedback.record_publication(
            host="a.example",
            year=1999,
            source_id="mag:v1",
            execution_id="read-v1",
            eed=1,
            first_published_at=T0,
        )
        feedback.record_publication(
            host="b.example",
            year=1999,
            source_id="mag:v2",
            execution_id="read-v2",
            eed=1,
            first_published_at=T0,
        )
        # Neither a registrable-domain grouping change nor a common publisher
        # merges the two complete host keys or their source versions.
        self.assertIsNotNone(feedback.publication("a.example", 1999))
        self.assertIsNotNone(feedback.publication("b.example", 1999))
        self.assertEqual(feedback.report()["independent_sources"], 2)
        self.assertEqual(feedback.report()["independent_publishers"], 1)
        self.assertEqual(feedback.report()["lifetime_net_eed"], Decimal("2"))

    @acceptance("Q03")
    def test_offline_q03_first_seen_and_first_publication_categories_stay_separate(self):
        feedback = Feedback()
        feedback.register_source(
            "source", display_name="Source", first_seen_at="2026-01-01T00:10:00+00:00"
        )
        feedback.record_execution(source_id="source", execution_id="resident-late")
        feedback.register_source(
            "source", display_name="Source", first_seen_at="2026-01-01T00:20:00+00:00"
        )
        feedback.record_publication(
            host="alpha.example",
            year=1999,
            source_id="source",
            execution_id="resident-late",
            eed=2,
            first_published_at="2026-01-01T01:10:00+00:00",
            first_seen_at="2026-01-01T00:10:00+00:00",
        )
        for kind in (
            "late_evidence",
            "auxiliary",
            "associated",
            "old_source",
            "supplement",
            "replacement",
            "quarantine",
            "unknown_attribution",
            "zero_request_reuse",
            "cross_window",
        ):
            event = {"kind": kind, "ref": kind}
            if kind == "quarantine":
                event.update(host="alpha.example", year=1999)
            feedback.record_evidence(kind, **{k: v for k, v in event.items() if k != "kind"})
        report = feedback.report()
        self.assertEqual(feedback._sources["source"].first_seen_at, "2026-01-01T00:10:00+00:00")
        self.assertEqual(report["lifetime_net_eed"], Decimal("2"))
        self.assertEqual(report["current_net_eed"], Decimal("0"))
        self.assertEqual(report["unit_cost"], None)
        for kind in feedback.EVENT_KINDS:
            self.assertIn(kind, report["categories"])
        self.assertEqual(report["categories"]["first_issue"]["count"], 1)

    @acceptance("Q04")
    def test_offline_q04_unit_cost_requires_positive_eed_and_unknown_is_separate(self):
        positive = Feedback()
        positive.record_execution(source_id="s", execution_id="e", cost=4)
        positive.record_publication(
            host="a.example",
            year=1999,
            source_id="s",
            execution_id="e",
            eed=2,
            first_published_at=T0,
        )
        self.assertEqual(positive.report()["unit_cost"], Decimal("2"))

        zero = Feedback()
        zero.record_execution(source_id="s", execution_id="e", cost=4, empty=True)
        zero_report = zero.report()
        self.assertEqual(zero_report["known_cost"], Decimal("4"))
        self.assertEqual(zero_report["current_net_eed"], Decimal("0"))
        self.assertIsNone(zero_report["unit_cost"])

        unknown = Feedback()
        unknown.record_execution(source_id="s", execution_id="e", cost=None)
        unknown.record_publication(
            host="a.example",
            year=1999,
            source_id="s",
            execution_id="e",
            eed=2,
            first_published_at=T0,
        )
        unknown_report = unknown.report()
        self.assertIsNone(unknown_report["unit_cost"])
        self.assertEqual(unknown_report["unknown_costs"], [{"source_id": "s", "execution_id": "e"}])

    @acceptance("Q06")
    def test_drill_q06_query_variants_have_separate_actual_feedback(self):
        executor = DrillExecutor(clock=lambda: T0)
        original = "1999 historical website directory"
        variants = [
            ExecutionPlan("svc", "engine-a", original, "scope", language="en"),
            ExecutionPlan("svc", "engine-a", "historical website", "scope", language="en"),
            ExecutionPlan("svc", "engine-b", "annuaire sites 1999", "scope", language="fr"),
        ]
        replies = [
            {"results": [], "complete": True, "cost": 1},
            {"success": False, "failure": "transient", "complete": False, "cost": 2},
            {"results": ["source-fr"], "cost": 3},
        ]
        feedback = Feedback()
        for index, (query_plan, reply) in enumerate(zip(variants, replies)):
            record = executor.execute(query_plan, reply)
            feedback.record_execution(
                source_id="parent-query",
                execution_id=record.execution_id,
                channel=record.engine,
                language=record.language,
                cost=record.cost,
                actual_requests=1,
                success=record.success,
                empty=index == 0,
                failure=record.failure,
                new_sources=1 if index == 2 else 0,
            )
        self.assertEqual(variants[0].query, original)
        self.assertEqual(len({record.query for record in executor.history}), 3)
        self.assertEqual(feedback.channel_report("engine-a", "en")["empty"], 1)
        self.assertEqual(feedback.channel_report("engine-a", "en")["failures"], 1)
        self.assertEqual(feedback.channel_report("engine-b", "fr")["new_sources"], 1)
        self.assertEqual(feedback.report()["known_cost"], Decimal("6"))

    @acceptance("S06")
    def test_drill_s06_repeat_registration_and_offline_original_need_no_new_access(self):
        feedback = Feedback()
        first = feedback.register_source("same-source", display_name="one")
        second = feedback.register_source("same-source", display_name="renamed")
        self.assertIs(first, second)
        feedback.record_execution(
            source_id="same-source", execution_id="offline-read", actual_requests=0, cost=0
        )
        direct = handle_sufficient({"id": "held-original-p9", "sufficient": True})
        report = feedback.report()
        self.assertEqual(direct.request_count, 0)
        self.assertEqual(report["independent_sources"], 1)
        self.assertEqual(report["actual_requests"], 0)
        self.assertEqual(report["known_cost"], Decimal("0"))

    @acceptance("S09")
    def test_offline_s09_display_names_unpack_replay_and_view_rebuild_are_stable(self):
        feedback = Feedback()
        feedback.register_source("source-a", display_name="same label")
        feedback.register_source("source-b", display_name="same label")
        feedback.record_execution(source_id="source-a", execution_id="exec-a", cost=2)
        original = feedback.record_publication(
            host="a.example",
            year=1999,
            source_id="source-a",
            execution_id="exec-a",
            eed=1,
            first_published_at=T0,
        )
        before = feedback.report()
        feedback.rename_source("source-a", "different label")
        feedback.record_execution(source_id="source-a", execution_id="exec-a", cost=100)
        replay = feedback.record_publication(
            host="a.example",
            year=1999,
            source_id="source-a",
            execution_id="exec-a",
            eed=100,
            first_published_at="2027-01-01T00:00:00+00:00",
        )
        after = feedback.report()
        self.assertIs(replay, original)
        self.assertEqual(after["independent_sources"], 2)
        self.assertEqual(after["executions"], before["executions"])
        self.assertEqual(after["known_cost"], before["known_cost"])
        self.assertEqual(after["lifetime_net_eed"], before["lifetime_net_eed"])
        # Reports are derived afresh from identities; there is no authoritative
        # derived cache whose removal could dispatch work or issue another award.
        self.assertEqual(feedback.report(), after)

    @acceptance("S11")
    def test_offline_s11_failed_cost_empty_feedback_replay_and_prediction_order(self):
        feedback = Feedback()
        feedback.record_execution(
            source_id="s",
            execution_id="offline-empty",
            actual_requests=0,
            empty=True,
            cost=0,
            strategy_id="strategy",
        )
        feedback.record_execution(
            source_id="s",
            execution_id="paid-failure",
            actual_requests=1,
            success=False,
            failure="transient",
            unread=2,
            cost=3,
            strategy_id="strategy",
        )
        feedback.record_publication(
            host="a.example",
            year=1999,
            source_id="s",
            execution_id="paid-failure",
            eed=1,
            first_published_at=T0,
        )
        feedback.record_publication(
            host="a.example",
            year=1999,
            source_id="s",
            execution_id="paid-failure",
            eed=1,
            first_published_at=T0,
        )
        feedback.record_evidence("cross_window", host="a.example", year=1999)
        before = feedback.report()
        ranked = feedback.rank_strategies(
            [{"id": "low", "predicted_score": 1}, {"id": "high", "predicted_score": 9}]
        )
        after = feedback.report()
        self.assertEqual([item["id"] for item in ranked], ["high", "low"])
        self.assertEqual(after, before)
        self.assertEqual(after["actual_requests"], 1)
        self.assertEqual(after["known_cost"], Decimal("3"))
        self.assertEqual(after["failures"], 1)
        self.assertEqual(after["empty"], 1)
        self.assertEqual(after["unread"], 2)
        self.assertEqual(after["lifetime_net_eed"], Decimal("1"))
        self.assertEqual(after["categories"]["cross_window"]["count"], 1)


if __name__ == "__main__":
    unittest.main()
