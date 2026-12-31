from __future__ import annotations

import unittest
from datetime import datetime, timezone
from decimal import Decimal

from creeperman.execution import (
    BudgetLedger,
    Coverage,
    DrillExecutor,
    DrillResponse,
    ExecutionPlan,
    Gateway,
    QueryProgress,
    classify_failure,
    handle_sufficient,
)
from tests.support import acceptance


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def plan(**changes):
    values = {
        "service": "catalog",
        "engine": "drill-engine",
        "query": "1999 websites",
        "scope": "authorization-a",
        "share_scope": "shared-readers",
        "page": 1,
        "language": "en",
        "target_years": (1999,),
    }
    values.update(changes)
    return ExecutionPlan(**values)


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        self.clock = lambda: T0

    @acceptance("Q01")
    def test_drill_q01_plan_is_not_execution_and_repeat_has_new_identity(self):
        executor = DrillExecutor(clock=self.clock)
        planned = executor.plan(plan())
        self.assertEqual(executor.history, ())

        first = executor.execute(
            planned,
            DrillResponse(
                results=("alpha.example",),
                response_position="responses/one",
                receipt={"drill": True, "receipt_id": "r1"},
                cost="1.25",
            ),
        )
        second = executor.execute(planned, {"success": False, "failure": "transient", "cost": 0})
        self.assertEqual(len(executor.history), 2)
        self.assertEqual(len(executor.plans), 1)
        self.assertNotEqual(first.identity, second.identity)
        self.assertEqual(first.engine, "drill-engine")
        self.assertEqual(first.query, "1999 websites")
        self.assertEqual(first.page, 1)
        self.assertEqual(first.scope, "authorization-a")
        self.assertEqual(first.response_position, "responses/one")
        self.assertEqual(first.cost, Decimal("1.25"))
        self.assertTrue(first.drill)
        self.assertFalse(first.production)
        self.assertFalse(second.success)

        # Adding an old/unissued plan cannot create a record or repay old debt.
        executor.plan(plan(query="old unissued debt"))
        self.assertEqual(len(executor.history), 2)

    @acceptance("A08")
    def test_drill_a08_inflight_share_progress_and_direct_handling(self):
        executor = DrillExecutor(clock=self.clock)
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure("authorization-a", limit=10)
        claim = ledger.claim("authorization-a", 2, service="catalog", at=T0)
        self.assertTrue(claim.allowed)
        planned = executor.plan(plan(reservation_id=claim.reservation_id))
        gateway = Gateway(executor, ledger)

        owner = gateway.begin(planned)
        waiter = gateway.begin(plan(reservation_id=claim.reservation_id))
        self.assertTrue(owner.owner)
        self.assertTrue(waiter.shared)
        self.assertEqual(owner.execution_id, waiter.execution_id)
        self.assertEqual(len(executor.history), 0)
        record = gateway.complete(owner, {"results": [], "cost": 2, "complete": True})
        self.assertIsNotNone(record)
        self.assertIs(gateway.complete(waiter), record)
        self.assertEqual(len(executor.history), 1)
        self.assertEqual(ledger.report("authorization-a")["spent"], Decimal("2"))

        complete = QueryProgress("alpha.example", (1999,))
        complete.record_request(
            record.execution_id,
            {"engine": record.engine, "query": record.query, "page": 1},
            at=T0,
            response_position="responses/empty",
        )
        complete.record_response("responses/empty", item_count=0)
        self.assertTrue(complete.finish())
        self.assertTrue(complete.negative)

        truncated = QueryProgress("beta.example", (2000,))
        truncated.record_request("drill-cut", {"page": 1}, at=T0)
        truncated.record_response("responses/cut", item_count=0, truncated=True)
        self.assertFalse(truncated.finish())
        self.assertFalse(truncated.negative)
        truncated.timeout()
        truncated.wait()
        self.assertEqual(len(truncated.requests), 1)

        before = len(executor.history)
        direct = handle_sufficient({"evidence_id": "local-p9", "sufficient": True})
        self.assertEqual(direct.request_count, 0)
        self.assertFalse(direct.enqueued)
        self.assertEqual(len(executor.history), before)

    @acceptance("F01")
    def test_drill_f01_expiry_unknown_cost_and_confirmed_release(self):
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure("scope", limit=10)
        unused = ledger.claim(
            "scope", 4, service="svc", at=T0, expires_at="2026-01-01T01:00:00+00:00"
        )
        self.assertFalse(
            ledger.expire(
                unused.reservation_id,
                at="2026-01-01T02:00:00+00:00",
                confirmed_unspent=False,
            )
        )
        self.assertTrue(
            ledger.expire(
                unused.reservation_id,
                at="2026-01-01T02:00:00+00:00",
                confirmed_unspent=True,
            )
        )
        self.assertEqual(ledger.available("scope"), Decimal("10"))

        sent = ledger.claim(
            "scope", 3, service="svc", at=T0, expires_at="2026-01-01T01:00:00+00:00"
        )
        ledger.mark_sent(sent.reservation_id, "execution-unknown")
        self.assertFalse(
            ledger.expire(
                sent.reservation_id,
                at="2026-01-01T02:00:00+00:00",
                confirmed_unspent=True,
            )
        )
        self.assertIsNone(ledger.settle(execution_id="execution-unknown", cost=None))
        self.assertEqual(ledger.report("scope")["unknown"], Decimal("3"))
        self.assertEqual(ledger.available("scope"), Decimal("7"))
        ledger.settle(execution_id="execution-unknown", cost=2)
        ledger.settle(execution_id="execution-unknown", cost=2)
        report = ledger.report("scope")
        self.assertEqual(report["spent"], Decimal("2"))
        self.assertEqual(report["unknown"], Decimal("0"))
        self.assertEqual(report["available"], Decimal("8"))

    @acceptance("F02")
    def test_drill_f02_config_switch_report_claim_and_single_settlement(self):
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure("scope", limit=10, config="fixed")
        first = ledger.claim("scope", 4, service="svc")
        ledger.mark_sent(first.reservation_id, "exec-fixed")
        ledger.settle(execution_id="exec-fixed", cost=3)
        self.assertEqual(ledger.report("scope")["spent"], Decimal("3"))

        ledger.configure("scope", limit=20, config="dynamic")
        before = ledger.report("scope")
        self.assertEqual(before["spent"], Decimal("3"))
        self.assertEqual(before["available"], Decimal("17"))
        self.assertEqual(ledger.report("scope"), before)  # reports consume nothing
        second = ledger.claim("scope", 2, service="svc")
        self.assertTrue(second.allowed)
        self.assertEqual(second.available, ledger.report("scope")["available"])
        ledger.mark_sent(second.reservation_id, "exec-dynamic")
        ledger.settle(execution_id="exec-dynamic", cost=2)
        ledger.settle(execution_id="exec-dynamic", cost=2)
        self.assertEqual(ledger.report("scope")["spent"], Decimal("5"))

    @acceptance("F03")
    def test_drill_f03_shared_outlet_concurrency_and_independent_scope(self):
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure_outlet("shared-export", concurrency=1)
        ledger.configure("machine-a", limit=5, concurrency=2, outlet="shared-export")
        ledger.configure("machine-b.example", limit=5, concurrency=2, outlet="shared-export")
        ledger.configure("independent", limit=5, concurrency=1, outlet="other-export")
        self.assertTrue(ledger.claim("machine-a", 1, service="svc").allowed)
        denied = ledger.claim("machine-b.example", 1, service="svc")
        self.assertFalse(denied.allowed)
        self.assertEqual(denied.reason, "outlet_concurrency")
        self.assertTrue(ledger.claim("independent", 1, service="svc").allowed)

    @acceptance("F04")
    def test_drill_f04_late_receipt_keeps_issue_scope_and_settles_once(self):
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure("old-scope", limit=10, config="fixed")
        ledger.configure("new-scope", limit=10)
        claim = ledger.claim("old-scope", 5, service="svc")
        ledger.mark_sent(claim.reservation_id, "late-execution")
        ledger.configure("old-scope", limit=30, config="default")
        ledger.settle(execution_id="late-execution", cost=4)
        ledger.settle(execution_id="late-execution", cost=99)
        self.assertEqual(ledger.report("old-scope")["spent"], Decimal("4"))
        self.assertEqual(ledger.report("new-scope")["spent"], Decimal("0"))

        ledger.set_service_wait(
            "svc", "2026-01-01T02:00:00+00:00", scope="old-scope"
        )
        old = ledger.claim("old-scope", 1, service="svc", at=T0)
        new = ledger.claim("new-scope", 1, service="svc", at=T0)
        self.assertEqual(old.reason, "service_wait")
        self.assertTrue(new.allowed)

    @acceptance("F05")
    def test_drill_f05_external_wait_ignores_internal_countdown(self):
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure("a", limit=5)
        ledger.configure("b", limit=5)
        ledger.set_service_wait("svc", "2026-01-01T03:00:00+00:00")
        early = ledger.claim(
            "a",
            1,
            service="svc",
            at="2026-01-01T02:00:00+00:00",
            internal_ready_at="2026-01-01T00:00:00+00:00",
        )
        self.assertFalse(early.allowed)
        self.assertEqual(early.wait_until, "2026-01-01T03:00:00+00:00")
        self.assertFalse(ledger.claim("b", 1, service="svc", at=T0).allowed)
        self.assertTrue(ledger.claim("a", 1, service="other", at=T0).allowed)
        self.assertTrue(
            ledger.claim("a", 1, service="svc", at="2026-01-01T03:00:00+00:00").allowed
        )

    @acceptance("S05", "D12")
    def test_drill_s05_failure_classes_wait_and_local_direct_processing(self):
        self.assertFalse(classify_failure("prohibited", affected_scope="x").retryable)
        self.assertFalse(classify_failure("configuration_error", affected_scope="x").retryable)
        self.assertFalse(classify_failure("bad_artifact", affected_scope="page-9").retryable)
        missing = classify_failure("missing_evidence", affected_scope="mention-7")
        self.assertFalse(missing.retryable)
        self.assertEqual(missing.affected_scope, "mention-7")
        self.assertTrue(missing.unrelated_can_continue)
        transient = classify_failure("transient", affected_scope="page-10")
        self.assertTrue(transient.retryable)
        self.assertTrue(transient.unrelated_can_continue)

        executor = DrillExecutor(clock=self.clock)
        ledger = BudgetLedger(clock=self.clock)
        ledger.configure("scope", limit=2)
        ledger.set_service_wait("blocked", "2026-01-01T04:00:00+00:00", scope="scope")
        self.assertFalse(ledger.claim("scope", 1, service="blocked", at=T0).allowed)
        result = handle_sufficient({"id": "already-held", "sufficient": True})
        self.assertEqual(result.status, "sufficient")
        self.assertTrue(ledger.claim("scope", 1, service="unrelated", at=T0).allowed)
        self.assertEqual(executor.history, ())

    @acceptance("S01")
    def test_drill_s01_coverage_duplicate_invalid_unread_and_paid_are_distinct(self):
        coverage = Coverage()
        self.assertEqual(coverage.read("source", "p1-p2", execution_id="e1", cost=2), "read")
        self.assertEqual(coverage.read("source", "p1-p2", execution_id="e2", cost=1), "duplicate")
        self.assertEqual(coverage.read("source", "p1-p2", execution_id="e2", cost=1), "duplicate")
        self.assertEqual(
            coverage.read("source", "p3", execution_id="e3", cost="0.5", valid=False),
            "invalid",
        )
        coverage.mark_unread("source", "p4-end", reason="not_sampled")
        report = coverage.report()
        self.assertEqual(report["read"], 1)
        self.assertEqual(report["duplicate"], 2)
        self.assertEqual(report["invalid"], 1)
        self.assertEqual(report["unread"], 1)
        self.assertEqual(report["paid"], Decimal("3.5"))
        self.assertEqual(report["unread_result"], "unknown")

    @acceptance("S08")
    def test_drill_s08_display_limit_does_not_change_totals_or_unknown(self):
        coverage = Coverage()
        for index in range(3):
            coverage.register_supply(f"item-{index}", "dispatchable")
        coverage.mark_unread("source", "tail")
        full = coverage.report()
        shown = coverage.report(display_limit=1)
        self.assertEqual(full["supply_total"], 3)
        self.assertEqual(shown["supply_total"], 3)
        self.assertEqual(len(shown["items"]), 1)
        self.assertEqual(shown["supply_status"], full["supply_status"])
        self.assertEqual(shown["unread_result"], "unknown")

    @acceptance("Q05")
    def test_offline_q05_supply_states_direct_delivery_and_outage(self):
        coverage = Coverage()
        coverage.register_supply("missing", "unacquired")
        coverage.register_supply("held", "unread")
        coverage.register_supply("local-proof", "dispatchable", direct=True, at=T0)
        coverage.claim_supply("local-proof")
        coverage.record_outage(
            started_at=T0,
            ended_at="2026-01-01T00:01:30+00:00",
            reason="not_acquired",
        )
        report = coverage.report()
        self.assertEqual(report["supply_status"]["unacquired"], 1)
        self.assertEqual(report["supply_status"]["unread"], 1)
        self.assertEqual(report["supply_status"]["in_progress"], 1)
        self.assertEqual(report["direct_supply"], 1)
        self.assertEqual(report["outages"][0]["seconds"], 90)
        self.assertFalse(report["items"][2]["enqueued"])

    @acceptance("S10")
    def test_offline_s10_dispatch_bound_and_undated_clue_is_not_annual_stock(self):
        coverage = Coverage()
        coverage.register_supply("annual-1", "dispatchable", annual=True)
        coverage.register_supply("annual-2", "dispatchable", annual=True)
        coverage.register_supply("undated-clue", "dispatchable", annual=False)
        bound = coverage.dispatch_limit(
            demand=5, capacity=4, resources=3, service_limit=2, replenishment_delay=12
        )
        self.assertEqual(bound["available"], 2)
        self.assertEqual(bound["upper_bound"], 2)
        self.assertEqual(bound["shortage"], 3)
        self.assertEqual(bound["replenishment_delay"], 12)
        coverage.claim_supply("annual-1")
        coverage.register_supply("annual-1", "dispatchable")
        coverage.claim_supply("annual-1", redispatch=True)
        bound = coverage.dispatch_limit(
            demand=1, capacity=1, resources=1, service_limit=1
        )
        self.assertEqual(bound["first_dispatch"], 1)
        self.assertEqual(bound["redispatch"], 1)


if __name__ == "__main__":
    unittest.main()
