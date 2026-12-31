from __future__ import annotations

import copy
import unittest
from decimal import Decimal

from creeperman.execution import QueryProgress
from creeperman.selection import Selection
from tests.support import acceptance


class SelectionTests(unittest.TestCase):
    @acceptance("Q04")
    def test_offline_q04_exploration_needs_no_gap_parent_or_earnings(self):
        choice = Selection().choose(
            {
                "strategies": [
                    {"id": "new-language", "query": "annuaire logiciel", "predicted_score": 2},
                    {"id": "new-catalog", "query": "1999 websites", "predicted_score": 1},
                ]
            },
            {},
            {},
        )
        self.assertEqual(choice.kind, "explore")
        self.assertEqual(choice.strategy_id, "new-language")
        self.assertTrue(choice.executable)
        self.assertNotIn("parent_card", choice.detail)

    @acceptance("A02")
    def test_offline_a02_supplement_is_specific_and_coverage_is_per_host_year(self):
        gaps = [
            {"id": "vague", "host": "vague.example", "year": 1999},
            {
                "id": "covered-1999",
                "host": "alpha.example",
                "year": 1999,
                "source_id": "magazine",
                "location": "p9",
                "missing": ["year"],
                "action": "read same issue bibliography",
                "covered": True,
            },
            {
                "id": "needed-2000",
                "host": "alpha.example",
                "year": 2000,
                "source_id": "magazine",
                "location": "p12 footnote",
                "missing": ["year"],
                "action": "read dated footnote",
            },
        ]
        choice = Selection().choose({}, gaps, {})
        self.assertEqual(choice.kind, "supplement")
        self.assertEqual(choice.gap_id, "needed-2000")
        self.assertEqual(choice.missing, ("year",))
        self.assertEqual(choice.year, 2000)

    @acceptance("S02")
    def test_offline_s02_actual_feedback_changes_choice_without_changing_facts(self):
        snapshot = {
            "strategies": [
                {"id": "predicted", "query": "broad", "predicted_score": 100},
                {"id": "productive", "query": "specific", "predicted_score": 1},
            ]
        }
        original = copy.deepcopy(snapshot)
        feedback = {
            "strategies": {
                "predicted": {"net_eed": Decimal("0"), "cost": Decimal("4")},
                "productive": {"net_eed": Decimal("3"), "cost": Decimal("1")},
            }
        }
        choice = Selection().choose(snapshot, {}, feedback)
        self.assertEqual(choice.strategy_id, "productive")
        self.assertEqual(choice.actual_score, Decimal("2"))
        self.assertEqual(snapshot, original)

        # A deep-page failure constrains only that range; it is not an empty answer.
        progress = QueryProgress("alpha.example", (1999,))
        progress.record_request(
            "drill-deep", {"page": 99}, at="2026-01-01T00:00:00+00:00"
        )
        progress.record_response(
            "response/deep-99",
            item_count=0,
            failure="transient",
            unread=({"page": 100},),
        )
        self.assertFalse(progress.finish())
        self.assertFalse(progress.negative)
        self.assertEqual(len(progress.unread), 1)


if __name__ == "__main__":
    unittest.main()
