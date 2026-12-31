from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from creeperman.growth import (
    CORE,
    ZERO_REQUEST_REUSE,
    Evidence,
    GrowthEntry,
    HourWindow,
    core_failure_reasons,
    evaluate_growth,
)
from tests.support import acceptance

ORIGIN = datetime(2026, 1, 1, tzinfo=timezone.utc)


def make_window(hour: int, *, mode: str = "real", state: str = "observed", complete: bool = True) -> HourWindow:
    start = ORIGIN + timedelta(hours=hour)
    return HourWindow(
        start=start,
        observed_until=start + (timedelta(hours=1) if complete else timedelta(minutes=30)),
        mode=mode,
        state=state,
    )


def make_entry(window: HourWindow, entry_id: str = "entry", **changes) -> GrowthEntry:
    values = {
        "entry_id": entry_id,
        "host": f"{entry_id}.example.org",
        "year": 1999,
        "publisher": f"publisher-{entry_id}",
        "attempt_id": f"attempt-{entry_id}",
        "first_seen_at": window.start + timedelta(minutes=5),
        "published_at": window.start + timedelta(minutes=20),
        "eed": Decimal("1"),
        "attribution": "resident",
        "mode": window.mode,
        "publisher_previously_known": False,
        "resident_first_card": f"first-{entry_id}",
        "resident_adoption_card": f"adopt-{entry_id}",
        "real_acquisition": True,
        "reader_verified": True,
        "reader_in_scope": True,
        "evidence_replayable": True,
        "frozen_export_consistent": True,
        "request_count": 1,
        "receipt_bytes": 128,
        "on_time": True,
        "cost": Decimal("0.25"),
        "recovery": False,
        "in_baseline": False,
        "in_accumulated": False,
        "first_publication": True,
        "quarantined": False,
    }
    values.update(changes)
    return GrowthEntry(**values)


def evaluate(entries, windows, *, evidence=None):
    return evaluate_growth(entries, windows, origin=ORIGIN, evidence=evidence)


class GrowthWindowTests(unittest.TestCase):
    @acceptance("Q02")
    def test_fixed_hours_are_half_open_and_anchor_does_not_reset(self):
        windows = [make_window(0), make_window(1)]
        first = make_entry(
            windows[0],
            "first",
            first_seen_at=windows[0].start,
            published_at=windows[0].start,
        )
        second = make_entry(
            windows[1],
            "second",
            first_seen_at=windows[0].end,
            published_at=windows[0].end,
        )
        report = evaluate([second, first], list(reversed(windows)))
        replay = evaluate([first, second], windows)
        self.assertEqual(windows[0].start, report.entries[0].window_start)
        self.assertEqual(windows[1].start, report.entries[1].window_start)
        self.assertEqual(Decimal("2"), report.core_eed)
        self.assertEqual(ORIGIN, report.origin)
        self.assertEqual(report.to_dict(), replay.to_dict())

    @acceptance("Q02")
    def test_unaligned_or_overlapping_windows_are_rejected(self):
        unaligned = HourWindow(
            ORIGIN + timedelta(minutes=30),
            ORIGIN + timedelta(hours=2),
            "real",
        )
        with self.assertRaisesRegex(ValueError, "fixed whole hours"):
            evaluate([], [unaligned])
        with self.assertRaisesRegex(ValueError, "must not overlap"):
            evaluate([], [make_window(0), make_window(0)])

    @acceptance("Q02")
    def test_stopped_missing_and_incomplete_windows_remain_unqualified(self):
        for state, complete, expected in (
            ("stopped", True, "stopped"),
            ("missing", True, "missing"),
            ("observed", False, "incomplete"),
        ):
            with self.subTest(expected=expected):
                window = make_window(0, state=state, complete=complete)
                report = evaluate([make_entry(window)], [window])
                self.assertEqual(expected, report.windows[0].status)
                self.assertEqual(Decimal("0"), report.core_eed)
                self.assertEqual("unobserved", report.entries[0].category)
                self.assertFalse(report.qualifying_run)
                self.assertFalse(report.eligible)

    @acceptance("Q02")
    def test_nonadjacent_positive_hours_cannot_be_spliced(self):
        windows = [make_window(0), make_window(2)]
        report = evaluate(
            [make_entry(windows[0], "a"), make_entry(windows[1], "b")],
            windows,
        )
        self.assertEqual(1, report.longest_qualifying_run)
        self.assertFalse(report.qualifying_run)

    @acceptance("Q02")
    def test_incomplete_or_zero_hour_breaks_continuity(self):
        for middle in (make_window(1, complete=False), make_window(1)):
            with self.subTest(middle_status=middle.status):
                entries = [make_entry(make_window(0), "a"), make_entry(make_window(2), "c")]
                if middle.status == "complete":
                    entries.append(make_entry(middle, "b", eed=Decimal("0")))
                windows = [make_window(0), middle, make_window(2)]
                report = evaluate(entries, windows)
                self.assertEqual(1, report.longest_qualifying_run)
                self.assertFalse(report.qualifying_run)

    @acceptance("Q02", "G02")
    def test_two_positive_real_hours_are_structural_but_not_measured_offline(self):
        windows = [make_window(0), make_window(1)]
        report = evaluate(
            [make_entry(windows[0], "a"), make_entry(windows[1], "b")],
            windows,
            evidence=Evidence(correctness="passed", history="passed"),
        )
        self.assertEqual(2, report.longest_qualifying_run)
        self.assertTrue(report.qualifying_run)
        self.assertEqual("passed", report.evidence.correctness)
        self.assertEqual("passed", report.evidence.history)
        self.assertEqual("not_measured", report.evidence.actual_receipts)
        self.assertEqual("not_measured", report.evidence.continuous_growth)
        self.assertFalse(report.eligible)


class GrowthCoreTests(unittest.TestCase):
    @acceptance("Q02")
    def test_new_publisher_resident_cards_acquisition_and_reader_are_required(self):
        window = make_window(0)
        cases = (
            ("publisher_previously_known", True, "publisher_previously_known"),
            ("resident_first_card", None, "missing_resident_first_card"),
            ("resident_adoption_card", None, "missing_resident_adoption_card"),
            ("real_acquisition", False, "acquisition_not_real"),
            ("reader_verified", False, "reader_not_verified"),
            ("reader_in_scope", False, "reader_out_of_scope"),
            ("evidence_replayable", False, "evidence_not_replayable"),
            ("frozen_export_consistent", False, "frozen_export_inconsistent"),
        )
        for field, value, reason in cases:
            with self.subTest(field=field):
                entry = make_entry(window, **{field: value})
                self.assertIn(reason, core_failure_reasons(entry, window))
                report = evaluate([entry], [window])
                self.assertEqual(Decimal("0"), report.core_eed)

    @acceptance("Q02")
    def test_delivery_receipt_timing_cost_and_recovery_are_required(self):
        window = make_window(0)
        cases = (
            ("request_count", 0, "non_positive_requests"),
            ("receipt_bytes", 0, "non_positive_receipt_bytes"),
            ("on_time", False, "late_completion"),
            ("cost", None, "unknown_cost"),
            ("recovery", True, "recovery_attempt"),
        )
        for field, value, reason in cases:
            with self.subTest(field=field):
                entry = make_entry(window, **{field: value})
                self.assertIn(reason, core_failure_reasons(entry, window))
                report = evaluate([entry], [window])
                self.assertEqual(Decimal("0"), report.core_eed)
                self.assertEqual("unqualified_resident", report.entries[0].category)

    @acceptance("Q02")
    def test_baseline_accumulated_and_nonfirst_records_add_no_eed(self):
        window = make_window(0)
        for field, category in (
            ("in_baseline", "already_covered"),
            ("in_accumulated", "already_covered"),
            ("first_publication", "not_first_publication"),
        ):
            with self.subTest(field=field):
                entry = make_entry(window, **{field: field != "first_publication"})
                report = evaluate([entry], [window])
                self.assertEqual(category, report.entries[0].category)
                self.assertEqual(Decimal("0"), report.core_eed)
                self.assertEqual(Decimal("0"), report.entries[0].counted_eed)

    @acceptance("Q02")
    def test_first_discovery_and_publication_must_share_the_hour_for_core(self):
        window = make_window(1)
        entry = make_entry(
            window,
            first_seen_at=window.start - timedelta(microseconds=1),
        )
        report = evaluate([entry], [make_window(0), window])
        self.assertEqual("cross_window", report.entries[0].category)
        self.assertEqual(Decimal("1"), report.attribution_eed["cross_window"])
        self.assertEqual(Decimal("0"), report.core_eed)
        self.assertIn(
            "first_seen_outside_publication_window",
            core_failure_reasons(entry, window),
        )

    @acceptance("Q02")
    def test_known_publisher_is_reported_outside_core(self):
        window = make_window(0)
        report = evaluate(
            [make_entry(window, publisher_previously_known=True)],
            [window],
        )
        self.assertEqual("known_publisher", report.entries[0].category)
        self.assertEqual(Decimal("1"), report.attribution_eed["known_publisher"])
        self.assertEqual(Decimal("0"), report.core_eed)

    @acceptance("Q02")
    def test_zero_request_reuse_is_counted_separately_without_fetching(self):
        window = make_window(0)
        reuse = make_entry(
            window,
            attribution=ZERO_REQUEST_REUSE,
            request_count=0,
            receipt_bytes=0,
            real_acquisition=False,
            cost=None,
            eed=Decimal("2.5"),
        )
        report = evaluate([reuse], [window])
        self.assertEqual(ZERO_REQUEST_REUSE, report.entries[0].category)
        self.assertEqual(Decimal("2.5"), report.zero_request_reuse_eed)
        self.assertEqual(Decimal("0"), report.core_eed)
        self.assertEqual(0, reuse.request_count)
        with self.assertRaisesRegex(ValueError, "request_count=0"):
            make_entry(window, "bad", attribution=ZERO_REQUEST_REUSE, request_count=1)

    @acceptance("Q02")
    def test_all_noncore_attributions_are_separate_and_never_double_counted(self):
        window = make_window(0)
        categories = (
            ZERO_REQUEST_REUSE,
            "assisted",
            "associated",
            "old_source",
            "existing_inventory",
            "delayed",
            "supplemental_evidence",
            "unknown",
        )
        entries = [
            make_entry(
                window,
                category,
                attribution=category,
                request_count=0 if category == ZERO_REQUEST_REUSE else 1,
            )
            for category in categories
        ]
        entries.extend(
            [
                make_entry(
                    window,
                    "quarantined",
                    attribution="quarantined",
                    first_publication=False,
                ),
                make_entry(
                    window,
                    "replacement",
                    attribution="replacement_evidence",
                    first_publication=False,
                ),
            ]
        )
        report = evaluate(entries, [window])
        for category in categories:
            self.assertEqual(Decimal("1"), report.attribution_eed[category])
        self.assertEqual(Decimal("0"), report.attribution_eed["quarantined"])
        self.assertEqual(Decimal("0"), report.attribution_eed["replacement_evidence"])
        self.assertEqual(Decimal("0"), report.attribution_eed[CORE])
        self.assertEqual(len(entries), len(report.entries))

    @acceptance("Q02")
    def test_decimal_eed_is_exact_and_exported_as_decimal_strings(self):
        window = make_window(0)
        report = evaluate(
            [
                make_entry(window, "a", eed=Decimal("0.1")),
                make_entry(window, "b", eed=Decimal("0.2")),
            ],
            [window],
        )
        self.assertEqual(Decimal("0.3"), report.core_eed)
        self.assertEqual("0.3", report.to_dict()["core_eed"])
        self.assertEqual("0.3", report.to_dict()["windows"][0]["core_eed"])


class GrowthEvidenceTests(unittest.TestCase):
    @acceptance("Q02", "G02")
    def test_drill_with_core_shaped_receipts_never_becomes_real_growth(self):
        windows = [make_window(0, mode="drill"), make_window(1, mode="drill")]
        report = evaluate(
            [make_entry(windows[0], "a"), make_entry(windows[1], "b")],
            windows,
            evidence=Evidence(
                correctness="drill_only",
                history="drill_only",
                actual_receipts="drill_only",
            ),
        )
        self.assertEqual(Decimal("0"), report.core_eed)
        self.assertEqual(Decimal("0"), report.longest_qualifying_run)
        self.assertEqual("drill_only", report.evidence.correctness)
        self.assertEqual("drill_only", report.evidence.history)
        self.assertEqual("drill_only", report.evidence.actual_receipts)
        self.assertEqual("drill_only", report.evidence.continuous_growth)
        self.assertFalse(report.eligible)

    @acceptance("G02")
    def test_correctness_history_receipts_and_growth_states_are_independent(self):
        window = make_window(0)
        report = evaluate(
            [make_entry(window)],
            [window],
            evidence=Evidence(correctness="passed", history="failed"),
        )
        self.assertEqual("passed", report.evidence.correctness)
        self.assertEqual("failed", report.evidence.history)
        self.assertEqual("not_measured", report.evidence.actual_receipts)
        self.assertEqual("not_measured", report.evidence.continuous_growth)
        self.assertFalse(report.eligible)
        self.assertEqual(Decimal("1"), report.core_eed)

    @acceptance("G02", "Q02")
    def test_real_and_drill_modes_cannot_be_mixed_within_a_window(self):
        real_window = make_window(0)
        drill_entry = make_entry(real_window, mode="drill")
        with self.assertRaisesRegex(ValueError, "mode differs"):
            evaluate([drill_entry], [real_window])


class GrowthValidationTests(unittest.TestCase):
    @acceptance("Q02")
    def test_invalid_measurements_and_datetimes_are_rejected(self):
        window = make_window(0)
        for changes in (
            {"eed": 0.1},
            {"eed": Decimal("NaN")},
            {"eed": Decimal("-1")},
            {"request_count": True},
            {"receipt_bytes": -1},
            {"cost": float("inf")},
            {"year": True},
            {"first_seen_at": datetime(2026, 1, 1)},
        ):
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    make_entry(window, **changes)

    @acceptance("Q02")
    def test_unwindowed_and_duplicate_first_publications_are_rejected(self):
        window = make_window(0)
        with self.assertRaisesRegex(ValueError, "no containing"):
            evaluate([make_entry(window, published_at=window.end)], [window])
        entries = [
            make_entry(window, "a", host="same.example.org"),
            make_entry(window, "b", host="same.example.org"),
        ]
        with self.assertRaisesRegex(ValueError, "only one first publication"):
            evaluate(entries, [window])
        with self.assertRaisesRegex(ValueError, "entry ids"):
            evaluate([make_entry(window), make_entry(window)], [window])

    @acceptance("G02")
    def test_invalid_evidence_states_are_rejected(self):
        with self.assertRaises(ValueError):
            Evidence(correctness="eligible")
        with self.assertRaises(ValueError):
            Evidence(actual_receipts="passed_offline")


if __name__ == "__main__":
    unittest.main()
