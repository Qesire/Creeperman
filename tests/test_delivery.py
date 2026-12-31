from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from creeperman.delivery import (
    DELIVERY_CAPABILITIES,
    PROTOCOL,
    CapabilityMismatchError,
    Delivery,
    Endpoint,
    FileReceiptStore,
    MemoryReceiptStore,
    ProtocolMismatchError,
    Receipt,
    ReceiptStoreError,
    ReceiptWriteError,
    Segment,
    SegmentIntegrityError,
    UnknownSegmentError,
    negotiate,
    plan_segments,
    run_heartbeat,
)
from tests.support import acceptance


class CountingReceiptStore(MemoryReceiptStore):
    def __init__(self):
        super().__init__()
        self.writes = 0

    def write(self, receipt):
        super().write(receipt)
        self.writes += 1


class FailingReceiptStore:
    def __init__(self, delegate, *, persist_before_failure=False):
        self.delegate = delegate
        self.persist_before_failure = persist_before_failure
        self.fail = True

    def load(self, delivery_id):
        return self.delegate.load(delivery_id)

    def write(self, receipt):
        if self.persist_before_failure:
            self.delegate.write(receipt)
        if self.fail:
            raise OSError(13, "simulated formal receipt write failure")
        self.delegate.write(receipt)


class SegmentRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.segments = plan_segments("delivery-A", b"abcdefgh", 3)

    @acceptance("F06")
    def test_absolute_ranges_sha256_and_receipt_describe_same_bytes(self):
        self.assertEqual([(0, 3), (3, 6), (6, 8)], [(s.start, s.end) for s in self.segments])
        store = MemoryReceiptStore()
        delivery = Delivery.local(self.segments, store)

        receipt = delivery.receive(self.segments[1])

        self.assertEqual(Receipt("delivery-A", 3, 6, hashlib.sha256(b"def").hexdigest()), receipt)
        self.assertEqual((self.segments[0], self.segments[2]), delivery.recover())

    @acceptance("F06")
    def test_out_of_order_and_duplicate_receipts_do_not_duplicate_signed_ranges(self):
        store = CountingReceiptStore()
        delivery = Delivery.local(self.segments, store)

        first = delivery.receive(self.segments[2])
        second = delivery.receive(self.segments[0])
        duplicate = delivery.receive(self.segments[2])

        self.assertEqual(first, duplicate)
        self.assertNotEqual(first, second)
        self.assertEqual(2, store.writes)
        self.assertEqual((self.segments[1],), delivery.recover())

        damaged_duplicate = Segment.from_bytes("delivery-A", 6, b"XX")
        self.assertEqual(first, delivery.receive(damaged_duplicate))
        self.assertEqual(2, store.writes)
        self.assertEqual((self.segments[1],), delivery.recover())

    @acceptance("F06")
    def test_recover_returns_only_missing_and_bad_segments(self):
        delivery = Delivery.local(self.segments, MemoryReceiptStore())
        delivery.receive(self.segments[0])
        damaged = Segment(
            self.segments[1].delivery_id,
            self.segments[1].start,
            self.segments[1].end,
            self.segments[1].sha256,
            b"BAD",
        )
        with self.assertRaises(SegmentIntegrityError):
            delivery.receive(damaged, attempted_at="2026-12-31T01:00:00Z")
        delivery.receive(self.segments[2])

        self.assertEqual((self.segments[1],), delivery.recover())
        delivery.receive(self.segments[1])
        self.assertEqual((), delivery.recover())

    @acceptance("F06")
    def test_bad_segment_does_not_block_an_unrelated_delivery(self):
        store = MemoryReceiptStore()
        damaged_delivery = Delivery.local(self.segments, store)
        other_segment = Segment.from_bytes("delivery-B", 0, b"independent")
        other_delivery = Delivery.local((other_segment,), store)
        damaged = Segment("delivery-A", 0, 3, self.segments[0].sha256, b"bad")

        with self.assertRaises(SegmentIntegrityError):
            damaged_delivery.receive(damaged)

        self.assertEqual(Receipt.for_segment(other_segment), other_delivery.receive(other_segment))
        self.assertEqual((), other_delivery.recover())
        self.assertEqual((self.segments[0], self.segments[1], self.segments[2]), damaged_delivery.recover())

    @acceptance("F06")
    def test_restart_checks_persisted_receipt_before_recovering(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = FileReceiptStore(temporary)
            Delivery.local(self.segments, store).receive(self.segments[0])

            restarted = Delivery.local(self.segments, store)
            self.assertEqual((self.segments[1], self.segments[2]), restarted.recover())
            duplicate = restarted.receive(self.segments[0])

            self.assertEqual(Receipt.for_segment(self.segments[0]), duplicate)
            self.assertEqual(1, len(list(Path(temporary).rglob("*.json"))))

    @acceptance("F06")
    def test_status_keeps_first_blocking_time_and_pending_occupancy(self):
        delivery = Delivery.local(self.segments, MemoryReceiptStore())
        delivery.recover(observed_at="2026-12-31T01:00:00Z")
        delivery.receive(self.segments[0])

        blocked = delivery.status(observed_at="2026-12-31T02:00:00Z")
        self.assertEqual("2026-12-31T01:00:00Z", blocked.first_blocked_at)
        self.assertEqual(((3, 6), (6, 8)), blocked.pending_ranges)
        self.assertEqual(5, blocked.pending_bytes)
        self.assertEqual(3, blocked.acknowledged_bytes)

        delivery.receive(self.segments[1])
        delivery.receive(self.segments[2])
        complete = delivery.status()
        self.assertEqual((), complete.pending_ranges)
        self.assertEqual(0, complete.pending_bytes)
        self.assertEqual("2026-12-31T01:00:00Z", complete.first_blocked_at)

    @acceptance("F06")
    def test_unknown_wrong_delivery_and_overlapping_ranges_are_rejected(self):
        delivery = Delivery.local(self.segments, MemoryReceiptStore())
        with self.assertRaises(UnknownSegmentError):
            delivery.receive(Segment.from_bytes("delivery-A", 1, b"x"))
        with self.assertRaises(UnknownSegmentError):
            delivery.receive(Segment.from_bytes("delivery-B", 0, b"abc"))
        overlap = Segment.from_bytes("delivery-A", 2, b"overlap")
        with self.assertRaises(ValueError):
            Delivery.local((self.segments[0], overlap), MemoryReceiptStore())

    @acceptance("F06")
    def test_unreadable_original_receipt_is_an_error_not_a_resend_decision(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = FileReceiptStore(temporary)
            delivery = Delivery.local(self.segments, store)
            delivery.receive(self.segments[0])
            receipt_path = next(Path(temporary).rglob("*.json"))
            receipt_path.write_text(json.dumps({"delivery_id": "delivery-A"}), encoding="utf-8")

            with self.assertRaises(ReceiptStoreError):
                delivery.recover()


class FormalReceiptAndHeartbeatTests(unittest.TestCase):
    def setUp(self):
        self.segment = Segment.from_bytes("delivery-formal", 40, b"result")

    @acceptance("F10", "F06")
    def test_failed_formal_receipt_write_is_explicit_and_remains_pending(self):
        store = FailingReceiptStore(MemoryReceiptStore())
        delivery = Delivery.local((self.segment,), store)

        with self.assertRaises(ReceiptWriteError) as raised:
            delivery.receive(self.segment, attempted_at="2026-12-31T03:00:00Z")

        self.assertEqual(Receipt.for_segment(self.segment), raised.exception.receipt)
        self.assertEqual((self.segment,), delivery.recover())
        self.assertEqual("2026-12-31T03:00:00Z", delivery.status().first_blocked_at)
        store.fail = False
        delivery.receive(self.segment)
        self.assertEqual((), delivery.recover())

    @acceptance("F10", "F06")
    def test_recovery_checks_original_result_when_receipt_write_reports_failure_after_persist(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = FailingReceiptStore(FileReceiptStore(temporary), persist_before_failure=True)
            delivery = Delivery.local((self.segment,), store)

            with self.assertRaises(ReceiptWriteError):
                delivery.receive(self.segment)

            self.assertEqual((), delivery.recover())
            restarted = Delivery.local((self.segment,), store.delegate)
            self.assertEqual((), restarted.recover())

    @acceptance("F10")
    def test_windows_sharing_conflict_has_bounded_retries_alerts_and_business_continues(self):
        attempts = []

        def locked_heartbeat():
            attempts.append(1)
            raise PermissionError(13, "simulated Windows sharing violation", "heartbeat.json")

        result = run_heartbeat(locked_heartbeat, max_attempts=4)
        self.assertFalse(result.ok)
        self.assertEqual(4, result.attempts)
        self.assertEqual(4, len(attempts))
        self.assertEqual([1, 2, 3, 4], [alert.attempt for alert in result.alerts])

        delivery = Delivery.local((self.segment,), MemoryReceiptStore())
        self.assertEqual(Receipt.for_segment(self.segment), delivery.receive(self.segment))
        self.assertEqual((), delivery.recover())

    @acceptance("F10")
    def test_heartbeat_stops_retrying_after_success(self):
        attempts = []

        def heartbeat():
            attempts.append(1)
            if len(attempts) < 3:
                raise OSError("temporarily occupied")

        result = run_heartbeat(heartbeat, max_attempts=5)
        self.assertTrue(result.ok)
        self.assertEqual(3, result.attempts)
        self.assertEqual(3, len(attempts))
        self.assertEqual(2, len(result.alerts))
        with self.assertRaises(ValueError):
            run_heartbeat(heartbeat, max_attempts=0)
        with self.assertRaises(ValueError):
            run_heartbeat(None)


class NegotiationTests(unittest.TestCase):
    def setUp(self):
        self.segment = Segment.from_bytes("delivery-negotiated", 0, b"local bytes")
        self.sender = Endpoint("worker-A", DELIVERY_CAPABILITIES, (PROTOCOL,))
        self.receiver = Endpoint("controller-B", DELIVERY_CAPABILITIES, (PROTOCOL,))

    @acceptance("V03")
    def test_cross_machine_delivery_negotiates_identity_capability_and_protocol(self):
        negotiated = Delivery.remote(
            (self.segment,), MemoryReceiptStore(), self.sender, self.receiver
        )
        self.assertEqual("worker-A", negotiated.negotiation.sender_identity)
        self.assertEqual("controller-B", negotiated.negotiation.receiver_identity)
        self.assertEqual(PROTOCOL, negotiated.negotiation.protocol)
        self.assertEqual(DELIVERY_CAPABILITIES, negotiated.negotiation.capabilities)

        future_and_current = Endpoint(
            "controller-B", DELIVERY_CAPABILITIES, ("creeperman.delivery.v99", PROTOCOL)
        )
        session = negotiate(self.sender, future_and_current)
        self.assertEqual(PROTOCOL, session.protocol)

    @acceptance("V03")
    def test_missing_capability_rejects_only_work_requiring_that_capability(self):
        limited = Endpoint("worker-without-recovery", {"sha256"}, (PROTOCOL,))
        with self.assertRaises(CapabilityMismatchError):
            negotiate(self.sender, limited)

        local = Delivery.local((self.segment,), MemoryReceiptStore())
        self.assertEqual(Receipt.for_segment(self.segment), local.receive(self.segment))

    @acceptance("V03")
    def test_unknown_protocol_rejects_incompatible_remote_delivery_but_not_local_read(self):
        unknown = Endpoint("future-worker", DELIVERY_CAPABILITIES, ("creeperman.delivery.v99",))
        with self.assertRaises(ProtocolMismatchError):
            Delivery.remote((self.segment,), MemoryReceiptStore(), unknown, self.receiver)

        local = Delivery.local((self.segment,), MemoryReceiptStore())
        self.assertIsNone(local.negotiation)
        self.assertEqual(Receipt.for_segment(self.segment), local.receive(self.segment))
        self.assertEqual((), local.recover())

    @acceptance("V03")
    def test_directory_like_identity_does_not_determine_protocol_compatibility(self):
        directory_named_old = Endpoint("C:/old/v99", DELIVERY_CAPABILITIES, (PROTOCOL,))
        session = negotiate(directory_named_old, self.receiver)
        self.assertEqual("C:/old/v99", session.sender_identity)
        self.assertEqual(PROTOCOL, session.protocol)


class InputValidationTests(unittest.TestCase):
    @acceptance("F06", "V03")
    def test_malformed_segments_plans_and_endpoints_are_rejected(self):
        valid = Segment.from_bytes("delivery-validation", 0, b"abc")
        invalid_segments = (
            {"delivery_id": "", "start": 0, "end": 0, "sha256": "0" * 64, "data": b""},
            {"delivery_id": "d", "start": -1, "end": 0, "sha256": "0" * 64, "data": b""},
            {"delivery_id": "d", "start": 0, "end": 2, "sha256": "0" * 64, "data": b"abc"},
            {"delivery_id": "d", "start": 0, "end": 3, "sha256": "bad", "data": b"abc"},
            {"delivery_id": "d", "start": 0, "end": 3, "sha256": "0" * 64, "data": bytearray(b"abc")},
        )
        for values in invalid_segments:
            with self.subTest(values=values), self.assertRaises(ValueError):
                Segment(**values)
        for size in (0, -1, True, 1.5):
            with self.subTest(size=size), self.assertRaises(ValueError):
                plan_segments("d", b"abc", size)
        with self.assertRaises(ValueError):
            plan_segments("d", "not bytes", 2)
        with self.assertRaises(ValueError):
            Endpoint("", DELIVERY_CAPABILITIES, (PROTOCOL,))
        with self.assertRaises(ValueError):
            Endpoint("e", DELIVERY_CAPABILITIES, ())
        with self.assertRaises(ValueError):
            Delivery.local((valid, valid), MemoryReceiptStore())


if __name__ == "__main__":
    unittest.main()
