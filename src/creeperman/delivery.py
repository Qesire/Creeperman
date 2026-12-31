from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Protocol

PROTOCOL = "creeperman.delivery.v1"
SUPPORTED_PROTOCOLS = (PROTOCOL,)
DELIVERY_CAPABILITIES = frozenset({"absolute-ranges", "sha256", "receipts", "recovery"})
_SHA256 = re.compile(r"[0-9a-f]{64}")


class DeliveryError(Exception):
    pass


class NegotiationError(DeliveryError):
    pass


class ProtocolMismatchError(NegotiationError):
    pass


class CapabilityMismatchError(NegotiationError):
    pass


class SegmentError(DeliveryError):
    pass


class SegmentIntegrityError(SegmentError):
    pass


class UnknownSegmentError(SegmentError):
    pass


class ReceiptStoreError(DeliveryError):
    pass


class ReceiptWriteError(ReceiptStoreError):
    def __init__(self, receipt: Receipt):
        self.receipt = receipt
        super().__init__(
            f"formal receipt for {receipt.delivery_id} [{receipt.start}, {receipt.end}) "
            "was not confirmed; the segment remains pending"
        )


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")
    return value


def _strings(value: Iterable[str], name: str, *, nonempty: bool = True) -> tuple[str, ...]:
    if isinstance(value, (str, bytes)):
        raise ValueError(f"{name} must be an iterable of strings")
    try:
        items = tuple(value)
    except TypeError as error:
        raise ValueError(f"{name} must be an iterable of strings") from error
    if nonempty and not items:
        raise ValueError(f"{name} must not be empty")
    if any(not isinstance(item, str) or not item.strip() for item in items):
        raise ValueError(f"{name} must contain only nonempty strings")
    if len(set(items)) != len(items):
        raise ValueError(f"{name} must not contain duplicates")
    return items


def _digest(value: Any, name: str = "sha256") -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise ValueError(f"{name} must be 64 lowercase hexadecimal characters")
    return value


def _range(start: Any, end: Any) -> tuple[int, int]:
    if type(start) is not int or type(end) is not int or start < 0 or end < start:
        raise ValueError("segment range must be a nonnegative absolute half-open range")
    return start, end


@dataclass(frozen=True)
class Endpoint:
    identity: str
    capabilities: frozenset[str]
    protocols: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "identity", _text(self.identity, "identity"))
        capabilities = _strings(self.capabilities, "capabilities", nonempty=False)
        protocols = _strings(self.protocols, "protocols")
        object.__setattr__(self, "capabilities", frozenset(capabilities))
        object.__setattr__(self, "protocols", protocols)


@dataclass(frozen=True)
class Negotiation:
    sender_identity: str
    receiver_identity: str
    protocol: str
    capabilities: frozenset[str]

    def __post_init__(self) -> None:
        _text(self.sender_identity, "sender_identity")
        _text(self.receiver_identity, "receiver_identity")
        _text(self.protocol, "protocol")
        object.__setattr__(
            self,
            "capabilities",
            frozenset(_strings(self.capabilities, "capabilities", nonempty=False)),
        )


def negotiate(
    sender: Endpoint,
    receiver: Endpoint,
    required_capabilities: Iterable[str] = DELIVERY_CAPABILITIES,
) -> Negotiation:
    if not isinstance(sender, Endpoint) or not isinstance(receiver, Endpoint):
        raise ValueError("sender and receiver must be Endpoint instances")
    required = frozenset(_strings(required_capabilities, "required_capabilities", nonempty=False))
    for endpoint in (sender, receiver):
        missing = sorted(required - endpoint.capabilities)
        if missing:
            raise CapabilityMismatchError(
                f"{endpoint.identity} lacks required capabilities: {', '.join(missing)}"
            )
    receiver_protocols = set(receiver.protocols)
    compatible = [
        protocol
        for protocol in sender.protocols
        if protocol in SUPPORTED_PROTOCOLS and protocol in receiver_protocols
    ]
    if not compatible:
        raise ProtocolMismatchError("no supported protocol is shared by both endpoints")
    return Negotiation(
        sender_identity=sender.identity,
        receiver_identity=receiver.identity,
        protocol=compatible[0],
        capabilities=required,
    )


@dataclass(frozen=True)
class Segment:
    delivery_id: str
    start: int
    end: int
    sha256: str
    data: bytes

    def __post_init__(self) -> None:
        object.__setattr__(self, "delivery_id", _text(self.delivery_id, "delivery_id"))
        _range(self.start, self.end)
        if not isinstance(self.data, bytes):
            raise ValueError("segment data must be bytes")
        if self.end != self.start + len(self.data):
            raise ValueError("segment end must equal start plus the byte length")
        object.__setattr__(self, "sha256", _digest(self.sha256))

    @classmethod
    def from_bytes(cls, delivery_id: str, start: int, data: bytes) -> Segment:
        if not isinstance(data, bytes):
            raise ValueError("segment data must be bytes")
        return cls(
            delivery_id=delivery_id,
            start=start,
            end=start + len(data),
            sha256=hashlib.sha256(data).hexdigest(),
            data=data,
        )


@dataclass(frozen=True)
class Receipt:
    delivery_id: str
    start: int
    end: int
    sha256: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "delivery_id", _text(self.delivery_id, "delivery_id"))
        _range(self.start, self.end)
        object.__setattr__(self, "sha256", _digest(self.sha256))

    @classmethod
    def for_segment(cls, segment: Segment) -> Receipt:
        if not isinstance(segment, Segment):
            raise ValueError("segment must be a Segment")
        return cls(segment.delivery_id, segment.start, segment.end, segment.sha256)


def plan_segments(delivery_id: str, data: bytes, segment_size: int) -> tuple[Segment, ...]:
    _text(delivery_id, "delivery_id")
    if not isinstance(data, bytes):
        raise ValueError("data must be bytes")
    if type(segment_size) is not int or segment_size < 1:
        raise ValueError("segment_size must be a positive integer")
    if not data:
        return (Segment.from_bytes(delivery_id, 0, b""),)
    return tuple(
        Segment.from_bytes(delivery_id, start, data[start : start + segment_size])
        for start in range(0, len(data), segment_size)
    )


class ReceiptStore(Protocol):
    def load(self, delivery_id: str) -> tuple[Receipt, ...]:
        ...

    def write(self, receipt: Receipt) -> None:
        ...


class MemoryReceiptStore:
    def __init__(self) -> None:
        self._deliveries: dict[str, dict[tuple[int, int], Receipt]] = {}

    def load(self, delivery_id: str) -> tuple[Receipt, ...]:
        _text(delivery_id, "delivery_id")
        receipts = self._deliveries.get(delivery_id, {})
        return tuple(sorted(receipts.values(), key=lambda receipt: (receipt.start, receipt.end)))

    def write(self, receipt: Receipt) -> None:
        if not isinstance(receipt, Receipt):
            raise ValueError("receipt must be a Receipt")
        receipts = self._deliveries.setdefault(receipt.delivery_id, {})
        key = (receipt.start, receipt.end)
        previous = receipts.get(key)
        if previous is not None and previous != receipt:
            raise ReceiptStoreError("a different receipt already exists for this range")
        receipts[key] = receipt


def _receipt_dict(receipt: Receipt) -> dict[str, Any]:
    return {
        "delivery_id": receipt.delivery_id,
        "start": receipt.start,
        "end": receipt.end,
        "sha256": receipt.sha256,
    }


def _parse_receipt(data: Any) -> Receipt:
    if not isinstance(data, dict) or set(data) != {"delivery_id", "start", "end", "sha256"}:
        raise ReceiptStoreError("receipt journal contains an invalid record")
    try:
        return Receipt(**data)
    except ValueError as error:
        raise ReceiptStoreError("receipt journal contains an invalid record") from error


class FileReceiptStore:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _directory(self, delivery_id: str) -> Path:
        identity = hashlib.sha256(delivery_id.encode("utf-8")).hexdigest()
        return self.root / identity

    def _path(self, receipt: Receipt) -> Path:
        name = f"{receipt.start}-{receipt.end}-{receipt.sha256}.json"
        return self._directory(receipt.delivery_id) / name

    def load(self, delivery_id: str) -> tuple[Receipt, ...]:
        _text(delivery_id, "delivery_id")
        directory = self._directory(delivery_id)
        if not directory.exists():
            return ()
        if not directory.is_dir():
            raise ReceiptStoreError("receipt journal location is not a directory")
        receipts: dict[tuple[int, int], Receipt] = {}
        for path in sorted(directory.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as error:
                raise ReceiptStoreError(f"cannot read receipt journal {path}") from error
            receipt = _parse_receipt(data)
            if receipt.delivery_id != delivery_id:
                raise ReceiptStoreError("receipt journal delivery identity mismatch")
            key = (receipt.start, receipt.end)
            previous = receipts.get(key)
            if previous is not None and previous != receipt:
                raise ReceiptStoreError("receipt journal contains conflicting ranges")
            receipts[key] = receipt
        return tuple(sorted(receipts.values(), key=lambda receipt: (receipt.start, receipt.end)))

    def write(self, receipt: Receipt) -> None:
        if not isinstance(receipt, Receipt):
            raise ValueError("receipt must be a Receipt")
        path = self._path(receipt)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=path.parent,
                prefix=".receipt-",
                suffix=".tmp",
                delete=False,
            ) as destination:
                temporary = destination.name
                json.dump(_receipt_dict(receipt), destination, sort_keys=True, separators=(",", ":"))
                destination.write("\n")
                destination.flush()
                os.fsync(destination.fileno())
            os.replace(temporary, path)
            temporary = None
        finally:
            if temporary is not None:
                Path(temporary).unlink(missing_ok=True)


@dataclass(frozen=True)
class DeliveryStatus:
    delivery_id: str
    acknowledged_ranges: tuple[tuple[int, int], ...]
    pending_ranges: tuple[tuple[int, int], ...]
    acknowledged_bytes: int
    pending_bytes: int
    first_blocked_at: str | None


class Delivery:
    def __init__(
        self,
        segments: Iterable[Segment],
        receipt_store: ReceiptStore,
        *,
        negotiation: Negotiation | None = None,
    ):
        try:
            planned = tuple(segments)
        except TypeError as error:
            raise ValueError("segments must be an iterable of Segment instances") from error
        if not planned or any(not isinstance(segment, Segment) for segment in planned):
            raise ValueError("segments must be a nonempty iterable of Segment instances")
        if not callable(getattr(receipt_store, "load", None)) or not callable(
            getattr(receipt_store, "write", None)
        ):
            raise ValueError("receipt_store must provide load and write")
        if negotiation is not None and not isinstance(negotiation, Negotiation):
            raise ValueError("negotiation must be a Negotiation or None")
        delivery_id = planned[0].delivery_id
        if any(segment.delivery_id != delivery_id for segment in planned):
            raise ValueError("all segments must have the same delivery_id")
        ordered = tuple(sorted(planned, key=lambda segment: (segment.start, segment.end)))
        if len({(segment.start, segment.end) for segment in ordered}) != len(ordered):
            raise ValueError("segment ranges must be unique")
        for previous, current in zip(ordered, ordered[1:]):
            if current.start < previous.end:
                raise ValueError("segment ranges must not overlap")
        self._segments = ordered
        self._by_range = {(segment.start, segment.end): segment for segment in ordered}
        self._store = receipt_store
        self._delivery_id = delivery_id
        self._negotiation = negotiation
        self._bad: set[tuple[int, int]] = set()
        self._first_blocked_at: str | None = None

    @classmethod
    def local(cls, segments: Iterable[Segment], receipt_store: ReceiptStore) -> Delivery:
        return cls(segments, receipt_store)

    @classmethod
    def remote(
        cls,
        segments: Iterable[Segment],
        receipt_store: ReceiptStore,
        sender: Endpoint,
        receiver: Endpoint,
        required_capabilities: Iterable[str] = DELIVERY_CAPABILITIES,
    ) -> Delivery:
        session = negotiate(sender, receiver, required_capabilities)
        return cls(segments, receipt_store, negotiation=session)

    @property
    def delivery_id(self) -> str:
        return self._delivery_id

    @property
    def negotiation(self) -> Negotiation | None:
        return self._negotiation

    def _note_blocked(self, observed_at: str | None) -> None:
        if observed_at is not None:
            _text(observed_at, "observed_at")
            if self._first_blocked_at is None:
                self._first_blocked_at = observed_at

    def _receipts(self) -> dict[tuple[int, int], Receipt]:
        receipts = self._store.load(self._delivery_id)
        if not isinstance(receipts, (tuple, list)):
            raise ReceiptStoreError("receipt store load must return a tuple or list")
        result: dict[tuple[int, int], Receipt] = {}
        for receipt in receipts:
            if not isinstance(receipt, Receipt) or receipt.delivery_id != self._delivery_id:
                raise ReceiptStoreError("receipt store returned a different delivery")
            key = (receipt.start, receipt.end)
            expected = self._by_range.get(key)
            if expected is None or receipt.sha256 != expected.sha256:
                raise ReceiptStoreError("receipt does not match the planned segment")
            previous = result.get(key)
            if previous is not None and previous != receipt:
                raise ReceiptStoreError("receipt store returned conflicting receipts")
            result[key] = receipt
        return result

    def receive(self, segment: Segment, *, attempted_at: str | None = None) -> Receipt:
        if not isinstance(segment, Segment):
            raise ValueError("segment must be a Segment")
        if segment.delivery_id != self._delivery_id:
            raise UnknownSegmentError("segment belongs to a different delivery")
        key = (segment.start, segment.end)
        expected = self._by_range.get(key)
        if expected is None:
            raise UnknownSegmentError("segment range is not part of this delivery")
        # A retry must first respect the original durable result.  In particular,
        # a damaged duplicate cannot revoke a valid receipt or cause another send.
        receipts = self._receipts()
        if key in receipts:
            self._bad.discard(key)
            return receipts[key]
        actual_digest = hashlib.sha256(segment.data).hexdigest()
        if segment.sha256 != expected.sha256 or actual_digest != segment.sha256:
            self._bad.add(key)
            self._note_blocked(attempted_at)
            raise SegmentIntegrityError("segment sha256 does not match its declared absolute range")
        receipt = Receipt.for_segment(expected)
        try:
            self._store.write(receipt)
        except Exception as error:
            self._note_blocked(attempted_at)
            raise ReceiptWriteError(receipt) from error
        self._bad.discard(key)
        return receipt

    def _pending(self) -> tuple[tuple[Segment, ...], dict[tuple[int, int], Receipt]]:
        receipts = self._receipts()
        pending = tuple(
            segment
            for segment in self._segments
            if (segment.start, segment.end) in self._bad
            or (segment.start, segment.end) not in receipts
        )
        return pending, receipts

    def recover(self, *, observed_at: str | None = None) -> tuple[Segment, ...]:
        pending, _ = self._pending()
        if pending:
            self._note_blocked(observed_at)
        return pending

    def status(self, *, observed_at: str | None = None) -> DeliveryStatus:
        pending, receipts = self._pending()
        if pending:
            self._note_blocked(observed_at)
        acknowledged = tuple(
            (receipt.start, receipt.end)
            for receipt in sorted(receipts.values(), key=lambda receipt: (receipt.start, receipt.end))
        )
        return DeliveryStatus(
            delivery_id=self._delivery_id,
            acknowledged_ranges=acknowledged,
            pending_ranges=tuple((segment.start, segment.end) for segment in pending),
            acknowledged_bytes=sum(end - start for start, end in acknowledged),
            pending_bytes=sum(segment.end - segment.start for segment in pending),
            first_blocked_at=self._first_blocked_at,
        )


@dataclass(frozen=True)
class HeartbeatAlert:
    attempt: int
    max_attempts: int
    error: str


@dataclass(frozen=True)
class HeartbeatResult:
    ok: bool
    attempts: int
    alerts: tuple[HeartbeatAlert, ...]


def run_heartbeat(write: Callable[[], Any], *, max_attempts: int = 3) -> HeartbeatResult:
    if not callable(write):
        raise ValueError("heartbeat write must be callable")
    if type(max_attempts) is not int or max_attempts < 1:
        raise ValueError("max_attempts must be a positive integer")
    alerts: list[HeartbeatAlert] = []
    for attempt in range(1, max_attempts + 1):
        try:
            write()
        except OSError as error:
            alerts.append(HeartbeatAlert(attempt, max_attempts, str(error)))
        else:
            return HeartbeatResult(True, attempt, tuple(alerts))
    return HeartbeatResult(False, max_attempts, tuple(alerts))


__all__ = [
    "CapabilityMismatchError",
    "DELIVERY_CAPABILITIES",
    "Delivery",
    "DeliveryError",
    "DeliveryStatus",
    "Endpoint",
    "FileReceiptStore",
    "HeartbeatAlert",
    "HeartbeatResult",
    "MemoryReceiptStore",
    "Negotiation",
    "NegotiationError",
    "PROTOCOL",
    "ProtocolMismatchError",
    "Receipt",
    "ReceiptStore",
    "ReceiptStoreError",
    "ReceiptWriteError",
    "SUPPORTED_PROTOCOLS",
    "Segment",
    "SegmentError",
    "SegmentIntegrityError",
    "UnknownSegmentError",
    "negotiate",
    "plan_segments",
    "run_heartbeat",
]
