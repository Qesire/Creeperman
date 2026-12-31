from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Iterable, Mapping

HOUR = timedelta(hours=1)
ZERO = Decimal("0")
CORE = "core"
ZERO_REQUEST_REUSE = "zero_request_reuse"
ATTRIBUTIONS = (
    "resident",
    ZERO_REQUEST_REUSE,
    "assisted",
    "associated",
    "old_source",
    "existing_inventory",
    "delayed",
    "supplemental_evidence",
    "replacement_evidence",
    "quarantined",
    "unknown",
)
REPORT_CATEGORIES = (
    CORE,
    ZERO_REQUEST_REUSE,
    "assisted",
    "associated",
    "old_source",
    "existing_inventory",
    "delayed",
    "supplemental_evidence",
    "replacement_evidence",
    "quarantined",
    "unknown",
    "known_publisher",
    "cross_window",
    "unqualified_resident",
    "drill",
    "unobserved",
    "already_covered",
    "not_first_publication",
)


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")
    return value


def _bool(value: Any, name: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"{name} must be a boolean")
    return value


def _nonnegative_int(value: Any, name: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def _decimal(value: Any, name: str, *, optional: bool = False) -> Decimal | None:
    if value is None and optional:
        return None
    if isinstance(value, bool) or isinstance(value, float) or not isinstance(value, (Decimal, str, int)):
        raise ValueError(f"{name} must be a Decimal, decimal string, or integer")
    try:
        result = Decimal(value)
    except Exception as exc:
        raise ValueError(f"{name} must be a valid decimal") from exc
    if not result.is_finite() or result < 0:
        raise ValueError(f"{name} must be finite and nonnegative")
    return result


def _aware(value: Any, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be a timezone-aware datetime")
    return value.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _zero_totals() -> dict[str, Decimal]:
    return {category: ZERO for category in REPORT_CATEGORIES}


@dataclass(frozen=True)
class HourWindow:
    start: datetime
    observed_until: datetime
    mode: str
    state: str = "observed"

    def __post_init__(self) -> None:
        object.__setattr__(self, "start", _aware(self.start, "window.start"))
        object.__setattr__(self, "observed_until", _aware(self.observed_until, "window.observed_until"))
        if self.mode not in {"real", "drill"}:
            raise ValueError("window.mode must be real or drill")
        if self.state not in {"observed", "stopped", "missing"}:
            raise ValueError("window.state must be observed, stopped, or missing")

    @property
    def end(self) -> datetime:
        return self.start + HOUR

    @property
    def status(self) -> str:
        if self.state in {"stopped", "missing"}:
            return self.state
        if self.observed_until < self.end:
            return "incomplete"
        return "complete"


@dataclass(frozen=True)
class GrowthEntry:
    entry_id: str
    host: str
    year: int
    publisher: str
    attempt_id: str
    first_seen_at: datetime
    published_at: datetime
    eed: Decimal | str | int = ZERO
    attribution: str = "resident"
    mode: str = "drill"
    publisher_previously_known: bool = False
    resident_first_card: str | None = None
    resident_adoption_card: str | None = None
    real_acquisition: bool = False
    reader_verified: bool = False
    reader_in_scope: bool = False
    evidence_replayable: bool = False
    frozen_export_consistent: bool = False
    request_count: int = 0
    receipt_bytes: int = 0
    on_time: bool = False
    cost: Decimal | str | int | None = None
    recovery: bool = False
    in_baseline: bool = False
    in_accumulated: bool = False
    first_publication: bool = False
    quarantined: bool = False

    def __post_init__(self) -> None:
        _text(self.entry_id, "entry_id")
        _text(self.host, "host")
        if type(self.year) is not int or not 1 <= self.year <= 9999:
            raise ValueError("year must be a calendar year")
        _text(self.publisher, "publisher")
        _text(self.attempt_id, "attempt_id")
        object.__setattr__(self, "first_seen_at", _aware(self.first_seen_at, "first_seen_at"))
        object.__setattr__(self, "published_at", _aware(self.published_at, "published_at"))
        if self.first_seen_at > self.published_at:
            raise ValueError("first_seen_at must not follow published_at")
        object.__setattr__(self, "eed", _decimal(self.eed, "eed"))
        if self.attribution not in ATTRIBUTIONS:
            raise ValueError(f"unknown attribution: {self.attribution}")
        if self.mode not in {"real", "drill"}:
            raise ValueError("entry.mode must be real or drill")
        for name in (
            "publisher_previously_known",
            "real_acquisition",
            "reader_verified",
            "reader_in_scope",
            "evidence_replayable",
            "frozen_export_consistent",
            "on_time",
            "recovery",
            "in_baseline",
            "in_accumulated",
            "first_publication",
            "quarantined",
        ):
            _bool(getattr(self, name), name)
        for name in ("resident_first_card", "resident_adoption_card"):
            value = getattr(self, name)
            if value is not None:
                _text(value, name)
        _nonnegative_int(self.request_count, "request_count")
        _nonnegative_int(self.receipt_bytes, "receipt_bytes")
        object.__setattr__(self, "cost", _decimal(self.cost, "cost", optional=True))
        if self.attribution == ZERO_REQUEST_REUSE and self.request_count != 0:
            raise ValueError("zero-request reuse must have request_count=0")


@dataclass(frozen=True)
class Evidence:
    correctness: str = "not_run"
    history: str = "not_run"
    actual_receipts: str = "not_measured"

    def __post_init__(self) -> None:
        for name in ("correctness", "history"):
            if getattr(self, name) not in {"not_run", "passed", "failed", "drill_only"}:
                raise ValueError(f"{name} has an invalid evidence state")
        if self.actual_receipts not in {"not_measured", "passed", "failed", "drill_only"}:
            raise ValueError("actual_receipts has an invalid evidence state")


@dataclass(frozen=True)
class EvidenceStatus:
    correctness: str
    history: str
    actual_receipts: str
    continuous_growth: str

    def to_dict(self) -> dict[str, str]:
        return {
            "correctness": self.correctness,
            "history": self.history,
            "actual_receipts": self.actual_receipts,
            "continuous_growth": self.continuous_growth,
        }


@dataclass(frozen=True)
class ClassifiedEntry:
    entry_id: str
    window_start: datetime
    category: str
    counted_eed: Decimal
    core_failure_reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "window_start": _iso(self.window_start),
            "category": self.category,
            "counted_eed": format(self.counted_eed, "f"),
            "core_failure_reasons": list(self.core_failure_reasons),
        }


@dataclass(frozen=True)
class WindowGrowth:
    start: datetime
    end: datetime
    status: str
    mode: str
    attribution_eed: Mapping[str, Decimal]
    entries: tuple[ClassifiedEntry, ...]

    @property
    def core_eed(self) -> Decimal:
        return self.attribution_eed[CORE]

    @property
    def qualifying(self) -> bool:
        return self.status == "complete" and self.mode == "real" and self.core_eed > 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "start": _iso(self.start),
            "end": _iso(self.end),
            "status": self.status,
            "mode": self.mode,
            "core_eed": format(self.core_eed, "f"),
            "attribution_eed": {
                key: format(value, "f") for key, value in self.attribution_eed.items()
            },
            "entries": [entry.to_dict() for entry in self.entries],
        }


@dataclass(frozen=True)
class GrowthReport:
    origin: datetime
    windows: tuple[WindowGrowth, ...]
    entries: tuple[ClassifiedEntry, ...]
    evidence: EvidenceStatus
    attribution_eed: Mapping[str, Decimal]
    longest_qualifying_run: int
    qualifying_run: bool
    eligible: bool

    @property
    def core_eed(self) -> Decimal:
        return self.attribution_eed[CORE]

    @property
    def zero_request_reuse_eed(self) -> Decimal:
        return self.attribution_eed[ZERO_REQUEST_REUSE]

    def to_dict(self) -> dict[str, Any]:
        return {
            "origin": _iso(self.origin),
            "core_eed": format(self.core_eed, "f"),
            "zero_request_reuse_eed": format(self.zero_request_reuse_eed, "f"),
            "attribution_eed": {
                key: format(value, "f") for key, value in self.attribution_eed.items()
            },
            "longest_qualifying_run": self.longest_qualifying_run,
            "qualifying_run": self.qualifying_run,
            "eligible": self.eligible,
            "evidence": self.evidence.to_dict(),
            "windows": [window.to_dict() for window in self.windows],
            "entries": [entry.to_dict() for entry in self.entries],
        }


def core_failure_reasons(entry: GrowthEntry, window: HourWindow) -> tuple[str, ...]:
    if not isinstance(entry, GrowthEntry) or not isinstance(window, HourWindow):
        raise ValueError("core_failure_reasons requires GrowthEntry and HourWindow")
    checks = (
        (window.status == "complete", "window_not_complete"),
        (window.mode == "real", "window_not_real"),
        (entry.mode == "real", "entry_not_real"),
        (entry.attribution == "resident", "non_resident_attribution"),
        (not entry.publisher_previously_known, "publisher_previously_known"),
        (entry.resident_first_card is not None, "missing_resident_first_card"),
        (entry.resident_adoption_card is not None, "missing_resident_adoption_card"),
        (entry.real_acquisition, "acquisition_not_real"),
        (entry.reader_verified, "reader_not_verified"),
        (entry.reader_in_scope, "reader_out_of_scope"),
        (entry.evidence_replayable, "evidence_not_replayable"),
        (entry.frozen_export_consistent, "frozen_export_inconsistent"),
        (entry.request_count > 0, "non_positive_requests"),
        (entry.receipt_bytes > 0, "non_positive_receipt_bytes"),
        (entry.on_time, "late_completion"),
        (entry.cost is not None, "unknown_cost"),
        (not entry.recovery, "recovery_attempt"),
        (not entry.in_baseline, "covered_by_baseline"),
        (not entry.in_accumulated, "covered_by_accumulated"),
        (entry.first_publication, "not_first_publication"),
        (not entry.quarantined and entry.attribution != "quarantined", "quarantined"),
        (window.start <= entry.first_seen_at < window.end, "first_seen_outside_publication_window"),
        (window.start <= entry.published_at < window.end, "publication_outside_window"),
    )
    return tuple(reason for passed, reason in checks if not passed)


def _classification(entry: GrowthEntry, window: HourWindow) -> ClassifiedEntry:
    reasons = core_failure_reasons(entry, window)
    category = entry.attribution
    counted = ZERO
    if window.status != "complete":
        category = "unobserved"
    elif entry.mode == "drill":
        category = "drill"
    elif entry.in_baseline or entry.in_accumulated:
        category = "already_covered"
    elif entry.quarantined or entry.attribution == "quarantined":
        category = "quarantined"
    elif entry.attribution == "replacement_evidence":
        category = "replacement_evidence"
    elif not entry.first_publication:
        category = "not_first_publication"
    elif entry.attribution != "resident":
        counted = entry.eed
        if entry.attribution == ZERO_REQUEST_REUSE and not (
            window.start <= entry.first_seen_at < window.end
        ):
            category = "cross_window"
    elif entry.publisher_previously_known:
        category = "known_publisher"
        counted = entry.eed
    elif not window.start <= entry.first_seen_at < window.end:
        category = "cross_window"
        counted = entry.eed
    elif not reasons:
        category = CORE
        counted = entry.eed
    else:
        category = "unqualified_resident"
        counted = entry.eed
    return ClassifiedEntry(entry.entry_id, window.start, category, counted, reasons)


def _continuity(windows: tuple[WindowGrowth, ...]) -> int:
    longest = 0
    current = 0
    previous: WindowGrowth | None = None
    for window in windows:
        if previous is not None and window.start != previous.end:
            current = 0
        current = current + 1 if window.qualifying else 0
        longest = max(longest, current)
        previous = window
    return longest


def evaluate_growth(
    entries: Iterable[GrowthEntry],
    windows: Iterable[HourWindow],
    *,
    origin: datetime,
    evidence: Evidence | None = None,
) -> GrowthReport:
    origin = _aware(origin, "origin")
    evidence = evidence if evidence is not None else Evidence()
    if not isinstance(evidence, Evidence):
        raise ValueError("evidence must be Evidence")
    window_tuple = tuple(windows)
    if not window_tuple or any(not isinstance(window, HourWindow) for window in window_tuple):
        raise ValueError("windows must be a nonempty iterable of HourWindow")
    window_tuple = tuple(sorted(window_tuple, key=lambda window: window.start))
    for window in window_tuple:
        delta = window.start - origin
        if delta < timedelta(0) or delta % HOUR != timedelta(0):
            raise ValueError("window starts must be fixed whole hours at or after origin")
    for previous, current in zip(window_tuple, window_tuple[1:]):
        if current.start < previous.end:
            raise ValueError("windows must not overlap or repeat")

    entry_tuple = tuple(entries)
    if any(not isinstance(entry, GrowthEntry) for entry in entry_tuple):
        raise ValueError("entries must contain only GrowthEntry")
    if len({entry.entry_id for entry in entry_tuple}) != len(entry_tuple):
        raise ValueError("entry ids must be unique")
    first_publications = [
        (entry.host, entry.year)
        for entry in entry_tuple
        if entry.mode == "real"
        and entry.first_publication
        and not entry.quarantined
        and entry.attribution != "quarantined"
    ]
    if len(first_publications) != len(set(first_publications)):
        raise ValueError("a real host-year can have only one first publication")

    classified_by_window: dict[datetime, list[ClassifiedEntry]] = {
        window.start: [] for window in window_tuple
    }
    for entry in sorted(entry_tuple, key=lambda item: (item.published_at, item.entry_id)):
        matching = [window for window in window_tuple if window.start <= entry.published_at < window.end]
        if not matching:
            raise ValueError(f"entry {entry.entry_id} has no containing publication window")
        window = matching[0]
        if entry.mode != window.mode:
            raise ValueError(f"entry {entry.entry_id} mode differs from its publication window")
        classified_by_window[window.start].append(_classification(entry, window))

    totals = _zero_totals()
    reports: list[WindowGrowth] = []
    all_classified: list[ClassifiedEntry] = []
    for window in window_tuple:
        classified = tuple(classified_by_window[window.start])
        window_totals = _zero_totals()
        for item in classified:
            window_totals[item.category] += item.counted_eed
            totals[item.category] += item.counted_eed
        reports.append(
            WindowGrowth(
                window.start,
                window.end,
                window.status,
                window.mode,
                window_totals,
                classified,
            )
        )
        all_classified.extend(classified)

    report_windows = tuple(reports)
    longest = _continuity(report_windows)
    qualifying_run = longest >= 2
    has_real_complete = any(
        window.status == "complete" and window.mode == "real" for window in report_windows
    )
    has_drill = any(window.mode == "drill" for window in report_windows)
    if evidence.actual_receipts == "failed":
        continuous = "failed"
    elif not has_real_complete:
        continuous = "drill_only" if has_drill else "not_measured"
    elif evidence.actual_receipts != "passed":
        continuous = "not_measured"
    elif (
        qualifying_run
        and evidence.correctness == "passed"
        and evidence.history == "passed"
    ):
        continuous = "eligible"
    else:
        continuous = "not_eligible"
    status = EvidenceStatus(
        evidence.correctness,
        evidence.history,
        evidence.actual_receipts,
        continuous,
    )
    return GrowthReport(
        origin,
        report_windows,
        tuple(all_classified),
        status,
        totals,
        longest,
        qualifying_run,
        continuous == "eligible",
    )


__all__ = [
    "ATTRIBUTIONS",
    "CORE",
    "ZERO_REQUEST_REUSE",
    "ClassifiedEntry",
    "Evidence",
    "EvidenceStatus",
    "GrowthEntry",
    "GrowthReport",
    "HourWindow",
    "WindowGrowth",
    "core_failure_reasons",
    "evaluate_growth",
]
