"""Stable, read-only feedback views derived from actual drill/publication facts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping


def _decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ValueError("invalid numeric amount") from error


def _iso(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    return value


@dataclass
class SourceFact:
    source_id: str
    display_name: str
    publisher_id: str | None = None
    first_seen_at: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ExecutionFact:
    source_id: str
    execution_id: str
    channel: str
    language: str
    cost: Decimal | None
    actual_requests: int
    success: bool
    empty: bool
    duplicate: bool
    unread: int
    candidates: int
    new_sources: int
    triggered_by: str | None
    strategy_id: str | None
    predicted_score: Decimal
    failure: str | None
    receipt_at: str | None


@dataclass(frozen=True)
class PublicationFact:
    host: str
    year: int
    source_id: str
    execution_id: str
    eed: Decimal
    first_published_at: str
    classification: str
    first_seen_at: str | None = None


class Feedback:
    """Aggregate by stable source and execution identities, never display names.

    This class has no dispatcher, executor, or fetch callback.  Recording pure
    feedback therefore cannot create work or change the cost of an old attempt.
    """

    EVENT_KINDS = {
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
    }

    def __init__(self) -> None:
        self._sources: dict[str, SourceFact] = {}
        self._executions: dict[tuple[str, str], ExecutionFact] = {}
        self._publications: dict[tuple[str, int], PublicationFact] = {}
        self._events: list[Mapping[str, Any]] = []
        self._quarantined: set[tuple[str, int]] = set()

    def register_source(
        self,
        source_id: str,
        *,
        display_name: str,
        publisher_id: str | None = None,
        first_seen_at: datetime | str | None = None,
        **metadata: Any,
    ) -> SourceFact:
        seen = _iso(first_seen_at)
        existing = self._sources.get(source_id)
        if existing is None:
            existing = SourceFact(source_id, display_name, publisher_id, seen, dict(metadata))
            self._sources[source_id] = existing
        else:
            existing.display_name = display_name
            if publisher_id is not None:
                existing.publisher_id = publisher_id
            if seen is not None and (existing.first_seen_at is None or seen < existing.first_seen_at):
                existing.first_seen_at = seen
            existing.metadata.update(metadata)
        return existing

    def rename_source(self, source_id: str, display_name: str) -> None:
        self._sources[source_id].display_name = display_name

    def record_execution(
        self,
        *,
        source_id: str,
        execution_id: str,
        channel: str = "offline",
        language: str = "und",
        cost: Decimal | str | int | None = Decimal("0"),
        actual_requests: int = 0,
        success: bool = True,
        empty: bool = False,
        duplicate: bool = False,
        unread: int = 0,
        candidates: int = 0,
        new_sources: int = 0,
        triggered_by: str | None = None,
        strategy_id: str | None = None,
        predicted_score: Decimal | str | int = Decimal("0"),
        failure: str | None = None,
        receipt_at: datetime | str | None = None,
    ) -> ExecutionFact:
        key = (source_id, execution_id)
        if key in self._executions:
            return self._executions[key]
        if source_id not in self._sources:
            self.register_source(source_id, display_name=source_id)
        fact = ExecutionFact(
            source_id=source_id,
            execution_id=execution_id,
            channel=channel,
            language=language,
            cost=_decimal(cost) if cost is not None else None,
            actual_requests=actual_requests,
            success=success,
            empty=empty,
            duplicate=duplicate,
            unread=unread,
            candidates=candidates,
            new_sources=new_sources,
            triggered_by=triggered_by,
            strategy_id=strategy_id,
            predicted_score=_decimal(predicted_score),
            failure=failure,
            receipt_at=_iso(receipt_at),
        )
        self._executions[key] = fact
        return fact

    def record_publication(
        self,
        *,
        host: str,
        year: int,
        source_id: str,
        execution_id: str,
        eed: Decimal | str | int,
        first_published_at: datetime | str,
        classification: str = "first_issue",
        first_seen_at: datetime | str | None = None,
    ) -> PublicationFact:
        key = (host, year)
        if key in self._publications:
            return self._publications[key]
        publication = PublicationFact(
            host=host,
            year=year,
            source_id=source_id,
            execution_id=execution_id,
            eed=_decimal(eed),
            first_published_at=_iso(first_published_at) or "",
            classification=classification,
            first_seen_at=_iso(first_seen_at),
        )
        self._publications[key] = publication
        return publication

    def record_evidence(self, kind: str, **fact: Any) -> Mapping[str, Any]:
        if kind not in self.EVENT_KINDS:
            raise ValueError("unknown evidence classification")
        event = {"kind": kind, **fact}
        self._events.append(event)
        if kind == "quarantine" and "host" in fact and "year" in fact:
            self._quarantined.add((str(fact["host"]), int(fact["year"])))
        return event

    def publication(self, host: str, year: int) -> PublicationFact | None:
        return self._publications.get((host, year))

    def execution(self, source_id: str, execution_id: str) -> ExecutionFact | None:
        return self._executions.get((source_id, execution_id))

    def strategy_stats(self) -> Mapping[str, Mapping[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        for execution in self._executions.values():
            if execution.strategy_id is None:
                continue
            stat = result.setdefault(
                execution.strategy_id,
                {"cost": Decimal("0"), "net_eed": Decimal("0"), "unknown_costs": 0, "executions": 0},
            )
            stat["executions"] += 1
            if execution.cost is None:
                stat["unknown_costs"] += 1
            else:
                stat["cost"] += execution.cost
        for publication in self._publications.values():
            execution = self._executions.get((publication.source_id, publication.execution_id))
            if execution is None or execution.strategy_id is None:
                continue
            result[execution.strategy_id]["net_eed"] += publication.eed
        for stat in result.values():
            stat["marginal_net"] = stat["net_eed"] - stat["cost"]
        return result

    def rank_strategies(self, strategies: Iterable[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
        """Predictions influence ordering only and never become actual revenue."""

        return sorted(
            (dict(strategy) for strategy in strategies),
            key=lambda strategy: _decimal(strategy.get("predicted_score", 0)),
            reverse=True,
        )

    def report(self) -> Mapping[str, Any]:
        known_cost = sum(
            (fact.cost for fact in self._executions.values() if fact.cost is not None),
            Decimal("0"),
        )
        unknown = [
            {"source_id": source_id, "execution_id": execution_id}
            for (source_id, execution_id), fact in self._executions.items()
            if fact.cost is None
        ]
        lifetime_eed = sum((item.eed for item in self._publications.values()), Decimal("0"))
        current_eed = sum(
            (item.eed for key, item in self._publications.items() if key not in self._quarantined),
            Decimal("0"),
        )
        categories: dict[str, dict[str, Any]] = {}

        def category(name: str) -> dict[str, Any]:
            return categories.setdefault(name, {"count": 0, "eed": Decimal("0")})

        for item in self._publications.values():
            stat = category(item.classification)
            stat["count"] += 1
            stat["eed"] += item.eed
        for event in self._events:
            category(str(event["kind"]))["count"] += 1
        unit_cost = (
            known_cost / current_eed
            if current_eed > 0 and not unknown
            else None
        )
        return {
            "independent_sources": len(self._sources),
            "independent_publishers": len(
                {source.publisher_id or source.source_id for source in self._sources.values()}
            ),
            "executions": len(self._executions),
            "actual_requests": sum(fact.actual_requests for fact in self._executions.values()),
            "known_cost": known_cost,
            "unknown_costs": unknown,
            "lifetime_net_eed": lifetime_eed,
            "current_net_eed": current_eed,
            "unit_cost": unit_cost,
            "categories": categories,
            "first_publications": len(self._publications),
            "empty": sum(fact.empty for fact in self._executions.values()),
            "duplicates": sum(fact.duplicate for fact in self._executions.values()),
            "unread": sum(fact.unread for fact in self._executions.values()),
            "failures": sum(not fact.success for fact in self._executions.values()),
        }

    def channel_report(self, channel: str, language: str) -> Mapping[str, Any]:
        executions = [
            fact
            for fact in self._executions.values()
            if fact.channel == channel and fact.language == language
        ]
        keys = {(fact.source_id, fact.execution_id) for fact in executions}
        eed = sum(
            (
                publication.eed
                for publication in self._publications.values()
                if (publication.source_id, publication.execution_id) in keys
            ),
            Decimal("0"),
        )
        unknown = sum(fact.cost is None for fact in executions)
        cost = sum(
            (fact.cost for fact in executions if fact.cost is not None), Decimal("0")
        )
        return {
            "channel": channel,
            "language": language,
            "executions": len(executions),
            "empty": sum(fact.empty for fact in executions),
            "duplicates": sum(fact.duplicate for fact in executions),
            "failures": sum(not fact.success for fact in executions),
            "unread": sum(fact.unread for fact in executions),
            "candidates": sum(fact.candidates for fact in executions),
            "new_sources": sum(fact.new_sources for fact in executions),
            "known_cost": cost,
            "unknown_costs": unknown,
            "net_eed": eed,
            "unit_cost": cost / eed if eed > 0 and not unknown else None,
        }
