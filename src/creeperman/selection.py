"""Offline material selection.

Selection only produces a reasoned choice.  It never turns a choice, an old
plan, or a predicted score into an execution.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping


def _items(value: Any, key: str) -> tuple[Mapping[str, Any], ...]:
    if value is None:
        return ()
    if isinstance(value, Mapping):
        nested = value.get(key)
        if nested is None:
            # A single strategy/gap mapping is convenient for small callers.
            if key == "strategies" and ("query" in value or "id" in value):
                return (value,)
            if key == "gaps" and ("missing" in value or "gap_id" in value):
                return (value,)
            value = list(value.values())
        else:
            value = nested
    if isinstance(value, Mapping):
        value = list(value.values())
    return tuple(item for item in value if isinstance(item, Mapping))


def _number(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _actual_score(strategy: Mapping[str, Any], feedback: Any) -> Decimal:
    """Use actual marginal results when present; predictions only break ties."""

    strategy_id = str(strategy.get("id", strategy.get("strategy_id", "")))
    stat: Mapping[str, Any] = {}
    if isinstance(feedback, Mapping):
        stats = feedback.get("strategies", feedback.get("strategy_stats", {}))
        if isinstance(stats, Mapping) and isinstance(stats.get(strategy_id), Mapping):
            stat = stats[strategy_id]
    elif feedback is not None:
        stats_method = getattr(feedback, "strategy_stats", None)
        if callable(stats_method):
            stats = stats_method()
            if isinstance(stats, Mapping):
                candidate = stats.get(strategy_id, {})
                if isinstance(candidate, Mapping):
                    stat = candidate
    if "marginal_net" in stat:
        return _number(stat.get("marginal_net")) or Decimal("0")
    eed = _number(stat.get("net_eed"))
    cost = _number(stat.get("cost"))
    if eed is not None:
        # Unknown cost remains unknown; it is not invented as zero expenditure.
        return eed - (cost or Decimal("0"))
    return Decimal("0")


def _predicted_score(strategy: Mapping[str, Any]) -> Decimal:
    return _number(
        strategy.get("predicted_score", strategy.get("prediction", strategy.get("score", 0)))
    ) or Decimal("0")


@dataclass(frozen=True)
class Choice:
    """A selectable direction, not an instruction to access anything."""

    kind: str
    reason: str
    strategy_id: str | None = None
    source_id: str | None = None
    gap_id: str | None = None
    host: str | None = None
    year: int | None = None
    missing: tuple[str, ...] = ()
    query: str | None = None
    channel: str | None = None
    language: str | None = None
    actual_score: Decimal = Decimal("0")
    predicted_score: Decimal = Decimal("0")
    detail: Mapping[str, Any] = field(default_factory=dict)

    @property
    def executable(self) -> bool:
        return self.kind in {"explore", "supplement"}


class Selection:
    """Choose exploration or a concrete evidence supplement from current facts."""

    def choose(
        self,
        strategy_snapshot: Mapping[str, Any] | Iterable[Mapping[str, Any]] | None,
        gap_index: Mapping[str, Any] | Iterable[Mapping[str, Any]] | None,
        feedback: Any = None,
    ) -> Choice:
        strategies = _items(strategy_snapshot, "strategies")
        gaps = _items(gap_index, "gaps")

        supplements: list[Choice] = []
        for index, gap in enumerate(gaps):
            choice = self._supplement(gap, index)
            if choice is not None:
                supplements.append(choice)
        if supplements:
            supplements.sort(
                key=lambda item: (
                    _number(item.detail.get("priority")) or Decimal("0"),
                    item.gap_id or "",
                ),
                reverse=True,
            )
            return supplements[0]

        candidates: list[Choice] = []
        for index, strategy in enumerate(strategies):
            if strategy.get("enabled", True) is False or strategy.get("exhausted", False):
                continue
            strategy_id = str(strategy.get("id", strategy.get("strategy_id", f"strategy-{index}")))
            query = strategy.get("query", strategy.get("idea"))
            source_id = strategy.get("source_id")
            if query is None and source_id is None:
                continue
            candidates.append(
                Choice(
                    kind="explore",
                    reason=str(strategy.get("reason", "unexplored strategy opportunity")),
                    strategy_id=strategy_id,
                    source_id=str(source_id) if source_id is not None else None,
                    query=str(query) if query is not None else None,
                    channel=str(strategy["channel"]) if strategy.get("channel") is not None else None,
                    language=str(strategy["language"]) if strategy.get("language") is not None else None,
                    actual_score=_actual_score(strategy, feedback),
                    predicted_score=_predicted_score(strategy),
                    detail={
                        key: value
                        for key, value in strategy.items()
                        if key not in {"parent_card", "history", "predicted_score"}
                    },
                )
            )
        if not candidates:
            return Choice(kind="idle", reason="no current strategy or concrete evidence gap")
        candidates.sort(
            key=lambda item: (
                item.actual_score,
                item.predicted_score,
                item.strategy_id or "",
            ),
            reverse=True,
        )
        return candidates[0]

    @staticmethod
    def _supplement(gap: Mapping[str, Any], index: int) -> Choice | None:
        """Reject vague, covered, pending, and evidence-free supplement requests."""

        missing = gap.get("missing", gap.get("needs", ()))
        if isinstance(missing, str):
            missing = (missing,)
        missing = tuple(str(item) for item in (missing or ()) if str(item).strip())
        host = gap.get("host")
        source_id = gap.get("source_id")
        location = gap.get("location", gap.get("position"))
        action = gap.get("action", gap.get("verification_path"))
        year = gap.get("year", gap.get("target_year"))
        # A supplement must point to a real, specific absence and a way to fill it.
        # Neither a host by itself nor a desired year by itself is such a gap.
        concrete = bool(missing and source_id is not None and location is not None and action)
        if not concrete:
            return None
        if gap.get("covered", False) or gap.get("sufficient", False):
            return None
        if gap.get("status") in {"covered", "pending_publication", "resolved", "invalid"}:
            return None
        covered_keys = gap.get("covered_keys", ())
        if year is not None and host is not None and (host, year) in covered_keys:
            # Coverage of this host-year does not suppress other gaps or years.
            return None
        gap_id = str(gap.get("gap_id", gap.get("id", f"gap-{index}")))
        return Choice(
            kind="supplement",
            reason=str(gap.get("reason", "specific missing evidence")),
            strategy_id=str(gap["strategy_id"]) if gap.get("strategy_id") is not None else None,
            source_id=str(source_id),
            gap_id=gap_id,
            host=str(host) if host is not None else None,
            year=int(year) if year is not None else None,
            missing=missing,
            query=str(action),
            channel=str(gap["channel"]) if gap.get("channel") is not None else None,
            language=str(gap["language"]) if gap.get("language") is not None else None,
            detail={"action": action, "location": location, **dict(gap)},
        )
