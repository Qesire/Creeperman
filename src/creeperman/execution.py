"""Explicit, offline drill execution and resource accounting.

There is deliberately no network, service, queue, or production writer in this
module.  ``DrillExecutor`` invokes only the substitute supplied by its caller.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Iterable, Mapping


Clock = Callable[[], datetime]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _at(value: datetime | str | None, clock: Clock = _utcnow) -> datetime:
    if value is None:
        value = clock()
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _iso(value: datetime | str | None, clock: Clock = _utcnow) -> str:
    return _at(value, clock).isoformat()


def _decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    if value is None or isinstance(value, bool):
        raise ValueError("a known numeric amount is required")
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ValueError("invalid numeric amount") from error


@dataclass(frozen=True)
class ExecutionPlan:
    service: str
    engine: str
    query: str
    scope: str
    share_scope: str = "default"
    page: int = 1
    language: str | None = None
    target_years: tuple[int, ...] = ()
    plan_id: str = ""
    reservation_id: str | None = None
    internal_ready_at: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def question(self) -> str:
        return self.query


@dataclass(frozen=True)
class DrillResponse:
    results: tuple[Any, ...] = ()
    receipt: Mapping[str, Any] | None = None
    response_position: str | None = None
    next_cursor: str | None = None
    complete: bool = True
    success: bool = True
    cost: Decimal | str | int | None = Decimal("0")
    failure: str | None = None
    error: str | None = None


@dataclass(frozen=True)
class ExecutionRecord:
    execution_id: str
    plan_id: str
    engine: str
    query: str
    page: int
    identity: str
    started_at: str
    finished_at: str
    receipt: Mapping[str, Any]
    scope: str
    success: bool
    service: str
    share_scope: str
    language: str | None
    response_position: str | None
    cost: Decimal | None
    failure: str | None = None
    error: str | None = None
    drill: bool = True
    production: bool = False


class DrillExecutor:
    """Record actual invocations of an explicit substitute, never plans."""

    def __init__(self, *, clock: Clock = _utcnow) -> None:
        self.clock = clock
        self.plans: list[ExecutionPlan] = []
        self.records: list[ExecutionRecord] = []
        self._sequence = 0
        self._plan_sequence = 0
        self._allocated: set[str] = set()

    def plan(self, plan: ExecutionPlan | None = None, **kwargs: Any) -> ExecutionPlan:
        if plan is None:
            plan = ExecutionPlan(**kwargs)
        if not plan.plan_id:
            self._plan_sequence += 1
            plan = replace(plan, plan_id=f"drill-plan-{self._plan_sequence:06d}")
        self.plans.append(plan)
        return plan

    def allocate_identity(self) -> str:
        self._sequence += 1
        identity = f"drill-execution-{self._sequence:06d}"
        self._allocated.add(identity)
        return identity

    def execute(
        self,
        plan: ExecutionPlan,
        substitute: DrillResponse | Mapping[str, Any] | Callable[[ExecutionPlan], Any],
        *,
        at: datetime | str | None = None,
        identity: str | None = None,
    ) -> ExecutionRecord:
        if not plan.plan_id:
            plan = self.plan(plan)
        execution_id = identity or self.allocate_identity()
        if execution_id in {record.execution_id for record in self.records}:
            raise ValueError("an execution identity cannot be reused")
        self._allocated.add(execution_id)
        started = _iso(at, self.clock)
        try:
            raw = substitute(plan) if callable(substitute) else substitute
            reply = self._reply(raw)
        except Exception as error:  # a failed drill is still an actual drill attempt
            reply = DrillResponse(
                complete=False,
                success=False,
                cost=None,
                failure="transient",
                error=str(error),
            )
        finished = _iso(None, self.clock)
        if execution_id not in self._allocated:
            self._allocated.add(execution_id)
        record = ExecutionRecord(
            execution_id=execution_id,
            identity=execution_id,
            plan_id=plan.plan_id,
            engine=plan.engine,
            query=plan.query,
            page=plan.page,
            started_at=started,
            finished_at=finished,
            receipt=dict(
                reply.receipt
                or {
                    "drill": True,
                    "execution_id": execution_id,
                    "received_at": finished,
                }
            ),
            scope=plan.scope,
            success=reply.success,
            service=plan.service,
            share_scope=plan.share_scope,
            language=plan.language,
            response_position=reply.response_position,
            cost=_decimal(reply.cost) if reply.cost is not None else None,
            failure=reply.failure,
            error=reply.error,
        )
        self.records.append(record)
        return record

    @staticmethod
    def _reply(raw: Any) -> DrillResponse:
        if isinstance(raw, DrillResponse):
            return raw
        if isinstance(raw, Mapping):
            values = dict(raw)
            if "results" in values and not isinstance(values["results"], tuple):
                values["results"] = tuple(values["results"])
            return DrillResponse(**values)
        raise TypeError("a drill substitute must return DrillResponse or a mapping")

    @property
    def history(self) -> tuple[ExecutionRecord, ...]:
        return tuple(self.records)


@dataclass(frozen=True)
class DirectResult:
    evidence_id: str
    status: str = "sufficient"
    request_count: int = 0
    enqueued: bool = False
    drill: bool = False


def handle_sufficient(evidence: Mapping[str, Any]) -> DirectResult:
    """Handle independently sufficient local evidence without making a request."""

    if not evidence.get("sufficient", False):
        raise ValueError("direct handling requires explicitly sufficient evidence")
    evidence_id = str(evidence.get("evidence_id", evidence.get("id", "")))
    if not evidence_id:
        raise ValueError("sufficient evidence needs a stable evidence_id")
    return DirectResult(evidence_id=evidence_id)


@dataclass
class QueryProgress:
    target: str
    target_years: tuple[int, ...] = ()
    cursor: str | None = None
    complete: bool = False
    failure: str | None = None
    truncated: bool = False
    timed_out: bool = False
    requests: list[Mapping[str, Any]] = field(default_factory=list)
    responses: list[Mapping[str, Any]] = field(default_factory=list)
    unread: list[Mapping[str, Any]] = field(default_factory=list)
    item_count: int = 0

    def record_request(
        self,
        execution_id: str,
        request: Mapping[str, Any],
        *,
        at: datetime | str,
        response_position: str | None = None,
    ) -> None:
        self.requests.append(
            {
                "execution_id": execution_id,
                "request": dict(request),
                "at": _iso(at),
                "response_position": response_position,
            }
        )

    def record_response(
        self,
        response_position: str,
        *,
        item_count: int,
        next_cursor: str | None = None,
        truncated: bool = False,
        timed_out: bool = False,
        failure: str | None = None,
        unread: Iterable[Mapping[str, Any]] = (),
    ) -> None:
        self.responses.append(
            {"response_position": response_position, "item_count": item_count}
        )
        self.item_count += item_count
        self.cursor = next_cursor
        self.truncated = self.truncated or truncated
        self.timed_out = self.timed_out or timed_out
        self.failure = failure or self.failure
        self.unread.extend(dict(item) for item in unread)
        if next_cursor is not None or truncated or timed_out or failure:
            self.complete = False

    def mark_unread(self, **location: Any) -> None:
        self.unread.append(location)
        self.complete = False

    def wait(self, reason: str = "service_wait") -> None:
        """Waiting changes no request or response position."""

        self.complete = False
        if reason not in {"service_wait", "processing_timeout"}:
            raise ValueError("unsupported wait reason")

    def timeout(self) -> None:
        self.timed_out = True
        self.failure = self.failure or "transient"
        self.complete = False

    def finish(self) -> bool:
        self.complete = not (
            self.cursor is not None
            or self.failure
            or self.truncated
            or self.timed_out
            or self.unread
            or len(self.responses) < len(self.requests)
        )
        return self.complete

    @property
    def negative(self) -> bool:
        """Only a fully read, complete empty response is a negative result."""

        return bool(
            self.complete
            and self.requests
            and len(self.responses) == len(self.requests)
            and self.item_count == 0
            and not (self.failure or self.truncated or self.timed_out or self.unread or self.cursor)
        )

    @property
    def empty(self) -> bool:
        return self.negative


@dataclass
class _ScopeState:
    limit: Decimal
    config: str
    concurrency: int | None
    outlet: str | None
    reserved: Decimal = Decimal("0")
    spent: Decimal = Decimal("0")
    unknown: Decimal = Decimal("0")


@dataclass
class _Reservation:
    id: str
    scope: str
    issued_scope: str
    amount: Decimal
    service: str
    issued_at: str
    expires_at: str | None
    status: str = "reserved"
    execution_id: str | None = None
    cost: Decimal | None = None


@dataclass(frozen=True)
class Claim:
    allowed: bool
    reason: str | None
    scope: str
    reservation_id: str | None
    available: Decimal
    wait_until: str | None = None


class BudgetLedger:
    """In-memory drill ledger scoped by independent authorization evidence."""

    def __init__(self, *, clock: Clock = _utcnow) -> None:
        self.clock = clock
        self._scopes: dict[str, _ScopeState] = {}
        self._reservations: dict[str, _Reservation] = {}
        self._executions: dict[str, str] = {}
        self._outlet_limits: dict[str, int] = {}
        self._waits: dict[tuple[str | None, str], datetime] = {}
        self._sequence = 0

    def configure(
        self,
        scope: str,
        *,
        limit: Decimal | str | int,
        config: str = "default",
        concurrency: int | None = None,
        outlet: str | None = None,
    ) -> None:
        value = _decimal(limit)
        if value < 0:
            raise ValueError("limit cannot be negative")
        state = self._scopes.get(scope)
        if state is None:
            self._scopes[scope] = _ScopeState(value, config, concurrency, outlet)
        else:
            # Configuration never resets actual or unknown historical expenditure.
            state.limit = value
            state.config = config
            state.concurrency = concurrency
            state.outlet = outlet

    def configure_outlet(self, outlet: str, *, concurrency: int) -> None:
        self._outlet_limits[outlet] = concurrency

    def _state(self, scope: str) -> _ScopeState:
        if scope not in self._scopes:
            raise KeyError(f"unconfigured authorization scope: {scope}")
        return self._scopes[scope]

    def available(self, scope: str) -> Decimal:
        state = self._state(scope)
        return state.limit - state.spent - state.reserved - state.unknown

    def set_service_wait(
        self, service: str, until: datetime | str, *, scope: str | None = None
    ) -> None:
        self._waits[(scope, service)] = _at(until)

    def service_wait_until(
        self, scope: str, service: str, *, at: datetime | str | None = None
    ) -> str | None:
        now = _at(at, self.clock)
        waits = [
            value
            for (wait_scope, wait_service), value in self._waits.items()
            if wait_service == service and wait_scope in {None, scope} and value > now
        ]
        return max(waits).isoformat() if waits else None

    def _active(self, scope: str) -> list[_Reservation]:
        return [
            item
            for item in self._reservations.values()
            if item.status in {"reserved", "sent"}
            and (item.scope == scope or self._state(item.scope).outlet == self._state(scope).outlet)
        ]

    def claim(
        self,
        scope: str,
        amount: Decimal | str | int,
        *,
        service: str,
        at: datetime | str | None = None,
        expires_at: datetime | str | None = None,
        internal_ready_at: datetime | str | None = None,
    ) -> Claim:
        del internal_ready_at  # an internal countdown cannot shorten an external wait
        now = _at(at, self.clock)
        value = _decimal(amount)
        if value < 0:
            raise ValueError("claim amount cannot be negative")
        state = self._state(scope)
        wait = self.service_wait_until(scope, service, at=now)
        if wait is not None:
            return Claim(False, "service_wait", scope, None, self.available(scope), wait)
        active = self._active(scope)
        if state.concurrency is not None:
            own_active = sum(item.scope == scope for item in active)
            if own_active >= state.concurrency:
                return Claim(False, "concurrency", scope, None, self.available(scope))
        if state.outlet is not None and state.outlet in self._outlet_limits:
            outlet_active = sum(self._state(item.scope).outlet == state.outlet for item in active)
            if outlet_active >= self._outlet_limits[state.outlet]:
                return Claim(False, "outlet_concurrency", scope, None, self.available(scope))
        if value > self.available(scope):
            return Claim(False, "limit", scope, None, self.available(scope))
        self._sequence += 1
        reservation_id = f"drill-reservation-{self._sequence:06d}"
        self._reservations[reservation_id] = _Reservation(
            id=reservation_id,
            scope=scope,
            issued_scope=scope,
            amount=value,
            service=service,
            issued_at=now.isoformat(),
            expires_at=_iso(expires_at) if expires_at is not None else None,
        )
        state.reserved += value
        return Claim(True, None, scope, reservation_id, self.available(scope))

    reserve = claim

    def mark_sent(self, reservation_id: str, execution_id: str) -> None:
        reservation = self._reservations[reservation_id]
        if reservation.status not in {"reserved", "sent"}:
            raise ValueError("only an outstanding reservation can be sent")
        previous = self._executions.get(execution_id)
        if previous is not None and previous != reservation_id:
            raise ValueError("execution identity is already bound to its original authorization")
        reservation.execution_id = execution_id
        reservation.status = "sent"
        self._executions[execution_id] = reservation_id

    def expire(
        self,
        reservation_id: str,
        *,
        at: datetime | str | None = None,
        confirmed_unspent: bool = False,
    ) -> bool:
        reservation = self._reservations[reservation_id]
        now = _at(at, self.clock)
        if (
            reservation.status == "reserved"
            and confirmed_unspent
            and reservation.expires_at is not None
            and _at(reservation.expires_at) <= now
        ):
            self._state(reservation.issued_scope).reserved -= reservation.amount
            reservation.status = "released"
            return True
        return False

    def settle(
        self,
        *,
        reservation_id: str | None = None,
        execution_id: str | None = None,
        cost: Decimal | str | int | None,
    ) -> Decimal | None:
        if reservation_id is None:
            if execution_id is None or execution_id not in self._executions:
                raise KeyError("receipt has no original execution authorization")
            reservation_id = self._executions[execution_id]
        reservation = self._reservations[reservation_id]
        if reservation.status in {"settled", "unknown", "released"}:
            # A late or repeated receipt is checked against its issue-time owner.
            if reservation.status == "unknown" and cost is not None:
                state = self._state(reservation.issued_scope)
                state.unknown -= reservation.amount
                state.spent += _decimal(cost)
                reservation.cost = _decimal(cost)
                reservation.status = "settled"
            return reservation.cost
        state = self._state(reservation.issued_scope)
        state.reserved -= reservation.amount
        if cost is None:
            state.unknown += reservation.amount
            reservation.status = "unknown"
            reservation.cost = None
            return None
        reservation.cost = _decimal(cost)
        state.spent += reservation.cost
        reservation.status = "settled"
        return reservation.cost

    def report(
        self, scope: str | None = None, *, display_limit: int | None = None
    ) -> Mapping[str, Any] | list[Mapping[str, Any]]:
        def one(name: str) -> Mapping[str, Any]:
            state = self._state(name)
            return {
                "scope": name,
                "config": state.config,
                "limit": state.limit,
                "reserved": state.reserved,
                "spent": state.spent,
                "unknown": state.unknown,
                "available": self.available(name),
                "outlet": state.outlet,
            }

        if scope is not None:
            return one(scope)  # reporting never reserves or spends
        names = sorted(self._scopes)
        if display_limit is not None:
            names = names[:display_limit]
        return [one(name) for name in names]


@dataclass(frozen=True)
class GatewayCall:
    key: tuple[str, str, str]
    plan: ExecutionPlan
    execution_id: str
    owner: bool

    @property
    def shared(self) -> bool:
        return not self.owner


class Gateway:
    """Share only in-flight answers with identical service/question/share scope."""

    def __init__(self, executor: DrillExecutor, ledger: BudgetLedger | None = None) -> None:
        self.executor = executor
        self.ledger = ledger
        self._inflight: dict[tuple[str, str, str], GatewayCall] = {}
        self._results: dict[str, ExecutionRecord] = {}

    def begin(self, plan: ExecutionPlan) -> GatewayCall:
        key = (plan.service, plan.query, plan.share_scope)
        existing = self._inflight.get(key)
        if existing is not None:
            return GatewayCall(key, plan, existing.execution_id, False)
        call = GatewayCall(key, plan, self.executor.allocate_identity(), True)
        self._inflight[key] = call
        return call

    def complete(
        self,
        call: GatewayCall,
        substitute: DrillResponse | Mapping[str, Any] | Callable[[ExecutionPlan], Any] | None = None,
    ) -> ExecutionRecord | None:
        if call.execution_id in self._results:
            return self._results[call.execution_id]
        if not call.owner:
            return None
        if substitute is None:
            raise ValueError("the owner must supply an explicit drill substitute")
        plan = call.plan
        if not plan.plan_id:
            plan = self.executor.plan(plan)
        record = self.executor.execute(plan, substitute, identity=call.execution_id)
        if self.ledger is not None and plan.reservation_id is not None:
            self.ledger.mark_sent(plan.reservation_id, record.execution_id)
            self.ledger.settle(execution_id=record.execution_id, cost=record.cost)
        self._results[record.execution_id] = record
        self._inflight.pop(call.key, None)
        return record

    def execute(
        self,
        plan: ExecutionPlan,
        substitute: DrillResponse | Mapping[str, Any] | Callable[[ExecutionPlan], Any],
    ) -> ExecutionRecord:
        record = self.complete(self.begin(plan), substitute)
        assert record is not None
        return record

    def result(self, call: GatewayCall) -> ExecutionRecord | None:
        return self._results.get(call.execution_id)

    @property
    def in_flight(self) -> int:
        return len(self._inflight)


@dataclass(frozen=True)
class FailureDecision:
    kind: str
    retryable: bool
    affected_scope: str
    unrelated_can_continue: bool = True


def classify_failure(kind: str, *, affected_scope: str) -> FailureDecision:
    """Keep prohibition, configuration, content damage, and transient distinct."""

    if kind not in {
        "prohibited",
        "configuration_error",
        "bad_artifact",
        "missing_evidence",
        "transient",
    }:
        raise ValueError("unknown failure kind")
    return FailureDecision(
        kind=kind,
        retryable=kind == "transient",
        affected_scope=affected_scope,
    )


class Coverage:
    """Actual coverage, payment, and supply facts with no queue requirement."""

    def __init__(self) -> None:
        self._read: dict[tuple[str, str], Mapping[str, Any]] = {}
        self._unread: list[Mapping[str, Any]] = []
        self._duplicates: list[Mapping[str, Any]] = []
        self._invalid: list[Mapping[str, Any]] = []
        self._payments: dict[str, Decimal | None] = {}
        self._supply: dict[str, dict[str, Any]] = {}
        self._dispatch_events: list[Mapping[str, Any]] = []
        self._outages: list[Mapping[str, Any]] = []

    @staticmethod
    def _key(source_id: str, location: Any) -> tuple[str, str]:
        return source_id, repr(location)

    def record_payment(self, execution_id: str, cost: Decimal | str | int | None) -> None:
        if execution_id not in self._payments:
            self._payments[execution_id] = _decimal(cost) if cost is not None else None

    def read(
        self,
        source_id: str,
        location: Any,
        *,
        execution_id: str,
        cost: Decimal | str | int | None = Decimal("0"),
        valid: bool = True,
        reason: str | None = None,
    ) -> str:
        self.record_payment(execution_id, cost)
        key = self._key(source_id, location)
        fact = {"source_id": source_id, "location": location, "execution_id": execution_id}
        if not valid:
            self._invalid.append({**fact, "reason": reason or "invalid"})
            return "invalid"
        if key in self._read:
            self._duplicates.append(fact)
            return "duplicate"
        self._read[key] = fact
        return "read"

    def mark_unread(self, source_id: str, location: Any, *, reason: str = "unread") -> None:
        self._unread.append({"source_id": source_id, "location": location, "reason": reason})

    def register_supply(
        self,
        item_id: str,
        status: str,
        *,
        direct: bool = False,
        annual: bool = True,
        at: datetime | str | None = None,
    ) -> None:
        if status not in {"unacquired", "unread", "dispatchable", "in_progress", "complete"}:
            raise ValueError("unknown supply status")
        previous = self._supply.get(item_id, {})
        self._supply[item_id] = {
            **previous,
            "item_id": item_id,
            "status": status,
            "annual": annual,
            "direct": direct or previous.get("direct", False),
            "enqueued": False if direct else previous.get("enqueued", status == "dispatchable"),
            "updated_at": _iso(at) if at is not None else previous.get("updated_at"),
        }

    def claim_supply(self, item_id: str, *, redispatch: bool = False) -> None:
        item = self._supply[item_id]
        if item["status"] != "dispatchable":
            raise ValueError("only dispatchable supply can be claimed")
        item["status"] = "in_progress"
        self._dispatch_events.append(
            {"item_id": item_id, "kind": "redispatch" if redispatch else "first_dispatch"}
        )

    def record_outage(
        self,
        *,
        started_at: datetime | str,
        ended_at: datetime | str | None,
        reason: str,
    ) -> None:
        start = _at(started_at)
        end = _at(ended_at) if ended_at is not None else None
        self._outages.append(
            {
                "started_at": start.isoformat(),
                "ended_at": end.isoformat() if end is not None else None,
                "seconds": (end - start).total_seconds() if end is not None else None,
                "reason": reason,
            }
        )

    @property
    def paid(self) -> Decimal:
        return sum((cost for cost in self._payments.values() if cost is not None), Decimal("0"))

    @property
    def unknown_costs(self) -> tuple[str, ...]:
        return tuple(key for key, value in self._payments.items() if value is None)

    def dispatch_limit(
        self,
        *,
        demand: int,
        capacity: int,
        resources: int,
        service_limit: int,
        replenishment_delay: int = 0,
    ) -> Mapping[str, int]:
        available = sum(
            item["status"] == "dispatchable" and item["annual"]
            for item in self._supply.values()
        )
        upper = max(0, min(demand, capacity, resources, service_limit, available))
        return {
            "available": available,
            "upper_bound": upper,
            "shortage": max(0, demand - upper),
            "replenishment_delay": max(0, replenishment_delay),
            "first_dispatch": sum(
                event["kind"] == "first_dispatch" for event in self._dispatch_events
            ),
            "redispatch": sum(event["kind"] == "redispatch" for event in self._dispatch_events),
        }

    def report(self, *, display_limit: int | None = None) -> Mapping[str, Any]:
        supply_items = list(self._supply.values())
        if display_limit is not None:
            supply_items = supply_items[:display_limit]
        status_counts = {
            status: sum(item["status"] == status for item in self._supply.values())
            for status in ("unacquired", "unread", "dispatchable", "in_progress", "complete")
        }
        return {
            "read": len(self._read),
            "unread": len(self._unread),
            "duplicate": len(self._duplicates),
            "invalid": len(self._invalid),
            "paid": self.paid,
            "unknown_costs": self.unknown_costs,
            # Unknown unread opportunity is not reported as a proven zero.
            "unread_result": "unknown" if self._unread else "covered",
            "supply_total": len(self._supply),
            "supply_status": status_counts,
            "direct_supply": sum(
                item["direct"] and not item["enqueued"] for item in self._supply.values()
            ),
            "outages": list(self._outages),
            "items": supply_items,
            "display_limit": display_limit,
        }
