"""Let the catalog owner execute explicitly staged v2 discovery epochs."""
from dataclasses import dataclass
import argparse
from contextlib import closing
import json
from pathlib import Path

from . import source_supply_epoch as bridge
from .core import canonical
from .discovery_epoch import CATALOG_PAGE_SCOPE, DiscoveryEpoch, ID
from .locking import collector_lock

MAX_BATCH_EPOCHS = 16
MAX_BATCH_ACTIONS = 32
BATCH_SCHEMA = "catalog-epoch-feed-v2"
TERMINAL = frozenset({"frontier_exhausted", "budget_exhausted", "incomplete_outcome",
                      "catalog_attempt_cost_unavailable", "catalog_attempt_exceeded_reservation"})


def _manifest(raw):
    if not isinstance(raw, dict):
        raise ValueError("invalid catalog epoch feed")
    batch = raw.get("schema") == BATCH_SCHEMA
    if (set(raw) != ({"schema", "epochs", "batch_id"} if batch else {"schema", "epochs"})
            or not batch and raw["schema"] != "catalog-epoch-feed-v1"
            or not isinstance(raw["epochs"], list)
            or any(not isinstance(e, str) or not ID.fullmatch(e) for e in raw["epochs"])
            or len(set(raw["epochs"])) != len(raw["epochs"])):
        raise ValueError("invalid catalog epoch feed")
    name = raw.get("batch_id")
    if batch and (not isinstance(name, str) or not ID.fullmatch(name)
                  or len(raw["epochs"]) > MAX_BATCH_EPOCHS):
        raise ValueError("invalid or oversized catalog agent batch")
    return name, raw["epochs"]


def _validate_batch_lane(db, epoch_id, *, multiple):
    row = db.execute("SELECT context FROM discovery_epochs WHERE id=?", (epoch_id,)).fetchone()
    context = json.loads(row[0]) if row else {}
    if context.get("data_kind") != "recorded" or context.get("strategy_version") != 2:
        raise ValueError("catalog agent batch requires a recorded v2 epoch")
    if multiple and not context.get("provider_lane"):
        raise ValueError("multiple staged epochs require explicit provider allocations")
    frames = db.execute("""
        SELECT a.initial,a.operation_kind,a.plan,a.outcome,h.task_id AS held,t.task_id AS retained,
               q.provider,q.action
        FROM discovery_epoch_actions a
        LEFT JOIN catalog_epoch_holds h USING(epoch_id,action_id)
        LEFT JOIN catalog_epoch_reservations r USING(epoch_id,action_id)
        LEFT JOIN attempts t ON t.task_id=r.task_id AND t.ended IS NOT NULL
        LEFT JOIN tasks q ON q.id=substr(json_extract(a.plan,'$.coverage.record_locator'),?)
        WHERE a.epoch_id=? ORDER BY a.seq LIMIT ?
        """, (len(CATALOG_PAGE_SCOPE) + 1, epoch_id, MAX_BATCH_ACTIONS + 1)).fetchall()
    if not 0 < len(frames) <= MAX_BATCH_ACTIONS:
        raise ValueError("catalog agent batch requires a bounded declared catalog frame")
    if len({row["provider"] for row in frames}) != 1:
        raise ValueError("catalog agent epoch must use one provider")
    for initial, kind, raw, outcome, held, retained, provider, action in frames:
        plan = json.loads(raw)
        if (not initial or kind != "discovery" or not bridge.is_catalog(plan)
                or not (action == "search" or action == "detail" and provider == "ia")):
            raise ValueError("catalog agent batch requires a bounded declared catalog frame")
        task_id = plan["coverage"]["record_locator"].removeprefix(CATALOG_PAGE_SCOPE)
        # An unfinished legacy reservation may be migrated to recover its
        # retained response. Newly declared work needs the persistent hold.
        if not outcome and task_id not in (held, retained):
            raise ValueError("unsealed catalog action has no exact task hold or retained attempt")


def publish_batch(db_path, feed, batch_id, epochs):
    """Atomically publish a checked batch, preserving unfinished prior epochs."""
    from .source_queue import readonly
    from .source_settlement import _atomic

    payload = {"schema": BATCH_SCHEMA, "batch_id": batch_id, "epochs": list(epochs)}
    _, requested = _manifest(payload)
    feed = Path(feed).resolve()
    with collector_lock(feed, wait=True), closing(readonly(Path(db_path).resolve(strict=True))) as db:
        db.execute("BEGIN")
        current = json.loads(feed.read_text(encoding="utf-8-sig")) if feed.exists() else None
        previous = _manifest(current)[1] if current is not None else []
        for epoch_id in sorted(set(previous) - set(requested)):
            counts = db.execute("""SELECT count(*),coalesce(sum(outcome IS NULL),0)
                FROM discovery_epoch_actions WHERE epoch_id=?""", (epoch_id,)).fetchone()
            if not counts[0] or counts[1]:
                raise ValueError("cannot drop unfinished catalog epoch: " + epoch_id)
        for epoch_id in requested:
            _validate_batch_lane(db, epoch_id, multiple=len(requested) > 1)
        if current != payload:
            _atomic(feed, payload)
    return payload


@dataclass
class EpochRequest:
    lane: object
    action_id: str
    plan: dict
    fetch: object

    def close(self):
        if close := getattr(self.fetch, "close", None):
            close()


class CatalogEpochLane:
    """Run one native page at a time without claiming a second provider slot."""
    def __init__(self, frontier, epoch_id, user_agent, *, fetch_factory=bridge.fetch_for_action):
        self.recorder = DiscoveryEpoch(frontier, epoch_id)
        if self.recorder.context().get("strategy_version") != 2:
            raise ValueError("catalog service requires a v2 discovery epoch")
        self.frontier = frontier
        self.user_agent = user_agent
        self.fetch_factory = fetch_factory
        self.in_flight = False
        self.status = {"epoch_id": epoch_id, "state": "ready"}
        self.last_sealed = None

    def _report(self, state, **detail):
        self.status = {"epoch_id": self.recorder.id, "state": state, **detail}

    def recover(self):
        """Seal a retained attempt before opening another slot."""
        if self.in_flight:
            return
        if blocked := self.recorder.catalog_block():
            status = blocked.pop("status")
            self._report(status, **blocked)
            return
        seen = self.frontier.db.execute("""SELECT r.action_id FROM catalog_epoch_reservations r
            JOIN discovery_action_choices c USING(epoch_id,action_id)
            JOIN attempts a USING(task_id)
            WHERE r.epoch_id=? AND c.finished=0 AND a.ended IS NOT NULL""",
            (self.recorder.id,)).fetchone()
        if seen:
            self.seal(seen[0])

    def _ready_frame(self, providers, search_providers, detail_providers, families, max_depth, max_pages, max_bytes):
        rows = self.frontier.db.execute("""SELECT a.plan,a.initial,t.provider,t.action,t.family,t.depth,t.spec,t.state
            FROM discovery_epoch_actions a LEFT JOIN tasks t
              ON t.id=substr(json_extract(a.plan,'$.coverage.record_locator'),?)
            WHERE a.epoch_id=? AND a.outcome IS NULL ORDER BY a.seq""",
            (len(CATALOG_PAGE_SCOPE)+1, self.recorder.id)).fetchall()
        if not rows:
            if self.last_sealed is None:
                previous = self.frontier.db.execute("""
                    SELECT a.action_id,a.outcome FROM discovery_action_choices c
                    JOIN discovery_epoch_actions a USING(epoch_id,action_id)
                    WHERE c.epoch_id=? AND c.finished=1 AND a.outcome IS NOT NULL
                    ORDER BY c.seq DESC LIMIT 1
                    """, (self.recorder.id,)).fetchone()
                if previous:
                    outcome = json.loads(previous[1])
                    self.last_sealed = {"epoch_id": self.recorder.id, "action_id": previous[0], "state": "sealed",
                                        "outcome": outcome["state"], "measured_cost": outcome["cost"]}
            self._report("frontier_exhausted")
            return False
        if any(not row["initial"] or row["provider"] is None for row in rows):
            self._report("non_catalog_or_hidden_action")
            return False
        lanes = {row["provider"] for row in rows}
        if len(lanes) != 1:
            self._report("multiple_catalog_providers_in_epoch")
            return False
        if not lanes.issubset(providers):
            self._report("provider_wait")
            return False
        for row in rows:
            task = json.loads(row["spec"])
            plan = json.loads(row["plan"])
            permitted = (row["action"] == "search" and row["provider"] in search_providers
                         or row["action"] == "detail" and row["provider"] == "ia" and "ia" in detail_providers)
            if (not bridge.is_catalog(plan) or row["state"] != "queued"
                    or not permitted
                    or families is not None and row["family"] not in families
                    or max_depth is not None and row["depth"] > max_depth
                    or max_pages is not None and task["page"] > max_pages
                    or max_bytes is not None and plan["cost_bound"]["bytes"] > max_bytes):
                self._report("catalog_frame_outside_current_scope", action_id=plan["id"])
                return False
        return True

    def start(self, providers, *, families, search_providers, max_depth, max_pages, max_bytes,
              interval, waiting, detail_providers=()):
        if self.in_flight or not providers or not self._ready_frame(
                providers, search_providers, detail_providers, families, max_depth, max_pages, max_bytes):
            return None
        fetch = None
        try:
            choice = self.recorder.choose_action()
            if choice["status"] != "selected":
                self._report(choice["status"])
                return None
            action_id = choice["action_id"]
            fetch = self.fetch_factory(self.recorder, action_id, self.user_agent)
            handle = EpochRequest(self, action_id, choice["plan"], fetch)
            started = bridge.start_attempt(self.recorder, action_id, fetch=fetch, interval=interval,
                waiting=waiting, families=families, search_providers=search_providers,
                detail_providers=detail_providers, max_depth=max_depth, max_pages=max_pages)
            if started is None:
                self._report("catalog_page_not_ready", action_id=action_id)
                return None
            self.in_flight = True
            self._report("in_flight", action_id=action_id)
            return *started, handle
        except (OSError, ValueError) as exc:
            self._report("catalog_epoch_error", detail=str(exc))
            return None
        finally:
            if fetch is not None and not self.in_flight and (close := getattr(fetch, "close", None)):
                close()

    def seal(self, action_id):
        self.in_flight = False
        try:
            sealed = bridge.seal_attempt(self.recorder, action_id)
            self._report(sealed["status"], action_id=action_id,
                         outcome=(sealed.get("outcome") or {}).get("state"),
                         measured_cost=(sealed.get("outcome") or {}).get("cost", sealed.get("cost")))
            if sealed["status"] == "sealed":
                self.last_sealed = self.status
        except (OSError, ValueError) as exc:
            # A result-file error stays separate from the already committed GET.
            self._report("catalog_seal_error", action_id=action_id, detail=str(exc))
        return self.status


class CatalogEpochFeed:
    """Reload an explicit manifest of ledger IDs, without creating authority.

    A v2 batch is atomically published after all actions have been declared.
    Keep its unfinished epochs in the manifest until their receipts are sealed.
    """
    def __init__(self, frontier, path, user_agent, *, wrap_fetch):
        self.frontier, self.path, self.user_agent = frontier, path, user_agent
        self.wrap_fetch = wrap_fetch
        self.lanes = {}
        self.error = None
        self.loaded_signature = None
        self.batch_id = None
        self.retired = {}

    def _fetch(self, recorder, action_id, user_agent):
        return self.wrap_fetch(bridge.fetch_for_action(recorder, action_id, user_agent))

    def _signature(self):
        try:
            stat = self.path.stat()
        except OSError:
            return None
        return stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size, stat.st_ino

    def changed(self):
        return self._signature() != self.loaded_signature

    def refresh(self):
        signature = self._signature()
        if signature is not None and signature == self.loaded_signature and (self.error is None or self.batch_id is not None):
            return
        self.loaded_signature = signature
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8-sig"))
            name, epochs = _manifest(raw)
            batch = name is not None
            lanes = {}
            errors = {}
            for epoch_id in epochs:
                if batch and epoch_id in self.retired:
                    continue
                try:
                    lane = self.lanes.get(epoch_id) or CatalogEpochLane(
                        self.frontier, epoch_id, self.user_agent, fetch_factory=self._fetch)
                    if batch:
                        _validate_batch_lane(self.frontier.db, epoch_id, multiple=len(epochs) > 1)
                    lanes[epoch_id] = lane
                except (OSError, ValueError) as exc:
                    errors[epoch_id] = str(exc)
            self.lanes = {} if batch and errors else lanes
            self.error = errors or None
            self.batch_id = name
            self.retired = {key: self.retired[key] for key in epochs if key in self.retired} if batch else {}
        except (OSError, ValueError) as exc:
            # Closing the feed prevents new scoped GETs. Already issued futures
            # still carry their own recorder and finish in the catalog owner.
            self.lanes = {}
            self.error = str(exc)
            self.batch_id = None
            self.retired = {}

    @property
    def status(self):
        status = {"state": "configured" if self.error is None else "feed_error",
                "error": self.error, "epochs": [lane.status for lane in self.lanes.values()]}
        if self.batch_id is not None:
            status.update(batch_id=self.batch_id, retired=list(self.retired.values()))
        return status

    def recover(self):
        self.refresh()
        for epoch_id, lane in list(self.lanes.items()):
            lane.recover()
            self._retire(epoch_id, lane)

    def _retire(self, epoch_id, lane):
        if self.batch_id is not None and lane.status["state"] in TERMINAL:
            self.retired[epoch_id] = {**lane.status, "last_sealed": lane.last_sealed}
            del self.lanes[epoch_id]

    def start(self, providers, **options):
        for epoch_id, lane in list(self.lanes.items()):
            if prepared := lane.start(providers, **options):
                return prepared
            self._retire(epoch_id, lane)
        return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=publish_batch.__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--feed", type=Path, required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("epochs", nargs="*")
    args = parser.parse_args(argv)
    print(canonical(publish_batch(args.db, args.feed, args.batch_id, args.epochs)).decode(), end="")


if __name__ == "__main__":
    main()
