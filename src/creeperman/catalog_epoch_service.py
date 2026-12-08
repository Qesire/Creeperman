"""Let the catalog owner execute explicitly staged v2 discovery epochs."""
from dataclasses import dataclass
import json

from . import source_supply_epoch as bridge
from .discovery_epoch import CATALOG_PAGE_SCOPE, DiscoveryEpoch, ID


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

    def _report(self, state, **detail):
        self.status = {"epoch_id": self.recorder.id, "state": state, **detail}

    def recover(self):
        """Seal a retained attempt before opening another slot."""
        if self.in_flight or self.recorder.catalog_block():
            return
        seen = self.frontier.db.execute("""SELECT r.action_id FROM catalog_epoch_reservations r
            JOIN discovery_action_choices c USING(epoch_id,action_id)
            JOIN attempts a USING(task_id)
            WHERE r.epoch_id=? AND c.finished=0 AND a.ended IS NOT NULL""",
            (self.recorder.id,)).fetchone()
        if seen:
            self.seal(seen[0])

    def _ready_frame(self, providers, families, max_depth, max_pages, max_bytes):
        rows = self.frontier.db.execute("""SELECT a.plan,a.initial,t.provider,t.family,t.depth,t.spec,t.state
            FROM discovery_epoch_actions a LEFT JOIN tasks t
              ON t.id=substr(json_extract(a.plan,'$.coverage.record_locator'),?)
            WHERE a.epoch_id=? AND a.outcome IS NULL ORDER BY a.seq""",
            (len(CATALOG_PAGE_SCOPE)+1, self.recorder.id)).fetchall()
        if not rows:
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
            if (not bridge.is_catalog(plan) or row["state"] != "queued"
                    or families is not None and row["family"] not in families
                    or max_depth is not None and row["depth"] > max_depth
                    or max_pages is not None and task["page"] > max_pages
                    or max_bytes is not None and plan["cost_bound"]["bytes"] > max_bytes):
                self._report("catalog_frame_outside_current_scope", action_id=plan["id"])
                return False
        return True

    def start(self, providers, *, families, search_providers, max_depth, max_pages, max_bytes,
              interval, waiting):
        if self.in_flight or not providers or not self._ready_frame(providers, families, max_depth, max_pages, max_bytes):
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
                detail_providers=[], max_depth=max_depth, max_pages=max_pages)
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
        except (OSError, ValueError) as exc:
            # A result-file error stays separate from the already committed GET.
            self._report("catalog_seal_error", action_id=action_id, detail=str(exc))
        return self.status


class CatalogEpochFeed:
    """Reload the IDs the operator has prepared, without changing service settings."""
    def __init__(self, frontier, path, user_agent, *, wrap_fetch):
        self.frontier, self.path, self.user_agent = frontier, path, user_agent
        self.wrap_fetch = wrap_fetch
        self.lanes = {}
        self.error = None
        self.loaded_signature = None

    def _fetch(self, recorder, action_id, user_agent):
        return self.wrap_fetch(bridge.fetch_for_action(recorder, action_id, user_agent))

    def _signature(self):
        try:
            stat = self.path.stat()
        except OSError:
            return None
        return stat.st_mtime_ns, stat.st_size, stat.st_ino

    def changed(self):
        return self._signature() != self.loaded_signature

    def refresh(self):
        signature = self._signature()
        if signature is not None and signature == self.loaded_signature and self.error is None:
            return
        self.loaded_signature = signature
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8-sig"))
            if (not isinstance(raw, dict) or set(raw) != {"schema", "epochs"}
                    or raw["schema"] != "catalog-epoch-feed-v1" or not isinstance(raw["epochs"], list)
                    or any(not isinstance(e, str) or not ID.fullmatch(e) for e in raw["epochs"])
                    or len(set(raw["epochs"])) != len(raw["epochs"])):
                raise ValueError("invalid catalog epoch feed")
            lanes = {}
            errors = {}
            for epoch_id in raw["epochs"]:
                try:
                    lanes[epoch_id] = self.lanes.get(epoch_id) or CatalogEpochLane(
                        self.frontier, epoch_id, self.user_agent, fetch_factory=self._fetch)
                except (OSError, ValueError) as exc:
                    errors[epoch_id] = str(exc)
            self.lanes = lanes
            self.error = errors or None
        except (OSError, ValueError) as exc:
            # Closing the feed prevents new scoped GETs. Already issued futures
            # still carry their own recorder and finish in the catalog owner.
            self.lanes = {}
            self.error = str(exc)

    @property
    def status(self):
        return {"state": "configured" if self.error is None else "feed_error",
                "error": self.error, "epochs": [lane.status for lane in self.lanes.values()]}

    def recover(self):
        self.refresh()
        for lane in self.lanes.values():
            lane.recover()

    def start(self, providers, **options):
        for lane in self.lanes.values():
            if prepared := lane.start(providers, **options):
                return prepared
        return None
