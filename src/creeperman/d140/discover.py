"""Cloud metadata owner. No local provider quota, worker registry or consumer heartbeat."""
from __future__ import annotations

import hashlib
import io
import time
from pathlib import Path

from ..locking import collector_lock
from ..source_http_transport import RETAINED_HEADERS
from . import catalog, gate, native, periodical, periodical_resume, supply
from .acquire import Acquisition, Stop, open_source
from .common import (
    DEFAULT_LIMITS,
    KINDS,
    MIB,
    decode,
    digest,
    identifier,
    integer,
    mkdir,
    require,
    save,
    sync_dir,
    uid,
)


class Owner:
    """One producer turn and a durable one-use grant journal. Safe across RPC loss."""

    def __init__(self, state, control, producer, *, node, kind, lane, limits=DEFAULT_LIMITS,
                 opener=open_source, clock=time.time, agent="Creeperman-D140", page=128):
        self.state, self.control, self.producer = mkdir(state), control, producer
        self.node, self.kind, self.lane = identifier(node), kind, lane
        require(kind in KINDS and lane in gate.LANES and producer.kind == kind, "wrong discovery role")
        self.opener, self.limits, self.page = opener, limits, integer(page, 1, 2500)
        require(lane == "periodical" or producer.routes, "missing original routes")
        self.clock = getattr(control, "server_time", clock)
        self.agent = getattr(producer, "user_agent", agent)
        self.journal = self.state / "request.json"
        self.previous = self.state / "last-feed.json"
        self.receipt = None
        self.wait = 0
        self.cooldown = False
        save(self.state / "owner.json", {"node": node, "kind": kind, "lane": lane})

    def sealed(self, name, receipt):
        """Record the dependency before the native publisher advances its cursor."""
        require(Path(name).name == name and receipt["data_kind"] == self.kind, "invalid discovery release")
        save(self.previous, {"name": name, "sha256": digest(receipt["sha256"]),
                             "bytes": integer(receipt["bytes"], 1)}, replace=True)

    def _request(self, url=None):
        if self.lane == "periodical":
            formats = ["periodical"]
            output = self.producer.options["output_max_bytes"]
            scratch = native.MAX_OCR
        else:
            formats = self.producer.formats
            output = min(v["output_max_bytes"] for v in self.producer.routes.values())
            scratch = min(native.MAX_OBJECT, min(v.get("bytes_max") or 0 for v in self.producer.routes.values()))
        discovery = {"lane": self.lane, "formats": formats, "output": output,
                     "scratch": scratch + self.limits.uncompressed}
        if self.previous.is_file():
            prior = decode(self.previous.read_bytes())
            if "bytes" not in prior:
                receipt = decode((self.producer.directory / (prior["name"] + supply.SUFFIX)).read_bytes())
                require(receipt["sha256"] == prior["sha256"], "changed discovery feed")
                prior["bytes"] = integer(receipt["bytes"], 1)
            discovery["feed"] = prior
        if url:
            discovery["url"] = url
        elif self.lane != "periodical":
            discovery["destinations"] = sorted({r["provider"] for r in self.producer.routes.values()})
        return {"node_id": self.node, "request_id": uid(), "data_kind": self.kind,
                "limit": 0, "discovery": discovery}

    def _clear(self):
        self.journal.unlink()
        sync_dir(self.state)

    def _claim(self, request):
        response = self.control.claim_batch(self.node, request)
        self.cooldown = response.get("state") == "cooldown"
        self.wait_reason = response.get("state", "provider_wait")
        if "grant" not in response:
            self.wait = response["retry_after_s"]
            self._clear()
            return None
        grant = response["grant"]
        require(grant["source_url"] == request["discovery"]["url"], "wrong discovery grant")
        return grant

    def _record(self, grant, cost, reason, *, phase, response=None, publication=None):
        event = {"attempt_id": grant["attempt_id"], "grant_id": grant["grant_id"], "cost": cost,
                 "reason": reason}
        if response is not None:
            event["response"] = {"bytes": len(response), "sha256": hashlib.sha256(response).hexdigest()}
        report = {"request_id": uid(), "node_id": self.node, "discovery": event}
        record = {"phase": phase, "report": report}
        if publication is not None:
            record["publication"] = publication  # local metadata, never sent to the Frontier
        save(self.journal, record, replace=True)
        self.receipt = {"attempt_id": grant["attempt_id"], "provider": grant["provider"], **cost}

    def recover(self, *, publish=None):
        """No restart executes a second GET, including a lost claim response."""
        if not self.journal.exists():
            return
        record = decode(self.journal.read_bytes())
        if record["phase"] == "CLAIM":
            grant = self._claim(record["request"])
            if grant is None:
                return
            self._record(grant, _empty(), "interrupted_before_http", phase="REPORT")
            record = decode(self.journal.read_bytes())
        require(record["phase"] in ("RUN", "REPORT"), "invalid discovery journal")
        body = record["report"]
        response = self.control.report_batch(self.node, body)
        require(response["attempt_id"] == body["discovery"]["attempt_id"], "wrong discovery confirmation")
        if "publication" in record:
            require(publish is not None, "missing local discovery publisher")
            publish(record["publication"])
        self._clear()
        return response

    def __call__(self, url, *, headers=None):
        """D112 uses bytes or None. Pages and Catalog consume explicit statuses and headers."""
        self.recover()
        request = self._request(url)
        require(self.kind == "recorded" or self.opener is not open_source, "fixture network disabled")
        save(self.journal, {"phase": "CLAIM", "request": request})
        is_periodical = self.lane == "periodical"
        try:
            grant = self._claim(request)
        except OSError as exc:
            if is_periodical:
                return None
            raise catalog.NotReady(30, "unconfirmed_grant") from exc
        if grant is None:
            if is_periodical:
                return None
            raise catalog.NotReady(self.wait)
        cost, started = _empty(), time.monotonic()

        def persist(value):
            self._record(grant, value, "interrupted", phase="RUN")

        result, reason = None, "metadata_received"
        persist(cost)
        try:
            stream = io.BytesIO()
            transfer = Acquisition({"grant": grant}, cost, persist, agent=self.agent, timeout=self.limits.timeout,
                                   opener=self.opener, clock=self.clock,
                                   observation_clock=getattr(self.control, "observation_time", None))
            if is_periodical:
                transfer.read(url, stream, 2 * MIB, redirects=False)
                result = stream.getvalue()
                if self.producer.program.soft87(result):
                    reason = "catalogue_provider_throttle"
                    cost["retry_after_s"] = max(60, cost.get("retry_after_s", 0))
            else:
                status, fields = transfer.get(url, stream, self.producer.max_bytes, validators=headers,
                                              exact=False, passthrough=True)
                result = status, {k: v for k, v in fields.items() if k in RETAINED_HEADERS}, stream.getvalue()
                reason = f"metadata_http_{status}"
        except Stop as exc:
            reason = exc.reason
            raise OSError(reason) from exc
        finally:
            cost["elapsed_ms"] = round((time.monotonic()-started)*1000)
            body = stream.getvalue() if result is not None and cost.get("last_status") == 200 else None
            self._record(grant, cost, reason, phase="REPORT", response=body)
            self.wait = max(self.wait, cost.get("retry_after_s", 0))
        return result

    def tick(self):
        with collector_lock(self.state / "turn"):
            self.wait, self.receipt = 0, None
            self.recover()
            self.cooldown = False
            room = self.control.claim_batch(self.node, self._request())
            if not room["demand"]:
                return room
            self.page_hosts = room.get("page_hosts")
            if self.kind == "synthetic_fixture" and self.opener is open_source:
                return {"state": "fixture_network_disabled"}
            try:
                if self.lane == "periodical":
                    batch = room.get("release_page", min(self.page, room["demand"]))
                    if not batch:
                        return {"state": "disk_pressure", "retry_after_s": room["retry_after_s"]}
                    result = self.producer.tick(self, demand=batch, stock=room["stock"])
                else:
                    result = self.producer.tick(self, lane=self.lane)
                name = result.get("feed")
            except OSError as exc:
                if (self.lane != "periodical" or not isinstance(exc.__cause__, Stop)
                        or not (periodical._transient(self.receipt)
                                or periodical_resume.rejected(self.receipt))
                        or str(exc) != f"source_http_{self.receipt['last_status']}"):
                    raise
                # The charged failed search is durable. Let the D112 history
                # decide when another query is due, once, including on restart.
                return {"state": "cooldown", "reason": "catalogue_transient",
                        "retry_after_s": self.wait}
            except periodical.InvalidResponse:
                return {"state": "invalid_response", "retry_after_s": max(self.wait, 60)}
            except catalog.NotReady as exc:
                return {"state": "cooldown" if self.cooldown else "provider_wait", "retry_after_s": exc.retry_after_s}
            finally:
                self.recover()
            if name and room.get("pull_sources"):
                self.control.claim_batch(self.node, self._request())
            state = result.get("state", "published" if name else "metadata")
            report = {"state": "cooldown" if self.cooldown and state == "provider_wait" else state,
                      "feed": name, "requested": self.receipt is not None,
                      "decisions": len(result["decisions"]) if "decisions" in result else result["created"],
                      "remaining": result.get("remaining"), "counts": result.get("counts"),
                      "reason": (result.get("work") or {}).get("reason"),
                      "retry_after_s": max(self.wait, result.get("retry_after_s") or 0)}
            # A committed local page can contain only deferred candidates.
            # Release the owner lock and check demand again without sleeping
            # while more of this same snapshot is known to be available.
            if (self.lane != "periodical" and state == "metadata" and not name
                    and not report["requested"] and not report["retry_after_s"] and not result.get("work")
                    and result.get("more") and not result["reset"] and result["through"] > result["after"]):
                report["poll_after_s"] = 0
            # An allowed robots response can occupy the entire one-GET turn.
            # Ask for fresh demand immediately, never coalesce the two grants.
            if (self.lane == "pages" and state == "metadata" and not name and not report["decisions"]
                    and not report["retry_after_s"] and result["work"].get("robots_ready")
                    and self.receipt and self.receipt.get("last_status") == 200
                    and not self.receipt.get("interval_s") and not self.receipt["unknown"]):
                report["poll_after_s"] = 0
            return report


def _empty():
    return {"requests": 0, "bytes": 0, "unknown": False, "elapsed_ms": 0}
