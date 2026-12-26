"""Coalesce the ordinary, already journaled claims of one worker.

The envelope has no durable identity. Each slot has exactly the same
request ID, grant and replay path whether sent alone or alongside peers.
"""
from __future__ import annotations

import threading
import time

from .common import identifier, integer, require, wire
from .pool_capacity import identifiers

ROUTE = "/v1/claim_slots"
VERSION = "stream-slots-v1"
RELEASE_ROUTE = "/v1/release_slots"
RELEASE_VERSION = "network-done-v1"


def eligible(node, body):
    return (type(body) is dict and body.get("node_id") == node and body.get("limit") == 1
            and type(body.get("stream")) is dict and not body.get("cleaned_batches") and not body.get("ack_after")
            and not {"renew", "discovery", "claims"}.intersection(body))


def network_release(node, body):
    """Only a final measured network handoff can be coalesced, never a time-critical heartbeat."""
    return (type(body) is dict and body.get("node_id") == node and type(body.get("limit")) is int
            and body["limit"] == 0 and type(body.get("stream")) is dict
            and type(body.get("renew")) is dict and type(body["renew"].get("network_done")) is dict
            and body["renew"].get("stage") in ("verify", "parse") and not body.get("cleaned_batches")
            and not body.get("ack_after") and not {"discovery", "claims"}.intersection(body))


def process(frontier, actor, message, *, release=False):
    """One writer turn. Only a prefix that fits in a bounded response commits."""
    started = time.perf_counter()
    limits = frontier.limits
    version = RELEASE_VERSION if release else VERSION
    valid = network_release if release else eligible
    require(set(message) == {"version", "claims"} and message["version"] == version
            and len(wire(message)) <= limits.rpc, "unknown slot protocol")
    claims = message["claims"]
    require(type(claims) is list and 1 < len(claims) <= limits.window, "invalid slot count")
    keys, slots, callbacks = [], set(), []
    for body in claims:
        require(valid(actor, body), "not a single stream claim")
        slot = integer(body["stream"]["slot"], 0, identifiers(limits)-1)
        rid = identifier(body["request_id"])
        require(slot not in slots and rid not in keys, "repeated slot or request")
        slots.add(slot)
        keys.append(rid)
    waited = None
    if not release:
        waited = frontier.wait_claim(actor, claims)
        claims = [{k: v for k, v in body.items() if k != "wait_s"} for body in claims]
    for body in claims:
        frontier.claim_batch(actor, body, _collect=callbacks, _waited=waited)
    require(len(keys) == len(callbacks), "missing claim callbacks")
    broken = None

    def execute(db):
        nonlocal broken
        result = dict(version=version, replies={}, more=False)
        size = len(wire(result))
        for rid, (operation, report_error) in zip(keys, callbacks):
            # The outer RPC savepoint rolls the entire group back on
            # conflict. Only a response size boundary can split a group.
            broken = report_error
            db.execute("SAVEPOINT slot_item")
            reply = operation(db)
            size += len(wire({rid: reply})) - 2 + int(bool(result["replies"]))
            if size > limits.rpc:
                db.execute("ROLLBACK TO slot_item")
                db.execute("RELEASE slot_item")
                result["more"] = True
                break
            db.execute("RELEASE slot_item")
            result["replies"][rid] = reply
        return result

    def diagnose(db, exc):
        if broken:
            broken(db, exc)

    return frontier._writers.run("release_slots" if release else "claim_slots", execute, diagnose, started)


class _Ticket:
    def __init__(self, client, body):
        self.client, self.body = client, body
        self.done = threading.Event()
        self.value = self.error = None


def _pages(tickets, limits, version=VERSION):
    header = len(wire(dict(version=version, claims=[])))
    page, size = [], header
    for item in tickets:
        cost = len(wire(item.body))
        if page and (len(page) == limits.window or size+cost+1 > limits.rpc):
            yield page
            page, size = [], header
        size += cost + int(bool(page))
        page.append(item)
    if page:
        yield page


class Group:
    """Gather one scheduler pass. Never wait for an unrelated task or a socket."""
    def __init__(self, pool):
        self.pool = pool
        self.lock = threading.Condition()
        self.waiting = 0
        self.ready = []
        self.sealed = False

    def schedule(self):
        with self.lock:
            self.waiting += 1

    def seal(self):
        with self.lock:
            self.sealed = True
            self.lock.notify_all()

    def departed(self):
        with self.lock:
            self.waiting -= 1
            self.lock.notify_all()

    def claim(self, client, node, body):
        ticket = _Ticket(client, body)
        with self.lock:
            self.waiting -= 1
            lead = not self.ready
            self.ready.append(ticket)
            self.lock.notify_all()
            if lead:
                # Release as soon as all scheduled journals are ready. A
                # slow local disk cannot delay peers by a full round trip.
                self.lock.wait_for(lambda: self.sealed and not self.waiting or
                                   len(self.ready) >= self.pool.limits.window, self.pool.rtt / 4)
                page, self.ready = self.ready, []
        if lead:
            self.pool.deliver(page)
        ticket.done.wait()
        if ticket.error:
            raise ticket.error
        if ticket.value is None:
            return self.pool.single(client, node, body)
        return ticket.value


class _Wave:
    """Run the first request immediately. Collect followers while a prior RPC is in flight.

    The oldest follower owns the next page. It is released by the prior
    response, by a full page, or by a fraction of the observed round trip.
    No connection, file transaction or parser lock is required for gathering.
    """
    def __init__(self):
        self.condition = threading.Condition()
        self.active = 0
        self.pending = []

    def enter(self, tickets, limit, grace):
        with self.condition:
            if self.pending:
                self.pending.extend(tickets)
                if len(self.pending) >= limit:
                    self.condition.notify_all()
                return None
            if self.active and len(tickets) < limit and grace > 0:
                self.pending = list(tickets)
                self.condition.wait_for(lambda: not self.active or len(self.pending) >= limit, grace)
                tickets, self.pending = self.pending, []
            self.active += 1
            return tickets

    def leave(self):
        with self.condition:
            self.active -= 1
            self.condition.notify_all()


class Batches:
    """Only clients that observed the service capability may use this route."""
    def __init__(self, limits, semaphore):
        self.limits, self.semaphore = limits, semaphore
        self.enabled, self.rtt, self.release = False, 0., False
        self.claims, self.releases = _Wave(), _Wave()

    def width(self):
        # A socket carries a whole page after negotiation. No enlargement
        # on a legacy endpoint and no additional concurrent connections.
        return max(self.limits.connections, self.limits.window) if self.enabled else self.limits.connections

    def single(self, client, node, body):
        if self.release and network_release(node, body):
            ticket = _Ticket(client, body)
            self.deliver([ticket], release=True)
            ticket.done.wait()
            if ticket.error:
                raise ticket.error
            if ticket.value is not None:
                return ticket.value
        return self._direct(client, node, body)

    def _direct(self, client, node, body):
        with self.semaphore:
            start = time.monotonic()
            result = client.claim_batch(node, body)
            if eligible(node, body):
                # An empty long poll measures server wait, not network RTT.
                if not result.get("queue_wait"):
                    self.rtt = time.monotonic() - start
                self.enabled = getattr(client, "slot_claims", False)
                self.release = getattr(client, "slot_releases", False)
            return result

    def deliver(self, tickets, *, release=False):
        from .transport import RemoteError
        lane = self.releases if release else self.claims
        version = RELEASE_VERSION if release else VERSION
        tickets = lane.enter(tickets, self.limits.window, min(self.limits.timeout, self.rtt) / 4)
        if tickets is None:
            return
        try:
            for page in _pages(tickets, self.limits, version):
                if len(page) == 1:
                    t = page[0]
                    t.value = self._direct(t.client, t.body["node_id"], t.body)
                elif (self.release if release else self.enabled):
                    try:
                        with self.semaphore:
                            start = time.monotonic()
                            client = page[0].client
                            rpc = client.release_slots if release else client.claim_slots
                            result = rpc([(t.client, t.body) for t in page])
                            elapsed = time.monotonic() - start
                        replies = result["replies"]
                        keys = [t.body["request_id"] for t in page]
                        require(result["version"] == version and type(replies) is dict
                                and set(replies) == set(keys[:len(replies)])
                                and result["more"] is (len(replies) < len(keys)), "invalid grouped reply")
                        if release or not any(reply.get("queue_wait") for reply in replies.values()):
                            self.rtt = elapsed
                        for item in page[:len(replies)]:
                            item.value = replies[item.body["request_id"]]
                    except RemoteError as exc:
                        if exc.status != 404:
                            raise
                        # Rolling downgrade since the last normal claim.
                        if release:
                            self.release = False
                        else:
                            self.enabled = False
                for item in page:
                    item.done.set()
        except BaseException as error:
            for item in tickets:
                if not item.done.is_set():
                    item.error = error
                    item.done.set()
        finally:
            lane.leave()
