"""Per-worker HTTP reuse. A journaled attempt binds each saving to a previous paid retrieval."""
from __future__ import annotations

import hashlib
import re
from collections import OrderedDict
from urllib.parse import urljoin, urlsplit

from .. import robots_http
from .common import MIB, decode, digest, fingerprint, identifier, integer, require, seconds

MAX_METADATA = 256 * 1024
MAX_RETRY_AGE = 4500


def _freshness(transfer, headers, charged, start=None):
    # The lease clock includes the entire claim round trip. Use that upper
    # bound to subtract age, then anchor the remaining TTL at receipt time.
    # Otherwise a long poll can put a saved record in the future, causing
    # another GET on the next short claim and extending the expiry.
    expires = robots_http.cache_policy(headers, charged, requested_at=start)["expires"]
    observed = min(charged, transfer.observation_clock())
    return observed, observed + (expires - charged)


class Memory:
    """Reuse fresh robots resources, never a past permission decision."""

    def __init__(self):
        self.rules = OrderedDict()
        self.redirects = OrderedDict()
        self.metadata = OrderedDict()
        self.pending = {}

    def rule(self, transfer, url):
        if url != urljoin(transfer.url, "/robots.txt"):
            return
        key = (url, transfer.agent)
        saved = self.rules.pop(key, None)
        if saved:
            attempt, spec, parsed, headers = saved
            now = transfer.clock()
            if spec["at"] <= now < spec["until"]:
                self.rules[key] = saved
                transfer.cost["rules_from"] = attempt
                transfer.rules_expiry = spec["until"]
                return parsed, headers

    def rules_url(self, transfer, origin):
        key = origin, transfer.agent
        saved = self.redirects.pop(key, None)
        if saved:
            _, at, until, target = saved
            if at <= transfer.clock() < until:
                self.redirects[key] = saved
                return target
        return origin

    def redirected(self, transfer, origin, target, chain, start):
        # Even when the final response varies by cookie or encoding, a
        # public permanent redirect may have its own independent lifetime.
        # Retain only a literal same-origin robots path, never response data.
        site = urlsplit(origin)
        path = urlsplit(target).path
        if (len(chain) != 1 or origin != urljoin(transfer.url, "/robots.txt")
                or target != "https://" + site.netloc + path
                or not re.fullmatch(r"/(?:[a-zA-Z0-9_-]+/)+robots[.]txt", path)):
            return
        code, headers = chain[0]
        now = transfer.clock()
        if (not start <= now < transfer.grant["expires_at"] or code not in (301, 308)
                or "set-cookie" in headers or not robots_http.same_variant(
                    {"headers": headers, "user_agent": transfer.agent}, transfer.agent)):
            return
        at, until = _freshness(transfer, headers, now, start)
        if until > at and transfer.grant.get("attempt_id"):
            self.pending["redirect"] = ((origin, transfer.agent), transfer.grant["attempt_id"], at, until, target)

    def remember(self, transfer, url, parsed, headers, status, body, start, *, chain=()):
        now = transfer.clock()
        if (url != urljoin(transfer.url, "/robots.txt") or status not in (200, 404, 410)
                or not start <= now < transfer.grant["expires_at"] or "set-cookie" in headers or len(body) > MAX_METADATA
                or not robots_http.same_variant({"headers": headers, "user_agent": transfer.agent}, transfer.agent)):
            return
        # Acquisition has already checked every hop against the same HTTPS
        # origin. Reuse only a positive rules document reached by permanent
        # redirects. Charge the entire chain delay against each lifetime.
        charged = now
        now, expiry = _freshness(transfer, headers, charged, start)
        for code, hop in chain:
            if (status != 200 or code not in (301, 308) or "set-cookie" in hop
                    or not robots_http.same_variant({"headers": hop, "user_agent": transfer.agent}, transfer.agent)):
                return
            until = robots_http.cache_policy(hop, charged, requested_at=start)["expires"]
            expiry = min(expiry, now + (until - charged))
        if expiry <= now:
            return
        spec = dict(origin=fingerprint(url), at=now, until=expiry, status=status,
                    sha256=hashlib.sha256(body).hexdigest())
        transfer.cost["rules_saved"] = spec
        transfer.rules_expiry = expiry
        self.pending["rules"] = ((url, transfer.agent), spec, parsed, headers)

    def retry(self, transfer):
        saved = self.metadata.pop(transfer.lease["task_id"], None)
        if saved:
            attempt, spec, raw = saved
            if (spec["at"] <= transfer.clock() < spec["until"]
                    and hashlib.sha256(raw).hexdigest() == spec["sha256"]):
                transfer.cost["metadata_from"] = attempt
                return raw

    def stage(self, transfer, headers, raw):
        if not 0 < len(raw) <= MAX_METADATA or "set-cookie" in headers:
            return
        now = transfer.clock()
        # The original RetryMetadata allows one re-parse of a small MDAPI response after
        # a body 500. Bound that retry by explicit response expiry as well.
        if now >= transfer.grant["expires_at"]:
            return
        now, expires = _freshness(transfer, headers, now)
        if expires <= now or not robots_http.same_variant(
                {"headers": headers, "user_agent": transfer.agent}, transfer.agent):
            return
        spec = dict(at=now, until=min(expires, now + MAX_RETRY_AGE), sha256=hashlib.sha256(raw).hexdigest())
        transfer.cost["metadata_saved"] = spec
        self.pending["metadata"] = (transfer.lease["task_id"], spec, raw)

    def commit(self, report, reply):
        pending, self.pending = self.pending, {}
        if reply["late"] or report["cost"]["unknown"]:
            return
        attempt = report["attempt_id"]
        if "redirect" in pending:
            key, source, at, until, target = pending["redirect"]
            if source == attempt and report["cost"]["requests"] >= 2:
                self.redirects[key] = source, at, until, target
                while len(self.redirects) > 8:
                    self.redirects.popitem(last=False)
        if "rules" in pending:
            key, spec, parsed, headers = pending["rules"]
            if spec == report["cost"].get("rules_saved"):
                self.rules[key] = attempt, spec, parsed, headers
                while len(self.rules) > 8:
                    self.rules.popitem(last=False)
        if (report["outcome"] == "retry" and report["reason"] == "source_http_500"
                and "metadata" in pending and report["cost"].get("last_status") == 500):
            key, spec, raw = pending["metadata"]
            if spec == report["cost"].get("metadata_saved") and key == report["task_id"]:
                self.metadata[key] = attempt, spec, raw
                while len(self.metadata) > 128 or sum(len(v[-1]) for v in self.metadata.values()) > 2 * MIB:
                    self.metadata.popitem(last=False)


def validate(db, row, task, cost):
    """Reused controls never deduct a source body, an OCR range, or the same cost twice."""
    saved = 0
    for key in ("rules", "metadata"):
        previous = cost.get(key + "_from")
        stored = cost.get(key + "_saved")
        if previous is None and stored is None:
            continue
        require(bool(row["requests_max"]) and (key != "metadata" or task["format"] == "periodical")
                and (previous is None) != (stored is None), "invalid HTTP cache claim")
        if previous is None:
            spec = stored
        else:
            paid = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (identifier(previous),)).fetchone()
            require(paid and paid["node_id"] == row["node_id"] and paid["reported"] is not None
                    and paid["reported"] <= row["issued"] and not paid["unknown"] and not paid["late"]
                    and paid["requests"] > 0, "missing paid retrieval")
            old = decode(paid["details"])
            spec = old[key + "_saved"]
            require(row["issued"] < spec["until"], "expired cached control")
            if key == "metadata":
                require(paid["task_id"] == row["task_id"] and paid["reason"] == "source_http_500"
                        and old["last_status"] == 500 and paid["outcome"] == "retry", "unrelated OCR retry")
            saved += 1
        fields = {"at", "until", "sha256"}
        bound = MAX_RETRY_AGE
        if key == "rules":
            bound = robots_http.MAX_FRESHNESS
            fields.update(("origin", "status"))
            require(spec["origin"] == fingerprint(urljoin(task["source_url"], "/robots.txt"))
                    and spec["status"] in (200, 404, 410), "unrelated robots origin")
        require(set(spec) == fields and digest(spec["sha256"])
                and 0 < seconds(spec["until"]) - seconds(spec["at"]) <= bound + 1e-6, "wrong cache lifetime")
        if previous is None:
            require(integer(cost["requests"]) > 0 and row["issued"] <= spec["at"] < row["expires"],
                    "unbound cached retrieval")
    return saved
