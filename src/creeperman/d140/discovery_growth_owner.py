"""Private, opt-in Catalog policy. No network or external configuration source."""
from __future__ import annotations

import time
from urllib.parse import urlsplit

from .. import source_query_planner
from . import discovery_growth as growth, discovery_growth_runtime as runtime
from .common import decode, fingerprint, require, save, seconds

CONFIG = "d140.discovery-growth-config.v1"
STATUS = "d140.discovery-growth-status.v1"
KEYS = {"schema", "enabled", "hosts", "exact_paths", "retained", "consumed", "feedback", "min_scan_s", "max_scan_s"}


def _planner_key(producer, families):
    # This is the native plan_pending key. The version and both provider
    # lists are deliberately part of its identity.
    searches = tuple(sorted(set(producer.providers) & set(source_query_planner.SEARCH_PROVIDERS)))
    return source_query_planner.REVISION + ":coverage-first-v2:" + source_query_planner.digest(
        [searches, sorted(families), sorted(set(producer.details))])


def _inherit_progress(db, producer, base, updated):
    """Adding brand-new families must not cause a second pass over old pools.

    Copy only existing committed watermarks to missing keys for this policy.
    The owning planner validates the generation on its next native read.
    Never advance or replace an existing cursor, including on rollback.
    """
    original = _planner_key(producer, base)
    destination = _planner_key(producer, updated)
    if destination == original:
        return
    previous = _planner_key(producer, producer._setup["families"])
    with db:
        for suffix in ("", ":files"):
            for source in dict.fromkeys((previous, original)):
                if source != destination:
                    db.execute("""INSERT OR IGNORE INTO settings(key,value)
                        SELECT ?,value FROM settings WHERE key=?""", (destination + suffix, source + suffix))


def options(config, *, seeds, scopes, routes, providers, user_agent):
    """Restrict a validated Producer configuration. Cannot add hosts, contracts or providers."""
    require(isinstance(config, dict) and config.get("schema") == CONFIG and config.keys() <= KEYS,
            "invalid growth configuration")
    require(type(config.get("enabled")) is bool, "explicit growth switch required")
    if not config["enabled"]:
        return None
    require(seeds and scopes, "both native catalogs are required")
    for key in ("hosts", "exact_paths", "retained", "consumed", "feedback"):
        require(isinstance(config.get(key, []), list), "expected growth list")
    hosts = set(config["hosts"])
    native = {s["host"] for s in scopes["scopes"]} | set(growth.ENGINES.values())
    supported = set(growth.HOSTS) | set(growth.ENGINES.values())
    require(hosts and hosts <= supported & native & routes.keys()
            and all(routes[h]["transport"] == "https" for h in hosts), "unconfigured growth host")
    paths = config.get("exact_paths", [])
    for link in [*paths, *config.get("retained", []), *config.get("consumed", [])]:
        require(growth.public_link(link), "invalid public path")
    require(all(urlsplit(u).netloc in hosts and not u.endswith(".csv") for u in paths),
            "invalid page approval")
    require("archive95.net" not in hosts or "retained" in config, "declare local Archive95 coverage")
    require(all(isinstance(r, dict) for r in config.get("feedback", [])), "invalid operator feedback")
    minimum, maximum = seconds(config.get("min_scan_s", 1)), seconds(config.get("max_scan_s", 60))
    require(0 < minimum <= maximum, "invalid scan interval")
    return (runtime.Driver(seeds=seeds, scopes=scopes, providers=providers, user_agent=user_agent,
                           routes={key: routes[key] for key in sorted(hosts)},
                           retained=config.get("retained", []), exact_paths=tuple(sorted(set(paths)))),
            minimum, maximum)


class Session:
    """One instance per Producer, refreshed under the existing owner lock."""

    def __init__(self, state):
        self.path = state / "growth.json"
        self.status = state / "growth-status.json"
        self.signature = ()
        self.driver = None
        self.next_scan = 0
        self.delay = 0
        self.base_families = None
        self.failed_at = None

    def _report(self, state, **details):
        report = dict(schema=STATUS, state=state, checked_at=time.time(),
                      accounting="discovery_only", **details)
        save(self.status, report, replace=True)
        return report

    @staticmethod
    def _generation(frontier):
        try:
            return runtime._generation(frontier.db, time.time())
        except (KeyError, TypeError, ValueError):
            # The projection error may itself be in the generation marker.
            # The bounded timer still provides recovery in this case.
            return None

    def _stop(self, frontier, producer, reason, **details):
        was_on = self.driver is not None
        self.driver = None
        if self.base_families is not None:
            producer._setup["families"] = list(self.base_families)
        removed = runtime.deactivate(frontier, seeds=producer._growth_seeds or {"seeds": []},
                                     scopes=producer._growth_scopes or {"scopes": []})
        if reason or was_on or removed or self.path.exists() or self.status.exists():
            return self._report("invalid" if reason else "disabled", reason=reason, removed=removed, **details)
        return None

    def refresh(self, frontier, producer):
        """File changes take effect before the next grant, independent of the scan timer."""
        try:
            stat = self.path.stat()
            signature = (stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
        except FileNotFoundError:
            signature = None
        changed = self.signature != signature
        if changed:
            self.failed_at = None
            self.delay = self.next_scan = 0
        elif self.failed_at is not None:
            now = time.monotonic()
            if now < self.next_scan:
                if now < self.next_check:
                    return None
                self.next_check = now + self.minimum
                if self.generation == self._generation(frontier):
                    return None
        if changed or self.failed_at is not None:
            if self.base_families is None and "families" in producer._setup:
                self.base_families = tuple(producer._setup["families"])
            try:
                self.config = decode(self.path.read_text("utf-8-sig")) if signature else {}
                selected = options(self.config, seeds=producer._growth_seeds, scopes=producer._growth_scopes,
                                   routes=producer.routes, providers=producer.providers,
                                   user_agent=producer.user_agent) if signature else None
            except (KeyError, TypeError, ValueError, OSError) as exc:
                report = self._stop(frontier, producer, type(exc).__name__)
                self.signature = signature
                self.failed_at = None
                return report
            if selected is None:
                report = self._stop(frontier, producer, None)
                self.signature = signature
                return report
            self.driver, self.minimum, self.maximum = selected
            self.next_scan = 0
            self.signature = signature
        start = time.monotonic()
        if self.driver is None or start < self.next_scan:
            return None
        setup = {"families": list(producer._setup["families"])}
        try:
            report = self.driver.refresh(frontier, setup=setup, consumed=self.config.get("consumed", []),
                                         feedback=self.config.get("feedback", []))
        except (KeyError, TypeError, ValueError) as exc:
            # A malformed private projection must neither enlarge permissions
            # nor bring down the native discovery service.
            if self.failed_at is None:
                self.failed_at = start
                self.delay = 0
            now = time.monotonic()
            self.delay = min(self.maximum, max(self.minimum, (now - start) * 4, self.delay * 2))
            report = self._stop(frontier, producer, "projection_" + type(exc).__name__,
                                stalled_s=now - self.failed_at, next_scan_s=self.delay)
            self.generation = self._generation(frontier)
            self.next_check, self.next_scan = now + self.minimum, now + self.delay
            return report
        elapsed = time.monotonic() - start
        recovery = {}
        if self.failed_at is not None:
            recovery["recovered_after_s"] = start + elapsed - self.failed_at
            self.failed_at = None
        # Back off scans, never network grants. New evidence or a changed
        # configuration returns to the fast path. Bound long scans by cost.
        self.delay = min(self.maximum, max(self.minimum, elapsed * 4, 0 if report["changed"] else self.delay * 2))
        self.next_scan = start + elapsed + self.delay
        if not report["changed"] and not recovery:
            return None
        if "retry" in report:
            # Another connection changed the decision inputs during the
            # scan. Do not issue new GETs against a superseded configuration.
            self.next_scan = 0
        else:
            updated = sorted(set(self.base_families).union(report["families"]))
            if updated != producer._setup["families"]:
                _inherit_progress(frontier.db, producer, self.base_families, updated)
                producer._setup["families"] = updated
        return self._report("retry" if "retry" in report else "enabled", result=report,
                            duration_ms=round(1000 * elapsed), next_scan_s=self.delay,
                            config_sha256=fingerprint(self.config), **recovery)
