"""Project the native Catalog / Pages discovery changefeed into D140 Supply.

The discovery file stores metadata and page operations only.  No source consumer
queue is opened.  A turn drains one page of local changes first and issues at
most one metadata GET, exclusively through the caller's budgeted transport.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import time
from collections import Counter
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from time import time as wall_time
from types import SimpleNamespace
from urllib.parse import urlsplit

from .. import (
    source_candidates,
    source_frontier,
    source_intake,
    source_pages,
    source_relevance,
    source_research_assets,
    source_watch,
)
from ..locking import CollectorBusy, collector_lock
from ..source_bulk_inventory import bootstrap_config
from ..source_execution import _validate
from ..source_link_handoff import SourceLinkHandoff
from ..source_network import public_url
from . import discovery_growth_owner, native, supply
from .common import (
    KINDS,
    checked,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    save,
    seconds,
    sync,
    sync_dir,
    uid,
    wire,
)

FORMATS = ("text", "html", "cdx", "cdxj", "json-metadata", "tei", "urls", "hosts")
# The discover loop polls an idle lane after 30 s plus jitter. A provider
# deadline may shorten that poll but cannot delay newly available sources.
_IDLE_POLL = 30
# Keep the parser's original identities and qualifiers. Local cache paths,
# duplicate relevance evidence and research notes stay in the discovery file.
_FIELDS = ("source_id", "candidate_id", "source_url", "origin_family", "source_role",
           "candidate_kind", "format", "format_binding", "format_fallback",
           "expected_bytes", "checksums", "acquisition_key", "acquisition_qualifiers",
           "source_record_conflict", *native.OPTIONS)


class _Snapshot(sqlite3.Connection):
    """Hash a shared retained catalog page once per read transaction."""

    checked_bodies: set[str]


class _Rotate:
    """Only a confirmed unspent gate refusal can select a different provider."""

    waits = None
    skipped = frozenset()
    transport = None
    eligible_providers = frozenset()

    def next_opening(self):
        # Capture before native selection. All providers can already be
        # cooling down, in which case no fresh grant refusal reaches run().
        if not self.waits:
            return None
        now = time.monotonic()
        return min((due for key, (due, cooldown) in self.waits.items()
                    if key in self.eligible_providers and cooldown and due > now), default=None)

    def run(self, *args, **kwargs):
        if self.waits is None or len(self.eligible_providers) < 2:
            return super().run(*args, **kwargs)
        now = time.monotonic()
        self.skipped = {k for k, (deadline, _) in self.waits.items() if deadline > now}
        refused = False
        while True:
            try:
                result = super().run(*args, **kwargs)
                break
            except NotReady as exc:
                provider = getattr(exc, "provider", None)
                owner = self.transport
                journal = getattr(owner, "journal", None)
                if (exc.reason != "provider_wait" or not provider or provider in self.skipped
                        or getattr(owner, "receipt", None) is not None or journal and journal.exists()):
                    raise
                self.skipped.add(provider)
                self.waits[provider] = (time.monotonic() + exc.retry_after_s, getattr(owner, "cooldown", False))
                refused = True
                # Owner._claim sets this before clearing its unspent journal.
                # The next provider needs its own fresh grant and wait value.
                if journal and hasattr(owner, "wait"):
                    owner.wait, owner.cooldown = 0, False
        if refused and not result["attempted_this_run"]:
            # A provider skipped at the start of this turn can reopen
            # sooner than the one just refused. Wake for the first opening.
            due, cooldown = min(self.waits[k] for k in self.skipped)
            delay = min(_IDLE_POLL, max(0, due - time.monotonic()))
            if journal and hasattr(owner, "wait"):
                owner.wait, owner.cooldown = delay, cooldown
            raise NotReady(delay)
        # A real response ends this turn. Its Retry-After remains in the
        # immutable cost report and native provider cooldown. Do not also
        # sleep every unrelated provider in this lane for the same interval.
        receipt = getattr(self.transport, "receipt", None) or {}
        delay = receipt.get("retry_after_s")
        if (result["attempted_this_run"] == 1
                and receipt.get("provider") in self.eligible_providers
                and receipt.get("requests") == 1 and receipt.get("unknown") is False
                and receipt.get("last_status") in (401, 403, 429, 503)
                and delay and delay == getattr(self.transport, "wait", None)):
            self.waits[receipt["provider"]] = (time.monotonic() + delay, True)
            self.transport.wait = 0
        return result


class RoutedFrontier(_Rotate, source_frontier.Frontier):
    def choose(self, providers, max_depth, excluded=(), *args, **kwargs):
        return super().choose(providers, max_depth, self.skipped.union(excluded), *args, **kwargs)


class RoutedPages(_Rotate, source_pages.PageFrontier):
    """Skip network-ineligible pages for this pass, retaining their full historical state."""

    permitted_hosts = None
    agent = None
    routes = None

    def network_candidates(self, max_depth):
        hosts = self.permitted_hosts
        with closing(super().network_candidates(max_depth)) as candidates:
            for row in candidates:
                if hosts is not None or self.skipped:
                    url = urlsplit(row["url"])
                    if hosts is not None and (url.scheme != "https" or url.netloc not in hosts):
                        continue
                    robots, _ = self._robots_fetch_state("https://" + url.netloc, self.agent)
                    hop = urlsplit(robots)
                    if hosts is not None and (hop.scheme != "https" or hop.netloc not in hosts):
                        continue
                    if self.skipped and any(self.routes.get(h, {}).get("provider", h) in self.skipped
                                            for h in (url.netloc, hop.netloc)):
                        continue
                yield row


class ProducerBusy(CollectorBusy):
    """A local owner was already active before this turn did any work."""


class NotReady(Exception):
    """The shared gate did not permit a request. Never raise after sending."""

    def __init__(self, retry_after_s, reason="provider_wait"):
        self.retry_after_s, self.reason = seconds(retry_after_s), reason
        super().__init__(reason)


def _kind(db, kind):
    require(kind in KINDS, "invalid discovery data kind")
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='discovery_policy_meta'").fetchone():
        bound = db.execute("SELECT value FROM discovery_policy_meta WHERE key='competition_data_kind'").fetchone()
        require(not bound or json.loads(bound[0]) == kind, "discovery data kind mismatch")


def _verify_bodies(db, refs, seen):
    for ref in refs:
        checksum = ref["source_sha256"]
        if checksum in seen or ref.get("metadata_kind") == "verified_source_parser_link":
            continue  # Handoff binds an actual remote receipt, never a local original.
        row = db.execute("SELECT rowid FROM bodies WHERE sha=?", (checksum,)).fetchone()
        require(row, "missing retained metadata")
        hasher = hashlib.sha256()
        with db.blobopen("bodies", "bytes", row[0], readonly=True) as stream:
            while chunk := stream.read(65536):
                hasher.update(chunk)
        require(hasher.hexdigest() == checksum, "retained metadata digest mismatch")
        seen.add(checksum)


def _source(decision, kind, db, seen):
    task = decision["task"]
    require(decision["allowed"] and decision["action"] in ("consume", "inspect") and task,
            "candidate not admitted: " + decision["reason"])
    url = task["source_url"]
    require(public_url(url) == url and not source_candidates.common_source_url(urlsplit(url))
            and not source_candidates.COMMON_CRAWL.search(task["origin_family"]), "invalid discovery source")
    refs, selected = task["source_relevance_witnesses"], task["metadata_witness"]
    _verify_bodies(db, refs, seen)
    witness = {key: selected[key] for key in ("parent", "resource_id", "locator", "source_url", "source_sha256")}
    lineage = {"producer": "catalog", "action": decision["action"], "witness_count": len(refs),
               "witnesses_sha256": fingerprint(refs), "semantics_sha256": fingerprint(task["source_semantics"]),
               "source_sha256": witness["source_sha256"], "metadata_url": witness["source_url"],
               "parent": witness["parent"],
               "resource_id": witness["resource_id"]}
    if len(wire(lineage)) > 2048:
        lineage.pop("metadata_url")
        lineage["witness_sha256"] = fingerprint(witness)
    require(len(wire(lineage)) <= 2048, "oversized discovery lineage")
    source = {key: task[key] for key in _FIELDS if key in task}
    # The candidate version can be a checksum label or the empty string.
    # Acquisition versions are supplied by the original qualifiers alone.
    source["candidate_version"] = source.pop("version", task["version"])
    if probe := task.get("source_scope_probe"):
        source["source_scope_probe"] = {key: probe[key] for key in ("etag", "validator_url", "receipt_sha256")
                                        if key in probe}
    return dict(source, data_kind=kind, lineage=lineage, metadata_witness=witness, source_locator=witness["locator"])


@contextmanager
def snapshot(path, kind):
    """Short consistent read transaction over an independently trusted ledger."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, factory=_Snapshot)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        db.checked_bodies = set()
        _kind(db, kind)
        yield db


def verify(source, db):
    """Repeat native admission including every witness and current history.

    A sealed line authenticates file delivery only. The caller supplies a
    trusted discovery snapshot independently of that line.
    """
    _kind(db, source.get("data_kind"))
    candidate_id = source.get("candidate_id")
    require(isinstance(candidate_id, str) and candidate_id, "missing discovery candidate")
    decision = source_intake.candidate_admission(db, candidate_id)
    current = _source(decision, source["data_kind"], db, getattr(db, "checked_bodies", set()))
    require(wire(current) == wire(source), "discovery binding changed")
    return decision


def _seal(values, decision, key):
    """Authenticate a minimal projection of an independently held snapshot.

    The discovery owner has just verified all bodies, historical exclusions
    and scope semantics under the same read transaction. No database path,
    witness body, parser-result location or free-form research note travels.
    """
    proof = {"schema": "d140.catalog.approval.v1", "revision": source_intake.PARSER_BINDING_REVISION,
             "semantics": decision["task"]["source_semantics"]}
    if prior := decision.get("historical_prior"):
        proof["prior_sha256"] = fingerprint(prior)
        proof["prior"] = {k: prior[k] for k in
                          ("kind", "source_url", "historical_basis", "carrier_publication_year") if k in prior}
        witness = prior["metadata_witness"]
        proof["prior"]["metadata_witness"] = {k: witness[k] for k in
            ("parent", "resource_id", "locator", "source_url", "source_sha256")}
    return {**values, "approval": proof,
            "tag": hmac.digest(key, wire([values, proof]), "sha256").hex()}


@dataclass(frozen=True)
class Approved:
    source: str
    decision: dict


def verify_approval(entry, key, kind):
    """Accept only the scope and provider options the trusted owner sealed."""
    values = dict(entry)
    tag, proof = digest(values.pop("tag")), values.pop("approval")
    require(hmac.compare_digest(tag, hmac.digest(key, wire([values, proof]), "sha256").hex()),
            "catalog approval authentication failed")
    source = values["source"]
    lineage, witness = source["lineage"], source["metadata_witness"]
    require(proof["schema"] == "d140.catalog.approval.v1" and source["data_kind"] == kind
            and proof["revision"] == source_intake.PARSER_BINDING_REVISION
            and lineage["producer"] == "catalog" and lineage["semantics_sha256"] == fingerprint(proof["semantics"])
            and all(lineage[k] == witness[k] for k in ("parent", "resource_id", "source_sha256"))
            and witness["locator"] == source["source_locator"], "wrong discovery proof")
    decision = source_relevance.evaluate(source, semantics=proof["semantics"], historical_prior=proof.get("prior"))
    require(decision["allowed"] and decision["action"] == lineage["action"], "changed source scope")
    if decision["action"] == "inspect":
        decision["prior_sha256"] = digest(proof["prior_sha256"])
    return values, Approved(fingerprint(source), decision)


def approval_key(value):
    return bytes.fromhex(digest(value)) if value is not None else None


def _routes(routes):
    result = {}
    for host, route in routes.items():
        require(host and public_url("https://" + host + "/") == "https://" + host + "/"
                and urlsplit("https://" + host).hostname == host, "expected exact lowercase source host")
        require(isinstance(route, dict) and route.keys() <= {
            "provider", "contract", "transport", "durability", "output_max_bytes", "priority",
            "requests_max", "bytes_max", "input_max_bytes", "node_id"}, "invalid source route")
        identifier(route.get("provider"))
        require(isinstance(route.get("contract"), str) and route["contract"].strip(), "missing source contract")
        integer(route.get("output_max_bytes"), 1)
        transport = route.get("transport", "https")
        if transport == "https":
            integer(route.get("requests_max"), 2)
            integer(route.get("bytes_max"), 2)
        else:
            require(transport == "retained" and not route.get("requests_max") and not route.get("bytes_max"),
                    "invalid retained route")
        result[host] = {"transport": transport, **route}
    return result


class Producer:
    """One private metadata ledger and a durable changefeed cursor.

    seeds and scopes name the native source-catalog / source-page JSON configs.
    providers selects search APIs, detail_providers selects exact-item APIs.
    routes maps exact original hosts (not metadata hosts) to a D140 provider,
    contract, requests_max, bytes_max and output_max_bytes. The default is HTTPS.
    max_bytes bounds metadata responses independently of original acquisition.
    """

    def __init__(self, state, directory, *, data_kind, routes, page=128, seeds=None, scopes=None,
                 providers=(), detail_providers=None, formats=FORMATS, interval=0, refresh_hours=24,
                 max_bytes=2097152, max_children=None, max_pages=None, max_depth=None,
                 user_agent="Creeperman-D140", catalog_key=None):
        require(data_kind in KINDS, "invalid discovery data kind")
        self.state, self.directory, self.kind = mkdir(state), mkdir(directory), data_kind
        self.path = self.state / "discovery.sqlite"
        self.lock, self.cursor, self.pending = (self.state / s for s in ("producer", "cursor.json", "pending.json"))
        self.routes, self.formats = _routes(routes), sorted(set(formats))
        require(self.formats and set(self.formats) <= set(FORMATS) | {"iso9660", "warc", "arc"}, "invalid native formats")
        self.key = approval_key(catalog_key)
        binding = [source_intake.PARSER_BINDING_REVISION, self.routes, self.formats]
        if self.key:
            binding.append(hmac.digest(self.key, b"d140.catalog.approval.v1", "sha256").hex())
        self.binding = fingerprint(binding)
        self.page, self.max_bytes = integer(page, 1, 1000), integer(max_bytes, 1)
        self.interval, self.refresh = seconds(interval), timedelta(hours=seconds(refresh_hours))
        require(self.interval <= 3600 and self.refresh.total_seconds() > 0, "invalid metadata interval")
        self.user_agent = user_agent
        self.bounds = {"max_children": max_children, "max_depth": max_depth, "max_pages": max_pages}
        for key, value in self.bounds.items():
            if value is not None:
                integer(value, 0 if key == "max_depth" else 1)
        self.seeds, self.scopes = Path(seeds) if seeds else None, Path(scopes) if scopes else None
        self.providers = list(providers)
        self.details = list(source_frontier.DETAIL_PROVIDERS if detail_providers is None else detail_providers)
        self._setup = None
        self._handoff = None
        # Provider hints are local to the lane. Durable cooldowns and costs
        # belong to the native ledger and Frontier across policy changes.
        self._waits = {"catalog": {}, "pages": {}}
        self._growth = discovery_growth_owner.Session(self.state)
        self._growth_seeds = self._growth_scopes = None
        save(self.state / "identity.json", {"schema": "d140.catalog.v1", "data_kind": data_kind})

    def snapshot(self):
        return snapshot(self.path, self.kind)

    def _line(self, decision, db, seen):
        # A local format or route change replays the feed. Avoid reading
        # whole metadata bodies for rows this configuration cannot release.
        task = decision["task"]
        require(task["format"] in self.formats, "unsupported_native_format")
        parsed = urlsplit(task["source_url"])
        route = self.routes.get(parsed.hostname)
        require(route and parsed.port is None, "source_route_required")
        if route["transport"] == "https":
            require(parsed.scheme == "https", "https_required")
        else:
            require(task["checksums"].get("sha256") and task.get("expected_bytes") is not None,
                    "retained_identity_required")
        source = _source(decision, self.kind, db, seen)
        values = {"priority": task["priority"], **route, "source": source}
        return wire(_seal(values, decision, self.key) if self.key else values) + b"\n"

    def _read(self, db, write):
        _kind(db, self.kind)
        cursor = decode(self.cursor.read_bytes()) if self.cursor.exists() else {}
        rebind = bool(cursor and cursor["binding"] != self.binding)
        batch = source_intake.change_batch(SimpleNamespace(db=db), generation=cursor.get("generation"),
            after=0 if rebind else cursor.get("after", 0), limit=self.page)
        require(batch["available"], "source file changefeed unavailable")
        if rebind and not batch["reset"]:
            batch.update(reset=True, reset_reason="binding_changed")
        counts, decisions = Counter(), []
        checksum, seen, size = hashlib.sha256(), set(), 0
        for candidate_id in batch.pop("candidate_ids"):
            decision = source_intake.candidate_admission(db, candidate_id)
            action, reason = decision["action"], decision["reason"]
            if decision["allowed"] and action in ("consume", "inspect"):
                try:
                    line = self._line(decision, db, seen)
                except ValueError as error:
                    action, reason = "defer", str(error)
                else:
                    write(line)
                    size += len(line)
                    checksum.update(line)
            counts[action] += 1
            decisions.append({"candidate_id": candidate_id, "action": action, "reason": reason})
        release = {**batch, "binding": self.binding, "counts": dict(counts), "decisions": decisions,
                   "data_kind": self.kind, "sha256": checksum.hexdigest(), "bytes": size}
        release["feed"] = "catalog-" + fingerprint(release) + ".jsonl" if release["bytes"] else None
        return release

    def _finish(self, sealed=None):
        # A crash before cursor publication resumes this exact release even if
        # the native feed has since compacted a candidate into a later change.
        release = decode(self.pending.read_bytes())
        require(release["data_kind"] == self.kind, "catalog journal data kind mismatch")
        if name := release["feed"]:
            require(name == "catalog-" + fingerprint({k: v for k, v in release.items() if k != "feed"}) + ".jsonl",
                    "catalog journal mismatch")
            path = checked(self.directory / name, release["bytes"], digest(release["sha256"]))
            receipt = supply.seal(path, self.kind, counts=release["counts"])
            if sealed:
                sealed(name, receipt)
        save(self.state / "releases" / (fingerprint(release) + ".json"), release)
        save(self.cursor, {"generation": release["generation"], "after": release["through"],
                           "binding": release["binding"]}, replace=True)
        self.pending.unlink()
        sync_dir(self.state)
        return release

    def _project(self, db, sealed=None):
        if self.pending.exists():
            return self._finish(sealed)
        # Creating even an empty file changes the feed directory's mtime and
        # forces Supply to rescan all historical receipts on every idle turn.
        staged = self.directory / (uid() + ".part")
        stream = None
        try:
            with ExitStack() as stack:
                def write(line):
                    nonlocal stream
                    if stream is None:
                        stream = stack.enter_context(staged.open("xb"))
                    stream.write(line)

                db.execute("SAVEPOINT d140_catalog_snapshot")
                try:
                    release = self._read(db, write)
                finally:
                    db.execute("RELEASE d140_catalog_snapshot")
                if stream:
                    sync(stream)
            if not release["decisions"] and not release["reset"]:
                return release
            if release["feed"]:
                dest = self.directory / release["feed"]
                try:
                    publish(staged, dest)
                except FileExistsError:
                    checked(dest, release["bytes"], release["sha256"])
            save(self.pending, release)
            return self._finish(sealed)
        finally:
            if stream:
                staged.unlink(missing_ok=True)

    def project(self, db):
        """Project one batch from a separate, trusted read-only source ledger."""
        with collector_lock(self.lock):
            return self._project(db)

    def feedback(self, task, *, batch_id, receipt_id, version, facts, costs):
        """Attach an independently verified review and physical cost events.

        facts contains observed True or unresolved None values for
        source_located, core_year_content, evidence_bearing. costs is a list of
        {event_id, stage, requests, received_bytes, active_seconds, elapsed_seconds}
        using stable physical event IDs and omitting unmeasured dimensions.
        """
        from . import catalog_feedback
        require(task.get("data_kind") == self.kind, "feedback data kind mismatch")
        require(self.path.is_file(), "missing discovery ledger")
        with (collector_lock(self.state / "feedback"), closing(source_frontier.Frontier(self.path)) as frontier,
              frontier.db):
            frontier.policy.bind_competition_data_kind(self.kind)
            return catalog_feedback.record(frontier, task, batch_id=batch_id, receipt_id=receipt_id,
                version=version, facts=facts, costs=costs)

    def close(self):
        if self._handoff is not None:
            stack, _, _ = self._handoff
            self._handoff = None
            stack.close()

    def handoff(self, item, *, max_records=1024):
        """Import one bounded quantum of an independently verified parser result.

        Repeat with this same item until complete. A D140 URI names the remote
        verification receipt, not a promise of present custody. Only the exact
        parser JSONL is read. No link is published before its full hash passes.
        """
        task, manifest = item["task"], item["manifest"]
        require(item.get("data_kind", self.kind) == task.get("data_kind", self.kind) == self.kind,
                "parser result data kind mismatch")
        require("data_kind" in item or "data_kind" in task, "missing parser result data kind")
        _validate({**task, "input": manifest["input"]})
        raw, worker = item["raw_cache"], identifier(item["worker"])
        if str(raw.get("path", "")).startswith("d140://"):
            expected = f"d140://{worker}/sha256/{digest(manifest['input']['sha256'])}"
            require(raw["path"] == expected and raw.get("retained", False) is False
                    and raw.get("storage", "verified_remote_receipt") == "verified_remote_receipt",
                    "invalid remote verification receipt")
            item = {**item, "raw_cache": dict(raw, storage="verified_remote_receipt", retained=False)}
        key = fingerprint([item["job"], worker, task, manifest, item["raw_cache"], str(item["result_path"])])
        # The scanner owns an open file and its running hash until EOF. A
        # second process must not delete its staging rows on a scan restart.
        if self._handoff is None:
            with ExitStack() as stack:
                stack.enter_context(collector_lock(self.state / "handoff"))
                frontier = stack.enter_context(closing(source_frontier.Frontier(self.path)))
                with frontier.db:
                    frontier.policy.bind_competition_data_kind(self.kind)
                scanner = stack.enter_context(closing(SourceLinkHandoff(frontier)))
                self._handoff = stack.pop_all(), key, scanner
        _, current, scanner = self._handoff
        require(key == current, "finish the active source link handoff first")
        try:
            report = scanner.consume(item, max_records=max_records)
        except BaseException:
            self.close()
            raise
        if report["complete"]:
            self.close()
        return report

    def _initialize(self, frontier):
        with frontier.db:
            frontier.policy.bind_competition_data_kind(self.kind)
        if self.seeds:
            seeds = decode(self.seeds.read_text(encoding="utf-8-sig"))
            assets = source_research_assets.load(self.seeds, seeds)
            seeds = source_research_assets.catalog_config(seeds, assets)
            seeds, bulk = bootstrap_config(frontier.db, seeds, self.providers)
            self._growth_seeds = seeds
            inventories = {a["family"] for a, _ in source_research_assets.open_operations(assets, "page_inventory")}
            families = inventories | {s["family"] for s in seeds["seeds"] if s["provider"] in
                (self.details if s.get("action") == "detail" else self.providers)}
            searches = source_watch.initialize(frontier, seeds, self.providers, self.details,
                                               allow_inventory_only=bool(inventories and self.details))
            source_research_assets.install(frontier, assets)
            self._setup = {"searches": searches, "families": sorted(families),
                           "bulk_scopes": bulk["scopes"] if bulk["source"] == "persisted_bootstrap" else ()}
        else:
            self._setup = {}
        if self.scopes:
            pages = source_pages.PageFrontier(frontier, max_bytes=self.max_bytes)
            self._growth_scopes = decode(self.scopes.read_text(encoding="utf-8-sig"))
            pages.init(self._growth_scopes)

    @contextmanager
    def _ownership(self, lane):
        """Always fence each native collector. Serialize shared work except the GET."""
        with ExitStack() as owner, ExitStack() as shared:
            try:
                if lane == "catalog":
                    owner.enter_context(source_frontier.catalog_lock(self.path, wait=False))
                elif lane == "pages":
                    owner.enter_context(collector_lock(str(self.path) + ".pages"))
                shared.enter_context(collector_lock(self.lock))
            except CollectorBusy as exc:
                raise ProducerBusy("discovery owner busy") from exc

            @contextmanager
            def transport_window(db):
                # Native owners commit their separate started rows before fetch.
                # Never let a peer wait on our DB write while we wait on its lock.
                if db.in_transaction:
                    yield
                    return
                shared.close()
                try:
                    yield
                finally:
                    # A response or a refused grant already exists. Wait for the
                    # peer's local section, including its pending cursor repair.
                    # Never let an OS lock error look like a network error to
                    # the native fetcher and continue writing without ownership.
                    try:
                        shared.enter_context(collector_lock(self.lock, wait=True))
                    except OSError as exc:
                        raise CollectorBusy("discovery ownership lost") from exc

            yield transport_window

    def _turn(self, frontier, lane, fetch, *, transport_window):
        # The legacy owner marks 'started' just before invoking fetch. A shared
        # gate refusal must undo that one unspent mark, never a real request.
        def get(url, *, headers=None):
            require(fetch is not None, "metadata network disabled")
            try:
                with transport_window(frontier.db):
                    return fetch(url, headers=headers)
            except NotReady as exc:
                provider = _unspent(frontier, lane, url)
                host = urlsplit(url).netloc
                exc.provider = provider or self.routes.get(host, {}).get("provider", host)
                raise

        options = {"daily_budget": None if fetch is not None else 0, "interval": self.interval, "fetch": get}
        # D140's owner journal tells us a refused grant is unspent.
        # Plain callbacks have no such proof and keep one-attempt semantics.
        waits = self._waits[lane] if getattr(fetch, "journal", None) is not None else None
        if lane == "pages":
            pages = RoutedPages(frontier, max_bytes=self.max_bytes)
            pages.waits, pages.transport, pages.routes = waits, fetch, self.routes
            pages.agent = self.user_agent
            pages.permitted_hosts = getattr(fetch, "page_hosts", None)
            pages.eligible_providers = {r["provider"] for h, r in self.routes.items()
                                        if pages.permitted_hosts is None or h in pages.permitted_hosts}
            pages.recover(self.bounds["max_children"])
            due = pages.next_opening()
            return due, source_pages.watch_tick(pages, **options, user_agent=self.user_agent,
                max_local_pages=self.page, max_depth=self.bounds["max_depth"], max_children=self.bounds["max_children"])
        require(self.seeds, "catalog requires seeds")
        frontier.waits, frontier.transport = waits, fetch
        frontier.eligible_providers = set(self.providers) | set(self.details)
        # Keep the native guest rate floors even with an externally budgeted
        # transport. No transport owned by this module ever dispatches a GET.
        with closing(source_frontier.http_fetcher(self.user_agent)) as defaults:
            get.catalog_limits = defaults.catalog_limits
        due = frontier.next_opening()
        return due, source_watch.tick(frontier, providers=self.providers, detail_providers=self.details,
            **self._setup, **self.bounds, **options, nonblocking=True, refresh=self.refresh,
            scan_limit=self.page, max_bytes=self.max_bytes)

    def tick(self, fetch=None, *, lane="catalog"):
        """Run one bounded turn. No callback or lane='project' means no HTTP."""
        require(lane in ("project", "catalog", "pages"), "unknown discovery lane")
        sealed = getattr(fetch, "sealed", None)
        with self._ownership(lane) as transport_window:
            if self.pending.exists():
                return {**self._finish(sealed), "work": {}}
            with closing(RoutedFrontier(self.path)) as frontier:
                if self._setup is None:
                    self._initialize(frontier)
                growth = self._growth.refresh(frontier, self)
                details = {"growth": growth} if growth else {}
                release = self._project(frontier.db, sealed)
                if growth and growth["state"] == "retry":
                    return {**release, "work": {"reason": "refresh_discovery_snapshot"}, **details}
                if lane == "project" or release["decisions"]:
                    return {**release, "work": {}, **details}
                due, work = self._turn(frontier, lane, fetch, transport_window=transport_window)
                release = self._project(frontier.db, sealed)
                if (getattr(fetch, "journal", None) is not None
                        and not release["decisions"] and not release["feed"]
                        and not work.get("attempted") and not work.get("attempted_this_run")
                        and getattr(fetch, "receipt", None) is None):
                    # Native interval and retry clocks survive owner restarts.
                    # They are wall-clock timestamps, unlike the gate hint.
                    # Waking rechecks both schedulers before any new request.
                    delay = max(0, due - time.monotonic()) if due is not None else _IDLE_POLL
                    if work.get("idle_reason") in ("provider_wait", "retry_wait", "authorization_wait", "robots_wait"):
                        opening = work.get("next_provider_at" if lane == "catalog" else "next_ready_at")
                        if opening is not None and (remaining := opening - wall_time()) > 0:
                            delay = min(delay, remaining)
                    if delay < _IDLE_POLL:
                        release.update(state="cooldown", retry_after_s=delay)
                return {**release, "work": work, **details}


def _unspent(frontier, lane, url):
    """Under the single synchronous owner, only this URL can be in flight."""
    db = frontier.db
    with db:
        if lane == "catalog":
            row = db.execute("""SELECT task_id,provider FROM attempts WHERE url=? AND status='started'
                                AND ended IS NULL ORDER BY rowid DESC LIMIT 1""", (url,)).fetchone()
            require(row, "missing unspent catalog start")
            db.execute("DELETE FROM attempts WHERE task_id=?", (row[0],))
            db.execute("UPDATE tasks SET state='queued' WHERE id=? AND state='started'", (row[0],))
            frontier.policy.state("catalog:" + row[0], "queued")
            return row["provider"]
        else:
            row = db.execute("""SELECT id,kind FROM page_requests WHERE url=? AND status='started'
                                AND ended IS NULL ORDER BY id DESC LIMIT 1""", (url,)).fetchone()
            require(row, "missing unspent page start")
            db.execute("DELETE FROM page_requests WHERE id=?", (row["id"],))
            if row["kind"] == "page":
                db.execute("UPDATE page_tasks SET state='queued' WHERE url=? AND state='started'", (url,))
                frontier.policy.state("page:" + url, "queued")
