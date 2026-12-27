"""Continuously admit witnessed Pastinter pages to a local recorded Frontier.

Workers share the read-only print/ store. Optional new GETs use the existing
discovery identity, durable grant journal, provider budget and live demand.
No row here is a settlement or an annual approval.
"""
import hashlib
from itertools import islice
from pathlib import Path
from time import monotonic

from .. import source_semantics
from ..locking import collector_lock
from . import directory_bot, publisher_directories as pd, publisher_discovery as discovery
from . import publisher_stream, publisher_window as window
from .acquire import open_source
from .common import MIB, checked, database, decode, digest, fingerprint, identifier, integer, mkdir, require, save, seconds
from .discover import Owner
from .http_memory import Memory

DDL = """
CREATE TABLE IF NOT EXISTS publisher_inputs(
 page TEXT PRIMARY KEY, task TEXT REFERENCES tasks, entries INTEGER NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS publisher_input_tasks ON publisher_inputs(task);
"""


class _Sample:
    # Explicitly scoped to the retained library, never B/A or net credits.
    def contains(self, year, host):
        return False


class _Journal(Owner):
    """One request authorization per search, including the robots allowance."""
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.memory = Memory()

    def reserve(self, url):
        self.memory.pending.clear()
        request = self._request(url)
        request["discovery"]["publisher_search"] = True
        save(self.journal, {"phase": "CLAIM", "request": request})
        self.grant = self._claim(request)
        self.started = monotonic()
        return self.grant is not None

    @staticmethod
    def _charges(cost):
        return {k: v for k, v in cost.items() if k not in ("network", "rules_saved", "rules_from")}

    def _cost(self, cost):
        return dict(self._charges(cost), elapsed_ms=round((monotonic()-self.started)*1000))

    def debit(self, cost):
        self._record(self.grant, self._cost(cost), "interrupted", phase="RUN")

    def stage(self, result, raw):
        reason = result.get("error") or "publisher_http_" + str(result["code"])
        self._record(self.grant, self._cost(result["cost"]), reason, phase="REPORT", response=raw,
                     publication=result if raw is not None else None)

    def _publish(self, result):
        base = self.producer.root/"print"
        marker = base/"attempts"/(identifier(result["attempt"])+".json")
        save(marker, result, replace=True)
        save(base/(fingerprint(result["url"])+".json"), result)

    def finish(self, result):
        # _one already holds the publisher session. Keep REPORT durable
        # through both local writes, even if the server accepted a replay.
        reply = super().recover(publish=self._publish)
        # Keep the original robots response only after its paid grant
        # was confirmed. Acquisition re-evaluates each target path.
        self.memory.commit(dict(attempt_id=self.grant["attempt_id"], cost=result["cost"], outcome="done"), reply)

    def recover(self):
        if not self.journal.is_file():
            return
        base = self.producer.root/"print"
        with collector_lock(base/"session"):
            record = decode(self.journal.read_bytes())
            if record["phase"] == "CLAIM":
                return super().recover()
            event = record["report"]["discovery"]
            cost = event["cost"]
            page = record.get("publication")
            if page is None and cost.get("last_status") == 200 and not cost["unknown"]:
                # Older owners published a marker before advancing RUN
                # to REPORT. Only inspect the archive on legacy recovery.
                for path in (base/"attempts").glob("*.json"):
                    old = decode(path.read_bytes())
                    if old.get("discovery_attempt") == event["attempt_id"] and old["state"] == "received":
                        require(page is None and path.name == old["attempt"]+".json", "ambiguous publisher receipt")
                        page = old
            if page is not None:
                ref = dict(sha256=digest(page["sha256"]), bytes=integer(page["bytes"]))
                marker = base/"attempts"/(identifier(page["attempt"])+".json")
                prior = decode(marker.read_bytes())
                with database(self.control.path) as db:
                    grant = db.execute("""SELECT url_sha256 FROM discovery_attempts WHERE attempt_id=?
                        AND grant_id=? AND node_id=? AND provider=? AND lane='pages'""",
                        (event["attempt_id"], event["grant_id"], self.node, self.producer.provider)).fetchone()
                require(grant and grant["url_sha256"] == fingerprint(page["url"])
                        and prior.get("discovery_attempt") == page["discovery_attempt"] == event["attempt_id"]
                        and prior["attempt"] == page["attempt"] and prior["url"] == page["url"]
                        and (prior["state"] == "reserved" or prior == page) and page["provider"] == window.HOST
                        and page["state"] == "received" and page["code"] == cost["last_status"] == 200
                        and not cost["unknown"] and self._charges(page["cost"]) ==
                        {k: v for k, v in cost.items() if k != "elapsed_ms"}, "unbound publisher receipt")
                checked(base/(ref["sha256"]+".body"), ref["bytes"], ref["sha256"])
                if record["phase"] == "RUN":
                    event.update(reason="publisher_http_200", response=ref)
                require(record["phase"] in ("RUN", "REPORT") and event.get("response") == ref,
                        "wrong publisher response")
                if "publication" not in record:
                    record.update(phase="REPORT", publication=page)
                    save(self.journal, record, replace=True)
            return super().recover(publish=self._publish)


def _source(page, entries):
    url = page["url"]
    meta = source_semantics.describe(dict(
        kind="file_descriptor", identity=url, url=url,
        metadata_locator="pastinter-v1:" + fingerprint(sorted({e["witness"]["date_basis"] for e in entries})),
        temporalCoverage=sorted({str(e["year"]) for e in entries})))
    return dict(source_id="pastinter-page-" + page["sha256"][:24], source_url=url,
                source_role="original", format="html", origin_family="pastinter",
                source_semantics=meta, input={k: page[k] for k in ("sha256", "bytes")})


class Feed:
    formats = ["html"]

    def __init__(self, frontier, root, *, terms, provider, max_pending, shared_inputs,
                 output_max_bytes=4*MIB, agent="Creeperman-D140", history=None,
                 acquire=False, opener=open_source, concurrency="auto", start_interval_s=0):
        self.frontier = frontier
        self.kind = frontier.kind
        require(self.kind == "recorded" and shared_inputs is True,
                "publisher feed requires recorded workers sharing print/")
        self.root = Path(root).resolve()
        self.plan = discovery.partitions(terms, ())
        require(self.plan["searches"], "declare at least one publisher query")
        self.provider = identifier(provider)
        self.limit = integer(max_pending, 1)
        self.output = integer(output_max_bytes, 1)
        self.history = history
        self.work = mkdir(frontier.path.parent/"publisher-feed")
        self.clock = frontier.clock
        self.agent, self.opener = agent, opener
        self.routes = {provider: dict(provider=provider, output_max_bytes=self.output, bytes_max=window.SIZE)}
        self.owner = None
        self.lanes = {}
        self.confirmed = Memory()
        # Explicit provider consent is independent of the worker pool.
        parallel = frontier.publisher and provider in frontier.publisher["parallel"]
        cap = min(self.limit, frontier.limits.connections, frontier.limits.window)
        self.width = min(cap, integer(concurrency, 1)) if concurrency != "auto" else cap
        from .publisher_pipeline import PacedWindow
        self.spacing = seconds(start_interval_s)
        self.window = PacedWindow(self.spacing)
        self.pipelined = acquire and bool(parallel) and (self.width > 1 or self.spacing > 0)
        require(not acquire or not self.spacing or parallel, "start pacing requires a windowed publisher")
        if acquire:
            cfg = frontier.discovery
            require(cfg and cfg.get("publisher_provider") == provider and provider in cfg["providers"]
                    and window.HOST in frontier.providers[provider]["hosts"]
                    and cfg["providers"][provider]["requests_max"] >= 2,
                    "missing publisher discovery budget")
            self.owner = self._lane(0)
        self.checkpoint = self.work/"state.json"
        self._previous = None
        self._coverage = None
        self._book_sha = self._catalog = None
        self._projection = None
        self.version = directory_bot.implementation("pastinter-v1")
        with database(frontier.path, schema=DDL):
            pass

    def _lane(self, slot):
        if slot not in self.lanes:
            root = self.work/"grants"
            if slot:
                root = root/("slot-"+str(integer(slot,1)))
                require(not root.is_symlink(), "linked publisher journal")
            self.lanes[slot] = _Journal(root, self.frontier, self, node=self.frontier.discovery["node"],
                    kind=self.kind, lane="pages", agent=self.agent, clock=self.clock, limits=self.frontier.limits)
        return self.lanes[slot]

    def _recover(self):
        self.owner.recover()
        # A smaller current window must still finish every earlier report.
        for prior in sorted(self.owner.state.glob("slot-*/request.json")):
            slot = int(prior.parent.name[5:])
            require(prior.parent.name == f"slot-{slot}" and slot > 0 and not prior.is_symlink(),
                    "invalid publisher journal")
            self._lane(slot).recover()

    def _depth(self):
        # Buffered originals and delivered-but-unacknowledged batches both
        # occupy the local buffer. Blocked tasks cannot starve sibling pages.
        with database(self.frontier.path) as db:
            return db.execute("""SELECT count(*) FROM (
                SELECT t.task_id FROM tasks t WHERE t.state IN ('READY','LEASED','DEFERRED')
                    AND EXISTS (SELECT 1 FROM publisher_inputs p WHERE p.task=t.task_id)
                UNION ALL
                SELECT b.task_id FROM batches b WHERE b.state='PENDING' AND b.lost IS NULL
                    AND EXISTS (SELECT 1 FROM publisher_inputs p WHERE p.task=b.task_id)
                LIMIT ?)""", (self.limit,)).fetchone()[0]

    def _unchanged(self, load, receipts):
        # Inspect the open ends first: an arriving Next can go straight to
        # discovery without scanning the previous chain an extra time.
        old = self._previous
        if not old or old["problems"] or old["sampled"] or old["plan"] != self.plan:
            return False
        try:
            if any(load(p["site"], p["url"]) is not None for p in old["pending"]):
                return False
            for p in old["pages"].values():
                if load(p["site"], p["url"]) is None or receipts[p["url"]]["sha256"] != p["sha256"]:
                    return False
        except (ValueError, KeyError, OSError, TypeError):
            # Reconcile normally: a broken page may hide valid descendants.
            return False
        return True

    def _read(self, receipts=None):
        # Verify every receipt and the actual bytes on every traversal.
        # Never retain raw pages, trust an mtime or restore a cached graph
        # from disk. Receipt-only changes still refresh ordering and cost.
        if receipts is None:
            receipts = {}

        def load(site, url):
            original = discovery._receipt(self.root, site, url)
            if original:
                receipts[url] = original[0]
                return original[1]

        if self._unchanged(load, receipts):
            return self._previous
        receipts.clear()
        state = discovery.discover(self.plan, load, previous=self._previous)
        if not self._previous or self._previous["digest"] != state["digest"]:
            discovery.checkpoint(self.checkpoint, state)
            self._coverage = discovery.coverage(state)
        self._previous = state
        return state

    def _books(self):
        url = pd.PRINT+"/books"
        original = discovery._receipt(self.root, "print", url)
        if not original:
            return None
        if original[0]["sha256"] != self._book_sha:
            self._catalog = pd.books(url, original[1])
            self._book_sha = original[0]["sha256"]
        return self._catalog

    def _prices(self, state, catalog, receipts=None):
        # publisher_stream.select credits the first observation of a key.
        # Reuse only a complete chronological prefix with identical costs,
        # parser and catalogue. Backfill or withdrawal forces a full replay.
        edition = fingerprint([self.version, catalog])
        schedule = []
        for page in state["pages"].values():
            if page["kind"] != "search":
                continue
            if receipts is None:
                original = discovery._receipt(self.root, "print", page["url"])
                receipt = original and original[0]
            else:
                receipt = receipts[page["url"]]
            require(receipt and receipt["sha256"] == page["sha256"], "publisher receipt changed after traversal")
            schedule.append(discovery.retained_record(receipt, None)[:2])
        schedule.sort(key=lambda row: (row[0], row[1]["url"]))
        start, prior, credits = 0, set(), {}
        if self._projection:
            version, prefix, seen, saved = self._projection
            if version == edition and schedule[:len(prefix)] == prefix:
                start, prior, credits = len(prefix), seen, saved
        if start != len(schedule):
            def inputs():
                for at, ref in schedule[start:]:
                    item = discovery._receipt(self.root, "print", ref["url"])
                    require(item and discovery.retained_record(*item)[:2] == (at, ref),
                            "publisher receipt changed after traversal")
                    yield at, ref, item[1]

            result = publisher_stream.project_all(self.work/"projection.sqlite", _Sample(), years={},
                                                  catalog=catalog, inputs=inputs(), prior=prior)
            # No B, exclusions, settled keys or evidence filtering here.
            # 'entries' covers exactly the distinct keys outside prior.
            prior = prior.union((e["year"], e["selector"]["hostname"]) for _, e, _ in result["entries"])
            credits = {**credits, **result["credits"]}
        self._projection = edition, schedule, prior, credits
        return {url: credit.copy() for url, credit in credits.items()}

    def _admit(self, state, catalog, room, counts):
        edition = fingerprint([self.version, catalog])
        pages = (p for p in state["pages"].values() if p["kind"] == "search")
        pending, waiting = [], 0
        with database(self.frontier.path) as db:
            # Batch indexed lookups while preserving traversal order. Count
            # the tail without retaining another copy of the whole backlog.
            while chunk := list(islice(pages, 256)):
                batch = {fingerprint([p["url"], p["sha256"], edition]): p for p in chunk}
                marks = ",".join("?" for _ in batch)
                for (key,) in db.execute(f"SELECT page FROM publisher_inputs WHERE page IN ({marks})", tuple(batch)):
                    del batch[key]
                waiting += len(batch)
                pending.extend(islice(batch.items(), room-len(pending)))
        for key, p in pending:
            raw = discovery.retained(self.root)("print", p["url"])
            require(raw is not None and hashlib.sha256(raw).hexdigest() == p["sha256"], "changed publisher receipt")
            entries = pd.entries(p["url"], raw, catalog=catalog)
            prepared = None
            if entries:
                prepared = self.frontier.prepare(
                    _source(p, entries), transport="retained", provider=self.provider,
                    contract="reviewed-object-v1", output_max_bytes=self.output, history_db=self.history)
            with database(self.frontier.path, write=True) as db:
                result = self.frontier.register(db, prepared) if prepared else None
                db.execute("INSERT INTO publisher_inputs VALUES(?,?,?)",
                           (key, result["task_id"] if result else None, len(entries)))
            counts["checked"] += 1
            counts["entries"] += len(entries)
            counts["created"] += len(result["created"]) if result else 0
            counts["without_entries"] += int(not entries)
        return waiting-len(pending)

    def tick(self, *, stop=None, progress=None):
        with collector_lock(self.work/"turn"):
            if self.owner:
                self._recover()
            depth = self._depth()
            if depth >= self.limit:
                return dict(state="backpressure", depth=depth, created=0, poll_after_s=.5)
            receipts = {}
            state = self._read(receipts)
            catalog = self._books()
            if not catalog or discovery.HOME not in receipts:
                return dict(state="missing_inputs", created=0, poll_after_s=30)
            counts = dict(checked=0, created=0, entries=0, without_entries=0)
            remaining = self._admit(state, catalog, self.limit-depth, counts)
            wave = None
            if self.owner and not counts["checked"] and state["pending"]:
                def receive():
                    nonlocal state, remaining
                    observed = {}
                    state = self._read(observed)
                    room = max(0, self.limit-self._depth())
                    remaining = self._admit(state, catalog, room, counts)
                    return state, self._prices(state, catalog, observed)

                def update(row):
                    progress({**row, **counts})

                rolling = (receive, stop, update if progress else None) if self.pipelined else None
                starts = None if stop is not None else self.limit-depth
                wave = window.advance(self.root, state, self._prices(state, catalog, receipts), agent=self.agent,
                                      capacity=self.width if rolling else 1, timeout=self.frontier.limits.timeout,
                                      clock=self.clock, opener=self.opener, owner=self.owner, rolling=rolling,
                                      max_starts=starts if rolling else 1)
                # Re-discover even on idle. The window may just have restored
                # a lost final receipt without making an HTTP request.
                if (not rolling and wave.get("received_pages")) or wave["state"] in ("idle", "cooldown"):
                    state = self._read()
                    remaining = self._admit(state, catalog, self.limit-depth, counts)
            coverage = self._coverage
            status = ("replenishing" if counts["checked"] else
                      "review_needed" if coverage["problems"] and not coverage["pending"] else
                      "exhausted" if coverage["complete"] else
                      "awaiting_input" if not wave else wave["state"])
            if wave and status == "idle" and wave.get("outstanding"):
                status = "outstanding"
            wait = 30 if status in ("review_needed", "exhausted") else 2
            if wave:
                wait = max(.25, wave.get("retry_after_s", 0), wave.get("until", 0)-self.clock())
                if status in ("review_needed", "outstanding"):
                    wait = max(wait, 30)
            return dict(state=status, **counts, depth=self._depth(), waiting_inputs=remaining,
                        pending=coverage["pending"], problems=coverage["problems"], pages=coverage["pages"],
                        known_remaining=coverage["known_remaining"], checkpoint=state["digest"],
                        wave=wave, poll_after_s=wait)
