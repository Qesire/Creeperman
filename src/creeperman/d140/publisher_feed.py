"""Continuously admit witnessed Pastinter pages to a local recorded Frontier.

Workers share the read-only print/ store. Optional new GETs use the existing
discovery identity, durable grant journal, provider budget and live demand.
No row here is a settlement or an annual approval.
"""
import hashlib
from pathlib import Path
from time import monotonic

from .. import source_semantics
from ..locking import collector_lock
from . import directory_bot, publisher_directories as pd, publisher_discovery as discovery
from . import publisher_stream, publisher_window as window
from .acquire import open_source
from .common import MIB, database, fingerprint, identifier, integer, mkdir, require, save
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

    def _cost(self, cost):
        return dict({k: v for k, v in cost.items() if k not in ("network", "rules_saved", "rules_from")},
                    elapsed_ms=round((monotonic()-self.started)*1000))

    def debit(self, cost):
        self._record(self.grant, self._cost(cost), "interrupted", phase="RUN")

    def finish(self, result, raw):
        reason = result.get("error") or "publisher_http_" + str(result["code"])
        self._record(self.grant, self._cost(result["cost"]), reason, phase="REPORT", response=raw)
        reply = self.recover()
        # Keep the original robots response only after its paid grant
        # was confirmed. Acquisition re-evaluates each target path.
        self.memory.commit(dict(attempt_id=self.grant["attempt_id"], cost=result["cost"], outcome="done"), reply)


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
                 acquire=False, opener=open_source):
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
        if acquire:
            cfg = frontier.discovery
            require(cfg and cfg.get("publisher_provider") == provider and provider in cfg["providers"]
                    and window.HOST in frontier.providers[provider]["hosts"]
                    and cfg["providers"][provider]["requests_max"] >= 2,
                    "missing publisher discovery budget")
            self.owner = _Journal(self.work/"grants", frontier, self, node=cfg["node"], kind=self.kind,
                                  lane="pages", agent=agent, clock=self.clock, limits=frontier.limits)
        self.checkpoint = self.work/"state.json"
        self._previous = None
        self.version = directory_bot.implementation("pastinter-v1")
        with database(frontier.path, schema=DDL):
            pass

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

    def _read(self):
        # Rebuild from raw bytes on process start. Only this instance's
        # verified in-memory traversal may suppress an HTML re-parse.
        state = discovery.discover(self.plan, discovery.retained(self.root), previous=self._previous)
        if not self._previous or self._previous["digest"] != state["digest"]:
            discovery.checkpoint(self.checkpoint, state)
        self._previous = state
        return state

    def _prices(self, state, catalog):
        # Only actual search pages compete here. Do not transfer credit
        # from unrelated detail captures, or skip the normal audit path
        # when compiling evidence for review.
        def inputs():
            for page in state["pages"].values():
                if page["kind"] == "search":
                    original = discovery._receipt(self.root, "print", page["url"])
                    require(original and original[0]["sha256"] == page["sha256"],
                            "publisher receipt changed after traversal")
                    yield discovery.retained_record(*original)
        result = publisher_stream.project_all(self.work/"projection.sqlite", _Sample(), years={},
                                              catalog=catalog, inputs=inputs(), prior=set())
        return result["credits"]

    def _admit(self, state, catalog, room, counts):
        edition = fingerprint([self.version, catalog])
        with database(self.frontier.path) as db:
            pending = []
            for p in state["pages"].values():
                if p["kind"] != "search":
                    continue
                key = fingerprint([p["url"], p["sha256"], edition])
                if not db.execute("SELECT 1 FROM publisher_inputs WHERE page=?", (key,)).fetchone():
                    pending.append((key, p))
        for key, p in pending[:room]:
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
        return max(0, len(pending)-room)

    def tick(self):
        with collector_lock(self.work/"turn"):
            if self.owner:
                self.owner.recover()
            depth = self._depth()
            if depth >= self.limit:
                return dict(state="backpressure", depth=depth, created=0, poll_after_s=.5)
            state = self._read()
            load = discovery.retained(self.root)
            books = load("print", pd.PRINT+"/books")
            catalog = books and pd.books(pd.PRINT+"/books", books)
            if not catalog or not load("print", discovery.HOME):
                return dict(state="missing_inputs", created=0, poll_after_s=30)
            counts = dict(checked=0, created=0, entries=0, without_entries=0)
            remaining = self._admit(state, catalog, self.limit-depth, counts)
            wave = None
            if self.owner and not counts["checked"] and state["pending"]:
                wave = window.advance(self.root, state, self._prices(state, catalog), agent=self.agent,
                                      capacity=1, timeout=self.frontier.limits.timeout, clock=self.clock,
                                      opener=self.opener, max_starts=1, owner=self.owner)
                # Re-discover even on idle. The window may just have restored
                # a lost final receipt without making an HTTP request.
                if wave.get("received_pages") or wave["state"] in ("idle", "cooldown"):
                    state = self._read()
                    remaining = self._admit(state, catalog, self.limit-depth, counts)
            coverage = discovery.coverage(state)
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
