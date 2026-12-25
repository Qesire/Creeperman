"""Keep looking for source objects using the configured public catalog searches."""
import argparse
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time
import threading
import os
import tempfile

from .locking import CollectorBusy, collector_lock
from .source_candidates import file_supply_progress, harvest
from . import catalog_flow, source_deferred_details, source_dispatch, source_scheduler_stats
from .source_frontier import (Frontier, PROVIDERS, DETAIL_PROVIDERS, SCHEMA, catalog_lock, digest,
                              fetch_catalog_response, http_fetcher, spec)


def dispatch_catalog_candidate(db, row):
    task = json.loads(row["spec"])
    if task.get("retry"):
        action = "recover_and_corroborate"
    elif task.get("revisit"):
        action = "refresh_inventory"
    elif row["action"] == "detail":
        action = "bind_original"
    elif task.get("provider") == "ia" and task.get("key", "").startswith("ia-bulk-v1:"):
        action = "enumerate_editions"
    else:
        from .source_supply_planner import recipe_operator
        initialized = db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_supply_plans'").fetchone()
        plan = db.execute("SELECT recipe FROM source_supply_plans WHERE provider=? AND query=?",
                          (task["provider"], task["key"])).fetchone() if initialized else None
        action = recipe_operator(json.loads(plan[0])) if plan else "discover_collection"
    return source_dispatch.admit_local(db, action, row["id"])


class CatalogDispatcher:
    """One coordinator, with at most one active HTTP request per provider.

    Futures perform HTTP only. The watch owns the catalog lock throughout this
    lifetime; SQLite admission, receipts and parsing remain on its own thread.
    """
    def __init__(self, frontier, fetch, providers, *, max_bytes=None, max_children=None, epoch_lane=None):
        self.frontier, self.fetch = frontier, fetch
        self.max_bytes, self.max_children = max_bytes, max_children
        self.epoch_lane = epoch_lane
        self.executor = ThreadPoolExecutor(max_workers=max(1, len(set(providers))), thread_name_prefix="catalog-http")
        self.pending = {}
        frontier.configure_http_limits(fetch)
        frontier.recover_redirects()
        frontier.recover_inventory_fallbacks()
        frontier.recover_interrupted()

    def _complete(self, futures):
        result = {"completed_this_run": 0, "parsed_this_run": 0,
                  "reference_seeds_seen_this_run": 0, "blocked_this_run": [], "epoch_outcomes": []}
        for future in futures:
            provider, row, native = self.pending.pop(future)
            try:
                response = future.result()
                if native is not None:
                    from .source_supply_epoch import bound_response
                    response = bound_response(native.plan, response)
            finally:
                if native is not None:
                    native.close()
            outcome = self.frontier.complete_catalog_response(row, response, max_children=self.max_children)
            if native is not None:
                result["epoch_outcomes"].append(native.lane.seal(native.action_id))
            result["completed_this_run"] += 1
            result["parsed_this_run"] += outcome["parsed"]
            result["reference_seeds_seen_this_run"] += outcome["reference_seeds_seen"]
            if outcome["blocked_provider"]:
                result["blocked_this_run"].append(provider)
        return result

    def pump(self, *, providers, remaining, interval, families, prefer_root_search,
             search_providers, detail_providers, max_depth, max_pages, dispatch_admission=None):
        # Reap before admitting: Retry-After and newly observed rate headers must
        # be persisted before another request to this provider is considered.
        result = self._complete([f for f in self.pending if f.done()])
        if self.epoch_lane is not None:
            self.epoch_lane.recover()
        attempted = 0
        admission_waits = []
        busy = {provider for provider, _, _ in self.pending.values()}
        while remaining is None or attempted < remaining:
            managed = None
            if self.epoch_lane is not None:
                eligible = set(providers).intersection(set(search_providers) | set(detail_providers)) - busy
                managed = self.epoch_lane.start(eligible, interval=interval, waiting=admission_waits,
                    families=families, search_providers=search_providers, detail_providers=detail_providers, max_depth=max_depth,
                    max_pages=max_pages, max_bytes=self.max_bytes)
            if managed:
                row, url, native = managed
                fetch, max_bytes = native.fetch, None
            else:
                prepared = self.frontier.start_catalog_request(providers, interval=interval, excluded=busy,
                    families=families, prefer_root_search=prefer_root_search,
                    search_providers=search_providers, detail_providers=detail_providers,
                    max_depth=max_depth, max_pages=max_pages, waiting=admission_waits,
                    dispatch_admission=dispatch_admission)
                if prepared is None:
                    break
                row, url = prepared
                native, fetch, max_bytes = None, self.fetch, self.max_bytes
            provider = row["provider"]
            future = self.executor.submit(fetch_catalog_response, url, fetch, max_bytes)
            self.pending[future] = provider, row, native
            busy.add(provider)
            attempted += 1
        if self.pending:
            # A fast provider can finish and refill while another GET is slow.
            # A bounded wait also lets newly due providers enter the next turn.
            done, _ = wait(self.pending, timeout=1, return_when=FIRST_COMPLETED)
            completed = self._complete(done)
            for key in ("completed_this_run", "parsed_this_run", "reference_seeds_seen_this_run"):
                result[key] += completed[key]
            result["blocked_this_run"].extend(completed["blocked_this_run"])
            result["epoch_outcomes"].extend(completed["epoch_outcomes"])
        result.update(attempted_this_run=attempted, in_flight=len(self.pending),
                      in_flight_providers=sorted(provider for provider, _, _ in self.pending.values()),
                      admission_waits=admission_waits)
        return result

    def close(self):
        error = None
        try:
            # Shutdown drains issued GETs into ordinary receipts. It never
            # starts another request, drops bytes or relabels them interrupted.
            for future in list(self.pending):
                try:
                    self._complete([future])
                except BaseException as exc:
                    if error is None:
                        error = exc
        finally:
            self.executor.shutdown(wait=True)
        if error is not None:
            raise error


class ServiceHeartbeat:
    """Liveness and actual HTTP work are separate fields, even during slow GETs."""
    def __init__(self,path,service,*,db=None):
        self.path=Path(path) if path else None
        self.lock=threading.Lock()
        self.stop=threading.Event()
        self.state={"service":service,"pid":os.getpid(),"phase":"starting","work_state":"starting",
                    "http_in_flight":False,"work_active":False}
        if service == "source_discovery":
            self.state["progress_schema"] = "catalog-candidate-progress-v1"
        if db is not None:
            self.state["db"]=str(Path(db).resolve())
            if self.path is not None:
                try:
                    prior=json.loads(self.path.read_text(encoding="utf-8"))
                except (OSError,ValueError):
                    prior={}
                if prior.get("db")==self.state["db"] and prior.get("service")==service:
                    for key in ("last_http_started_utc","last_http_completed_utc","last_progress_utc",
                                "last_catalog_progress_utc", "last_source_candidate_utc"):
                        if (service == "source_discovery" and key == "last_progress_utc"
                                and prior.get("progress_schema") != self.state["progress_schema"]):
                            continue  # Old heartbeats counted every parsed catalogue response.
                        if prior.get(key):
                            self.state[key]=prior[key]
        self.thread=None
        self.active_requests=0

    def update(self,**values):
        with self.lock:
            self.state.update(values)

    def remember_times(self,**values):
        with self.lock:
            for key,value in values.items():
                if value is None:
                    continue
                old=self.state.get(key)
                if old is None or datetime.fromisoformat(value)>datetime.fromisoformat(old):
                    self.state[key]=value

    def _write(self):
        if self.path is None:
            return
        with self.lock:
            state={**self.state,"heartbeat_utc":datetime.now(timezone.utc).isoformat()}
        self.path.parent.mkdir(parents=True,exist_ok=True)
        fd,name=tempfile.mkstemp(prefix=self.path.name+".",suffix=".tmp",dir=self.path.parent)
        stage=Path(name)
        try:
            with os.fdopen(fd,"w",encoding="utf-8") as stream:
                stream.write(json.dumps(state,ensure_ascii=False)+"\n")
            for attempt in range(20):
                try:
                    os.replace(stage,self.path)
                    break
                except PermissionError:
                    if attempt==19:
                        raise
                    time.sleep(.01*(attempt+1))
        finally:
            stage.unlink(missing_ok=True)

    def __enter__(self):
        if self.path is not None:
            self._write()
            def beat():
                while not self.stop.wait(1):
                    self._write()
            self.thread=threading.Thread(target=beat,name=self.state["service"]+"-heartbeat",daemon=True)
            self.thread.start()
        return self

    def __exit__(self,*exc):
        failed=bool(exc and exc[0] and exc[0] is not KeyboardInterrupt)
        state="failed" if failed else "stopped"
        self.update(phase=state,work_state=state,http_in_flight=False,work_active=False,
                    error=str(exc[1]) if failed else None)
        self.stop.set()
        if self.thread:
            self.thread.join()
        self._write()

    def wrap_fetch(self,fetch):
        if fetch is None:
            return None
        def wrapped(url, *, headers=None):
            with self.lock:
                self.active_requests += 1
                self.state.update(phase="fetching",work_state="active",http_in_flight=True,work_active=True,
                                  http_in_flight_count=self.active_requests,
                                  last_http_started_utc=datetime.now(timezone.utc).isoformat())
            try:
                from .robots_http import fetch as request
                return request(fetch,url,headers)
            finally:
                with self.lock:
                    self.active_requests -= 1
                    self.state.update(http_in_flight=bool(self.active_requests),work_active=bool(self.active_requests),
                                      http_in_flight_count=self.active_requests,
                                      last_http_completed_utc=datetime.now(timezone.utc).isoformat())
        wrapped.catalog_limits=getattr(fetch,"catalog_limits",{})
        if callable(getattr(fetch,"close",None)):
            wrapped.close=fetch.close
        return wrapped

    def wrap_ranges(self, fetch):
        def wrapped(url, headers, cap):
            with self.lock:
                self.active_requests += 1
                self.state.update(phase="fetching_scope", work_state="active", http_in_flight=True,
                    work_active=True, http_in_flight_count=self.active_requests,
                    last_http_started_utc=datetime.now(timezone.utc).isoformat())
            try:
                return fetch(url, headers, cap)
            finally:
                with self.lock:
                    self.active_requests -= 1
                    self.state.update(http_in_flight=bool(self.active_requests), work_active=bool(self.active_requests),
                        http_in_flight_count=self.active_requests,
                        last_http_completed_utc=datetime.now(timezone.utc).isoformat())
        return wrapped

    def report(self,result):
        state=result.get("work_state") or result.get("idle_reason") or "idle"
        with self.lock:
            active = bool(self.active_requests)
            self.state.update(phase="fetching" if active else state,work_state="active" if active else state,
                              work_active=active,http_in_flight=active,http_in_flight_count=self.active_requests,
                              last_tick_utc=datetime.now(timezone.utc).isoformat(),last_tick=result)
        stamp = datetime.now(timezone.utc).isoformat()
        file_progress = (result.get("source_file_supply") or {}).get("last_discovered_utc")
        if file_progress:
            self.update(last_source_file_candidate_utc=file_progress)
        if self.state["service"] == "source_discovery":
            if result.get("parsed_responses", 0):
                self.update(last_catalog_progress_utc=stamp)
            if result.get("new_source_candidates_this_tick", 0):
                self.update(last_progress_utc=stamp, last_source_candidate_utc=stamp)
            if (result.get("scope_probe") or {}).get("qualified", 0):
                self.update(last_progress_utc=stamp, last_source_scope_utc=stamp)
        elif result.get("parsed_responses",result.get("pages_parsed_this_run",0)) or result.get("reused_local_this_run",0):
            self.update(last_progress_utc=stamp)


def initialize(frontier, seeds, providers, detail_providers=None, *, allow_inventory_only=False):
    if seeds.get("schema") != SCHEMA:
        raise ValueError("invalid catalog seed configuration")
    detail_providers = DETAIL_PROVIDERS if detail_providers is None else detail_providers
    selected = [s for s in seeds["seeds"] if s["provider"] in
                (detail_providers if s.get("action", "search") == "detail" else providers)]
    if not selected and not allow_inventory_only:
        raise ValueError("no configured seed for the selected providers")
    frontier.init({"schema": SCHEMA, "seeds": selected}, active_seeds=seeds)
    db = frontier.db
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS source_watch_searches(
            seed_id TEXT PRIMARY KEY, latest_task TEXT NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS catalog_attempts_started ON attempts(started)")
        db.execute("CREATE INDEX IF NOT EXISTS catalog_provider_started ON attempts(provider, started)")
        searches = {}
        for seed in selected:
            if seed.get("action", "search") != "search" or seed.get("one_shot"):
                continue
            task = spec(seed["provider"], "search", seed["key"])
            seed_id = digest(task)
            db.execute("INSERT OR IGNORE INTO source_watch_searches VALUES (?,?)", (seed_id, seed_id))
            searches[seed_id] = task, seed["family"]
    return searches


def _revisit_refresh(db, latest_task, refresh):
    rows = db.execute("""WITH RECURSIVE recent(task_id,generation) AS (
        SELECT ?,0
        UNION ALL
        SELECT e.parent,recent.generation+1 FROM recent
        JOIN edges e ON e.child=recent.task_id
        WHERE recent.generation<6 AND e.relation='scheduled catalog search refresh'
    ) SELECT a.status,m.counters FROM recent
    JOIN attempts a ON a.task_id=recent.task_id
    LEFT JOIN pipeline_metric_events m ON m.event_id='catalog:'||recent.task_id
    ORDER BY recent.generation""", (latest_task,)).fetchall()
    empty = 0
    for status, counters in rows:
        if status != "parsed" or counters is None:
            break
        # Observation volume can change without discovery; only new candidates reset the streak.
        if json.loads(counters).get("sources_discovered", 0):
            break
        empty += 1
    return refresh * min(32, 2 ** max(0, empty - 1))


def schedule_revisits(frontier, searches, now, refresh):
    db = frontier.db
    due = 0
    with db:
        for seed_id, (query, family) in searches.items():
            row = db.execute("""SELECT watch.latest_task, a.ended, c.until_epoch
                FROM source_watch_searches watch JOIN attempts a ON a.task_id=watch.latest_task
                LEFT JOIN cooldown c ON c.provider=a.provider WHERE watch.seed_id=?""", (seed_id,)).fetchone()
            # A missing receipt may be queued or interrupted. Leave its identity intact.
            if not row or not row["ended"] or (row["until_epoch"] or 0) > now.timestamp():
                continue
            if now < datetime.fromisoformat(row["ended"]) + _revisit_refresh(db, row["latest_task"], refresh):
                continue
            task = {**query, "revisit": int(now.timestamp())}
            new_id = frontier.enqueue(task, family, 0, 5, row["latest_task"], "scheduled catalog search refresh")
            frontier.review_catalog_task(new_id)
            db.execute("UPDATE source_watch_searches SET latest_task=? WHERE seed_id=?", (new_id, seed_id))
            due += 1
    return due


def _legacy_deferred_details(db, providers, families, now, max_depth):
    provider_args = ",".join("?" for _ in providers)
    family_clause = " AND p.family IN (" + ",".join("?" for _ in families) + ")" if families is not None else ""
    return db.execute(f"""SELECT p.* FROM proposals p
        LEFT JOIN cooldown c ON c.provider=json_extract(p.spec,'$.provider')
        WHERE json_extract(p.spec,'$.action')='detail'
          AND json_extract(p.spec,'$.provider') IN ({provider_args}) {family_clause}
          AND (? IS NULL OR p.depth<=?) AND coalesce(c.until_epoch,0)<=?
          AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id=p.child)
        ORDER BY p.priority DESC,p.depth,p.child,p.parent,p.rowid LIMIT 128""",
        (*providers, *(families or ()),max_depth,max_depth,now)).fetchall()


def admit_observed_detail(frontier, providers, families, now, max_depth=None):
    """When the immediate queue runs dry, follow one previously deferred catalog edge."""
    if not providers or (families is not None and not families):
        return None
    db = frontier.db
    if getattr(frontier, "deferred_details_ready", False):
        shortlist = source_deferred_details.ranked(db, providers, families, now.timestamp(), max_depth)
        if not shortlist:
            return None
        rows = source_deferred_details.rows(db, shortlist)
    else:
        rows = _legacy_deferred_details(db, providers, families, now.timestamp(), max_depth)
    with db:
        for row in rows:
            task_id = frontier.enqueue(json.loads(row["spec"]), row["family"], row["depth"], row["priority"],
                                       row["parent"], row["relation"])
            if frontier.review_catalog_task(task_id)["allowed"]:
                return task_id
    return None


def tick(frontier, searches, providers, *, daily_budget, interval, refresh, scan_limit, fetch,
         sleeper=time.sleep, now=None, families=None, reviewed=None, nonblocking=False,
         detail_providers=None, max_depth=None, max_pages=None, max_children=None, max_bytes=None,
         dispatcher=None, scope_probe=None, source_queue_db=None, capture_evidence_db=None, bulk_scopes=()):
    """Called under the catalog owner lock; synchronous callers issue at most one GET."""
    now = now or datetime.now(timezone.utc)
    source_dispatch.initialize(frontier.db)
    if not getattr(frontier, "deferred_details_ready", False):
        source_deferred_details.initialize(frontier.db)
        frontier.deferred_details_ready = source_deferred_details.backfill(frontier.db, limit=min(1024, scan_limit))
    source_progress_before = catalog_flow.progress_snapshot(frontier.db)
    files_before = file_supply_progress(frontier.db)["discovered"]
    local = harvest(frontier, limit=scan_limit)
    metadata = frontier.refresh_document_metadata(limit=scan_limit)
    from .source_inventory import project_pending
    inventory = project_pending(frontier, limit=scan_limit)
    from .source_query_planner import plan_pending
    planned = plan_pending(frontier, providers, families=families, limit=scan_limit,
                           detail_providers=detail_providers)
    from . import catalog_relevance, source_retirement
    relevance = source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=scan_limit)
    retried = frontier.recover_retries(now.timestamp())
    scheduled = schedule_revisits(frontier, searches, now, refresh)
    start = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    # Count started requests too, including any spent by manual catalog runs on this database.
    spent = frontier.db.execute("SELECT count(*) FROM attempts WHERE started>=? AND started<?",
                                (start.isoformat(), (start + timedelta(days=1)).isoformat())).fetchone()[0]
    probe_spent = 0
    if scope_probe is not None and frontier.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_permits'").fetchone():
        probe_spent = frontier.db.execute("SELECT count(*) FROM source_network_permits WHERE worker GLOB 'source-scope-probe:*' AND started>=? AND started<?",
            (start.timestamp(), (start + timedelta(days=1)).timestamp())).fetchone()[0]
    attempted = 0
    completed_responses = 0
    parsed_responses = 0
    reference_seeds_seen = 0
    blocked = []
    admitted = None
    in_flight = 0
    in_flight_providers = []
    detail_providers = list(DETAIL_PROVIDERS if detail_providers is None else detail_providers)
    execution_providers = list(dict.fromkeys([*providers,*detail_providers]))
    available = execution_providers
    admission_waits = []
    budget_available = daily_budget is None or spent + probe_spent < daily_budget
    from .source_supply_planner import action_inventory, refill
    allowance = None if daily_budget is None else daily_budget - spent - probe_spent
    if budget_available:
        supplied = refill(frontier, providers, detail_providers=detail_providers,
                          families=families, limit=scan_limit, max_depth=max_depth, max_pages=max_pages,
                          now=now, ready_floor=2 if allowance is None else min(2, allowance),
                          selection="value_ranked", request_allowance=allowance, bulk_scopes=bulk_scopes)
    else:
        supplied = {"planned": 0, "state": "paused" if daily_budget == 0 else "budget_exhausted", "more": False}
    if nonblocking and budget_available:
        # Pick another permitted provider while this one is cooling down. Reserve
        # a request only once it can actually be sent.
        available = []
        for provider in execution_providers:
            last = source_scheduler_stats.last_started(frontier.db, provider)
            cooldown = frontier.db.execute("SELECT until_epoch FROM cooldown WHERE provider=?", (provider,)).fetchone()
            due = datetime.fromisoformat(last).timestamp() + interval if last else 0
            if due > now.timestamp():
                admission_waits.append({"provider": provider, "action": "*", "reason": "configured_interval",
                                        "next_epoch": due})
            if cooldown and cooldown[0] > now.timestamp():
                admission_waits.append({"provider": provider, "action": "*", "reason": "provider_cooldown",
                                        "next_epoch": cooldown[0]})
            due = max(due, cooldown[0] if cooldown else 0)
            if due <= now.timestamp():
                available.append(provider)
    # Admit one witnessed detail on the regular exploration turn, even while
    # generic search stock exists. The native chooser still authorizes every GET.
    if budget_available and spent % 5 == 4:
        on_turn = [p for p in available if p in detail_providers]
        if on_turn:
            admitted = admit_observed_detail(frontier, on_turn, families, now, max_depth=max_depth)
    if dispatcher is not None:
        outcome = dispatcher.pump(providers=available if budget_available else [],
            remaining=None if daily_budget is None else max(0, daily_budget - spent - probe_spent), interval=interval,
            families=families, prefer_root_search=(spent % 4 == 0), search_providers=providers,
            detail_providers=detail_providers, max_depth=max_depth, max_pages=max_pages,
            dispatch_admission=dispatch_catalog_candidate)
        if not admitted and not outcome["attempted_this_run"] and not outcome["in_flight"] and budget_available:
            admitted = admit_observed_detail(frontier, [p for p in available if p in detail_providers],
                                             families, now, max_depth=max_depth)
        attempted = outcome["attempted_this_run"]
        completed_responses = outcome["completed_this_run"]
        parsed_responses = outcome["parsed_this_run"]
        reference_seeds_seen = outcome["reference_seeds_seen_this_run"]
        blocked = outcome["blocked_this_run"]
        in_flight, in_flight_providers = outcome["in_flight"], outcome["in_flight_providers"]
        admission_waits.extend(outcome["admission_waits"])
    elif available and budget_available:
        run_args = dict(providers=available, limit=1, interval=interval, fetch=fetch,
                        sleeper=sleeper, summarize=False, families=families, prefer_root_search=(spent % 4 == 0),
                        search_providers=providers,max_depth=max_depth,max_pages=max_pages,
                        detail_providers=detail_providers,max_children=max_children,max_bytes=max_bytes,
                        dispatch_admission=dispatch_catalog_candidate)
        outcome = frontier.run(**run_args)
        if not admitted and not outcome["attempted_this_run"]:
            admitted = admit_observed_detail(frontier, [p for p in available if p in detail_providers],
                                             families, now,max_depth=max_depth)
            if admitted:
                outcome = frontier.run(**run_args)
        reference_seeds_seen = outcome["reference_seeds_seen_this_run"]
        attempted = outcome["attempted_this_run"]
        completed_responses = attempted
        parsed_responses=outcome["parsed_this_run"]
        blocked = outcome["blocked_this_run"]
        admission_waits.extend(outcome["admission_waits"])
    probe = None
    if scope_probe is not None and (daily_budget is None or spent + probe_spent + attempted < daily_budget):
        # This lane is independent of catalogue queue occupancy. It discovers
        # the missing object scope before ordinary original admission.
        probe = scope_probe(request_allowance=None if daily_budget is None else daily_budget - spent - probe_spent - attempted,
                            budget_reset_epoch=(start + timedelta(days=1)).timestamp())
    probe_attempted = (probe or {}).get("http_attempted", (probe or {}).get("attempted", 0))
    probe_progress = bool(probe_attempted or (probe or {}).get("finished"))
    result = {"day_utc": start.date().isoformat(), "backfill": local, "scheduled_revisits": scheduled,
            "metadata_projection": metadata, "inventory_projection": inventory,
            "query_planning": planned, "supply_planning": supplied,
            "catalog_relevance": relevance,
            "scheduled_retries":retried, "search_providers":list(providers), "detail_providers":detail_providers,
            "admitted_observed_detail": admitted,
            "deferred_detail_index_ready": frontier.deferred_details_ready,
            "attempted": attempted,"completed_responses":completed_responses,"parsed_responses":parsed_responses,
            "requests_today": spent + attempted + probe_spent + probe_attempted, "daily_budget": daily_budget,
            "catalog_requests_today": spent + attempted, "scope_probe_requests_today": probe_spent + probe_attempted,
            "scope_probe": probe,
            "blocked_providers": blocked, "reference_seeds_seen_this_run": reference_seeds_seen}
    result.update(http_in_flight_count=in_flight, in_flight_providers=in_flight_providers,
                  queue_kind="catalog_metadata", eligible_queued_unit="catalog_http_operation")
    if dispatcher is not None and dispatcher.epoch_lane is not None:
        result["catalog_epoch"] = {"feed": dispatcher.epoch_lane.status, "outcomes": outcome["epoch_outcomes"]}
    if reviewed is not None:
        from .reviewed_links import watch_reviewed
        result["reviewed_links"] = watch_reviewed(frontier, **reviewed)
    result["pending_sources"] = frontier.db.execute("SELECT count(*) FROM source_candidates WHERE state='pending'").fetchone()[0]
    scope_clause = " AND family IN (" + ",".join("?" for _ in families) + ")" if families is not None else ""
    counts=frontier.db.execute("""SELECT provider,action,coalesce(i.intent,'unknown') AS intent,count(*) AS total,
            sum(r.task_id IS NOT NULL) AS epoch_reserved,
            sum(CASE WHEN r.task_id IS NULL AND (? IS NULL OR depth<=?) AND
                (action!='search' OR ? IS NULL OR json_extract(spec,'$.page')<=?) THEN 1 ELSE 0 END) AS eligible
            FROM tasks LEFT JOIN catalog_task_intents i ON i.task_id=tasks.id
            LEFT JOIN catalog_epoch_reservations r ON r.task_id=tasks.id WHERE state='queued'"""+scope_clause+" GROUP BY provider,action,i.intent",
            (max_depth,max_depth,max_pages,max_pages,*(families or ()))).fetchall()
    epoch_reserved=sum(r["epoch_reserved"] for r in counts)
    queued=sum(r["total"] for r in counts) - epoch_reserved
    eligible=0
    queued_routes = set()
    for row in counts:
        provider,action=row["provider"],row["action"]
        if provider not in (providers if action=="search" else detail_providers) or not row["eligible"]:
            continue
        eligible+=row["eligible"]
        queued_routes.add((provider, action))
        for rate in frontier.db.execute("SELECT action,seconds,source FROM catalog_rate WHERE provider=? AND action IN (?,'*')",
                                        (provider,action)):
            last = source_scheduler_stats.last_started(frontier.db, provider, rate["action"])
            if last:
                due=datetime.fromisoformat(last).timestamp()+rate["seconds"]
                if due>now.timestamp():
                    admission_waits.append({"provider": provider, "action": rate["action"], "reason": "catalog_rate",
                                            "next_epoch": due, "interval_seconds": rate["seconds"], "source": rate["source"]})
    # A route must satisfy all its constraints. Take the latest deadline for
    # that route, then the earliest across independent queued routes. Shared
    # admission can discover a deadline only during pump, so include it now.
    diagnostic_routes = queued_routes or {(waiting["provider"], waiting["action"]) for waiting in admission_waits}
    route_deadlines = [max([now.timestamp(), *[waiting["next_epoch"] for waiting in admission_waits
        if waiting["provider"] == provider and waiting["action"] in ("*", action)]])
        for provider, action in diagnostic_routes]
    future_deadlines = [due for due in route_deadlines if due > now.timestamp()]
    if future_deadlines:
        result["next_provider_at"] = min(future_deadlines)
    if probe and probe.get("next_epoch") is not None:
        result["next_provider_at"] = min(result.get("next_provider_at", probe["next_epoch"]), probe["next_epoch"])
    result.update(eligible_queued=eligible, stranded_queued=queued-eligible, epoch_reserved_queued=epoch_reserved)
    result["catalog_queue_by_provider_action_intent"] = [dict(row) for row in counts]
    permitted_detail = [row for row in counts if row["action"] == "detail" and row["provider"] in detail_providers]
    remaining = None if daily_budget is None else max(0, daily_budget - result["requests_today"])
    result["source_operation_inventory"] = action_inventory(
        frontier.db, permitted_detail, supplied, remaining, queue_db=source_queue_db, capture_db=capture_evidence_db)
    result["source_dispatch"] = source_dispatch.summary(frontier.db)
    result["catalog_flow"] = catalog_flow.snapshot(frontier.db)
    result["catalog_scheduler_mode"] = ("installed_live_policy" if frontier.policy.enabled
                                         else "source_intent_with_fair_exploration")
    from .discovery_feedback import summary as feedback_summary
    result["discovery_feedback"] = feedback_summary(frontier.policy)
    from .parser_factory.tasks import summary as parser_task_summary
    result["parser_agent_tasks"] = parser_task_summary(frontier)
    result["catalog_http_mode"] = "independent_providers" if dispatcher is not None else "synchronous"
    retry_row = frontier.db.execute("""SELECT r.next_epoch,a.http_status,a.provider,t.action FROM catalog_retries r
        JOIN attempts a ON a.task_id=r.task_id JOIN tasks t ON t.id=r.task_id
        WHERE r.scheduled_task IS NULL ORDER BY r.next_epoch LIMIT 1""").fetchone()
    retry_due=retry_row["next_epoch"] if retry_row else None
    if retry_due is not None and budget_available:
        result["next_provider_at"] = min(result.get("next_provider_at", retry_due), retry_due)
        admission_waits.append({"provider": retry_row["provider"], "action": retry_row["action"],
                                "reason": "scheduled_retry", "next_epoch": retry_due})
    result["authorization_blocked_providers"]=[dict(row) for row in frontier.db.execute("""SELECT c.provider,c.until_epoch AS next_probe_epoch,
        a.http_status FROM cooldown c JOIN attempts a ON a.task_id=(SELECT x.task_id FROM attempts x
        WHERE x.provider=c.provider ORDER BY x.started DESC LIMIT 1) WHERE a.http_status IN (401,403) AND c.until_epoch>?""",(now.timestamp(),))]
    if attempted or in_flight or parsed_responses or probe_progress:
        reason = None
    elif not budget_available:
        reason = "paused" if daily_budget == 0 else "budget_exhausted"
        result["next_request_at"] = (start + timedelta(days=1)).timestamp() if daily_budget else None
    elif eligible:
        reason = "provider_wait"
    elif retry_due is not None:
        reason = "authorization_wait" if retry_row["http_status"] in (401,403) else "retry_wait"
        result["next_provider_at"] = min(result.get("next_provider_at",retry_due),retry_due)
    elif queued:
        reason = "configuration_blocked"
    elif epoch_reserved:
        reason = "epoch_reserved"
    elif probe and probe.get("state") == "waiting":
        reason = "source_scope_wait"
    else:
        reason = "queue_empty"
    files = file_supply_progress(frontier.db)
    result["source_file_supply"] = {**files, "new_in_shared_ledger": files["discovered"] - files_before}
    source_progress = catalog_flow.progress_snapshot(frontier.db)
    new_candidates = max(0, source_progress["source_candidates"] - source_progress_before["source_candidates"])
    result.update(idle_reason=reason,work_state="active" if attempted or in_flight or parsed_responses or probe_progress else reason,
                  needs_catalog_queries=reason=="queue_empty", needs_sources=None,
                  new_source_candidates_this_tick=new_candidates,
                  source_supply_state="scope_ready_pending_intake" if (probe or {}).get("qualified") else
                      "new_candidates_pending_intake" if new_candidates else "no_new_source_candidates",
                  consumer_readiness="not_measured_by_catalog", source_progress=source_progress)
    # Fixed provider/action dimensions; no per-observation write or payload scan.
    waits = {}
    for waiting in admission_waits:
        key = waiting["provider"], waiting["action"], waiting["reason"]
        if key not in waits or waiting["next_epoch"] > waits[key]["next_epoch"]:
            waits[key] = {**waiting, "wait_seconds": max(0, waiting["next_epoch"] - now.timestamp())}
    result["catalog_admission_waits"] = [waits[key] for key in sorted(waits)]
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", type=Path, required=True)
    p.add_argument("--seeds", type=Path, required=True)
    p.add_argument("--providers", choices=PROVIDERS, nargs="+", required=True)
    p.add_argument("--detail-providers", choices=DETAIL_PROVIDERS, nargs="*", default=list(DETAIL_PROVIDERS))
    p.add_argument("--allow-public-catalog", action="store_true", required=True)
    p.add_argument("--user-agent", required=True)
    p.add_argument("--daily-budget", type=int, help="optional HTTP attempts per UTC day; omitted is continuous, 0 pauses")
    p.add_argument("--refresh-hours", type=float, default=168, help="minimum age of a finished search before revisiting")
    p.add_argument("--interval", type=float, default=0, help="optional provider pacing; Retry-After is always honored")
    p.add_argument("--max-depth", type=int)
    p.add_argument("--max-pages", type=int)
    p.add_argument("--max-children", type=int)
    p.add_argument("--max-bytes",type=int)
    p.add_argument("--catalog-epoch-feed", type=Path, help="local feed of prepared discovery epoch IDs for follow mode")
    p.add_argument("--idle-seconds", type=int, default=60)
    p.add_argument("--backfill-limit", type=int, default=1000)
    p.add_argument("--follow", action="store_true", help="continue as a foreground worker until stopped")
    p.add_argument("--stop-file",type=Path)
    p.add_argument("--heartbeat",type=Path)
    p.add_argument("--source-queue-db", type=Path, help="read-only source queue inventory database")
    p.add_argument("--capture-evidence-db", type=Path, help="read-only capture evidence inventory database")
    p.add_argument("--reviewed-decisions", type=Path, help="immutable local export of reviewed decisions")
    p.add_argument("--reviewed-store", help="local content-addressed Store holding the original HTML")
    p.add_argument("--reviewed-authority", help="authority bound to the reviewed decisions")
    p.add_argument("--reviewed-catalog", type=Path, help="local result catalog for approved archive replays")
    p.add_argument("--reviewed-limit", type=int, help="decision lines per tick (default 10, maximum 1000)")
    a = p.parse_args(argv)
    from . import ledger_write_watch
    try:
        with ledger_write_watch.observe(a.heartbeat, "catalog", a.db):
            run_watch(a, report=lambda result: print(json.dumps(result), flush=True))
    except ValueError as exc:
        p.error(str(exc))
    except KeyboardInterrupt:
        pass


def reviewed_options(a):
    if ((a.daily_budget is not None and (type(a.daily_budget) is not int or a.daily_budget < 0))
            or not 0 <= a.interval <= 3600 or not 1 <= a.refresh_hours <= 24 * 366
            or a.idle_seconds < 1 or not 1 <= a.backfill_limit <= 10000):
        raise ValueError("invalid budget, refresh time, request interval, idle time or backfill limit")
    for key,low in (("max_depth",0),("max_pages",1),("max_children",1),("max_bytes",1)):
        value = getattr(a,key,None)
        if value is not None and (type(value) is not int or value < low):
            raise ValueError("invalid " + key)
    reviewed = None
    if any(x is not None for x in (a.reviewed_decisions,a.reviewed_store,a.reviewed_authority,
                                    a.reviewed_catalog,a.reviewed_limit)):
        reviewed_limit = a.reviewed_limit if a.reviewed_limit is not None else 10
        if (not all((a.reviewed_decisions,a.reviewed_store,a.reviewed_authority))
                or a.reviewed_store.lower().startswith("s3:") or not 1 <= reviewed_limit <= 1000):
            raise ValueError("reviewed links require --reviewed-decisions, a local --reviewed-store, --reviewed-authority and a limit of 1..1000")
        reviewed = dict(decisions=a.reviewed_decisions,store_root=a.reviewed_store,authority=a.reviewed_authority,
                        catalog_path=a.reviewed_catalog,limit=reviewed_limit)
    return reviewed


@contextmanager
def _catalog_turn(db, stop, stop_file=None):
    """Allow shutdown while another catalog command holds its network budget."""
    with ExitStack() as stack:
        while not stop.is_set() and not (stop_file and stop_file.exists()):
            try:
                stack.enter_context(catalog_lock(db, wait=False))
            except CollectorBusy:
                stop.wait(0.25)
            else:
                yield True
                return
        yield False


def run_watch(a, *, stop=None, report, ready=lambda: None):
    reviewed = reviewed_options(a)
    if getattr(a, "catalog_epoch_feed", None) is not None and not a.follow:
        raise ValueError("the catalog epoch feed requires follow mode")
    stop = stop if stop is not None else threading.Event()
    seeds = json.loads(a.seeds.read_text(encoding="utf-8-sig"))
    from . import source_research_assets
    assets = source_research_assets.load(a.seeds, seeds)
    seeds = source_research_assets.catalog_config(seeds, assets)
    detail_providers = getattr(a,"detail_providers",None)
    detail_providers = list(DETAIL_PROVIDERS if detail_providers is None else detail_providers)
    seed_families = {s["family"] for s in seeds["seeds"] if s["provider"] in
                     (detail_providers if s.get("action", "search") == "detail" else a.providers)}
    # Active inventories can discover exact catalogue items without a search
    # seed of their own. The task still needs its retained object witness.
    inventory_families = {asset["family"] for asset, _ in
                          source_research_assets.open_operations(assets, "page_inventory")}
    families = sorted(seed_families | inventory_families)
    if "wikipedia" in a.providers:
        try:
            import mwparserfromhell
        except ImportError as exc:
            raise ValueError('Wikipedia revision discovery requires pip install -e ".[source]"') from exc
    max_bytes = getattr(a,"max_bytes",None)
    fetch = http_fetcher(a.user_agent) if max_bytes is None else http_fetcher(a.user_agent,max_bytes=max_bytes)
    with ExitStack() as stack:
        if callable(getattr(fetch,"close",None)):
            stack.callback(fetch.close)  # Dispatcher shutdown/drain is registered later and runs first.
        heartbeat=stack.enter_context(ServiceHeartbeat(getattr(a,"heartbeat",None),"source_discovery",db=a.db))
        fetch=heartbeat.wrap_fetch(fetch)
        if a.follow:
            stack.enter_context(collector_lock(str(a.db) + ".source-watch-owner"))
        acquired = stack.enter_context(_catalog_turn(a.db, stop, getattr(a,"stop_file",None)))
        if not acquired:
            return
        temp_root = Path("/dev/shm")
        if a.follow and "SQLITE_TMPDIR" not in os.environ and temp_root.is_dir() and os.access(temp_root, os.W_OK):
            space = os.statvfs(temp_root)
            if space.f_bavail * space.f_frsize >= 64 * 1024 ** 2:
                os.environ["SQLITE_TMPDIR"] = stack.enter_context(tempfile.TemporaryDirectory(
                    dir=temp_root, prefix="creeperman-catalog-"))
                stack.callback(os.environ.pop, "SQLITE_TMPDIR", None)
        frontier = Frontier(a.db)
        stack.callback(frontier.close)
        if a.follow:
            # This ledger can reacquire Catalog responses. Settlement and other
            # writers use their own connections and keep their sync policies.
            frontier.db.execute("PRAGMA temp_store=MEMORY")
            frontier.db.execute("PRAGMA main.synchronous=NORMAL")
            heartbeat.update(sqlite_temp_store=frontier.db.execute("PRAGMA temp_store").fetchone()[0],
                sqlite_synchronous=frontier.db.execute("PRAGMA main.synchronous").fetchone()[0],
                sqlite_ram_journal=bool(os.environ.get("SQLITE_TMPDIR", "").startswith("/dev/shm/")))
        from .source_bulk_inventory import bootstrap_config
        seeds, bulk_bootstrap = bootstrap_config(frontier.db, seeds, a.providers)
        bulk_scopes = bulk_bootstrap["scopes"] if bulk_bootstrap["source"] == "persisted_bootstrap" else ()
        families = sorted(set(families) | {seed["family"] for seed in seeds["seeds"]
                                           if seed["provider"] in a.providers})
        # Original-content inspection belongs to the source consumer's lease,
        # native parsers and resumable byte budget. The former independent
        # prefix/README probe could exhaust its own sample and strand a source
        # before that consumer ever saw it. Its retained qualified receipts
        # remain valid inputs; this service only discovers/describes originals.
        from .source_scope_probe import retire_automatic
        probe_retirement = retire_automatic(frontier, Path(str(a.db) + ".scope-probe-cache"))
        searches = initialize(frontier, seeds, a.providers, detail_providers,
                              allow_inventory_only=bool(inventory_families and detail_providers))
        source_research_assets.install(frontier, assets)
        started,ended,catalog_progress=frontier.db.execute("SELECT max(started),max(ended),max(CASE WHEN status='parsed' THEN ended END) FROM attempts").fetchone()
        candidate_epoch = catalog_flow.progress_snapshot(frontier.db)["last_source_candidate_epoch"]
        progress = datetime.fromtimestamp(candidate_epoch, timezone.utc).isoformat() if candidate_epoch is not None else None
        heartbeat.remember_times(**{key:value for key,value in (("last_http_started_utc",started),
            ("last_http_completed_utc",ended),("last_catalog_progress_utc",catalog_progress),
            ("last_progress_utc",progress),("last_source_candidate_utc",progress)) if value is not None})
        dispatcher = None
        if a.follow:
            epoch_lane = None
            if feed := getattr(a, "catalog_epoch_feed", None):
                from .catalog_epoch_service import CatalogEpochFeed
                epoch_lane = CatalogEpochFeed(frontier, feed, a.user_agent, wrap_fetch=heartbeat.wrap_fetch)
            dispatcher = CatalogDispatcher(frontier, fetch, [*a.providers, *detail_providers],
                                           max_bytes=max_bytes, max_children=getattr(a, "max_children", None),
                                           epoch_lane=epoch_lane)
            stack.callback(dispatcher.close)
        ready()
        while not stop.is_set() and not (getattr(a,"stop_file",None) and a.stop_file.exists()):
            version = frontier.db.execute("PRAGMA data_version").fetchone()[0]
            result = tick(frontier, searches, a.providers, daily_budget=a.daily_budget,
                          interval=a.interval, refresh=timedelta(hours=a.refresh_hours),
                          scan_limit=a.backfill_limit, fetch=fetch, families=families, reviewed=reviewed,
                          nonblocking=a.follow,detail_providers=detail_providers,
                          max_depth=getattr(a,"max_depth",None),max_pages=getattr(a,"max_pages",None),
                          max_children=getattr(a,"max_children",None),max_bytes=max_bytes,dispatcher=dispatcher,
                          source_queue_db=getattr(a, "source_queue_db", None),
                          capture_evidence_db=getattr(a, "capture_evidence_db", None), bulk_scopes=bulk_scopes)
            result["legacy_scope_probe_retirement"] = probe_retirement
            result["bulk_inventory_bootstrap"] = bulk_bootstrap
            heartbeat.report(result)
            report(result)
            if not a.follow:
                return
            if (not result["attempted"] and not result["completed_responses"]
                    and not result["http_in_flight_count"] and not result["admitted_observed_detail"]
                    and result["deferred_detail_index_ready"]
                    and result["backfill"]["backfill_complete"]
                    and not result["metadata_projection"]["more"]
                    and not result.get("inventory_projection", {}).get("more")
                    and not result["query_planning"]["more"]
                    and not result.get("supply_planning", {}).get("more")
                    and not result["catalog_relevance"]["more"]
                    and not (result.get("scope_probe") or {}).get("attempted")
                    and not (result.get("scope_probe") or {}).get("http_attempted")
                    and not (result.get("scope_probe") or {}).get("finished")
                    and not (result.get("scope_probe") or {}).get("more")
                    and result.get("reviewed_links", {}).get("status") != "in_progress"):
                delay = a.idle_seconds
                if "next_provider_at" in result:
                    delay = min(delay, max(0.05, result["next_provider_at"] - time.time()))
                deadline=time.monotonic()+delay
                network_available=a.daily_budget is None or result["requests_today"]<a.daily_budget
                while not stop.is_set() and time.monotonic()<deadline:
                    if getattr(a,"stop_file",None) and a.stop_file.exists():
                        return
                    # Coalesce peer writes with the existing bounded poll.
                    # Checking before the first yield would spin full ticks
                    # whenever an unrelated shared-DB writer commits mid-tick.
                    stop.wait(min(.5,max(0,deadline-time.monotonic())))
                    if network_available:
                        if epoch_lane is not None and epoch_lane.changed():
                            break
                        if frontier.db.execute("PRAGMA data_version").fetchone()[0] != version:
                            # Other services update the same DB even with no catalog work.
                            # Check the indexed ready queue on each wake. Non-queue changes
                            # are coalesced for at most one short scheduling interval.
                            if (result.get("idle_reason") != "queue_empty"
                                    or time.monotonic() >= deadline - delay + min(5., delay)
                                    or frontier.db.execute(
                                        "SELECT 1 FROM tasks WHERE state='queued' LIMIT 1").fetchone()):
                                break


if __name__ == "__main__":
    main()
