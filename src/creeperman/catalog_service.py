"""Configure the metadata producer for independent or embedded service operation."""
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Lock, Thread
from types import SimpleNamespace
import hashlib
import json
import math
import time

from . import source_watch
from .locking import CollectorBusy
from .source_frontier import PROVIDERS, DETAIL_PROVIDERS, SCHEMA


def settings(config_path, data):
    values = data.get("source_discovery")
    if values is None:
        return None
    allowed = {"seeds", "providers", "daily_budget", "user_agent", "interval", "refresh_hours", "idle_seconds",
               "backfill_limit", "reviewed_decisions", "reviewed_store", "reviewed_authority", "reviewed_catalog", "reviewed_limit",
               "detail_providers", "max_depth", "max_pages", "max_children", "max_bytes", "catalog_epoch_feed",
               "catalog_release_root"}
    if not isinstance(values, dict) or values.keys() - allowed:
        raise ValueError("invalid source_discovery settings")
    providers = values.get("providers")
    if not isinstance(providers, list) or not providers or any(p not in PROVIDERS for p in providers):
        raise ValueError("configure source_discovery providers from the supported public catalogs")
    detail_providers = values.get("detail_providers",list(DETAIL_PROVIDERS))
    if not isinstance(detail_providers,list) or any(p not in DETAIL_PROVIDERS for p in detail_providers):
        raise ValueError("configure source_discovery detail_providers from supported metadata resolvers")
    def path(key):
        value = values.get(key)
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip() or value.lower().startswith("s3:"):
            raise ValueError(f"source_discovery.{key} must be a local path")
        return (config_path.parent / value).resolve()
    def number(key, default, *, integral=False):
        value = values.get(key, default)
        if (type(value) not in ((int,) if integral else (int, float)) or not math.isfinite(value)):
            raise ValueError(f"invalid source_discovery.{key}")
        return value
    def optional_number(key,default=None):
        return None if values.get(key,default) is None else number(key,default,integral=True)
    seeds = path("seeds")
    if seeds is None:
        raise ValueError("configure a source_discovery seeds file")
    raw = json.loads(seeds.read_text(encoding="utf-8-sig"))
    if raw.get("schema") != SCHEMA or not any(s.get("provider") in providers for s in raw["seeds"]):
        raise ValueError("source_discovery requires a catalog seed for a selected provider")
    user_agent = values.get("user_agent", "Creeperman/0.3 (public archive research)")
    if not isinstance(user_agent, str) or not user_agent.strip() or not user_agent.isascii() or not user_agent.isprintable():
        raise ValueError("source_discovery user_agent must be a printable HTTP header")
    store = path("reviewed_store")
    options = SimpleNamespace(seeds=seeds, providers=list(dict.fromkeys(providers)), user_agent=user_agent,
            detail_providers=list(dict.fromkeys(detail_providers)),
            daily_budget=optional_number("daily_budget"), interval=number("interval", 0),
            max_depth=optional_number("max_depth"), max_pages=optional_number("max_pages"),
            max_children=optional_number("max_children"), max_bytes=optional_number("max_bytes"),
            idle_seconds=number("idle_seconds", 60), refresh_hours=number("refresh_hours", 168),
            backfill_limit=number("backfill_limit", 1000, integral=True), follow=True,
            catalog_epoch_feed=path("catalog_epoch_feed"),
            catalog_release_root=path("catalog_release_root"),
            reviewed_decisions=path("reviewed_decisions"), reviewed_catalog=path("reviewed_catalog"),
            reviewed_store=str(store) if store else None, reviewed_authority=values.get("reviewed_authority"),
            reviewed_limit=number("reviewed_limit", 10, integral=True) if "reviewed_limit" in values else None)
    source_watch.reviewed_options(options)
    return options


def runtime_fingerprint(config_path):
    """Identify the Python code and catalog seed definitions a running follower loaded."""
    digest = hashlib.sha256()
    for module in sorted(Path(__file__).parent.glob("*.py")):
        digest.update(module.name.encode())
        digest.update(hashlib.sha256(module.read_bytes()).digest())
    options = settings(config_path, json.loads(config_path.read_text(encoding="utf-8-sig")))
    if options is not None:
        digest.update(hashlib.sha256(options.seeds.read_bytes()).digest())
        from .source_research_assets import load
        from .core import canonical
        digest.update(hashlib.sha256(canonical(load(options.seeds,
            json.loads(options.seeds.read_text(encoding="utf-8-sig"))))).digest())
    return digest.hexdigest()


class CatalogProducer:
    def __init__(self, enabled):
        self.lock = Lock()
        self.stop = Event()
        self.details = {"state": "starting" if enabled else "disabled"}

    def update(self, **details):
        with self.lock:
            self.details.update(details)

    def status(self):
        with self.lock:
            return self.details.copy()

    def run(self, options):
        delay = 1
        def report(result):
            nonlocal delay
            delay = 1
            self.update(state=result.get("work_state") or "running", error=None,
                        last_tick_epoch=time.time(), last_tick=result)
        while not self.stop.is_set():
            try:
                source_watch.run_watch(options, stop=self.stop, report=report, ready=lambda: self.update(state="running", error=None))
                break
            except Exception as exc:
                # A catalog failure must not strand optical tasks already delivered.
                state = "standby" if isinstance(exc, CollectorBusy) else "retrying"
                self.update(state=state, error=str(exc), retry_seconds=delay)
                self.stop.wait(delay)
                delay = min(60, 2 * delay)
        self.update(state="stopped")


@contextmanager
def follow(options, optical_db, source_db=None):
    producer = CatalogProducer(options is not None)
    if options is None:
        yield producer
        return
    from .source_routing import producer_path
    bound = SimpleNamespace(**vars(options), db=producer_path(optical_db, source_db))
    producer.update(db=str(bound.db))
    thread = Thread(target=producer.run, args=(bound,), name="metadata-producer")
    thread.start()
    try:
        yield producer
    finally:
        producer.stop.set()
        thread.join()
