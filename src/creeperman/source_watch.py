"""Keep looking for source objects using the configured public catalog searches."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time

from .source_candidates import harvest
from .source_frontier import Frontier, PROVIDERS, SCHEMA, catalog_lock, digest, http_fetcher, spec


def initialize(frontier, seeds, providers):
    if seeds.get("schema") != SCHEMA:
        raise ValueError("invalid catalog seed configuration")
    selected = [s for s in seeds["seeds"] if s["provider"] in providers]
    if not selected:
        raise ValueError("no configured seed for the selected providers")
    frontier.init({"schema": SCHEMA, "seeds": selected})
    db = frontier.db
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS source_watch_searches(
            seed_id TEXT PRIMARY KEY, latest_task TEXT NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS catalog_attempts_started ON attempts(started)")
        searches = {}
        for seed in selected:
            if seed.get("action", "search") != "search":
                continue
            task = spec(seed["provider"], "search", seed["key"])
            seed_id = digest(task)
            db.execute("INSERT OR IGNORE INTO source_watch_searches VALUES (?,?)", (seed_id, seed_id))
            searches[seed_id] = task, seed["family"]
    return searches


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
            if now < datetime.fromisoformat(row["ended"]) + refresh:
                continue
            task = {**query, "revisit": int(now.timestamp())}
            new_id = frontier.enqueue(task, family, 0, 5, row["latest_task"], "scheduled catalog search refresh")
            db.execute("UPDATE source_watch_searches SET latest_task=? WHERE seed_id=?", (new_id, seed_id))
            due += 1
    return due


def admit_observed_detail(frontier, providers, families, now):
    """When the immediate queue runs dry, follow one previously deferred catalog edge."""
    if not families:
        return None
    provider_args = ",".join("?" for _ in providers)
    family_args = ",".join("?" for _ in families)
    row = frontier.db.execute(f"""SELECT p.* FROM proposals p
        LEFT JOIN cooldown c ON c.provider=json_extract(p.spec,'$.provider')
        WHERE json_extract(p.spec,'$.action')='detail'
          AND json_extract(p.spec,'$.provider') IN ({provider_args}) AND p.family IN ({family_args})
          AND p.depth<=3 AND coalesce(c.until_epoch,0)<=?
          AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id=p.child)
        ORDER BY p.priority DESC,p.depth,p.child,p.parent LIMIT 1""",
        (*providers, *families, now.timestamp())).fetchone()
    if row is not None:
        with frontier.db:
            return frontier.enqueue(json.loads(row["spec"]), row["family"], row["depth"], row["priority"],
                                    row["parent"], row["relation"])
    return None


def tick(frontier, searches, providers, *, daily_budget, interval, refresh, scan_limit, fetch,
         sleeper=time.sleep, now=None, families=None, reviewed=None):
    """Called under the same owner lock as source_frontier run. At most one GET per tick."""
    now = now or datetime.now(timezone.utc)
    local = harvest(frontier, limit=scan_limit)
    scheduled = schedule_revisits(frontier, searches, now, refresh)
    start = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    # Count started requests too, including any spent by manual catalog runs on this database.
    spent = frontier.db.execute("SELECT count(*) FROM attempts WHERE started>=? AND started<?",
                                (start.isoformat(), (start + timedelta(days=1)).isoformat())).fetchone()[0]
    attempted = 0
    reference_seeds_seen = 0
    blocked = []
    admitted = None
    if spent < daily_budget:
        run_args = dict(providers=providers, limit=1, interval=interval, fetch=fetch,
                        sleeper=sleeper, summarize=False, families=families, prefer_root_search=(spent % 4 == 0))
        outcome = frontier.run(**run_args)
        if not outcome["attempted_this_run"]:
            admitted = admit_observed_detail(frontier, providers, families, now)
            if admitted:
                outcome = frontier.run(**run_args)
        reference_seeds_seen = outcome["reference_seeds_seen_this_run"]
        attempted = outcome["attempted_this_run"]
        blocked = outcome["blocked_this_run"]
    result = {"day_utc": start.date().isoformat(), "backfill": local, "scheduled_revisits": scheduled,
            "admitted_observed_detail": admitted,
            "attempted": attempted, "requests_today": spent + attempted, "daily_budget": daily_budget,
            "blocked_providers": blocked, "reference_seeds_seen_this_run": reference_seeds_seen}
    if reviewed is not None:
        from .reviewed_links import watch_reviewed
        result["reviewed_links"] = watch_reviewed(frontier, **reviewed)
    result["pending_sources"] = frontier.db.execute("SELECT count(*) FROM source_candidates WHERE state='pending'").fetchone()[0]
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", type=Path, required=True)
    p.add_argument("--seeds", type=Path, required=True)
    p.add_argument("--providers", choices=PROVIDERS, nargs="+", required=True)
    p.add_argument("--allow-public-catalog", action="store_true", required=True)
    p.add_argument("--user-agent", required=True)
    p.add_argument("--daily-budget", type=int, required=True, help="catalog HTTP attempts per UTC day on this database")
    p.add_argument("--refresh-hours", type=float, default=168, help="minimum age of a finished search before revisiting")
    p.add_argument("--interval", type=float, default=4, help="minimum seconds between requests to a provider")
    p.add_argument("--idle-seconds", type=int, default=60)
    p.add_argument("--backfill-limit", type=int, default=1000)
    p.add_argument("--follow", action="store_true", help="continue as a foreground worker until stopped")
    p.add_argument("--reviewed-decisions", type=Path, help="immutable local export of reviewed decisions")
    p.add_argument("--reviewed-store", help="local content-addressed Store holding the original HTML")
    p.add_argument("--reviewed-authority", help="authority bound to the reviewed decisions")
    p.add_argument("--reviewed-catalog", type=Path, help="local result catalog for approved archive replays")
    p.add_argument("--reviewed-limit", type=int, help="decision lines per tick (default 10, maximum 1000)")
    a = p.parse_args(argv)
    if (a.daily_budget < 1 or not 3 <= a.interval <= 3600 or not 1 <= a.refresh_hours <= 24 * 366
            or a.idle_seconds < 1 or not 1 <= a.backfill_limit <= 10000):
        p.error("invalid budget, refresh time, request interval, idle time or backfill limit")
    reviewed = None
    if any(x is not None for x in (a.reviewed_decisions,a.reviewed_store,a.reviewed_authority,
                                    a.reviewed_catalog,a.reviewed_limit)):
        reviewed_limit = a.reviewed_limit if a.reviewed_limit is not None else 10
        if (not all((a.reviewed_decisions,a.reviewed_store,a.reviewed_authority))
                or a.reviewed_store.lower().startswith("s3:") or not 1 <= reviewed_limit <= 1000):
            p.error("reviewed links require --reviewed-decisions, a local --reviewed-store, --reviewed-authority and a limit of 1..1000")
        reviewed = dict(decisions=a.reviewed_decisions,store_root=a.reviewed_store,authority=a.reviewed_authority,
                        catalog_path=a.reviewed_catalog,limit=reviewed_limit)
    seeds = json.loads(a.seeds.read_text(encoding="utf-8-sig"))
    families = sorted({s["family"] for s in seeds["seeds"] if s["provider"] in a.providers})
    if "wikipedia" in a.providers:
        try:
            import mwparserfromhell
        except ImportError:
            p.error('Wikipedia revision discovery requires pip install -e ".[source]"')
    fetch = http_fetcher(a.user_agent)
    frontier = Frontier(a.db)
    try:
        with catalog_lock(a.db):
            searches = initialize(frontier, seeds, a.providers)
        while True:
            with catalog_lock(a.db):
                result = tick(frontier, searches, a.providers, daily_budget=a.daily_budget,
                              interval=a.interval, refresh=timedelta(hours=a.refresh_hours),
                              scan_limit=a.backfill_limit, fetch=fetch, families=families, reviewed=reviewed)
            print(json.dumps(result), flush=True)
            if not a.follow:
                break
            if (not result["attempted"] and result["backfill"]["backfill_complete"]
                    and result.get("reviewed_links", {}).get("status") != "in_progress"):
                time.sleep(a.idle_seconds)
    except KeyboardInterrupt:
        pass
    finally:
        frontier.close()


if __name__ == "__main__":
    main()
