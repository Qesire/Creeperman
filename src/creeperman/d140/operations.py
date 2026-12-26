"""A static, aggregate-only dashboard. The network handler never opens a database."""
from __future__ import annotations

import os
import sqlite3
import shutil
import time
from collections import Counter
from decimal import Decimal
from json import JSONDecoder
from pathlib import Path

from . import dashboard_windows, portal, registry, replica
from .common import MIB, _nonfinite, _unique, decode, digest, mkdir, publish, require, seconds, uid, wire


class Dashboard:
    def __init__(self, page, viewers):
        self.page = Path(page)
        self.viewers = {registry.address(peer) for peer in viewers}
        require(self.viewers and len(self.viewers) == len(viewers), "explicit operator addresses required")

    def permits(self, peer):
        return peer in self.viewers

    def load(self):
        if self.page.is_symlink() or not self.page.is_file():
            return None
        with self.page.open("rb") as inp:
            body = inp.read(4 * MIB + 1)
            require(len(body) <= 4 * MIB, "oversize dashboard")
            return body


def _cold(folder):
    current = replica.head(folder)
    candidates = (folder / "confirmed").glob("*.json")
    latest = max(candidates, key=lambda p: p.stat().st_mtime, default=None)
    result = {"created": current["at"] if current else None, "confirmed": None}
    if latest:
        proof = decode(latest.read_bytes())
        require(proof["sha256"] == digest(latest.stem), "wrong cold receipt")
        result.update(confirmed=latest.stat().st_mtime, snapshot=proof["at"], complete=proof == current,
                      reviews=proof["reviews"], revision=proof["revision"])
    return result


class ReviewBins(dashboard_windows.Window):
    """Reduced dashboard totals, never review evidence or settlement inputs."""
    table = "reviews"
    block = dashboard_windows.BLOCK
    sql = """SELECT rowid,processed,result FROM reviews WHERE rowid>? AND rowid<=?
             AND processed>=? ORDER BY rowid"""

    @staticmethod
    def tip(db, key):
        from . import checkpoint
        if key and db.execute("SELECT 1 FROM reviews WHERE rowid=?", (key,)).fetchone():
            return checkpoint._anchor(db, key)

    def encode(self, row):
        lo, hi, counts, awards = row
        return [lo, hi, counts, {k:[n,str(v)] for k,(n,v) in awards.items()}]

    def unpack(self, row):
        lo, hi, counts, awards = row
        return [lo, hi, Counter(counts), {k:(n,Decimal(v)) for k,(n,v) in awards.items()}]

    @staticmethod
    def add(counts, credits, raw, *, decoder=None):
        if decoder is None:
            reviewed = decode(raw)
        else:
            reviewed = decoder(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
            require(isinstance(reviewed, dict), "expected a JSON object")
        counts["processed"] += 1
        counts["records"] += reviewed["observations"] + reviewed["rejected"] + reviewed.get("source_links", 0)
        for k in ("undated", "observations", "gaps"):
            counts[k] += reviewed[k]
        counts["qualified"] += reviewed["qualified_keys"]
        award = reviewed.get("settlement_id")
        if award:
            credits.setdefault(award, (reviewed["new_count"], Decimal(reviewed["net_eed"])))

    def merge(self, rows):
        # Reuse the strict decoder within the block. Preserve duplicate
        # field, invalid UTF-8 and non-finite number rejection.
        decoder = JSONDecoder(object_pairs_hook=_unique, parse_constant=_nonfinite).decode
        for seq, event, raw in rows:
            minute = int(event//60)
            if minute not in self.bins:
                self.bins[minute] = [seq, seq, Counter(), {}]
            bucket = self.bins[minute]
            bucket[1] = seq
            self.add(bucket[2], bucket[3], raw, decoder=decoder)

    def totals(self, db, at, result, *, detach=False):
        self.advance(db, at, detach=detach)
        first = at - 86400
        awards = {}
        for minute in self.bins:
            begin, end = minute*60, (minute+1)*60
            if begin > at:
                continue
            lo, hi, totals, credits = self.bins[minute]
            if begin < first or end > at:
                for raw, in db.execute("""SELECT result FROM reviews WHERE rowid BETWEEN ? AND ?
                               AND processed>=? AND processed<? AND processed BETWEEN ? AND ?""",
                                       (lo, hi, begin, end, first, at)):
                    self.add(result, awards, raw)
            else:
                for key, n in totals.items():
                    result[key] += n
                awards.update(credits)
        return awards


def periodical_points(db, at, cache=None):
    """First eligible D140 edition-host keys only, never annual accounting."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='issue_points'").fetchone():
        return None
    from .issue_windows import Points
    window = getattr(cache, "issue_window", None) or Points()
    result = window.collect(db, at)
    if cache is not None:
        cache.issue_window = window
    return result


def inbox_counts(db):
    rows = dict(db.execute("""SELECT state,count(*) FROM incoming
                              WHERE state IN ('ACKED','RECEIVED') GROUP BY state"""))
    return dict(queue=sum(rows.values()), awaiting_ack=rows.get("RECEIVED", 0),
                awaiting_review=rows.get("ACKED", 0))


def heartbeat(reports, role, now):
    """Export a fixed, aggregate-only subset. Never copy private exception messages or deposit IDs."""
    path = reports / (role + ".json")
    try:
        with path.open("rb") as stream:
            raw = stream.read(4*MIB+1)
        require(len(raw) <= 4*MIB, "oversized status")
        record = decode(raw)
        stamp = seconds(record["at"])
        state = record["state"]
        require(state in ("idle", "busy", "checking", "projected", "consumed", "received",
                          "published", "rendered", "cooldown", "memory_pressure", "disk_pressure",
                          "blocked", "error", "partial"), "unexpected status")
        age = now - stamp
        status = "future" if age < 0 else "stale" if age >= (900 if role == "feedback" else 180) else state
        result = dict(at=stamp, state=state, status=status,
                      ok=status in ("idle","received","consumed","published","rendered","projected","checking"))
        for key in ("total", "acked_total", "acked", "frames", "batches", "awaiting_report"):
            value = record.get(key)
            if type(value) is int and value >= 0:
                result[key] = value
        if isinstance(record.get("errors"), list):
            result["errors"] = len(record["errors"])
        if record.get("reason") in ("SQLITE_BUSY", "CollectorBusy", "TimeoutError", "ConnectionRefusedError",
                                    "ConnectionResetError", "RemoteError", "OperationalError", "ValueError",
                                    "FileNotFoundError", "PermissionError", "OSError"):
            result["reason"] = record["reason"]
        return result
    except FileNotFoundError:
        return dict(ok=False, status="missing")
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        return dict(ok=False, status="invalid")


def _scheduling(db, cfg, now):
    """Describe observations, not an estimate of how many tasks can be leased.

    Ignore historical DONE files, processed attempts and receipt payloads.
    A fresh worker report can come from a paused or draining worker too.
    """
    span = seconds((cfg.get("discovery") or {}).get("online_s", 600))
    phases = dict(db.execute("""SELECT phase,count(*) FROM worker_status
                              WHERE seen BETWEEN ? AND ? GROUP BY phase""", (now-span, now)))
    workers = {key: phases.get(key, 0) for key in
               ("idle", "busy", "reported", "paused", "memory_pressure", "outbox_pressure")}
    workers.update(window_s=span, recent=sum(phases.values()))
    waiting = dict(db.execute("""SELECT state,count(*) FROM supply_files
                               WHERE state IN ('PENDING','QUARANTINED') GROUP BY state"""))
    providers = db.execute("""SELECT count(*),count(*) FILTER (WHERE busy_until>? OR next_epoch>?)
                              FROM providers""", (now, now)).fetchone()
    return dict(workers=workers, pending_files=waiting.get("PENDING", 0),
                quarantined_files=waiting.get("QUARANTINED", 0),
                providers=providers[0], providers_waiting=providers[1])


def _deposit_backlog(path, *, grouped=False, limit=512):
    """Count report directories without reading their payloads or disclosing producer IDs."""
    seen = count = 0
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                if seen >= limit:
                    return dict(status="truncated", count=count)
                seen += 1
                if not entry.is_dir(follow_symlinks=False):
                    return dict(status="invalid")
                if grouped:
                    page = _deposit_backlog(entry.path, limit=limit-seen)
                    if "count" not in page:
                        return page
                    count += page["count"]
                    seen += page["count"]
                    if page["status"] == "truncated":
                        return dict(status="truncated", count=count)
                else:
                    count += 1
    except FileNotFoundError:
        return dict(status="missing")
    except OSError:
        return dict(status="unavailable")
    return dict(status="ok", count=count)


def health(node, *, now=None):
    """Read an existing controller's journals without opening a writer, migrating or contacting peers."""
    from .cli import Node
    live = now is None
    now = time.time() if live else seconds(now)
    require(node.role == "consumer", "requires a controller")
    cfg = node.values["controller"]
    reports = node.path(cfg["status"])
    front = Node(node.path(cfg["frontier"]))
    consumer = node.values["consumer_id"]
    require(front.role == "frontier" and front.kind == node.kind
            and front.values["frontier"]["consumer_id"] == consumer, "wrong Frontier configuration")
    with portal.readonly(front.root / "frontier.sqlite") as db:
        require(portal.decode_identity(db) == [node.kind, consumer], "wrong Frontier identity")
        network = dict(ready=db.execute("SELECT count(*) FROM tasks WHERE state='READY' AND not_before<=?",
                                        (now,)).fetchone()[0],
                       ready_waiting=db.execute("SELECT count(*) FROM tasks WHERE state='READY' AND not_before>?",
                                                (now,)).fetchone()[0],
                       blocked=db.execute("SELECT count(*) FROM tasks WHERE state='BLOCKED'").fetchone()[0],
                       deferred_due=db.execute("SELECT count(*) FROM tasks WHERE state='DEFERRED' AND not_before<=?",
                                               (now,)).fetchone()[0],
                       deferred_waiting=db.execute("SELECT count(*) FROM tasks WHERE state='DEFERRED' AND not_before>?",
                                                   (now,)).fetchone()[0],
                       leased=db.execute("SELECT count(*) FROM tasks WHERE state='LEASED' AND lease_until>?",
                                         (now,)).fetchone()[0],
                       expired=db.execute("SELECT count(*) FROM tasks WHERE state='LEASED' AND lease_until<=?",
                                          (now,)).fetchone()[0],
                       pending=db.execute("SELECT count(*) FROM batches WHERE state='PENDING' AND lost IS NULL").fetchone()[0])
        schedule = _scheduling(db, front.values["frontier"], now)
        sample, _ = portal.sample(db, 512, now=now)
    with portal.readonly(node.root / "inbox.sqlite") as db:
        identity = db.execute("SELECT value FROM identity WHERE name='inbox-v1'").fetchone()
        require(identity and identity[0] == wire([consumer, node.kind]), "wrong Inbox identity")
        local = inbox_counts(db)
        local["ack_replay"] = bool(db.execute("SELECT 1 FROM pull WHERE request IS NOT NULL").fetchone())
        local["open_round"] = bool(db.execute("SELECT 1 FROM settlement_round").fetchone())
    services = {role: heartbeat(reports, role, time.time() if live else now)
                for role in ("receiver", "writer", "feedback", "dashboard")}
    spool = node.path(cfg["deposits"])
    intake = front.values.get("direct")
    bound = bool(intake and front.path(intake["root"]) == spool)
    deposits = dict(bound=bound)
    if bound:
        deposits.update(ready=_deposit_backlog(spool / "ready", grouped=True),
                        registered=_deposit_backlog(spool / "registered"))
    return dict(schema="d140.health.v1", at=now, data_kind=node.kind, frontier=network,
                scheduling=schedule, deposits=deposits, inbox=local, services=services, recent=sample["totals"],
                sample_limit=sample["limit"])


def period(root, at, *, followup=None, target=300000, cache=None, stage=None):
    """Use review timestamps, not the time a producer leased an object. Never sum the prior ledger."""
    from contextlib import nullcontext
    result = dict(processed=0, records=0, observations=0, undated=0, keys=0, qualified=0, settled=0, gaps=0)
    awards, gain = set(), Decimal("0")
    with portal.readonly(root / "inbox.sqlite") as db:
        result.update(inbox_counts(db))
        bins = cache or ReviewBins()
        credits = bins.totals(db, at, result, detach=True)
        awards.update(credits)
        result["settled"] = len(credits)
        for count, score in credits.values():
            result["keys"] += count
            gain += score
        result["review_cursor"] = bins.cursor
    if stage:
        stage("reviews")
    if followup is not None and Path(followup).is_file():
        with portal.readonly(followup) as db:
            result["issues"] = periodical_points(db, at, cache)
            for (raw,) in db.execute("SELECT receipt FROM resolutions WHERE at>=? AND at<=?", (at-86400, at)):
                receipt = decode(raw)
                award = receipt.get("settlement_id")
                if award and award not in awards:
                    awards.add(award)
                    result["keys"] += receipt["new_count"]
                    result["settled"] += 1
                    gain += Decimal(receipt["net_eed"])
    if stage:
        stage("issues")
    ledger = root / "authority/ledger.sqlite"
    with (portal.readonly(ledger) if ledger.is_file() else nullcontext(None)) as db:
        for lane, table in (("directory", "d140_edition_credit"), ("custodian", "d140_custodian_credit")):
            direct = Decimal(0)
            reviews = qualified_keys = new_keys = 0
            if db and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                for award, qualified, count, score in db.execute(f"""
                    SELECT d.batch_id,d.qualified,b.new_count,b.net_eed FROM {table} d
                    LEFT JOIN discovery_batches b ON b.id=d.batch_id WHERE d.at>=? AND d.at<=?""",
                    (at-86400, at)):
                    reviews += 1
                    qualified_keys += qualified
                    if award and award not in awards:
                        require(count is not None, "unknown direct settlement")
                        awards.add(award)
                        result["keys"] += count
                        new_keys += count
                        result["settled"] += 1
                        direct += Decimal(score)
            gain += direct
            result.update({lane+"_keys": new_keys, lane+"_qualified": qualified_keys,
                           lane+"_reviews": reviews, lane+"_gain": str(direct)})
    # A reporting target only. Throughput or investigative leads never earn credit.
    require(type(target) is int and target > 0, "invalid daily EED target")
    result.update(daily_target=target, gap_eed=str(max(Decimal(0), Decimal(target)-gain)),
                  percent=str(round(gain*100/target, 5)))
    pointer = decode((root / "authority/current-reviewed.json").read_bytes())
    result.update(host_years=pointer["host_years"], revision=pointer["revision"],
                  published=pointer["sha256"][:12], gain=str(gain), free=shutil.disk_usage(root).free)
    return result


def render(frontier_config, root, reports, backups, page, *, now=None, annual=None, cache=None,
           controller_node=None):
    stage = dashboard_windows.Stages()
    live = now is None
    service = live and cache is not None and page == reports / "index.html"
    now = time.time() if now is None else now
    mkdir(reports)
    fleet = portal.snapshot(frontier_config, reports / "fleet.json", now=now, limit=512, age=0)
    frozen = decode((root / "authority/frozen.json").read_bytes())
    require(fleet["data_kind"] == frozen["data_kind"], "mixed portal evidence")
    stage("fleet")
    front_dir = Path(frontier_config).resolve().parent
    if controller_node is None:
        cfg_file = front_dir / "controller.json"
        controller = decode(cfg_file.read_bytes()).get("controller", {}) if cfg_file.exists() else {}
        base = front_dir
    else:
        controller = controller_node.values["controller"]
        base = controller_node.base
    followup = base / controller["followup"] if controller.get("followup") else None
    cfg = decode(Path(frontier_config).read_bytes())
    network = front_dir / cfg["state"] / "frontier.sqlite"
    service = service and fleet["data_kind"] == "recorded"
    if service:
        binding = dashboard_windows.scope(root, network, frozen, [cfg, controller])
        restored = dashboard_windows.restore(cache, reports, binding)
    stage("resume")
    overview = period(root, now, followup=followup, target=controller.get("daily_eed_target", 300000),
                      cache=cache, stage=stage)
    stage("credits")
    baseline = getattr(cache, "baseline", None) or dashboard_windows.Baseline()
    with portal.readonly(network) as db:
        overview["baseline"] = baseline.totals(db, now, detach=True)
        if cache is not None:
            cache.baseline = baseline
        stage("baseline")
        overview["pending"] = db.execute("SELECT count(*) FROM batches WHERE state='PENDING' AND lost IS NULL").fetchone()[0]
        overview["ready"] = db.execute("SELECT count(*) FROM tasks WHERE state='READY'").fetchone()[0]
        if cfg["frontier"].get("publisher"):
            from .publication import stats
            overview["publishing"] = stats(db, now)
            overview["http_peak"] = db.execute("SELECT max(peak) FROM origin_windows").fetchone()[0]
            overview["http_active"] = db.execute(
                "SELECT count(*) FROM origin_grants WHERE deadline>?", (now,)).fetchone()[0]
    stage("queue")
    local_copy = backups / "windows-ledger-only.json"
    overview["windows_only"] = local_copy.exists() and decode(local_copy.read_bytes()) == {
        "schema": "d140.windows-ledger.v1", "policy":"daily-pull"}
    overview["cold"] = {"confirmed":None} if overview["windows_only"] else _cold(backups)
    stage("backup")
    if cfg["frontier"].get("publisher"):
        from . import productivity, production_goals
        fleet["worker_targets"] = production_goals.targets(
            fleet["nodes"], controller.get("worker_hourly_targets"))
        try:
            fleet["production"] = productivity.view(root, front_dir, cfg, now, cache, followup,
                                                     issues=overview.get("issues"), stage=stage)
        except (ValueError, OSError, sqlite3.Error, KeyError) as error:
            fleet["production_error"] = type(error).__name__
    overview["annual"] = annual
    for name in ("writer", "receiver"):
        overview[name] = heartbeat(reports, name, time.time() if live else now)
    fleet["settlement"] = overview
    fleet["note"] = "GCP 主控 · 每分钟更新"
    stage("productivity")
    tmp = mkdir(page.parent) / ("." + uid() + ".tmp")
    try:
        reply = portal.render(fleet, tmp)
        with tmp.open("rb+") as f:
            os.fsync(f.fileno())
        publish(tmp, page, replace=True)
    finally:
        tmp.unlink(missing_ok=True)
    stage("html")
    if service:
        persisted = dashboard_windows.persist(cache, reports)
        stage("persist")
        reply["dashboard"] = dict(cache=restored, saved=persisted, reviews=cache.scan,
                                  baseline=baseline.scan, hour=getattr(getattr(cache, "hour", None), "scan", None),
                                  ms=stage.elapsed)
    return reply
