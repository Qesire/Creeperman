"""A static, aggregate-only dashboard. The network handler never opens a database."""
from __future__ import annotations

import os
import sqlite3
import shutil
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path

from . import portal, registry, replica
from .common import MIB, decode, digest, mkdir, publish, require, uid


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


class ReviewBins:
    """Only the portal process keeps this reconstructible, minute-scale cache.

    Reviews append. A new controller or a changed tail rebuilds it. Re-read
    edge minutes from the same read snapshot for exact rolling windows.
    """

    def __init__(self):
        self.bins = {}
        self.cursor = self.last_time = 0
        self.anchor = None

    @staticmethod
    def add(counts, credits, raw):
        reviewed = decode(raw)
        counts["processed"] += 1
        counts["records"] += reviewed["observations"] + reviewed["rejected"] + reviewed.get("source_links", 0)
        for k in ("undated", "observations", "gaps"):
            counts[k] += reviewed[k]
        counts["qualified"] += reviewed["qualified_keys"]
        award = reviewed.get("settlement_id")
        if award:
            credits.setdefault(award, (reviewed["new_count"], Decimal(reviewed["net_eed"])))

    def totals(self, db, at, result):
        from . import checkpoint
        if (at < self.last_time or self.cursor and (
                not db.execute("SELECT 1 FROM reviews WHERE rowid=?", (self.cursor,)).fetchone()
                or self.anchor != checkpoint._anchor(db, self.cursor))):
            self.__init__()
        first = at - 86400
        self.last_time = at
        high = db.execute("SELECT coalesce(max(rowid),0) FROM reviews").fetchone()[0]
        for seq, event, raw in db.execute("""SELECT rowid,processed,result FROM reviews WHERE rowid>?
                    AND processed>=? ORDER BY rowid""", (self.cursor, first)):
            minute = int(event//60)
            if minute not in self.bins:
                self.bins[minute] = [seq, seq, Counter(), {}]
            bucket = self.bins[minute]
            bucket[1] = seq
            self.add(bucket[2], bucket[3], raw)
        self.anchor = checkpoint._anchor(db, high)
        self.cursor = high
        awards = {}
        for minute in list(self.bins):
            begin, end = minute*60, (minute+1)*60
            if end <= first:
                del self.bins[minute]
                continue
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


def periodical_points(db, at):
    """First eligible D140 edition-host keys only, never annual accounting."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='issue_points'").fetchone():
        return None
    last = db.execute("SELECT last FROM progress").fetchone()[0]
    roles = {}
    for role, n, units, recent, score in db.execute("""SELECT role,count(*),sum(units),
            sum(processed>=?),sum(CASE WHEN processed>=? THEN units ELSE 0 END)
            FROM issue_points WHERE processed BETWEEN ? AND ? GROUP BY role""", (at-3600, at-3600, at-86400, at)):
        roles[role] = dict(count=n, units=units, hour_count=recent, hour_units=score)
    total = {key: sum(row[key] for row in roles.values())
             for key in ("count", "units", "hour_count", "hour_units")}
    return dict(**total, roles=roles, cursor=last)


def period(root, at, *, followup=None, target=300000, cache=None):
    """Use review timestamps, not the time a producer leased an object. Never sum the prior ledger."""
    from contextlib import nullcontext
    result = dict(processed=0, records=0, observations=0, undated=0, keys=0, qualified=0, settled=0, gaps=0)
    awards, gain = set(), Decimal("0")
    with portal.readonly(root / "inbox.sqlite") as db:
        result["queue"] = db.execute("SELECT count(*) FROM incoming WHERE state IN ('ACKED','RECEIVED')").fetchone()[0]
        credits = (cache or ReviewBins()).totals(db, at, result)
        awards.update(credits)
        result["settled"] = len(credits)
        for count, score in credits.values():
            result["keys"] += count
            gain += score
        result["review_cursor"] = db.execute("SELECT coalesce(max(rowid),0) FROM reviews").fetchone()[0]
    if followup is not None and Path(followup).is_file():
        with portal.readonly(followup) as db:
            result["issues"] = periodical_points(db, at)
            for (raw,) in db.execute("SELECT receipt FROM resolutions WHERE at>=? AND at<=?", (at-86400, at)):
                receipt = decode(raw)
                award = receipt.get("settlement_id")
                if award and award not in awards:
                    awards.add(award)
                    result["keys"] += receipt["new_count"]
                    result["settled"] += 1
                    gain += Decimal(receipt["net_eed"])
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


def render(frontier_config, root, reports, backups, page, *, now=None, annual=None, cache=None):
    now = time.time() if now is None else now
    mkdir(reports)
    fleet = portal.snapshot(frontier_config, reports / "fleet.json", now=now, limit=512, age=0)
    require(fleet["data_kind"] == decode((root / "authority/frozen.json").read_bytes())["data_kind"],
            "mixed portal evidence")
    cfg_file = Path(frontier_config).parent / "controller.json"
    controller = decode(cfg_file.read_bytes()).get("controller", {}) if cfg_file.exists() else {}
    followup = cfg_file.parent / controller["followup"] if controller.get("followup") else None
    overview = period(root, now, followup=followup, target=controller.get("daily_eed_target", 300000), cache=cache)
    cfg = decode(Path(frontier_config).read_bytes())
    with portal.readonly(Path(frontier_config).parent / cfg["state"] / "frontier.sqlite") as db:
        overview["baseline"] = dict(db.execute("""SELECT count(*) samples,
             sum(record_count) records,sum(dated_count) dated,sum(novel_vs_b_count) novel,
             sum(y_null_count) y_null FROM baseline_reports WHERE eligible=1 AND reported>=?""",
                                               (now-86400,)).fetchone())
        overview["pending"] = db.execute("SELECT count(*) FROM batches WHERE state='PENDING' AND lost IS NULL").fetchone()[0]
        overview["ready"] = db.execute("SELECT count(*) FROM tasks WHERE state='READY'").fetchone()[0]
        if cfg["frontier"].get("publisher"):
            from .publication import stats
            overview["publishing"] = stats(db, now)
            overview["http_peak"] = db.execute("SELECT max(peak) FROM origin_windows").fetchone()[0]
            overview["http_active"] = db.execute(
                "SELECT count(*) FROM origin_grants WHERE deadline>?", (now,)).fetchone()[0]
    local_copy = backups / "windows-ledger-only.json"
    overview["windows_only"] = local_copy.exists() and decode(local_copy.read_bytes()) == {
        "schema": "d140.windows-ledger.v1", "policy":"daily-pull"}
    overview["cold"] = {"confirmed":None} if overview["windows_only"] else _cold(backups)
    if cfg["frontier"].get("publisher"):
        from . import productivity, production_goals
        fleet["worker_targets"] = production_goals.targets(
            fleet["nodes"], controller.get("worker_hourly_targets"))
        try:
            fleet["production"] = productivity.view(root, cfg_file.parent, cfg, now, cache, followup)
        except (ValueError, OSError, sqlite3.Error, KeyError) as error:
            fleet["production_error"] = type(error).__name__
    overview["annual"] = annual
    for name in ("writer", "receiver"):
        path = reports / (name + ".json")
        if path.is_file():
            record = decode(path.read_bytes())
            overview[name] = {"at": record["at"], "ok": record.get("state") not in ("error", "blocked")}
    fleet["settlement"] = overview
    fleet["note"] = "GCP 主控 · 每分钟更新"
    tmp = mkdir(page.parent) / ("." + uid() + ".tmp")
    try:
        reply = portal.render(fleet, tmp)
        with tmp.open("rb+") as f:
            os.fsync(f.fileno())
        publish(tmp, page, replace=True)
    finally:
        tmp.unlink(missing_ok=True)
    return reply
