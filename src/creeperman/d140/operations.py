"""A static, aggregate-only dashboard. The network handler never opens a database."""
from __future__ import annotations

import os
import shutil
import time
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


def period(root, at, *, followup=None, target=300000):
    """Use review timestamps, not the time a producer leased an object. Never sum the prior ledger."""
    result = dict(processed=0, records=0, observations=0, undated=0, keys=0, qualified=0, settled=0, gaps=0)
    awards, gain = set(), Decimal("0")
    with portal.readonly(root / "inbox.sqlite") as db:
        result["queue"] = db.execute("SELECT count(*) FROM incoming WHERE state IN ('ACKED','RECEIVED')").fetchone()[0]
        for row, in db.execute("SELECT result FROM reviews WHERE processed>=? AND processed<=?", (at-86400, at)):
            reviewed = decode(row)
            result["processed"] += 1
            result["records"] += reviewed["observations"] + reviewed["rejected"] + reviewed.get("source_links", 0)
            for k in ("undated", "observations", "gaps"):
                result[k] += reviewed[k]
            result["qualified"] += reviewed["qualified_keys"]
            award = reviewed.get("settlement_id")
            if award and award not in awards:
                awards.add(award)
                gain += Decimal(reviewed["net_eed"])
                result["keys"] += reviewed["new_count"]
                result["settled"] += 1
    if followup is not None and Path(followup).is_file():
        with portal.readonly(followup) as db:
            for (raw,) in db.execute("SELECT receipt FROM resolutions WHERE at>=? AND at<=?", (at-86400, at)):
                receipt = decode(raw)
                award = receipt.get("settlement_id")
                if award and award not in awards:
                    awards.add(award)
                    result["keys"] += receipt["new_count"]
                    result["settled"] += 1
                    gain += Decimal(receipt["net_eed"])
    # A reporting target only. Throughput or investigative leads never earn credit.
    require(type(target) is int and target > 0, "invalid daily EED target")
    result.update(daily_target=target, gap_eed=str(max(Decimal(0), Decimal(target)-gain)),
                  percent=str(round(gain*100/target, 5)))
    pointer = decode((root / "authority/current-reviewed.json").read_bytes())
    result.update(host_years=pointer["host_years"], revision=pointer["revision"],
                  published=pointer["sha256"][:12], gain=str(gain), free=shutil.disk_usage(root).free)
    return result


def render(frontier_config, root, reports, backups, page, *, now=None, annual=None):
    now = time.time() if now is None else now
    mkdir(reports)
    fleet = portal.snapshot(frontier_config, reports / "fleet.json", now=now, limit=512, age=0)
    require(fleet["data_kind"] == decode((root / "authority/frozen.json").read_bytes())["data_kind"],
            "mixed portal evidence")
    cfg_file = Path(frontier_config).parent / "controller.json"
    controller = decode(cfg_file.read_bytes()).get("controller", {}) if cfg_file.exists() else {}
    followup = cfg_file.parent / controller["followup"] if controller.get("followup") else None
    overview = period(root, now, followup=followup, target=controller.get("daily_eed_target", 300000))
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
    overview["cold"] = _cold(backups)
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
