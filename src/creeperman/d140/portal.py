"""Low-frequency, read-only fleet snapshots. The HTML viewer has no cloud or database access."""

from __future__ import annotations

import argparse
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from importlib.resources import files
from pathlib import Path

from . import elasticity, learning
from .common import KINDS, decode, digest, fingerprint, identifier, integer, require, save, seconds, wire
from .spot import costs

SCHEMA = "d140.fleet.v1"
MAX_ATTEMPTS = 10000


@contextmanager
def readonly(path):
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        yield db


def empty():
    return dict(
        attempts=0,
        complete=0,
        inflight=0,
        unreported_expired=0,
        unknown=0,
        late=0,
        requests=0,
        network_bytes=0,
        batches=0,
        cleaned=0,
        ack=0,
        reviewed=0,
        observations=0,
        net_keys=None,
        units=None,
    )


def combine(totals):
    rows = list(totals)
    result = empty()
    for key in result:
        known = [r[key] for r in rows if r[key] is not None]
        if known:
            result[key] = sum(known)
    return result


def sample(db, limit, *, now=None):
    """Only the most recent bounded set of attempts and their indexed manifests, never all historical rows."""
    now = time.time() if now is None else now
    grouped = {}
    begin = end = None
    model = learning.head(db)
    version = decode(model["receipt"])["version"] if model else None
    for a in db.execute(
        """SELECT a.attempt_id,a.issued,a.node_id,a.outcome,a.unknown,a.late,a.requests,a.bytes,
                  a.reported IS NULL AND EXISTS(
                      SELECT 1 FROM tasks t WHERE t.task_id=a.task_id AND t.attempt_id=a.attempt_id
                      AND t.state='LEASED' AND t.lease_until>?) AS active
           FROM attempts a ORDER BY a.rowid DESC LIMIT ?""",
        (now, integer(limit, 1, MAX_ATTEMPTS)),
    ):
        begin = a["issued"] if begin is None else min(begin, a["issued"])
        end = a["issued"] if end is None else max(end, a["issued"])
        counts = grouped.setdefault(a["node_id"], empty())
        counts["attempts"] += 1
        counts["complete"] += int(a["outcome"] == "complete")
        counts["inflight"] += a["active"]
        counts["unreported_expired"] += int(a["outcome"] is None and not a["active"])
        counts["unknown"] += a["unknown"] or 0
        counts["late"] += a["late"] or 0
        counts["requests"] += a["requests"] or 0
        counts["network_bytes"] += a["bytes"] or 0
        for b in db.execute(
            """SELECT b.state,b.lost,json_extract(b.manifest,'$.record_count') n,
              r.status,r.version,r.units,r.net_keys FROM batches b LEFT JOIN review_feedback r
              ON r.batch_id=b.batch_id AND r.receipt_id=b.receipt_id WHERE b.attempt_id=?""",
            (a["attempt_id"],),
        ):
            counts["batches"] += 1
            counts["ack"] += int(b["state"] in ("RECEIVED", "CLEANED"))
            counts["cleaned"] += int(b["state"] == "CLEANED")
            counts["observations"] += b["n"]
            if (
                version
                and b["version"] == version
                and b["status"] in ("settled", "no_observations")
                and b["state"] in ("RECEIVED", "CLEANED")
                and b["lost"] is None
            ):
                counts["reviewed"] += 1
                for k in ("units", "net_keys"):
                    counts[k] = (counts[k] or 0) + b[k]
    return {
        "begin": begin,
        "end": end,
        "limit": limit,
        "feedback": model["id"] if model else None,
        "totals": combine(grouped.values()),
    }, grouped


def public_profile(profile):
    return {
        k: profile[k]
        for k in (
            "cloud",
            "region",
            "zone",
            "sustained_vcpu",
            "provisioning",
            "memory_total_bytes",
            "memory_reserve_bytes",
            "capabilities",
            "termination_action",
            "expires_at",
        )
        if profile and k in profile
    }


def observe(root, kind, cfg, *, now, limit):
    names = {k for k, caps in cfg["workers"].items() if "discovery" not in caps}
    elastic = cfg.get("elastic", {})
    profiles = dict(elastic.get("profiles", {}))
    with readonly(root / "frontier.sqlite") as db:
        binding = decode_identity(db)
        require(binding == [kind, cfg["consumer_id"]], "wrong frontier identity")
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        statuses = {}
        if "deployments" in tables:
            for row in db.execute("SELECT node,record,expires,state FROM deployments"):
                key = row["node"]
                profiles[key] = decode(row["record"])
                state = row["state"]
                if state != "revoked" and row["expires"] <= now:
                    state = "expired"
                elif state != "revoked" and profiles[key]["release_sha256"] not in elastic.get("releases", ()):
                    state = "unapproved"
                statuses[key] = state
                names.add(key)
        window, counts = sample(db, limit, now=now)
        names.update(counts)
        nodes = []
        for name in sorted(names):
            detail = public_profile(profiles.get(name))
            info = dict(node_id=name, state=statuses.get(name, "static"), **detail)
            if name in profiles:
                p = profiles[name]
                info["billing_binding"] = fingerprint(
                    [name, kind, p["instance_id"], p["storage_identity"], p["zone"]]
                )
            info.setdefault("capabilities", sorted(cfg["workers"].get(name, ())))
            status = None
            if "worker_status" in tables:
                status = db.execute("SELECT * FROM worker_status WHERE node=?", (name,)).fetchone()
            if status:
                info.update(
                    {
                        k: status[k]
                        for k in (
                            "seen",
                            "phase",
                            "ram",
                            "reserve",
                            "usable",
                            "used",
                            "reserved",
                            "outbox",
                            "scratch",
                            "volume",
                            "soft",
                            "release",
                        )
                    }
                )
            else:
                room = db.execute(
                    "SELECT seen,capacity,scratch,volume FROM worker_room WHERE node=?", (name,)
                ).fetchone()
                if room:
                    info.update(seen=room[0], outbox=room[1], scratch=room[2], volume=room[3])
            info["activity"] = counts.get(name, empty())
            info["paths"] = []
            if "route_timing" in tables and name in profiles:
                from .affinity import site

                info["paths"] = [
                    dict(r)
                    for r in db.execute(
                        """SELECT provider,header_ns,ns_per_byte,samples,updated
                    FROM route_timing WHERE node=? AND site=? ORDER BY provider""",
                        (name, site(profiles[name])),
                    )
                ]
            nodes.append(info)
        providers = []
        for row in db.execute("SELECT * FROM providers ORDER BY provider"):
            feedback = None
            if "provider_feedback" in tables:
                feedback = db.execute(
                    "SELECT * FROM provider_feedback WHERE provider=?", (row["provider"],)
                ).fetchone()
            policy = decode(row["policy"])
            providers.append(
                dict(
                    provider=row["provider"],
                    window=row["window"],
                    span=policy["window_seconds"],
                    busy_until=row["busy_until"],
                    next_epoch=row["next_epoch"],
                    requests=row["requests"],
                    bytes=row["bytes"],
                    delay=max(row["interval"], feedback["delay"], feedback["header_rate"], feedback["robots"])
                    if feedback
                    else row["interval"],
                    observed=feedback["observations"] if feedback else None,
                    request_cap=policy["requests"],
                    bytes_cap=policy["bytes"],
                )
            )
        return {
            "schema": SCHEMA,
            "at": now,
            "data_kind": kind,
            "nodes": nodes,
            "providers": providers,
            "sample": window,
            "online_s": (cfg.get("discovery") or {}).get("online_s", 600),
        }


def decode_identity(db):
    import json

    row = db.execute("SELECT value FROM identity WHERE name='frontier-v1'").fetchone()
    return json.loads(row[0]) if row else None


def snapshot(config, output, *, limit=512, age=60, now=None, meters=()):
    """An unchanged cache key and a recent snapshot avoid touching even the SQLite file."""
    now = time.time() if now is None else seconds(now)
    path = Path(config).resolve()
    settings = decode(path.read_bytes())
    require(settings["role"] == "frontier" and settings["data_kind"] in KINDS, "frontier config required")
    root = path.parent / settings["state"]
    key = fingerprint([SCHEMA, str(root.resolve()), settings["frontier"], settings["data_kind"], limit, meters])
    output = Path(output)
    if output.is_file():
        previous = decode(output.read_bytes())
        if previous.get("cache") == key and 0 <= now - previous["at"] < seconds(age):
            return previous
    result = observe(root, settings["data_kind"], settings["frontier"], now=now, limit=limit)
    attach_costs(result, meters)
    result.update(cache=key)
    save(output, result, replace=True)
    return result


def attach_costs(snapshot, meters):
    by_id = {n["node_id"]: n for n in snapshot["nodes"]}
    for meter in meters:
        target = meter["target"]
        require(
            target["data_kind"] == snapshot["data_kind"] and seconds(meter["through"]) <= snapshot["at"],
            "different billing scope",
        )
        node = by_id.get(identifier(target["node_id"]))
        require(
            node
            and "billing" not in node
            and re.fullmatch("[A-Z]{3}", meter["currency"])
            and node.get("billing_binding")
            == fingerprint([target[k] for k in ("node_id", "data_kind", "instance_id", "disk_id", "zone")]),
            "unmatched or duplicate node bill",
        )
        digest(meter["evidence_sha256"])
        node["billing"] = {
            "currency": meter["currency"],
            "through": meter["through"],
            "actual_micros": meter["actual_micros"],
            "total": costs(meter["actual_micros"]),
            "evidence_sha256": meter["evidence_sha256"],
        }
    return snapshot


def render(snapshot, output, *, experiments=()):
    require(snapshot["schema"] == SCHEMA and snapshot["data_kind"] in KINDS, "unexpected dashboard input")
    template = files("creeperman").joinpath("d140/portal.html").read_text("utf8")
    payload = {"view": snapshot, "snapshot_id": fingerprint(snapshot), "comparisons": []}
    for report in experiments:
        require(
            report["diagnostic_only"] is True and report["data_kind"] == snapshot["data_kind"],
            "mixed data kind",
        )
        payload["comparisons"].append(
            {
                k: report[k]
                for k in ("source_sha256", "authority", "totals", "verified_frames", "extra_per_probe")
            }
        )
    data = wire(payload).decode().replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    Path(output).write_text(template.replace("__EMBEDDED_FLEET__", data), encoding="utf8")
    return {"snapshot_id": payload["snapshot_id"], "nodes": len(snapshot["nodes"])}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    export = commands.add_parser("snapshot")
    export.add_argument("config", type=Path)
    export.add_argument("output", type=Path)
    export.add_argument("--limit", type=int, default=512)
    export.add_argument("--age", type=int, default=60)
    export.add_argument("--bill", type=Path, action="append", default=[])
    view = commands.add_parser("render")
    view.add_argument("snapshot", type=Path)
    view.add_argument("output", type=Path)
    view.add_argument("--experiment", type=Path, action="append", default=[])
    review = commands.add_parser("review-request")
    review.add_argument("snapshot", type=Path)
    review.add_argument("request", type=Path)
    review.add_argument("--max-age", type=int, required=True)
    pilot = commands.add_parser("compare")
    for key in ("config", "plan", "statements", "output"):
        pilot.add_argument(key, type=Path)
    pilot.add_argument("--plan-sha256", required=True)
    opts = parser.parse_args(argv)
    if opts.action == "snapshot":
        data = snapshot(
            opts.config,
            opts.output,
            limit=opts.limit,
            age=opts.age,
            meters=[decode(p.read_bytes()) for p in opts.bill],
        )
        result = {"snapshot_id": fingerprint(data), "at": data["at"]}
    elif opts.action == "render":
        result = render(
            decode(opts.snapshot.read_bytes()),
            opts.output,
            experiments=[decode(p.read_bytes()) for p in opts.experiment],
        )
    elif opts.action == "review-request":
        result = elasticity.verify_request(
            decode(opts.request.read_bytes()),
            decode(opts.snapshot.read_bytes()),
            now=time.time(),
            max_age=opts.max_age,
        )
    else:
        config = decode(opts.config.read_bytes())
        require(config["role"] == "frontier", "frontier config required")
        with readonly(opts.config.resolve().parent / config["state"] / "frontier.sqlite") as db:
            require(
                decode_identity(db) == [config["data_kind"], config["frontier"]["consumer_id"]],
                "wrong comparison scope",
            )
            result = elasticity.evaluate(
                db,
                decode(opts.plan.read_bytes()),
                decode(opts.statements.read_bytes()),
                expected=opts.plan_sha256,
                kind=config["data_kind"],
            )
            save(opts.output, result)
    print(wire(result).decode())


if __name__ == "__main__":
    main()
