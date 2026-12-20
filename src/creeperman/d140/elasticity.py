"""Advisory single-seat decisions, measured in settled EED per complete incremental cost."""

from __future__ import annotations

import re
from decimal import Decimal

from . import learning
from .common import decode, digest, fingerprint, identifier, integer, require, seconds
from .spot import costs


def window(db, begin, end, *, kind, nodes, statement):
    """A complete predeclared fleet window. Never use only the extra machine's gross credits."""
    first, last = seconds(begin), seconds(end)
    require(
        last > first and isinstance(nodes, list) and nodes and len(set(nodes)) == len(nodes),
        "invalid observation window",
    )
    for node in nodes:
        identifier(node)
    latest = learning.head(db)
    require(latest, "import verified Windows review feedback first")
    head = decode(latest["receipt"])
    require(head["data_kind"] == kind and latest["imported"] >= end, "unconfirmed review window")
    require(
        set(statement) == {"begin", "end", "nodes", "currency", "actual_micros", "bill_sha256", "data_kind"}
        and statement["data_kind"] == kind
        and statement["begin"] == first
        and statement["end"] == last
        and statement["nodes"] == sorted(nodes)
        and re.fullmatch("[A-Z]{3}", statement["currency"]),
        "wrong billing window",
    )
    digest(statement["bill_sha256"])
    paid = costs(statement["actual_micros"])
    require(
        not db.execute(
            """SELECT 1 FROM attempts WHERE issued<? AND (reported IS NULL OR reported>?)
        LIMIT 1""",
            (first, first),
        ).fetchone(),
        "in-flight work crosses trial start",
    )
    attempts = db.execute(
        """SELECT attempt_id,node_id,reported,unknown,late,outcome FROM attempts
                       WHERE issued>=? AND issued<?""",
        (first, last),
    )
    units = keys = packets = count = 0
    contributions = {}
    for row in attempts:
        count += 1
        require(row["node_id"] in nodes, "unaccounted workload")
        require(
            row["reported"] is not None and row["reported"] <= last and not row["late"] and row["unknown"] == 0,
            "uncertain or incomplete attempts",
        )
        records = db.execute(
            """SELECT b.batch_id,b.state,b.lost,b.receipt_id,r.status,r.version,r.net_keys,r.units,
            r.receipt_id receipt FROM batches b LEFT JOIN review_feedback r USING(batch_id)
            WHERE b.attempt_id=? ORDER BY b.ordinal""",
            (row["attempt_id"],),
        )
        prior = packets
        for r in records:
            require(
                r["lost"] is None
                and r["state"] in ("CLEANED", "RECEIVED")
                and r["receipt"] == r["receipt_id"]
                and r["version"] == head["version"]
                and r["status"] in ("settled", "no_observations"),
                "missing final review",
            )
            units += r["units"]
            keys += r["net_keys"]
            packets += 1
        require(packets > prior or row["outcome"] not in ("complete", "partial"), "missing evidence")
        contributions[row["node_id"]] = contributions.get(row["node_id"], 0) + packets - prior
    require(packets > 0, "no mature reviewed batches")
    return {
        "begin": first,
        "end": last,
        "nodes": sorted(nodes),
        "participation": contributions,
        "feedback": latest["id"],
        "version": head["version"],
        "authority": head["authority"],
        "freeze": head["freeze"],
        "data_kind": kind,
        "net_keys": keys,
        "eed_units": units,
        "packets": packets,
        "attempts": count,
        "currency": statement["currency"],
        "cost_micros": paid,
        "statement": fingerprint(statement),
        "bill_sha256": statement["bill_sha256"],
        "components": statement["actual_micros"],
    }


def contrast(control, trial, seat):
    identifier(seat)
    require(
        all(
            control[k] == trial[k]
            for k in ("currency", "authority", "freeze", "version", "data_kind", "feedback")
        )
        and control["end"] - control["begin"] == trial["end"] - trial["begin"]
        and (control["end"] <= trial["begin"] or trial["end"] <= control["begin"])
        and control["bill_sha256"] != trial["bill_sha256"],
        "non-comparable trial arms",
    )
    require(
        seat not in control["nodes"]
        and set(control["nodes"]) | {seat} == set(trial["nodes"])
        and trial["participation"].get(seat, 0) > 0,
        "expected a single participating extra seat",
    )
    units = trial["eed_units"] - control["eed_units"]
    extra = trial["cost_micros"] - control["cost_micros"]
    return {
        "delta_units": units,
        "delta_micros": extra,
        "currency": trial["currency"],
        "eed_per_currency": str(Decimal(units) * 100 / extra) if extra > 0 else None,
        "positive": units > 0,
        "control": control,
        "trial": trial,
    }


def evaluate(db, plan, statements, *, expected, kind):
    """Require an independent second comparison; no unilateral promotion, cloud call or source ban."""
    require(
        fingerprint(plan) == digest(expected)
        and plan["data_kind"] == kind
        and identifier(plan["operator"]) != identifier(plan["reviewer"]),
        "unconfirmed trial design",
    )
    require(
        set(statements) == {"control", "trial", "holdout_control", "holdout_trial"}
        and set(plan["windows"]) == set(statements),
        "incomplete comparison",
    )
    pairs = {}
    for name, declaration in plan["windows"].items():
        require(seconds(plan["frozen_at"]) < declaration["begin"], "trial was not frozen before collection")
        pairs[name] = window(db, **declaration, kind=kind, statement=statements[name])
    require(len({v["bill_sha256"] for v in pairs.values()}) == 4, "duplicate billing evidence")
    order = sorted(pairs.values(), key=lambda x: x["begin"])
    require(
        all(a["end"] <= b["begin"] for a, b in zip(order, order[1:]))
        and max(pairs[k]["end"] for k in ("trial", "control"))
        <= min(pairs[k]["begin"] for k in ("holdout_control", "holdout_trial")),
        "not a later disjoint holdout",
    )
    seat = plan["node_id"]
    study = contrast(pairs["control"], pairs["trial"], seat)
    holdout = contrast(pairs["holdout_control"], pairs["holdout_trial"], seat)
    require(
        pairs["control"]["nodes"] == pairs["holdout_control"]["nodes"]
        and study["currency"] == holdout["currency"],
        "different holdout fleet or currency",
    )
    hurdle = Decimal(str(plan["minimum_eed_per_currency"]))
    require(hurdle.is_finite() and hurdle >= 0, "invalid operator value threshold")

    def passes(pair):
        return pair["positive"] and (
            pair["delta_micros"] <= 0 or Decimal(pair["delta_units"]) * 100 >= hurdle * pair["delta_micros"]
        )

    if all(passes(pair) for pair in (study, holdout)):
        state = "consider_one_more"
    elif all(pair["delta_units"] <= 0 and pair["delta_micros"] > 0 for pair in (study, holdout)):
        state = "consider_draining_trial"
    else:
        state = "no_change"
    return {
        "state": state,
        "data_kind": kind,
        "node_id": seat,
        "plan": expected,
        "comparison": study,
        "holdout": holdout,
        "automatic_actions": 0,
    }


def verify_request(request, snapshot, *, now, max_age):
    require(
        set(request) == {"schema", "snapshot", "node_id", "intent", "seats"}
        and request["schema"] == "d140.request.v1"
        and request["snapshot"] == fingerprint(snapshot)
        and snapshot["schema"] == "d140.fleet.v1"
        and not snapshot.get("historical")
        and snapshot["data_kind"] == "recorded"
        and seconds(snapshot["at"]) <= seconds(now)
        and now - snapshot["at"] <= seconds(max_age),
        "invalid or stale resource request",
    )
    require(
        integer(request["seats"], 1, 1) == 1 and request["intent"] in ("pilot", "expand", "drain", "audit"),
        "unapproved resource request",
    )
    node = identifier(request["node_id"])
    entry = next((n for n in snapshot["nodes"] if n["node_id"] == node), None)
    require(
        entry
        and entry.get("state") in ("active", "static", "draining")
        and (entry.get("expires_at") is None or seconds(entry["expires_at"]) > now)
        and (request["intent"] in ("pilot", "audit") or entry.get("provisioning") == "spot"),
        "request outside the observed fleet",
    )
    return {
        "intent": request["intent"],
        "node_id": node,
        "state": "pending_independent_review",
        "request_sha256": fingerprint(request),
        "automatic_actions": 0,
    }
