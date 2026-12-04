"""Batch source evidence and measured cost signals without scanning receipts."""
from __future__ import annotations

import json
import math


def batch_features(policy, candidates):
    """Return (task row, registered node, features) for each supplied candidate.

    Previously every candidate recomputed the same source-group aggregate and
    issued one SELECT for each URL/anchor token. Aggregate groups once, and look
    up only this selection's distinct tokens in bounded parameter batches.
    """
    from .discovery_policy import tokens

    if not candidates:
        return []
    db = policy.db
    # Reward updates maintain one compact arm row. Read only the arms in this
    # scheduling window, including across WAL writers, without rescanning all
    # historical training whenever another source settles.
    groups = {}
    arm_groups = sorted({(n["family"], n["year"] or 0, n["operator"]) for _, n in candidates})
    for start in range(0, len(arm_groups), 250):
        chunk = arm_groups[start:start + 250]
        for r in db.execute("WITH requested(family,year,operator) AS (VALUES "
                + ",".join("(?,?,?)" for _ in chunk) + """
                ) SELECT r.* FROM requested q JOIN discovery_reward_arms r
                ON r.family=q.family AND r.year=q.year AND r.operator=q.operator""",
                [value for group in chunk for value in group]):
            groups[r["family"], r["year"] or None, r["operator"]] = tuple(r)[3:]
    from .core import canonical
    import hashlib
    candidate_arm_keys = [hashlib.sha256(canonical([n["family"], n["year"], n["operator"]])).hexdigest()
                          for _, n in candidates]
    arm_keys = set(candidate_arm_keys)
    costs = {}
    ordered_keys = sorted(arm_keys)
    for start in range(0, len(ordered_keys), 400):
        chunk = ordered_keys[start:start + 400]
        for r in db.execute("SELECT * FROM discovery_feedback_arms WHERE arm_key IN ("
                            + ",".join("?" for _ in chunk) + ")", chunk):
            costs[(r["family"], r["year"], r["operator"])] = dict(r)
    node_tokens = [tokens(n["url"], n["context"]) for _, n in candidates]
    from .discovery_learning import batch_features as learning_features
    learned = learning_features(policy, node_tokens, candidate_arm_keys)
    distinct = sorted({term for ts in node_tokens for term in ts})
    scores, signal_scores = {}, {}
    for start in range(0, len(distinct), 500):
        chunk = distinct[start:start + 500]
        placeholders = ",".join("?" for _ in chunk)
        for term, positive, negative in db.execute(
                f"SELECT term,pos,neg FROM discovery_terms WHERE term IN ({placeholders})", chunk):
            scores[term] = math.log((1.0 + positive) / (1.0 + negative))
        for target, term, positive, negative in db.execute(
                f"SELECT target,term,pos,neg FROM discovery_signal_terms WHERE term IN ({placeholders})", chunk):
            signal_scores[target, term] = math.log((1.0 + positive) / (1.0 + negative))
    valued = []
    for (row, node), ts, model in zip(candidates, node_tokens, learned):
        observed = json.loads(node["features"])
        group = node["family"], node["year"], node["operator"]
        arm = groups.get(group, (0, 0, 0, 0, 0))
        measured = costs.get(group, {})
        # Old operator-supplied batch aggregates do not identify their HTTP
        # receipts, so they cannot safely be added to newly replayed events.
        # Once receipt-backed cost exists, use only rewards bound to that cost
        # ledger. Fully legacy arms retain their original request-unit rates.
        observed_cost = bool(measured.get("cost_events", 0))
        requests = measured.get("requests", 0) if observed_cost else arm[2]
        request_known = (not measured.get("unknown_requests", 0) if observed_cost
                         else bool(arm[0]) and not arm[4])
        active = measured.get("active_seconds", 0)
        wire = measured.get("received_bytes", 0)
        active_known = observed_cost and not measured.get("unknown_active", 0)
        bytes_known = observed_cost and not measured.get("unknown_bytes", 0)
        request_available = request_known and requests > 0
        active_available = active_known and active > 0
        bytes_available = bytes_known and wire > 0
        request_reward = arm[3] if observed_cost else arm[1]
        temporal = observed.get("temporal_state")
        semantics = observed.get("source_semantics") or {}
        if temporal is None and isinstance(semantics, dict):
            temporal = semantics.get("temporal_state") or semantics.get("coverage_state")
        temporal_priority = (1 if temporal in ("overlap", "core_overlap", "confirmed_overlap") else
                             -1 if temporal in ("outside", "outside_core", "confirmed_outside") else 0)
        features = {
            **model,
            "unprocessed": 1,
            "direct_evidence": int(bool(observed.get("direct_evidence", False))),
            "year": node["year"] if node["year"] is not None else 9999,
            # A zero or incomplete denominator is not one free request.
            "arm_yield": request_reward / requests if request_available else 0.0,
            "arm_attempts": arm[0],
            "input_order": node["seq"],
            # Preserve the old token order and only include observed terms, so
            # ties and floating point summation match the reference path.
            "path_score": sum(scores[t] for t in ts if t in scores),
            "static_priority": row["priority"],
            "depth": row["depth"],
            "local_available": int(bool(observed.get("local_available", False)) or "local_id" in row.keys()),
            "temporal_priority": temporal_priority,
            "request_cost_known": int(request_known),
            "active_cost_known": int(active_known),
            "byte_cost_known": int(bytes_known),
            # A measured zero is known, but division by it is undefined. Keep
            # rate availability separate instead of confusing zero with NULL.
            "request_rate_available": int(request_available),
            "active_rate_available": int(active_available),
            "byte_rate_available": int(bytes_available),
            # These numerators include only reward batches bound to the new
            # measured receipt ledger. Legacy input bytes/wall cost are not
            # silently relabeled as network bytes or active task effort.
            "eed_per_active_second": arm[3] / active if active_available else 0.0,
            "eed_per_gib": arm[3] * (1024 ** 3) / wire if bytes_available else 0.0,
            "source_yield": measured.get("source_located_pos", 0) / requests if request_available else 0.0,
            "source_path_score": sum(signal_scores.get(("source_located", t), 0.0) for t in ts),
            "core_path_score": sum(signal_scores.get(("core_year_content", t), 0.0) for t in ts),
            "evidence_path_score": sum(signal_scores.get(("evidence_bearing", t), 0.0) for t in ts),
        }
        valued.append((row, node, features))
    return valued
