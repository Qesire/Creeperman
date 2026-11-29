"""Pure v2 competition-action strategy shared byte-for-byte with Creeperman.

This kernel sees only declared actions and past observations. The caller owns
eligibility, budget reservation, evidence adjudication and exact-key dedup.
Costs are never rewards. Discovery has no zero-yield label; reviewed descendant
EED is credited to observed ancestor arms with a candidate-controlled decay.
"""
from __future__ import annotations

from collections import deque
from copy import deepcopy
from fractions import Fraction
import math


SEMANTICS = "creeperman-competition-action-v2"
COSTS = ("requests", "bytes", "wall_millis")
FIELDS = {"input_order", "year", "direct_evidence", "independent_family", "unprocessed",
          "local_available", "static_priority", "depth", "arm_attempts", "arm_yield",
          "arm_eed_units", "arm_requests", "arm_bytes", "arm_wall_millis",
          "request_bound", "byte_bound", "wall_bound"}


def validate_policy(policy):
    if not isinstance(policy, dict) or set(policy) != {"schema_version", "order_by", "explore_every", "path_decay"}:
        raise ValueError("v2 policy needs schema_version, order_by, explore_every and path_decay")
    if type(policy["schema_version"]) is not int or policy["schema_version"] != 2:
        raise ValueError("unsupported competition-action policy schema")
    order = policy["order_by"]
    if not isinstance(order, list) or not 1 <= len(order) <= len(FIELDS):
        raise ValueError("order_by must be a bounded nonempty list")
    seen = set()
    for rule in order:
        if (not isinstance(rule, dict) or set(rule) != {"field", "direction"}
                or rule["field"] not in FIELDS or rule["field"] in seen
                or rule["direction"] not in ("asc", "desc")):
            raise ValueError("invalid or repeated observable strategy field")
        seen.add(rule["field"])
    if type(policy["explore_every"]) is not int or not 2 <= policy["explore_every"] <= 100:
        raise ValueError("explore_every must be an integer in 2..100")
    decay = policy["path_decay"]
    if (isinstance(decay, bool) or not isinstance(decay, (int, float))
            or not math.isfinite(decay) or not 0 <= decay <= 1):
        raise ValueError("path_decay must be finite in [0, 1]")
    return policy


def empty_state():
    return {"schema_version": 1, "choices": [], "events": []}


def arm_key(action):
    return action["source_id"], action["features"]["year"], action["coverage"]["operator_revision"]


def _arm(value):
    return (isinstance(value, list) and len(value) == 3 and isinstance(value[0], str)
            and bool(value[0]) and (value[1] is None or type(value[1]) is int and 1996 <= value[1] <= 2001)
            and isinstance(value[2], str) and len(value[2]) == 64
            and all(c in "0123456789abcdef" for c in value[2]))


def validate_state(state):
    if (not isinstance(state, dict) or set(state) != {"schema_version", "choices", "events"}
            or type(state["schema_version"]) is not int or state["schema_version"] != 1
            or not isinstance(state["choices"], list) or not isinstance(state["events"], list)):
        raise ValueError("invalid policy-independent feedback state")
    choices = {}
    for row in state["choices"]:
        if (not isinstance(row, dict) or set(row) != {"action_id", "arm"}
                or not isinstance(row["action_id"], str) or not row["action_id"]
                or row["action_id"] in choices or not _arm(row["arm"])):
            raise ValueError("invalid or repeated feedback choice")
        choices[row["action_id"]] = row["arm"]
    observed = set()
    for row in state["events"]:
        if (not isinstance(row, dict) or set(row) != {"action_id", "arm", "operation_kind", "parents",
                                                       "state", "cost", "net_eed_units"}
                or row["action_id"] in observed or choices.get(row["action_id"]) != row["arm"]
                or not _arm(row["arm"])):
            raise ValueError("feedback event must bind one prior choice")
        if row["operation_kind"] not in ("discovery", "evidence_review") or row["state"] not in ("complete", "incomplete"):
            raise ValueError("invalid observed operation state")
        parents = row["parents"]
        if (not isinstance(parents, list) or len(parents) != len(set(parents))
                or not set(parents) <= observed):
            raise ValueError("feedback ancestry must reference previously observed events")
        if (not isinstance(row["cost"], dict) or set(row["cost"]) != set(COSTS)
                or any(type(row["cost"][unit]) is not int or row["cost"][unit] < 0 for unit in COSTS)):
            raise ValueError("all measured feedback costs must be nonnegative integers")
        reward = row["net_eed_units"]
        if (type(reward) is not int or reward < 0
                or (row["state"] != "complete" or row["operation_kind"] != "evidence_review") and reward != 0):
            raise ValueError("only a completed evidence review can supply net EED")
        observed.add(row["action_id"])
    return state


def record_choice(state, action):
    validate_state(state)
    row = {"action_id": action["id"], "arm": list(arm_key(action))}
    for existing in state["choices"]:
        if existing["action_id"] == row["action_id"]:
            if existing != row:
                raise ValueError("a recorded choice cannot change its arm")
            return deepcopy(state)
    result = deepcopy(state)
    result["choices"].append(row)
    validate_state(result)
    return result


def record_outcome(state, action, outcome, new_eed_units):
    """Record measured work once; unrelated/unexecuted parent paths get no credit."""
    validate_state(state)
    observed = {row["action_id"] for row in state["events"]}
    row = {"action_id": action["id"], "arm": list(arm_key(action)),
           "operation_kind": action["operation_kind"], "state": outcome["state"],
           "parents": sorted(set(action["parents"]) & observed),
           "cost": deepcopy(outcome["cost"]), "net_eed_units": new_eed_units}
    for existing in state["events"]:
        if existing["action_id"] == row["action_id"]:
            # Repeating a receipt after more unrelated events must not add ancestry.
            row["parents"] = existing["parents"]
            if row != existing:
                raise ValueError("a recorded action outcome cannot change")
            return deepcopy(state)
    result = deepcopy(state)
    result["events"].append(row)
    validate_state(result)
    return result


def feedback_stats(policy, state):
    """Aggregate unique observed paths, including every discovery/review cost.

    One event contributes at most once per ancestor arm, using its shortest path.
    These arm estimates overlap and are ranking features, never a second ledger.
    The caller accounts actual epoch costs once and objective EED once globally.
    """
    validate_policy(policy)
    validate_state(state)
    decay = Fraction(str(policy["path_decay"]))
    events = {row["action_id"]: row for row in state["events"]}
    arms = {}
    for row in state["events"]:
        distances = {tuple(row["arm"]): 0}
        pending, seen = deque((parent, 1) for parent in row["parents"]), set()
        while pending:
            parent_id, distance = pending.popleft()
            if parent_id in seen:
                continue
            seen.add(parent_id)
            parent = events[parent_id]
            key = tuple(parent["arm"])
            distances[key] = min(distance, distances.get(key, distance))
            pending.extend((p, distance + 1) for p in parent["parents"])
        for key, distance in distances.items():
            arm = arms.setdefault(key, {"attempts": 0, "units": Fraction(0), **dict.fromkeys(COSTS, 0)})
            for unit in COSTS:
                arm[unit] += row["cost"][unit]
            if row["state"] == "complete" and row["operation_kind"] == "evidence_review":
                arm["attempts"] += 1
                arm["units"] += row["net_eed_units"] * decay ** distance
    return arms


def action_features(policy, action, position, state, *, stats=None):
    stats = feedback_stats(policy, state) if stats is None else stats
    arm = stats.get(arm_key(action), {"attempts": 0, "units": Fraction(0), **dict.fromkeys(COSTS, 0)})
    values = {**action["features"], "input_order": position,
              "arm_attempts": arm["attempts"], "arm_eed_units": float(arm["units"]),
              "arm_yield": float(arm["units"] / max(1, arm["requests"])),
              "arm_requests": arm["requests"], "arm_bytes": arm["bytes"], "arm_wall_millis": arm["wall_millis"],
              "request_bound": action["cost_bound"]["requests"],
              "byte_bound": action["cost_bound"]["bytes"], "wall_bound": action["cost_bound"]["wall_millis"]}
    values["year"] = values["year"] if values["year"] is not None else 9999
    return values


def select(policy, actions, positions, state):
    """Choose among caller-supplied visible, eligible, affordable actions."""
    validate_policy(policy)
    validate_state(state)
    if not actions:
        return None
    stats = feedback_stats(policy, state)
    selections = {}
    for row in state["choices"]:
        arm = tuple(row["arm"])
        selections[arm] = selections.get(arm, 0) + 1
    explore = (len(state["choices"]) + 1) % policy["explore_every"] == 0
    candidates = []
    for action in actions:
        values = action_features(policy, action, positions[action["id"]], state, stats=stats)
        if explore:
            rank = (selections.get(arm_key(action), 0), values["arm_attempts"], values["input_order"])
        else:
            rank = tuple(values[r["field"]] * (1 if r["direction"] == "asc" else -1)
                         for r in policy["order_by"]) + (values["input_order"],)
        candidates.append((rank, action["id"], values))
    _, action_id, values = min(candidates, key=lambda item: item[0])
    return {"action_id": action_id, "mode": "explore" if explore else "exploit", "features": values}
