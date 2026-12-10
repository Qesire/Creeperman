"""Local authoring packets, independent labels and immutable parser builds.

Nothing in this module fetches pages or calls a model. The Encoder receives
only the training packet. A separate evaluator can supply a private hold-out
manifest at release time. Split/hash checks establish dataset separation, not
proof that an author has never seen the examples.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

from ..core import canonical

CORPUS_SCHEMA = "creeperman-parser-corpus-v1"
QA_SCHEMA = "creeperman-parser-qa-v1"
PACKET_SCHEMA = "creeperman-parser-authoring-v1"
REPAIR_PACKET_SCHEMA = "creeperman-parser-repair-authoring-v1"
TASK_PACKET_SCHEMA = "creeperman-parser-agent-task-v1"
TRAINING_SCHEMA = "creeperman-parser-training-check-v1"
MAX_INPUT_BYTES = 8 * 1024 * 1024
MAX_LABEL_BYTES = 4 * 1024 * 1024
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_STATUSES = {"ok", "empty", "not_applicable", "failed_contract"}
_ROLES = {
    "probe": "Identify embedded JSON before proposing item-local DOM selectors; preserve date subject and role.",
    "encoder": "Write one domain/page-type rule; all fields must cite the same item. Do not call a model at runtime.",
    "quality": "Evaluate against separately supplied exact labels, including abstention and empty-page cases.",
    "steward": "Compile and activate only a revision with a complete passing receipt; retain rollback identity."}
_INDEPENDENCE = "This packet omits holdout material; filesystem/process isolation belongs to the evaluator."
_CREDENTIAL_KEYS = {"password", "passwd", "pwd", "token", "accesstoken", "refreshtoken", "idtoken",
                    "secret", "clientsecret", "cookie", "cookies", "authorization", "session", "sessionid",
                    "csrf", "csrftoken", "apikey"}


def _credential_key(value):
    key = re.sub(r"[^a-z0-9]", "", str(value).lower())
    return key in _CREDENTIAL_KEYS or key.endswith(("password", "token", "secret"))


def _redact(value, redactions, path):
    if isinstance(value, list):
        return [_redact(item, redactions, path + "/" + str(index)) for index, item in enumerate(value)]
    if not isinstance(value, dict):
        return value
    result = {}
    for key, item in value.items():
        locator = path + "/" + str(key).replace("~", "~0").replace("/", "~1")
        if _credential_key(key):
            result[key] = "[REDACTED]"
            redactions.append(locator)
        else:
            result[key] = _redact(item, redactions, locator)
    return result


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _read_bytes(path, limit):
    with Path(path).open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("file exceeds the explicit evaluation/authoring byte limit")
    return raw


def _read_json(path, limit=MAX_LABEL_BYTES):
    try:
        return json.loads(_read_bytes(path, limit))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid JSON file: " + str(path)) from exc


def _relative_file(root, value):
    if not isinstance(value, str) or not value or Path(value).is_absolute():
        raise ValueError("corpus input and expected paths must be relative")
    target = (root / value).resolve()
    if not target.is_relative_to(root.resolve()):
        raise ValueError("corpus file escapes its manifest directory")
    return target


def _manifest(path, *, holdout_only=False):
    path = Path(path)
    data = _read_json(path)
    if not isinstance(data, dict) or data.get("schema") != CORPUS_SCHEMA:
        raise ValueError("expected " + CORPUS_SCHEMA)
    if data.get("corpus_kind") not in ("synthetic_fixture", "recorded"):
        raise ValueError("corpus_kind must distinguish constructed and recorded pages")
    if not isinstance(data.get("labeler"), str) or not data["labeler"].strip():
        raise ValueError("corpus requires the label author's identity")
    if not isinstance(data.get("cases"), list) or not data["cases"]:
        raise ValueError("corpus requires nonempty cases")
    cases = []
    for item in data["cases"]:
        required = {"id", "group", "split", "input", "source_url", "expected"}
        if not isinstance(item, dict) or not required <= item.keys() or set(item) - required - {"context"}:
            raise ValueError("case requires id, group, split, input, source_url and expected")
        if not isinstance(item["id"], str) or not _ID.fullmatch(item["id"]):
            raise ValueError("case id must be a short filename-safe identifier")
        if not isinstance(item["group"], str) or not item["group"].strip():
            raise ValueError("case requires its page/template variant group")
        if item["split"] not in ("train", "holdout") or holdout_only and item["split"] != "holdout":
            raise ValueError("private holdout manifests may contain only holdout cases")
        if not isinstance(item["source_url"], str) or not item["source_url"].startswith(("https://", "http://")):
            raise ValueError("case source_url must be an HTTP(S) source identity")
        # Resolve both paths without reading either; prepare never reads a
        # hold-out input or label, even when its manifest is colocated.
        cases.append({**item, "_input": _relative_file(path.parent, item["input"]),
                      "_expected": _relative_file(path.parent, item["expected"])})
    return data, cases


def _labels(path):
    value = _read_json(path)
    if (not isinstance(value, dict) or set(value) != {"status", "records"}
            or value["status"] not in _STATUSES or not isinstance(value["records"], list)
            or any(not isinstance(row, dict) for row in value["records"])):
        raise ValueError("expected labels must be an exact {status, records} oracle result")
    if (value["status"] != "ok" and value["records"]
            or value["status"] == "ok" and not value["records"]):
        raise ValueError("expected status and record count disagree")
    return value


def _training_manifest(corpus):
    """Select training files without opening any declared holdout asset."""
    metadata, cases = _manifest(corpus)
    training = [case for case in cases if case["split"] == "train"]
    if not training:
        raise ValueError("training material requires at least one training case")
    training_paths = {case[field] for case in training for field in ("_input", "_expected")}
    holdout_paths = {case[field] for case in cases if case["split"] == "holdout"
                     for field in ("_input", "_expected")}
    if training_paths & holdout_paths:
        raise ValueError("training and holdout file paths overlap")
    if len({case["id"] for case in training}) != len(training):
        raise ValueError("training case identifiers must be unique")
    return metadata, training


def _atomic_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix="." + path.name + "-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(canonical(data))
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def _authoring_snapshot(raw):
    """Extract embedded data first; keep date-bearing body/footer markup."""
    from lxml import etree, html
    from .runtime import _tree
    try:
        tree = _tree(raw)
    except (ValueError, etree.ParserError) as exc:
        raise ValueError("training snapshot is not a complete parseable HTML document") from exc
    structured, redactions = [], []
    for script in tree.xpath("//script"):
        kind = str(script.get("type") or "").strip().lower()
        script_id = script.get("id")
        if kind == "application/ld+json" or script_id == "__NEXT_DATA__" or kind == "application/json":
            body = script.text or ""
            item = {"locator": tree.getroottree().getpath(script), "type": kind, "id": script_id}
            try:
                item["value"] = _redact(json.loads(body), redactions, item["locator"])
            except (ValueError, RecursionError):
                # Unparseable JSON cannot be reliably scrubbed by key.
                item.update(parse_error="invalid_json", raw_omitted=True)
            structured.append(item)
    for node in tree.xpath("//input|//textarea"):
        locator = tree.getroottree().getpath(node)
        if "value" in node.attrib:
            node.attrib.pop("value")
            redactions.append(locator + "/@value")
        if node.tag == "textarea" and (node.text or len(node)):
            for child in list(node):
                node.remove(child)
            node.text = "[REDACTED]"
            redactions.append(locator + "/text()")
    for node in tree.iter():
        for key in list(node.attrib):
            if _credential_key(key):
                node.set(key, "[REDACTED]")
                redactions.append(tree.getroottree().getpath(node) + "/@" + key)
    for node in list(tree.xpath("//script|//style|//svg|//comment()")):
        parent = node.getparent()
        if parent is not None:
            if node.tail:
                previous = node.getprevious()
                if previous is not None:
                    previous.tail = (previous.tail or "") + node.tail
                else:
                    parent.text = (parent.text or "") + node.tail
            parent.remove(node)
    return {"embedded_data": structured,
            "dom": html.tostring(tree, encoding="unicode", method="html"),
            "redactions": redactions,
            "preprocessing": "embedded JSON preserved before script/style/svg removal; footer retained"}


def prepare(corpus, out, *, max_samples=5, max_snapshot_bytes=MAX_INPUT_BYTES,
            max_package_bytes=2 * 1024 * 1024, spec=None):
    """Write one bounded training packet; the original files stay in place."""
    if isinstance(spec, dict) and spec.get("schema") == "creeperman-text-rule-v1":
        from .text_qa import prepare_authoring
        return prepare_authoring(spec, corpus, out, max_samples=max_samples, max_snapshot_bytes=max_snapshot_bytes,
                                 max_package_bytes=max_package_bytes)
    if any(type(value) is not int or value < 1 for value in (max_samples, max_snapshot_bytes, max_package_bytes)):
        raise ValueError("authoring sample and byte limits must be positive integers")
    meta, training = _training_manifest(corpus)
    # Round-robin page variants before taking a second snapshot of one group.
    groups = {}
    for case in training:
        groups.setdefault(case["group"], []).append(case)
    selected = []
    while groups and len(selected) < max_samples:
        for name in list(groups):
            selected.append(groups[name].pop(0))
            if not groups[name]:
                del groups[name]
            if len(selected) == max_samples:
                break
    snapshots = []
    for case in selected:
        raw = _read_bytes(case["_input"], max_snapshot_bytes)
        minimized = _authoring_snapshot(raw)
        expected = _redact(_labels(case["_expected"]), minimized["redactions"], "expected")
        snapshots.append({"id": case["id"], "group": case["group"], "source_url": case["source_url"],
            "input_sha256": hashlib.sha256(raw).hexdigest(), "expected": expected, **minimized})
    packet = {"schema": PACKET_SCHEMA, "corpus_kind": meta["corpus_kind"], "labeler": meta["labeler"],
        "holdout_included": False, "available_training_cases": len(training), "snapshots": snapshots,
        "roles": _ROLES, "independence": _INDEPENDENCE}
    if len(canonical(packet)) > max_package_bytes:
        raise ValueError("authoring packet exceeds max_package_bytes; select smaller snapshots explicitly")
    destination = Path(out)
    _atomic_json(destination, packet)
    return {"packet": str(destination), "samples": len(snapshots), "bytes": destination.stat().st_size,
            "holdout_included": False}


def prepare_repair(frontier, rule_id, out, *, max_samples=5, max_snapshot_bytes=MAX_INPUT_BYTES,
                   max_package_bytes=2 * 1024 * 1024):
    """Export old/new evidence from existing bodies, without creating labels.

    Only a compact DOM and embedded JSON are copied. Retired originals remain
    unavailable, and repeated body identities consume just one sample slot.
    """
    if (type(max_samples) is not int or not 1 <= max_samples <= 5
            or any(type(value) is not int or value < 1 for value in (max_snapshot_bytes, max_package_bytes))):
        raise ValueError("repair packets require one to five samples and positive byte limits")
    db = frontier.db
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='parser_factory_active'").fetchone():
        raise ValueError("unknown active parser rule")
    rule = db.execute("""SELECT r.spec,r.revision FROM parser_factory_active a
        JOIN parser_factory_rules r ON a.rule_id=r.rule_id AND a.revision=r.revision
        WHERE a.rule_id=?""", (rule_id,)).fetchone()
    if rule is None:
        raise ValueError("unknown active parser rule")
    failed = []
    errors = []
    for row in db.execute("""SELECT error,samples FROM parser_factory_repairs
        WHERE rule_id=? AND revision=? AND state='open' ORDER BY last_seen DESC,error LIMIT ?""",
        (rule_id, rule["revision"], max_samples)):
        errors.append(row["error"])
        failed.extend({"document": sample["document"], "role": "failure", "rule_revision": rule["revision"]}
                      for sample in json.loads(row["samples"]))
    if not failed:
        raise ValueError("active rule has no open repair samples")
    previous = [{"document": row["document"], "role": "previous_success", "rule_revision": row["revision"]}
                for row in db.execute("""SELECT document,revision FROM parser_factory_document_runs
                    WHERE rule_id=? AND status='ok' ORDER BY recorded DESC,document LIMIT ?""", (rule_id, max_samples))]
    # Give both an old success and a new failure a slot when each exists.
    ordered = []
    for index in range(max(len(failed), len(previous))):
        if index < len(failed):
            ordered.append(failed[index])
        if index < len(previous):
            ordered.append(previous[index])
    packet = {"schema": REPAIR_PACKET_SCHEMA, "rule": json.loads(rule["spec"]),
        "revision": rule["revision"], "repair_errors": errors, "holdout_included": False,
        "evaluation_ready": False, "snapshots": [], "roles": _ROLES, "independence": _INDEPENDENCE,
        "next_step": "Review and label authoring examples independently; supply untouched release holdout cases to evaluate."}
    _append_document_samples(frontier, packet, ordered, max_samples=max_samples,
                             max_snapshot_bytes=max_snapshot_bytes, max_package_bytes=max_package_bytes)
    _atomic_json(out, packet)
    return _packet_summary(packet, out)


def _append_document_samples(frontier, packet, references, *, max_samples, max_snapshot_bytes, max_package_bytes):
    """Copy only minimized, bound material; shared by repair and Agent tasks."""
    db = frontier.db
    seen_documents, seen_inputs = set(), set()
    for item in references:
        if len(packet["snapshots"]) == max_samples:
            break
        if item["document"] in seen_documents:
            continue
        seen_documents.add(item["document"])
        row = db.execute("""SELECT d.source_url,d.sha,length(b.bytes) AS byte_count
            FROM documents d LEFT JOIN bodies b USING(sha) WHERE d.id=?""", (item["document"],)).fetchone()
        if row is not None and row["sha"] in seen_inputs:
            continue
        if row is not None:
            seen_inputs.add(row["sha"])
        summary = {key: item[key] for key in ("document", "role", "rule_revision") if key in item}
        if item.get("source_url"):
            summary["source_url"] = item["source_url"]
        if item.get("sha"):
            summary["input_sha256"] = item["sha"]
        if row is not None and (item.get("sha", row["sha"]) != row["sha"]
                               or item.get("source_url", row["source_url"]) != row["source_url"]):
            summary.update(availability="unavailable", reason="document_binding_changed")
        elif row is None or row["byte_count"] is None:
            summary.update(availability="unavailable", reason="retained_body_unavailable")
            if row is not None:
                summary.update(source_url=row["source_url"], input_sha256=row["sha"])
        else:
            summary.update(source_url=row["source_url"], input_sha256=row["sha"], input_bytes=row["byte_count"])
            if row["byte_count"] > max_snapshot_bytes:
                summary.update(availability="excluded", reason="snapshot_byte_limit")
            else:
                raw = db.execute("SELECT bytes FROM bodies WHERE sha=?", (row["sha"],)).fetchone()
                if raw is None:
                    summary.update(availability="unavailable", reason="retained_body_unavailable")
                else:
                    try:
                        summary.update(availability="retained", **_authoring_snapshot(raw[0]))
                    except ValueError:
                        summary.update(availability="unavailable", reason="snapshot_html_unparseable")
        packet["snapshots"].append(summary)
        if len(canonical(packet)) > max_package_bytes and "dom" in summary:
            summary.pop("dom")
            summary.pop("embedded_data")
            summary.pop("preprocessing")
            summary.pop("redactions")
            summary.update(availability="excluded", reason="package_byte_limit")
    if len(canonical(packet)) > max_package_bytes:
        raise ValueError("authoring packet metadata exceeds max_package_bytes")


def _packet_summary(packet, out):
    return {"packet": str(out), "samples": len(packet["snapshots"]),
        "retained": sum(item["availability"] == "retained" for item in packet["snapshots"]),
        "unavailable": sum(item["availability"] == "unavailable" for item in packet["snapshots"]),
        "excluded": sum(item["availability"] == "excluded" for item in packet["snapshots"]),
        "bytes": Path(out).stat().st_size, "evaluation_ready": False, "network_requests": 0}


def prepare_task(frontier, task, out, *, max_samples=5, max_snapshot_bytes=MAX_INPUT_BYTES,
                 max_package_bytes=2 * 1024 * 1024):
    """Give an external Agent a scoped assignment, never a model runner."""
    from .runtime import ENGINE_VERSION, SCHEMA, applies
    kinds = {"triage_rule_input", "revalidate_rule", "assess_rule_gap"}
    if (not isinstance(task, dict) or not isinstance(task.get("id"), str) or not task["id"]
            or task.get("kind") not in kinds or not isinstance(task.get("scope"), dict)
            or not isinstance(task.get("goal"), dict) or not task["goal"].get("purpose")
            or not isinstance(task.get("documents"), list)):
        raise ValueError("Agent task requires its identity, kind, scope, goal and document references")
    if (type(max_samples) is not int or not 1 <= max_samples <= 5
            or any(type(value) is not int or value < 1 for value in (max_snapshot_bytes, max_package_bytes))):
        raise ValueError("Agent packets require one to five samples and positive byte limits")
    scope = task["scope"]
    if any(not isinstance(scope.get(key), str) or not scope[key] for key in ("host", "page_type", "path_prefix")):
        raise ValueError("Agent task requires one exact host, page type and path scope")
    for item in task["documents"]:
        if (not isinstance(item, dict) or not isinstance(item.get("document"), str)
                or (not re.fullmatch(r"[0-9a-f]{64}", str(item.get("sha") or ""))
                    and not (item.get("sha") is None and item.get("availability") == "unavailable"))
                or not applies(scope, item.get("source_url"))):
            raise ValueError("Agent task document is unbound or outside the requested scope")
    incumbent = task.get("incumbent")
    if incumbent is not None and (not isinstance(incumbent, dict)
            or not isinstance(incumbent.get("spec"), dict) or not incumbent.get("revision")):
        raise ValueError("Agent task incumbent requires its exact specification and revision")
    redactions = []
    packet = {"schema": TASK_PACKET_SCHEMA, "task_id": task["id"], "task_kind": task["kind"],
        "task_state": task.get("state"),
        "goal": _redact(task["goal"], redactions, "goal"), "scope": dict(scope),
        "incumbent": _redact(incumbent, redactions, "incumbent"), "engine_version": ENGINE_VERSION,
        "trigger": _redact(task.get("trigger", {}), redactions, "trigger"),
        "existing_extraction": {"role": "previous_extraction_not_truth_labels",
            "summary": _redact(task.get("existing_extraction", {}), redactions, "existing_extraction")},
        "source_documents": [{key: row[key] for key in ("document", "sha", "source_url", "role") if key in row}
                             for row in task["documents"]],
        "holdout_included": False, "evaluation_ready": False, "snapshots": [], "redactions": redactions,
        "roles": _ROLES, "independence": _INDEPENDENCE,
        "training_policy": "Every document shown to the author is training material; none may later serve as release holdout.",
        "execution_owner": "Existing RSI ResearchController; this packet starts no worker and owns no lease."}
    _append_document_samples(frontier, packet, task["documents"], max_samples=max_samples,
                             max_snapshot_bytes=max_snapshot_bytes, max_package_bytes=max_package_bytes)
    available = [row for row in packet["snapshots"] if row["availability"] == "retained"]
    packet["material_status"] = {"authoring": "ready" if available else "needs_samples", "evaluation": "needs_labels",
        "retained_samples": len(available), "expected_labels_created": 0,
        "source_document_count": len(task["documents"]),
        "missing": [row["document"] for row in packet["snapshots"] if row["availability"] != "retained"]}
    packet["input_digest"] = _digest({key: packet[key] for key in
        ("task_id", "task_kind", "goal", "scope", "incumbent", "engine_version", "trigger",
         "source_documents", "existing_extraction", "snapshots")})
    directory = Path(out).resolve().parent
    candidate, analysis = str(directory / "candidate_rule.json"), str(directory / "analysis.json")
    state = next((row[2] for row in frontier.db.execute("PRAGMA database_list") if row[1] == "main"), "")
    base = ["python", "-m", "creeperman.parser_factory"]
    packet["deliverables"] = {
        "candidate_rule": {"path": candidate, "schema": SCHEMA, "must_preserve_scope": True,
            "version_rule": "Changed rule or engine binding requires a new version; do not broaden the task scope."},
        "analysis": {"path": analysis, "required_fields": ["task_id", "input_digest", "candidate_revision",
            "field_subjects", "changes", "covered_states", "remaining_gaps"],
            "field_subjects": "Explain the subject, date role and evidence locator of every extracted field."},
        "training_regressions": {"schema": CORPUS_SCHEMA,
            "required_cases": [{"document": row["document"], "input_sha256": row["sha"], "source_url": row["source_url"]}
                               for row in task["documents"]],
            "requirement": "Verify every available task input at its own source URL. Minimized DOM samples share duplicate bytes, but relative links can differ by URL. Use original local inputs and independently reviewed labels; old output is not an oracle."}}
    packet["commands"] = [
        {"owner": "encoder", "purpose": "Check training cases without reading release holdout",
         "argv": base + ["training-check", "--rule", candidate, "--corpus", "<TRAIN_CORPUS>"]},
        {"owner": "independent_quality", "purpose": "Evaluate all release cases against independent labels",
         "argv": base + ["evaluate", "--rule", candidate, "--corpus", "<TRAIN_CORPUS>",
                         "--holdout", "<PRIVATE_HOLDOUT_CORPUS>", "--out", str(directory / "qa.json")]},
        {"owner": "independent_quality", "purpose": "Compile the passing candidate and its receipt",
         "argv": base + ["compile", "--rule", candidate, "--corpus", "<TRAIN_CORPUS>",
                         "--holdout", "<PRIVATE_HOLDOUT_CORPUS>", "--out", str(directory / "builds")]},
        {"owner": "steward", "purpose": "Bind acceptance to this task and reconnect retained pages to discovery",
         "argv": base + ["adopt-task", "--state", state or "<SOURCE_STATE>", "--task-id", task["id"],
                         "--rule", candidate, "--receipt", str(directory / "qa.json")]},
        {"owner": "steward", "purpose": "Continue existing targeted replay if the adoption report says more",
         "argv": base + ["replay", "--state", state or "<SOURCE_STATE>", "--limit", "128"]}]
    packet["required_bindings"] = {
        "TRAIN_CORPUS": "Training manifest referencing already available local inputs and reviewed expected JSON; no originals are exported by this command.",
        "PRIVATE_HOLDOUT_CORPUS": "Supplied only to the independent evaluator, outside the authoring context."}
    if len(canonical(packet)) > max_package_bytes:
        raise ValueError("Agent task package exceeds max_package_bytes")
    _atomic_json(out, packet)
    return {**_packet_summary(packet, out), "task_id": task["id"], "input_digest": packet["input_digest"],
            "material_status": packet["material_status"]}


def evaluate(spec, corpus, *, holdout=None):
    """Run all explicit oracles; report no private page text or expected rows."""
    from .runtime import ENGINE_VERSION, oracle_result, rule_revision, run_rule, validate_spec
    spec = validate_spec(spec)
    if spec["schema"] == "creeperman-text-rule-v1":
        from .text_qa import evaluate_release
        return evaluate_release(spec, corpus, holdout)
    metadata, cases = _manifest(corpus)
    labelers = {metadata["labeler"]}
    if holdout is not None:
        private, extra = _manifest(holdout, holdout_only=True)
        if private["corpus_kind"] != metadata["corpus_kind"]:
            raise ValueError("recorded and synthetic cases require separate receipts")
        cases += extra
        labelers.add(private["labeler"])
    if len({case["id"] for case in cases}) != len(cases):
        raise ValueError("case identifiers must be unique across both splits")
    counts = {split: sum(case["split"] == split for case in cases) for split in ("train", "holdout")}
    groups = {split: sorted({case["group"] for case in cases if case["split"] == split}) for split in counts}
    if not all(counts.values()):
        raise ValueError("release evaluation requires training and holdout cases")
    if set(groups["train"]) & set(groups["holdout"]):
        raise ValueError("training and holdout groups overlap")
    seen = {"train": set(), "holdout": set()}
    comparisons, bindings = [], []
    positive_counts = {"train": 0, "holdout": 0}
    for case in cases:
        raw = _read_bytes(case["_input"], MAX_INPUT_BYTES)
        input_sha = hashlib.sha256(raw).hexdigest()
        seen[case["split"]].add(input_sha)
        expected = _labels(case["_expected"])
        positive_counts[case["split"]] += int(expected["status"] == "ok")
        actual = oracle_result(run_rule(spec, raw, case["source_url"]))
        # Python considers False == 0 and 1 == 1.0; the wire contract does not.
        matches = canonical(actual) == canonical(expected)
        comparisons.append({"case_id": case["id"], "split": case["split"], "passed": matches,
            "reason": "exact_match" if matches else "output_mismatch",
            "actual_digest": _digest(actual), "expected_digest": _digest(expected)})
        bindings.append({"id": case["id"], "group": case["group"], "split": case["split"],
            "source_url": case["source_url"], "input_sha256": input_sha, "expected_digest": _digest(expected)})
    duplicate_inputs = len(seen["train"] & seen["holdout"])
    if duplicate_inputs:
        raise ValueError("identical snapshot bytes occur in training and holdout")
    if not all(positive_counts.values()):
        raise ValueError("release evaluation requires a positive extraction in each split")
    return {"schema": QA_SCHEMA, "rule_id": spec["id"], "revision": rule_revision(spec),
        "engine_version": ENGINE_VERSION,
        "passed": all(item["passed"] for item in comparisons), "counts": counts,
        "positive_counts": positive_counts, "case_groups": groups, "duplicate_inputs": duplicate_inputs,
        "corpus_kind": metadata["corpus_kind"], "labeler": sorted(labelers),
        "corpus_digest": _digest({"corpus_kind": metadata["corpus_kind"], "labeler": sorted(labelers),
                                  "cases": sorted(bindings, key=lambda row: row["id"])}),
        "case_inputs": [{"case_id": row["id"], "split": row["split"], "input_sha256": row["input_sha256"],
                         "source_url": row["source_url"]} for row in bindings],
        "independence": "split_and_group_checked", "comparisons": comparisons}


def training_check(spec, corpus):
    """Score only available training cases; this report cannot adopt a rule."""
    from .runtime import ENGINE_VERSION, oracle_result, rule_revision, run_rule, validate_spec
    spec = validate_spec(spec)
    if spec["schema"] == "creeperman-text-rule-v1":
        from .text_qa import training_check as check_text
        return check_text(spec, corpus)
    metadata, training = _training_manifest(corpus)
    report = {"schema": TRAINING_SCHEMA, "status": "evaluated", "rule_id": spec["id"],
        "revision": rule_revision(spec), "engine_version": ENGINE_VERSION, "passed": False,
        "counts": {"train": len(training), "holdout": 0}, "positive_counts": {"train": 0, "holdout": 0},
        "exact_cases": 0, "total_cases": len(training), "passed_cases": 0, "failed_cases": 0,
        "comparisons": [], "case_inputs": [], "corpus_kind": metadata["corpus_kind"],
        "labeler": [metadata["labeler"]], "training_digest": None, "dataset_digest": None,
        "holdout_read": False, "missing_cases": []}
    for case in training:
        for key, asset in (("_input", "input"), ("_expected", "expected")):
            if not case[key].is_file():
                report["missing_cases"].append({"case_id": case["id"], "asset": asset})
    if report["missing_cases"]:
        report["status"] = ("needs_samples" if any(row["asset"] == "input" for row in report["missing_cases"])
                            else "needs_labels")
        return report
    bindings = []
    for case in training:
        raw = _read_bytes(case["_input"], MAX_INPUT_BYTES)
        expected = _labels(case["_expected"])
        actual = oracle_result(run_rule(spec, raw, case["source_url"]))
        matched = canonical(actual) == canonical(expected)
        report["comparisons"].append({"case_id": case["id"], "split": "train", "passed": matched,
            "reason": "exact_match" if matched else "output_mismatch",
            "actual_digest": _digest(actual), "expected_digest": _digest(expected)})
        case_input = {"case_id": case["id"], "split": "train", "input_sha256": hashlib.sha256(raw).hexdigest(),
                      "source_url": case["source_url"]}
        report["case_inputs"].append(case_input)
        bindings.append({**case_input, "group": case["group"], "expected_digest": _digest(expected)})
        report["passed_cases"] += int(matched)
        report["failed_cases"] += int(not matched)
        report["positive_counts"]["train"] += int(expected["status"] == "ok")
    report["exact_cases"] = report["passed_cases"]
    report["passed"] = report["failed_cases"] == 0
    report["training_digest"] = report["dataset_digest"] = _digest({"corpus_kind": metadata["corpus_kind"],
        "labeler": report["labeler"], "cases": sorted(bindings, key=lambda row: row["case_id"])})
    return report


def compile_rule(spec, corpus, out, *, holdout=None):
    """Build a data-only rule plus pure-Python entry point after exact QA."""
    from .runtime import validate_spec
    spec = validate_spec(spec)
    if spec["schema"] == "creeperman-text-rule-v1":
        from .text_qa import compile_rule as compile_text
        return compile_text(spec, corpus, out, holdout=holdout)
    receipt = evaluate(spec, corpus, holdout=holdout)
    if not receipt["passed"]:
        return {"compiled": False, "receipt": receipt}
    # Evaluation evidence can gain fields without changing parser behavior or
    # corpus identity. Bind the full receipt so old immutable builds coexist.
    build = receipt["revision"][:16] + "-" + receipt["corpus_digest"][:16] + "-" + _digest(receipt)[:16]
    directory = Path(out) / spec["host"] / spec["page_type"] / build
    source = ("\"\"\"Generated deterministic parser; edit its rule and rerun release evaluation.\"\"\"\n"
              "import json\nfrom creeperman.parser_factory.runtime import rule_revision, run_rule\n\n"
              "RULE = json.loads(" + repr(canonical(spec).decode()) + ")\n"
              "REVISION = " + repr(receipt["revision"]) + "\n\n"
              "def parse(raw, source_url):\n"
              "    if rule_revision(RULE) != REVISION:\n"
              "        raise ValueError('Compiled parser revision changed; reevaluate and recompile before use')\n"
              "    return run_rule(RULE, raw, source_url)\n")
    files = {"rule.json": canonical(spec), "parser.py": source.encode(), "qa.json": canonical(receipt)}
    directory.parent.mkdir(parents=True, exist_ok=True)
    if directory.exists():
        if not directory.is_dir() or any(not (directory / name).is_file() or (directory / name).read_bytes() != raw
                                        for name, raw in files.items()):
            raise ValueError("immutable parser build already exists with different content")
    else:
        staging = Path(tempfile.mkdtemp(prefix=".compile-", dir=directory.parent))
        try:
            for name, raw in files.items():
                (staging / name).write_bytes(raw)
            os.replace(staging, directory)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
    return {"compiled": True, "directory": str(directory),
            "rule": str(directory / "rule.json"), "parser": str(directory / "parser.py"),
            "receipt_path": str(directory / "qa.json"), "receipt": receipt}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare_cli = commands.add_parser("prepare", help="prepare bounded training-only Agent input")
    prepare_cli.add_argument("--corpus", type=Path, required=True)
    prepare_cli.add_argument("--rule", type=Path, help="use the rule's typed authoring adapter, including decoded text")
    prepare_cli.add_argument("--out", type=Path, required=True)
    prepare_cli.add_argument("--max-samples", type=int, default=5)
    prepare_cli.add_argument("--max-snapshot-bytes", type=int, default=MAX_INPUT_BYTES)
    prepare_cli.add_argument("--max-package-bytes", type=int, default=2 * 1024 * 1024)
    for name in ("evaluate", "compile", "training-check"):
        command = commands.add_parser(name)
        command.add_argument("--rule", type=Path, required=True)
        command.add_argument("--corpus", type=Path, required=True)
        if name != "training-check":
            command.add_argument("--holdout", type=Path)
        command.add_argument("--out", type=Path, required=name == "compile")
    command = commands.add_parser("parse", help="run a rule offline on one original HTML snapshot")
    command.add_argument("--rule", type=Path, required=True)
    command.add_argument("--input", type=Path, required=True)
    command.add_argument("--source-url", required=True)
    command.add_argument("--member-path")
    command.add_argument("--charset")
    command = commands.add_parser("qa-text", help="check a text rule's RE2 runtime in a bounded subprocess")
    command.add_argument("--rule", type=Path, required=True)
    command.add_argument("--out", type=Path)
    command.add_argument("--member-path")
    command.add_argument("--seed", type=int, default=0)
    command.add_argument("--samples", type=int, default=24)
    command.add_argument("--timeout", type=float, default=10)
    command = commands.add_parser("evaluate-text", help="verify a text rule on separate training and holdout corpora")
    command.add_argument("--rule", type=Path, required=True)
    command.add_argument("--corpus", type=Path, required=True)
    command.add_argument("--holdout", type=Path, required=True)
    command.add_argument("--out", type=Path, required=True)
    command.add_argument("--member-path")
    command.add_argument("--timeout", type=float, default=10)
    command = commands.add_parser("adopt-text", help="adopt verified text rules into an existing unclaimed source task")
    command.add_argument("--queue", type=Path, required=True)
    command.add_argument("--job-id", required=True)
    command.add_argument("--rule", type=Path, required=True)
    command.add_argument("--receipt", type=Path, required=True)
    command = commands.add_parser("bind-text", help="attach a verified text rule to an exact text task")
    command.add_argument("--rule", type=Path, required=True)
    command.add_argument("--task", type=Path, required=True)
    command.add_argument("--receipt", type=Path, required=True)
    command.add_argument("--out", type=Path, required=True)
    for name in ("activate", "rollback", "status", "repairs", "replay", "prepare-repair",
                 "request-task", "tasks", "prepare-task", "adopt-task"):
        command = commands.add_parser(name)
        command.add_argument("--state", type=Path, required=True)
        if name in ("activate", "adopt-task"):
            command.add_argument("--rule", type=Path, required=True)
            command.add_argument("--receipt", type=Path, required=True)
            if name == "adopt-task":
                command.add_argument("--task-id", required=True)
                command.add_argument("--limit", type=int, default=128)
        elif name == "rollback":
            command.add_argument("--rule-id", required=True)
            command.add_argument("--revision", required=True)
        elif name in ("repairs", "replay"):
            command.add_argument("--limit", type=int, default=50 if name == "repairs" else 128)
        elif name in ("prepare-repair", "prepare-task"):
            command.add_argument("--rule-id" if name == "prepare-repair" else "--task-id", required=True)
            command.add_argument("--out", type=Path, required=True)
            command.add_argument("--max-samples", type=int, default=5)
            command.add_argument("--max-snapshot-bytes", type=int, default=MAX_INPUT_BYTES)
            command.add_argument("--max-package-bytes", type=int, default=2 * 1024 * 1024)
        elif name == "request-task":
            command.add_argument("--request", type=Path, required=True)
        elif name == "tasks":
            command.add_argument("--limit", type=int, default=50)
            command.add_argument("--include-closed", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "prepare":
            result = prepare(args.corpus, args.out, max_samples=args.max_samples,
                             max_snapshot_bytes=args.max_snapshot_bytes,
                             max_package_bytes=args.max_package_bytes, spec=_read_json(args.rule) if args.rule else None)
        elif args.command in ("compile", "evaluate", "training-check"):
            spec = _read_json(args.rule)
            if args.command == "compile":
                result = compile_rule(spec, args.corpus, args.out, holdout=args.holdout)
            elif args.command == "evaluate":
                result = evaluate(spec, args.corpus, holdout=args.holdout)
                if args.out:
                    _atomic_json(args.out, result)
            else:
                result = training_check(spec, args.corpus)
                if args.out:
                    _atomic_json(args.out, result)
        elif args.command == "parse":
            from .runtime import run_rule
            spec = _read_json(args.rule)
            if spec.get("schema") == "creeperman-text-rule-v1":
                from .text_qa import run_bytes
                result = run_bytes(spec, _read_bytes(args.input, MAX_INPUT_BYTES), {"source_url": args.source_url,
                    "origin_family": spec["scope"]["origin_family"], "member_path": args.member_path,
                    "charset": args.charset, "record_locator": "document"})
            else:
                result = run_rule(spec, _read_bytes(args.input, MAX_INPUT_BYTES), args.source_url)
        elif args.command == "adopt-text":
            from ..source_queue import SourceQueue
            from .tasks import adopt_text
            if not (args.queue / "queue.sqlite3").is_file():
                raise ValueError("source queue does not exist; refusing to create an adoption target")
            with closing(SourceQueue(args.queue)) as queue:
                result = adopt_text(queue, args.job_id, _read_json(args.rule), _read_json(args.receipt))
        elif args.command == "qa-text":
            from .text_qa import performance_check
            result = performance_check(_read_json(args.rule), seed=args.seed, samples=args.samples,
                                       timeout=args.timeout, member_path=args.member_path)
            if args.out:
                _atomic_json(args.out, result)
        elif args.command == "evaluate-text":
            from .text_qa import evaluate_release
            result = evaluate_release(_read_json(args.rule), args.corpus, args.holdout,
                                      member_path=args.member_path, timeout=args.timeout)
            _atomic_json(args.out, result)
        elif args.command == "bind-text":
            from .text_qa import bind_task
            bound = bind_task(_read_json(args.task), _read_json(args.rule), _read_json(args.receipt))
            if args.task.resolve() == args.out.resolve():
                raise ValueError("bound text task needs a separate output file")
            _atomic_json(args.out, bound)
            result = {"bound": True, "output": str(args.out), "release": bound["text_rule_release"]}
        else:
            from ..source_frontier import Frontier
            from . import store
            if args.command != "activate" and not args.state.is_file():
                raise ValueError("state does not exist; refusing to invent an empty status database")
            with closing(Frontier(args.state)) as frontier, frontier.db:
                if args.command == "activate":
                    result = store.install(frontier, _read_json(args.rule), _read_json(args.receipt))
                elif args.command == "rollback":
                    result = store.rollback(frontier, args.rule_id, args.revision)
                elif args.command == "status":
                    result = store.summary(frontier)
                elif args.command == "repairs":
                    result = store.repairs(frontier, limit=args.limit)
                elif args.command == "prepare-repair":
                    result = prepare_repair(frontier, args.rule_id, args.out, max_samples=args.max_samples,
                                            max_snapshot_bytes=args.max_snapshot_bytes,
                                            max_package_bytes=args.max_package_bytes)
                elif args.command in ("request-task", "tasks", "prepare-task", "adopt-task"):
                    from . import tasks
                    if args.command == "request-task":
                        result = tasks.request(frontier, _read_json(args.request))
                    elif args.command == "tasks":
                        result = tasks.list_tasks(frontier, limit=args.limit, include_closed=args.include_closed)
                    elif args.command == "prepare-task":
                        result = prepare_task(frontier, tasks.get_task(frontier, args.task_id), args.out,
                                              max_samples=args.max_samples, max_snapshot_bytes=args.max_snapshot_bytes,
                                              max_package_bytes=args.max_package_bytes)
                    else:
                        result = tasks.adopt(frontier, args.task_id, _read_json(args.rule), _read_json(args.receipt),
                                             limit=args.limit)
                else:
                    result = store.project_changes(frontier, limit=args.limit)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return int(isinstance(result, dict) and (result.get("passed") is False or result.get("compiled") is False
                   or result.get("status") == "failed_contract"))
    except (ValueError, OSError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
