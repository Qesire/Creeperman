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
        if not isinstance(item, dict) or set(item) != {
                "id", "group", "split", "input", "source_url", "expected"}:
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
            max_package_bytes=2 * 1024 * 1024):
    """Write one bounded training packet; the original files stay in place."""
    if any(type(value) is not int or value < 1 for value in (max_samples, max_snapshot_bytes, max_package_bytes)):
        raise ValueError("authoring sample and byte limits must be positive integers")
    meta, cases = _manifest(corpus)
    training = [case for case in cases if case["split"] == "train"]
    if not training:
        raise ValueError("prepare requires at least one training case")
    training_paths = {case[field] for case in training for field in ("_input", "_expected")}
    holdout_paths = {case[field] for case in cases if case["split"] == "holdout"
                     for field in ("_input", "_expected")}
    if training_paths & holdout_paths:
        # Path identity can be checked before opening any example. Detecting
        # copied content at distinct paths belongs to the private evaluator.
        raise ValueError("training and holdout file paths overlap")
    if len({case["id"] for case in training}) != len(training):
        raise ValueError("training case identifiers must be unique")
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
    seen_documents, seen_inputs = set(), set()
    for item in ordered:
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
        summary = dict(item)
        if row is None or row["byte_count"] is None:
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
        raise ValueError("repair packet metadata exceeds max_package_bytes")
    _atomic_json(out, packet)
    return {"packet": str(out), "samples": len(packet["snapshots"]),
        "retained": sum(item["availability"] == "retained" for item in packet["snapshots"]),
        "unavailable": sum(item["availability"] == "unavailable" for item in packet["snapshots"]),
        "excluded": sum(item["availability"] == "excluded" for item in packet["snapshots"]),
        "bytes": Path(out).stat().st_size, "evaluation_ready": False, "network_requests": 0}


def evaluate(spec, corpus, *, holdout=None):
    """Run all explicit oracles; report no private page text or expected rows."""
    from .runtime import ENGINE_VERSION, oracle_result, rule_revision, run_rule, validate_spec
    spec = validate_spec(spec)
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
        "independence": "split_and_group_checked", "comparisons": comparisons}


def compile_rule(spec, corpus, out, *, holdout=None):
    """Build a data-only rule plus pure-Python entry point after exact QA."""
    from .runtime import validate_spec
    spec = validate_spec(spec)
    receipt = evaluate(spec, corpus, holdout=holdout)
    if not receipt["passed"]:
        return {"compiled": False, "receipt": receipt}
    build = receipt["revision"][:16] + "-" + receipt["corpus_digest"][:16]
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
    prepare_cli.add_argument("--out", type=Path, required=True)
    prepare_cli.add_argument("--max-samples", type=int, default=5)
    prepare_cli.add_argument("--max-snapshot-bytes", type=int, default=MAX_INPUT_BYTES)
    prepare_cli.add_argument("--max-package-bytes", type=int, default=2 * 1024 * 1024)
    for name in ("evaluate", "compile"):
        command = commands.add_parser(name)
        command.add_argument("--rule", type=Path, required=True)
        command.add_argument("--corpus", type=Path, required=True)
        command.add_argument("--holdout", type=Path)
        command.add_argument("--out", type=Path, required=name == "compile")
    command = commands.add_parser("parse", help="run a rule offline on one original HTML snapshot")
    command.add_argument("--rule", type=Path, required=True)
    command.add_argument("--input", type=Path, required=True)
    command.add_argument("--source-url", required=True)
    for name in ("activate", "rollback", "status", "repairs", "replay", "prepare-repair"):
        command = commands.add_parser(name)
        command.add_argument("--state", type=Path, required=True)
        if name == "activate":
            command.add_argument("--rule", type=Path, required=True)
            command.add_argument("--receipt", type=Path, required=True)
        elif name == "rollback":
            command.add_argument("--rule-id", required=True)
            command.add_argument("--revision", required=True)
        elif name in ("repairs", "replay"):
            command.add_argument("--limit", type=int, default=50 if name == "repairs" else 128)
        elif name == "prepare-repair":
            command.add_argument("--rule-id", required=True)
            command.add_argument("--out", type=Path, required=True)
            command.add_argument("--max-samples", type=int, default=5)
            command.add_argument("--max-snapshot-bytes", type=int, default=MAX_INPUT_BYTES)
            command.add_argument("--max-package-bytes", type=int, default=2 * 1024 * 1024)
    args = parser.parse_args(argv)
    try:
        if args.command == "prepare":
            result = prepare(args.corpus, args.out, max_samples=args.max_samples,
                             max_snapshot_bytes=args.max_snapshot_bytes,
                             max_package_bytes=args.max_package_bytes)
        elif args.command in ("compile", "evaluate"):
            spec = _read_json(args.rule)
            if args.command == "compile":
                result = compile_rule(spec, args.corpus, args.out, holdout=args.holdout)
            else:
                result = evaluate(spec, args.corpus, holdout=args.holdout)
                if args.out:
                    _atomic_json(args.out, result)
        elif args.command == "parse":
            from .runtime import run_rule
            result = run_rule(_read_json(args.rule), _read_bytes(args.input, MAX_INPUT_BYTES), args.source_url)
        else:
            from ..source_frontier import Frontier
            from . import store
            if args.command in ("status", "repairs", "rollback", "replay", "prepare-repair") and not args.state.is_file():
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
                else:
                    result = store.project_changes(frontier, limit=args.limit)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return int(isinstance(result, dict) and (result.get("passed") is False or result.get("compiled") is False
                   or result.get("status") == "failed_contract"))
    except (ValueError, OSError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
