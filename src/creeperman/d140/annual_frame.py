"""Prepare private annual CDX inputs from a fixed set of reviewed D140 deliveries, entirely offline."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import tempfile
from contextlib import closing, contextmanager
from collections import Counter, defaultdict
from pathlib import Path

from creeperman import annual
from creeperman.core import YEARS, bit, canonical, host, sha, url_host
from creeperman.d140 import local, native, policies, portal, probe, workplan
from creeperman.d140.common import decode, digest, identifier, require, save
from creeperman.year_masks import baseline_masks


def lines(path):
    with path.open("rb") as stream:
        for raw in stream:
            yield decode(raw)


@contextmanager
def checked_reader(path):
    """Prefer a live read transaction. A restricted Windows reader may be unable to map -shm."""
    with portal.readonly(path) as db:
        try:
            db.execute("SELECT count(*) FROM identity").fetchone()
        except sqlite3.OperationalError as exc:
            if (getattr(exc, "sqlite_errorcode", 0) & 255) not in (sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_READONLY):
                raise
        else:
            yield db
            return

    def stamp():
        for suffix in ("-wal", "-journal"):
            sidecar = path.with_name(path.name + suffix)
            require(not sidecar.exists() or sidecar.stat().st_size == 0, "wait for the existing checkpoint")
        st = path.stat()
        return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns

    with tempfile.TemporaryDirectory() as tmp:
        backup = Path(tmp) / "snapshot.sqlite"
        before = stamp()
        shutil.copyfile(path, backup)
        require(stamp() == before and sha(backup) == sha(path) and stamp() == before,
                "inbox changed while copying")
        with closing(sqlite3.connect(backup.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "invalid inbox checkpoint")
            db.row_factory = sqlite3.Row
            yield db


def received(root, selection):
    """A short read transaction pins the review versions, not a moving list of 'recent' packets."""
    return select_receipts(root, lines(selection))


def select_receipts(root, receipts):
    """The offline file and the incremental cursor use the same authenticated joins."""
    selected = {}
    with checked_reader(root / "inbox.sqlite") as db:
        consumer, kind = json.loads(db.execute(
            "SELECT value FROM identity WHERE name='inbox-v1'"
        ).fetchone()[0])
        for row in receipts:
            bid = digest(row["batch_id"])
            require(bid not in selected, "duplicate delivery")
            current = db.execute(
                "SELECT node_id,entry,receipt,result FROM incoming WHERE batch_id=? AND state='PROCESSED' "
                "AND acked IS NOT NULL AND processed IS NOT NULL", (bid,)
            ).fetchone()
            require(current, "missing processed delivery")
            receipt = decode(current["receipt"])
            entry, result = decode(current["entry"]), decode(current["result"])
            require(row == {k: receipt[k] for k in ("batch_id", "node_id", "receipt_id", "sha256")}
                    and identifier(receipt["receipt_id"]) and current["node_id"] == receipt["node_id"]
                    and entry["manifest"]["node_id"] == current["node_id"]
                    and entry["manifest"]["batch_id"] == result["batch_id"] == bid
                    and entry["manifest"]["payload_sha256"] == digest(receipt["sha256"]),
                    "wrong delivery receipt")
            selected[bid] = (entry, result, receipt)
    require(selected and len({v[2]["receipt_id"] for v in selected.values()}) == len(selected),
            "empty or reused receipt set")
    return consumer, kind, selected


def scan(root, consumer, kind, selected, authority, versions):
    """The offline caller receives fully checked items, as before."""
    yield from _scan(root, consumer, kind, selected, authority, versions, inline=False)


def _project(root, consumer, kind, selected, authority, emit):
    """Only the checked in-memory projection can combine validation passes."""
    versions = {}
    items = _scan(root, consumer, kind, selected, authority, versions, inline=True)
    actual = workplan.project_candidates(items, root / "authority/model.json", kind, emit)
    require(actual == authority["model_sha256"], "capture model differs")
    return versions


def _scan(root, consumer, kind, selected, authority, versions, *, inline):
    known = None
    for bid, (entry, result, receipt) in sorted(selected.items()):
        require(result["authority"] == authority["id"], "wrong delivery authority")
        version = digest(result["review_version"])
        delivery = decode((root / "receipts" / "received" / (bid + ".json")).read_bytes())
        require(delivery["consumer_id"] == consumer and delivery["entry"] == entry
                and delivery["receipt"] == receipt, "changed received evidence")
        if "transport" in result:
            from .transport_receipt import validate
            validate(entry, receipt, result)
            versions[bid] = version
            continue
        path = root / "reviews" / bid / version / "prepared.json"
        if inline and result["gaps"] and native.is_native(entry["task"]):
            # The next operation is workplan._scan. Its EvidenceRoutes.load
            # validates the full review and its parser pass binds every
            # ordinal and the complete digest. Legacy and gapless packets
            # still need the standalone checks here.
            item = local._retained(path, known=known)
            require(item["task"]["evidence_schema"] == native.SCHEMA, "different native evidence schema")
        else:
            item = local._item(path, known=known)
        review = item["review"]
        if known is None or known[2] is not review["review_policy"]:
            known = policies.snapshot(review["review_policy"])
        require(item["job"] == bid and item["worker"] == consumer and item["version"] == version
                and item["producer"] == receipt["node_id"]
                and item["task"]["d140"] == {k: entry[k] for k in ("task", "manifest")}
                and review["data_kind"] == kind and review["authority"] == authority
                and review["policy_sha256"] == result["policy_sha256"]
                and review["result"]["sha256"] == result["review_sha256"]
                and review["stats"]["unresolved_evidence_gap_records"] == result["gaps"],
                "different review or parser binding")
        versions[bid] = version
        if result["gaps"]:
            yield item


def reviewed_masks(path, head, wanted):
    masks = defaultdict(int)
    fingerprint = hashlib.sha256()
    count = 0
    with path.open("rb") as stream:
        for raw in stream:
            fingerprint.update(raw)
            item = decode(raw)
            name, year = item["hostname"], item["year"]
            require(type(year) is int and year in YEARS and host(name, candidate=False) == name, "invalid ledger key")
            if name in wanted:
                require(not masks[name] & bit(year), "duplicate reviewed key")
                masks[name] |= bit(year)
            count += 1
    require(fingerprint.hexdigest() == head["sha256"] and count == head["host_years"], "changed reviewed ledger")
    return masks


def exact_reference(origin):
    """A literal HTTP(S) URL can nominate a query. It is not historical website evidence."""
    name, year = origin["hostname"], origin["year"]
    require(type(year) is int and year in YEARS and host(name, candidate=False) == name
            and origin["record_type"] == "capture_origin"
            and origin["evidence_status"] == "query_hypothesis"
            and type(origin["parser_record_line"]) is int and origin["parser_record_line"] > 0,
            "wrong capture origin")
    observed = origin.get("observed_url")
    if not observed or origin.get("query_assumption") is not None:
        return False
    try:
        require(url_host(observed) == name == url_host(origin["query_url"]), "mismatched host")
        require(host(name) == name, "ambiguous hostname")
        return not any(c.isspace() for c in observed)
    except (TypeError, ValueError, AttributeError):
        return False


def per_line(predicate):
    """Reuse a URL decision only for adjacent core years of the same parser row.

    Both eligible and exact_reference test year membership, not the specific
    year. Guard the integer, range, record type and ordinal on every call.
    Keep only the preceding row and never reuse proof or membership data.
    """
    previous, answer = None, None

    def check(row):
        nonlocal previous, answer
        if (not isinstance(row, dict) or type(row.get("year")) is not int or row["year"] not in YEARS
                or row.get("record_type") != "capture_origin" or row.get("evidence_status") != "query_hypothesis"
                or type(row.get("parser_record_line")) is not int or row["parser_record_line"] <= 0
                or type(row.get("hostname")) is not str or type(row.get("query_url")) is not str
                or type(row.get("job")) is not str
                or (row.get("observed_url") is not None and type(row["observed_url"]) is not str)
                or (row.get("query_assumption") is not None and type(row["query_assumption"]) is not str)):
            return predicate(row)
        key = (row.get("job"), row["parser_record_line"], row["hostname"], row["query_url"],
               row.get("observed_url"), row.get("query_assumption"))
        if key != previous:
            answer = predicate(row)
            previous = key
        return answer

    return check


def reconcile(origins, versions, baseline, accepted):
    """Keep a stable locator and every supporting parser occurrence, even if frames overlap."""
    grouped = defaultdict(list)
    literal = per_line(exact_reference)
    for item in origins:
        job = digest(item["job"])
        locator = dict(batch=job, review=digest(versions[job]), line=item["parser_record_line"],
                       origin_sha256=hashlib.sha256(canonical(item)).hexdigest(),
                       literal_web=literal(item))
        grouped[item["hostname"], item["year"]].append(locator)
    rows, residual, references = [], [], []
    counts = Counter()
    for (name, year), locators in sorted(grouped.items()):
        bm, am = baseline[name], accepted.get(name, 0)
        if bm & bit(year):
            counts["in_baseline"] += 1
            continue
        if am & bit(year):
            counts["already_reviewed"] += 1
            continue
        locators.sort(key=lambda x: (not x["literal_web"], x["batch"], x["line"], x["origin_sha256"]))
        first = locators[0]
        key = {"hostname": name, "year": year, "baseline_mask": bm, "local_qualified_mask": am,
               "source_locator": "d140:{batch}:{review}:line-{line}".format(**first),
               "year_evidence_for_target": False, "validation_status": "pending_review"}
        references.append({**key, "origins": locators})
        if first["literal_web"]:
            rows.append(key)
        else:
            residual.append({"hostname": name, "verification_year": year, "origins": locators,
                             "year_evidence_for_target": False, "validation_status": "reference_only"})
    return rows, residual, references, dict(hypotheses=len(grouped), in_baseline=counts["in_baseline"],
                                           already_reviewed=counts["already_reviewed"])


def prepare(root, baseline_config, selection, out):
    root, out = root.resolve(), out.resolve()
    require(not out.is_relative_to(root) and not out.exists(), "choose a fresh output outside the consumer")
    selection_hash = sha(selection)
    consumer, kind, selected = received(root, selection)
    auth = root / "authority"
    frozen = decode((auth / "frozen.json").read_bytes())
    authority = frozen["authority"]
    current = auth / "current-reviewed.json"
    pointer = current.read_bytes()
    head = decode(pointer)
    require(kind == frozen["data_kind"] and head["authority"] == authority["id"]
            and head["ledger"] == "reviewed-" + digest(head["sha256"]) + ".jsonl",
            "wrong authority or ledger pointer")
    versions = {}
    # Raw parser URLs stay in a private temporary workplan. Only indexed references survive.
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        folder = Path(tmp) / "plan"
        summary = workplan.build_workplan(scan(root, consumer, kind, selected, authority, versions),
                                          model=auth / "model.json", out=folder, data_kind=kind)
        require(not summary["counts"]["blocked_sources"]
                and summary["capture_model_sha256"] == authority["model_sha256"], "incomplete workplan")
        origins = folder / "capture-origins.jsonl"
        names = {item["hostname"] for item in lines(origins)}
        with probe.open_baseline(baseline_config) as frozen_b:
            require(frozen_b.authority == head["authority"] and frozen_b.kind == kind
                    and set(frozen_b.index.years) == set(YEARS), "different baseline")
            frozen_b.index.verify_sources()
            bm = baseline_masks(frozen_b.index, names)
            frozen_b.index.verify_sources()
        am = reviewed_masks(auth / head["ledger"], head, names)
        planned, unresolved, refs, stats = reconcile(lines(origins), versions, bm, am)
        require(stats["hypotheses"] == summary["counts"]["capture_host_year_hypotheses"]
                and stats["in_baseline"] + stats["already_reviewed"] + len(refs) == stats["hypotheses"],
                "unbalanced capture projection")
    require(sha(selection) == selection_hash and current.read_bytes() == pointer
            and received(root, selection) == (consumer, kind, selected), "source changed during screening")
    out.mkdir(mode=0o700)
    files = {}
    for name, items in (("annual.jsonl", planned), ("unresolved.jsonl", unresolved), ("origins.jsonl", refs)):
        with (out / name).open("xb") as stream:
            for item in items:
                stream.write(canonical(item))
        files[name] = sha(out / name)
    if planned:
        require(annual.read_frame(out / "annual.jsonl") == planned, "invalid annual frame")
    require(current.read_bytes() == pointer, "authority advanced during publication")
    result = dict(schema="d140.annual-screen.v1", data_kind=kind, selection_sha256=selection_hash,
                  batch_set_sha256=hashlib.sha256("\n".join(sorted(versions)).encode()).hexdigest(),
                  versions_sha256=summary["selected_versions_sha256"], deliveries=len(selected),
                  authority=head["authority"], reviewed_sha256=head["sha256"], files=files,
                  **stats, remaining=len(refs), remaining_hosts=len({r["hostname"] for r in refs}),
                  explicit_web_targets=len(planned), explicit_web_hosts=len({r["hostname"] for r in planned}),
                  other_leads=len(unresolved), physical_requests=0, qualification="not_evaluated")
    save(out / "summary.json", result)
    return result
