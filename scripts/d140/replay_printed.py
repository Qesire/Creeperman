"""Private, read-only T2 replay for existing periodical sample positions.

Call audit(inbox, settings, entries) with local._configuration settings. Each
entry specifies host, year, batch, version, line, row_sha and offset. Line is
one-based within the retained segment and offset is a zero-based OCR byte.
Only transient packet copies are used. No plan, approval or credit is returned.
"""
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from creeperman import source_review
from creeperman.baseline_index import BaselineIndex
from creeperman.core import YEARS
from creeperman.d140 import (edition_awards, issue_growth_review, policies, portal,
                              printed_schedule, printed_sites, review_store)
from creeperman.d140.common import decode, digest, fingerprint, require, sha


@contextmanager
def _packet(inbox, batch, version):
    # policies.load() normally takes a write lease and can unpack a cold
    # record in place. Only let packet() see a disposable, unpooled copy.
    root = inbox.root
    folder, paths = review_store._paths(root, batch, version)
    archive = root/review_store.DB
    require(not archive.is_symlink(), "unexpected archive link")
    cached = None
    if archive.is_file():
        with portal.readonly(archive) as db:
            cached = review_store._row(db, batch, version)
    if cached is not None:
        files = review_store._decode(cached)
    else:
        require(folder.is_dir() and all(not p.is_symlink() for p in paths), "missing retained packet")
        files = [p.read_bytes() for p in paths]
        review_store._verify(files, batch, version)
    with TemporaryDirectory(prefix="printed-replay-") as tmp:
        copy = SimpleNamespace(root=Path(tmp), path=inbox.path, kind=inbox.kind)
        local, targets = review_store._paths(copy.root, batch, version)
        local.mkdir(parents=True)
        for path, data in zip(targets, files, strict=True):
            path.write_bytes(data)
        prepared = decode(files[0])
        if "full_sha256" in prepared:
            policy = policies.reference(root/"policies", prepared["review"]["policy_sha256"])
            require(not policy.is_symlink() and policy.is_file(), "missing policy pool")
            (copy.root/"policies").mkdir()
            (copy.root/"policies"/policy.name).write_bytes(policy.read_bytes())
        yield edition_awards.packet(copy, batch, version)


def _check(sample, row, *, task, positions, blocked, context):
    if row is None:
        return "missing_line"
    raw, record = row
    if sha256(raw).hexdigest() != sample["row_sha"]:
        return "different_row"
    if record.get("kind") != "periodical_reference":
        return "not_periodical_reference"
    ocr = record["ocr"]
    if sample["offset"] != ocr.get("byte_offset"):
        return "different_offset"
    if not sample["host"] == record.get("hostname") == ocr.get("hostname"):
        return "different_hostname"
    if not (sample["year"] == task["d140"]["task"]["edition"]["year"]
            == record.get("publication_year") == ocr.get("year")):
        return "different_year"
    if not printed_sites.reference(record):
        return "not_literal_website"
    if sample["offset"] in blocked:
        return "embedded_uri"
    key = source_review._directory_entry_key(record)
    if positions.get(key) != (sample["line"], sample["row_sha"]):
        return "unbound_or_ambiguous_position"
    issue = source_review._integrity(sample["host"], sample["year"], context)
    if issue:
        return issue
    if not printed_sites.witness(task, record):
        return "unverified_issue_witness"
    return None


def _segment(item, context, frozen, prior, rows):
    task = item["task"]
    edition = task["d140"]["task"]["edition"]
    records, positions = issue_growth_review._rows(item, edition)
    blocked = printed_sites.embedded_offsets(task, records)
    wanted = {sample["line"] for sample, _ in rows}
    with Path(item["parser_cache"]["path"]).open("rb") as stream:
        actual = {n: (raw, decode(raw).get("record") or {})
                  for n, raw in enumerate(stream, 1) if n in wanted}
    for sample, result in rows:
        result.update(input_sha256=task["input"]["sha256"], issue_year=edition["year"],
                      parser_sha256=item["parser"]["result"]["sha256"])
        issue = _check(sample, actual.get(sample["line"]), task=task, positions=positions,
                       blocked=blocked, context=context)
        result["position_issue"] = issue
        if issue:
            result["status"] = issue
        elif result["in_B"]:
            result["status"] = "baseline"
        elif result["covered_A"]:
            result["status"] = "covered"
        elif result["seen_A"] and result["covered_A"] is None:
            result["status"] = "legacy_seen"
    if all("status" in result for _, result in rows):
        return
    # Compile the entire authenticated batch with the same prior as the
    # edition service. Do not synthesize selectors for a rejected position.
    plan = printed_sites.compile_plan(item, context, frozen, prior)
    decisions = edition_awards.decisions(item, plan, context, frozen) if plan else []
    selected = {(d["year"], d["hostname"]): d for d in decisions}
    for sample, result in rows:
        if "status" in result:
            continue
        d = selected.get((sample["year"], sample["host"]))
        if d is None:
            result["status"] = "not_selected"
            continue
        field = d["evidence"]
        result["chosen_line"] = d["record_locator"]["line"]
        if result["chosen_line"] != sample["line"]:
            result["status"] = "another_position"
            continue
        require(field["row_sha256"] == sample["row_sha"]
                and field["witness"]["byte_offset"] == sample["offset"]
                and field["witness"]["hostname"] == sample["host"]
                and field["witness"]["year"] == sample["year"], "different decision identity")
        # Approval IDs include variable wall time. Retain only the stable
        # evidence fingerprint and rule identity from the successful check.
        result.update(status="decision_verified", evidence_sha256=fingerprint(field),
                      rule_sha256=d["edition_review"]["rule_sha256"])


def replay(inbox, context, frozen, ledger, samples):
    """Use a pre-opened ReviewContext and one portal.readonly ledger snapshot."""
    path = inbox.root/"authority/frozen.json"
    policy = decode(path.read_bytes())
    require(frozen == sha(path) and not context.diagnostics and context.index
            and context.binding == policy["authority"] and context.data_kind == inbox.kind == policy["data_kind"]
            and context.policy_sha256 == policy["policy_sha256"] and context.rule_version == policy["rule_version"]
            and context.unchanged(), "unbound frozen review")
    require(ledger.in_transaction and ledger.execute("PRAGMA query_only").fetchone()[0],
            "use a read-only ledger snapshot")
    prior = printed_schedule._Published(ledger)
    current = ledger.execute("""SELECT value FROM discovery_policy_meta
                             WHERE key='source_settlement:published_revision'""").fetchone()
    groups, results = defaultdict(list), []
    for n, sample in enumerate(samples):
        result = dict(index=n, sample_sha256=fingerprint(sample))
        results.append(result)
        try:
            year, host = sample["year"], sample["host"]
            require(type(year) is int and year in YEARS and isinstance(host, str) and host
                    and type(sample["offset"]) is int and sample["offset"] >= 0
                    and type(sample["line"]) is int and sample["line"] > 0
                    and digest(sample["row_sha"]), "invalid position")
            batch, version = digest(sample["batch"]), digest(sample["version"])
        except (ValueError, KeyError, TypeError):
            result["status"] = "invalid_sample"
            continue
        key = year, host
        seen = ledger.execute("SELECT 1 FROM discovery_seen WHERE year=? AND hostname=?", key).fetchone()
        result.update(year=year, host_sha256=fingerprint(host), batch=batch, version=version,
                      line=sample["line"], row_sha=sample["row_sha"], offset=sample["offset"],
                      in_B=context.index.contains(*key), seen_A=seen is not None,
                      covered_A=key in prior if prior.source == "discovery_covered" else None)
        groups[batch, version].append((sample, result))
    for (batch, version), rows in groups.items():
        stage = "packet"
        try:
            with _packet(inbox, batch, version) as item:
                stage = "segment"
                _segment(item, context, frozen, prior, rows)
        except (ValueError, KeyError, TypeError, OSError, AttributeError, IndexError,
                review_store.zstd.ZstdError) as exc:
            for _, result in rows:
                if "status" not in result:
                    status = "decision_error" if "position_issue" in result else stage+"_error"
                    reason = str(exc)[:160] if isinstance(exc, ValueError) else type(exc).__name__
                    result.update(status=status, reason=reason)
    require(frozen == sha(path) and context.unchanged(), "review assets changed during replay")
    return dict(revision=int(current[0]) if current else None, freeze=frozen, coverage=prior.source,
                counts=dict(Counter(row["status"] for row in results)), rows=results,
                packets=len(groups), rows_sha256=fingerprint(results),
                program={Path(m.__file__).name:sha(Path(m.__file__)) for m in (
                    printed_sites, edition_awards, issue_growth_review, printed_schedule, source_review)})


def audit(inbox, settings, samples):
    """Review with existing baseline indexes and no writer or shared cache."""
    frozen = sha(inbox.root/"authority/frozen.json")
    with TemporaryDirectory(prefix="printed-context-") as tmp, closing(source_review.ReviewContext(
            dict(settings, baseline=None), Path.cwd(), Path(tmp))) as context:
        baseline = Path(settings["baseline"])
        require(context.binding and baseline.name == context.binding["baseline_id"], "wrong baseline")
        with BaselineIndex(baseline, context.annual, Path(settings["baseline_index"]),
                           build_if_missing=False) as index:
            context.index = index
            try:
                with portal.readonly(inbox.root/"authority/ledger.sqlite") as ledger:
                    return replay(inbox, context, frozen, ledger, samples)
            finally:
                context.index = None  # BaselineIndex owns its open handles here.
