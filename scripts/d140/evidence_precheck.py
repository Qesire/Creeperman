"""Read a fenced D140 ledger and exercise a three-module overlay only in temporary storage.

Run a fresh Python process with the writer's normal runtime path and -B.
The specified module directory must contain discovery_policy.py, source_settlement.py
and source_review.py. No controller, worker, service or network operation is started.
"""
import argparse
from contextlib import closing, contextmanager
from decimal import Decimal
import hashlib
import importlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
from types import SimpleNamespace


MODULES = ("discovery_policy", "source_review", "source_settlement")
TABLES = ("discovery_policy_meta", "discovery_batches", "discovery_seen", "discovery_batch_keys",
          "discovery_batch_receipts", "discovery_reviewed_records",
          "source_reviewed_publication_batches", "source_reviewed_publications")
OPTIONAL = ("discovery_evidence_events", "discovery_evidence_pending", "discovery_evidence_holds",
            "discovery_evidence_changes")


def require(ok, error):
    if not ok:
        raise ValueError(error)


def read(path):
    require(path.is_file() and not path.is_symlink(), "missing or redirected input: "+path.name)
    return json.loads(path.read_bytes())


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@contextmanager
def temporary_cwd(folder):
    old = Path.cwd()
    os.chdir(folder)
    try:
        yield
    finally:
        os.chdir(old)


def load(args, scratch):
    if args.runtime:
        sys.path.insert(0, str(args.runtime.resolve()))
    import creeperman
    overlay = scratch/"overlay"
    overlay.mkdir()
    for name in MODULES:
        require("creeperman."+name not in sys.modules, "start precheck in a fresh Python process")
        shutil.copyfile(args.overlay/(name+".py"), overlay/(name+".py"))
    creeperman.__path__.insert(0, str(overlay))
    hashes = {}
    for name in (*MODULES, "competition_export", "d140.directory_pattern"):
        mod = importlib.import_module("creeperman."+name)
        path = Path(mod.__file__).resolve()
        require((path.parent == overlay) == (name in MODULES), "wrong module origin: "+name)
        hashes[name] = sha(path)
    require(hashes["competition_export"].startswith(args.expect_export)
            and hashes["d140.directory_pattern"].startswith(args.expect_pattern), "wrong base writer dependencies")
    edition = args.overlay/"edition_awards.py"
    if edition.is_file():
        import creeperman.d140 as engine
        require("creeperman.d140.edition_awards" not in sys.modules, "edition reader already loaded")
        engine.__path__.insert(0, str(args.overlay.resolve()))
        mod = importlib.import_module("creeperman.d140.edition_awards")
        require(Path(mod.__file__).resolve()==edition.resolve(), "different edition overlay")
        hashes["d140/edition_awards"] = sha(edition)
    return hashes


def snapshot(source, target, head):
    """Project only the tables needed for provenance from a single read transaction."""
    require(source.is_file() and not source.is_symlink(), "missing ledger database")
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro", uri=True, timeout=5)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        meta = dict(db.execute("SELECT key,value FROM discovery_policy_meta WHERE key LIKE 'source_settlement:%'"))
        require("source_settlement:pending_publication" not in meta and
                json.loads(meta["source_settlement:published_revision"]) == head["revision"] and
                json.loads(meta["source_settlement:published_sha256"]) == head["sha256"],
                "pointer advanced or publication interrupted, retry from a fresh snapshot")
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        with target:
            for name in (*TABLES, *OPTIONAL):
                if name in OPTIONAL and name not in tables:
                    continue
                require(name in tables, "missing source table "+name)
                old = {r[1] for r in db.execute("PRAGMA table_info("+name+")")}
                columns = [r[1] for r in target.execute("PRAGMA table_info("+name+")") if r[1] in old]
                names = ",".join(columns)
                statement = "INSERT INTO "+name+"("+names+") VALUES("+",".join("?"*len(columns))+")"
                rows = db.execute("SELECT "+names+" FROM "+name)
                while chunk := rows.fetchmany(256):
                    target.executemany(statement, chunk)


def income(db):
    from creeperman.core import canonical
    digest = hashlib.sha256()
    for row in db.execute("SELECT hostname,year,first_batch,prior,weight FROM discovery_seen ORDER BY hostname,year"):
        digest.update(canonical(list(row)))
    amount, keys = Decimal(0), 0
    for row in db.execute("SELECT id,new_count,net_eed FROM discovery_batches WHERE prior=0 ORDER BY id"):
        amount += Decimal(row[2])
        keys += row[1]
        digest.update(canonical(list(row)))
    return dict(first_credit_sha256=digest.hexdigest(), historical_eed=str(amount), historical_new_count=keys)


def run(args, scratch):
    hashes = load(args, scratch)
    from creeperman import discovery_policy as policy, source_review, source_settlement as settlement
    source = args.controller.resolve()
    authority = source/"state/consumer/authority"
    writer = read(authority.parent/"WRITER")
    frozen = read(authority/"frozen.json")
    require(writer["freeze"] == sha(authority/"frozen.json") and frozen["data_kind"] == "recorded",
            "writer freeze mismatch")
    station = Path("private/cloud/search-factory/frozen-audit.json")
    report = read(source/station)
    head = read(authority/"current-reviewed.json")
    require(head["authority"] == frozen["authority"]["id"] and head["ledger"] == "reviewed-"+head["sha256"]+".jsonl",
            "unexpected publication pointer")
    root = scratch/"state/consumer/authority"
    root.mkdir(parents=True)
    (scratch/station).parent.mkdir(parents=True)
    (scratch/station).write_text(json.dumps(report),encoding="utf8")
    if report.get("program"):
        program = station.with_name("program.json")
        require(sha(source/program)==report["program"], "different station program")
        shutil.copyfile(source/program, scratch/program)
    shutil.copyfile(authority/"frozen.json",root/"frozen.json")
    (root.parent/"WRITER").write_text(json.dumps({"freeze":writer["freeze"]}),encoding="utf8")
    pointer = root/"current-reviewed.json"
    pointer.write_text(json.dumps(head),encoding="utf8")
    settings = dict(source_review=read(authority.parent/"review.json"),audit=str(authority/"audit.json"),
                    model=str(authority/"model.json"))
    dbpath = root/"ledger.sqlite"
    with closing(source_review.ReviewContext(settings, source, scratch/"cache")) as context, closing(
            sqlite3.connect(dbpath)) as db:
        require(not context.diagnostics and context.binding == frozen["authority"]
                and context.policy_sha256 == frozen["policy_sha256"] and context.rule_version == frozen["rule_version"],
                "different frozen review configuration")
        db.row_factory = sqlite3.Row
        db.executescript(policy.DDL + settlement.PUBLICATION_DDL)
        snapshot(authority/"ledger.sqlite",db,head)
        # No Coordinator constructor, Frontier, SourceQueue or ownership of a live path.
        c = object.__new__(settlement.Coordinator)
        c.f, c.review, c.binding = SimpleNamespace(db=db), context, context.binding
        c.rule_version, c.data_kind, c.source_db = context.rule_version, "recorded", dbpath
        c.assets, c.snapshot_retention = dict(reviewed_pointer=str(pointer)), None
        require(c._revision() == head["revision"], "unpublished awards, take a new snapshot")
        before = income(db)
        c.export_reviewed_snapshot(head["sha256"], root/head["ledger"])
        require(sha(root/head["ledger"]) == head["sha256"], "old publication not reproducible")
        with temporary_cwd(scratch):
            if "d140/edition_awards" in hashes:
                require(settlement.audit_due(root.parent), "idle writer did not see station audit")
            published = c.publish_reviewed()
            outcome = c._meta("station_audit")
            require(outcome and not outcome.get("rejected") and outcome["revision"] == report["revision"],
                    "station audit rejected or inactive")
            require(c.publish_reviewed() is None, "repair is not idempotent")
            if "d140/edition_awards" in hashes:
                require(not settlement.audit_due(root.parent), "idle writer keeps scheduling the same audit")
        final = read(pointer)
        require(before == income(db), "first credit changed")
        require(head["host_years"] == final["host_years"] and head["membership_sha256"] == final["membership_sha256"],
                "membership changed")
        require(sha(root/final["ledger"]) == final["sha256"], "repaired publication mismatch")
        if published:
            delta = read(root/("reviewed-delta-%s-%s.json"%(final["revision"],final["delta_sha256"])))
            require(not delta["additions"] and not delta["retractions"], "unexpected membership delta")
        held = settlement.reviewed_holds(db, context=context, revision=final["revision"])
        keys = {(r["host"],r["year"]) for r in report["quarantine"]}
        events = db.execute("SELECT count(*) FROM discovery_evidence_events WHERE revision>?",
                            (head["revision"],)).fetchone()[0]
        require(context.unchanged() and sha(authority/"frozen.json") == writer["freeze"], "authority changed")
        return dict(schema="d141.offline-evidence-precheck.v1", modules=hashes,
                    controller_revision=head["revision"], audit_revision=report["revision"],
                    simulated_revision=final["revision"], membership=head["host_years"], **before,
                    quarantine_keys=len(keys), still_held=len(keys & held),
                    no_longer_held=len(keys-held), other_review_needed=len(held-keys),
                    simulated_replacements=events, new_income=0, duplicate_publish=False,
                    controller_advanced=read(authority/"current-reviewed.json")!=head)


def main():
    sys.dont_write_bytecode=True
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller",type=Path,default=Path.cwd())
    parser.add_argument("--overlay",type=Path,required=True)
    parser.add_argument("--runtime",type=Path,help="writer package parent, if not already in sys.path")
    parser.add_argument("--scratch",type=Path)
    parser.add_argument("--expect-export",default="8322477c78e5")
    parser.add_argument("--expect-pattern",default="aa8f79225b90")
    args=parser.parse_args()
    def offline(event, values):
        if event in ("socket.connect","socket.getaddrinfo","subprocess.Popen"):
            raise PermissionError("offline precheck")
    sys.addaudithook(offline)
    with tempfile.TemporaryDirectory(prefix="evidence-precheck-",dir=args.scratch) as tmp:
        print(json.dumps(run(args,Path(tmp).resolve()),sort_keys=True))


if __name__=="__main__":
    main()
