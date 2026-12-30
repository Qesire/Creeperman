"""Daily, Windows-initiated, read-only copy of D140 A. Standard library only.

No cloud service, scheduler, stored passwords, second writer or reverse pull
is installed. The operator supplies the existing, pinned, BatchMode SSH route.
A publication is visible only after both representations agree.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import datetime as dt
import gzip
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

FORMAT = "d140.windows-ledger.v1"
HEX = re.compile(r"[0-9a-f]{64}")
BLOCK = 1 << 20


def check(value, message):
    if not value:
        raise ValueError(message)


def digest(path):
    with path.open("rb") as file:
        total = hashlib.sha256()
        for data in iter(lambda: file.read(BLOCK), b""):
            total.update(data)
        return total.hexdigest()


def canonical(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))+"\n").encode()


def parse(path):
    return json.loads(path.read_bytes())


def members(pointer, authority):
    check(pointer["authority"] == authority and HEX.fullmatch(authority), "authority changed")
    for key in ("sha256", "membership_sha256", "delta_sha256"):
        check(HEX.fullmatch(pointer[key]), "bad digest")
    check(type(pointer["revision"]) is int and pointer["revision"]>=0, "invalid revision")
    check(pointer["ledger"] == "reviewed-"+pointer["sha256"]+".jsonl", "bad ledger filename")
    delta = "reviewed-delta-{}-{}.json".format(pointer["revision"], pointer["delta_sha256"])
    return ("current-reviewed.json", "frozen.json", "ledger.sqlite", pointer["ledger"], delta)


def matches(db, pointer):
    known = db.execute("""SELECT revision,sha256,ledger,host_years FROM source_reviewed_publications
                        ORDER BY revision DESC LIMIT 1""").fetchone()
    if not known or tuple(known) != tuple(pointer[i] for i in ("revision","sha256","ledger","host_years")):
        return False
    keys = {k:json.loads(v) for k,v in db.execute("""SELECT key,value FROM discovery_policy_meta
      WHERE key IN ('source_settlement:published_sha256','source_settlement:published_revision',
                    'source_settlement:pending_publication')""")}
    return (keys.get("source_settlement:published_sha256") == pointer["sha256"] and
            keys.get("source_settlement:published_revision") == pointer["revision"] and
            "source_settlement:pending_publication" not in keys)


def send(folder, authority, machine, output):
    """No cloud copy at rest. Pin the SQLite view, open the matching publication,
    release the transaction before sending any bytes. Concurrent pruning is safe."""
    from contextlib import ExitStack
    check(digest(Path("/etc/machine-id")) == machine, "wrong controller")
    check(folder.resolve()==folder and folder.is_dir(), "wrong ledger folder")
    for retry in range(15):
        with ExitStack() as stack:
            pointer = parse(folder/"current-reviewed.json")
            names = members(pointer, authority)
            check(all((folder/n).resolve() == folder/n for n in names), "unsafe ledger path")
            src = stack.enter_context(closing(sqlite3.connect(
                (folder/"ledger.sqlite").as_uri()+"?mode=ro", uri=True, timeout=5)))
            src.execute("PRAGMA query_only=ON")
            src.execute("BEGIN")
            if matches(src, pointer):
                try:
                    items = [(name,stack.enter_context((folder/name).open("rb")))
                             for name in names if name != "ledger.sqlite"]
                except FileNotFoundError:
                    continue
                if json.load(items[0][1]) != pointer:
                    continue
                items[0][1].seek(0)
                available = next(int(r.split()[1])*1024 for r in Path("/proc/meminfo").read_text().splitlines()
                                 if r.startswith("MemAvailable:"))
                size = src.execute("PRAGMA page_count").fetchone()[0]*src.execute("PRAGMA page_size").fetchone()[0]
                # Serialize the actual read transaction, including its WAL. Never
                # read a live main file behind SQLite's back. No Frontier here.
                if size*3 <= available:
                    raw = src.serialize()
                    check(len(raw)==size, "size changed")
                    src.rollback()
                    with gzip.GzipFile(fileobj=output, mode="wb", compresslevel=1, mtime=0) as out:
                        out.write(canonical(dict(schema=FORMAT,pointer=pointer,bytes=size,
                                                 sha256=hashlib.sha256(raw).hexdigest(),at=time.time())))
                        out.write(raw)
                        for name,handle in items:
                            out.write(canonical([name,os.fstat(handle.fileno()).st_size]))
                            shutil.copyfileobj(handle,out,BLOCK)
                    return
                raise MemoryError("ledger export exceeds live RAM headroom")
        time.sleep(.4)
    raise RuntimeError("publication in progress")


def sender_source(options):
    """Send just this version of the read-only exporter to the pinned host."""
    code = Path(__file__).read_text("utf8").split("\ndef sender_source(", 1)[0]
    return (code+"\nsend(Path("+repr(options["folder"])+"),"+repr(options["authority"])+","+
            repr(options["machine"])+",sys.stdout.buffer)\n").encode()


def portion(stream, path, size):
    check(type(size) is int and 0 < size < shutil.disk_usage(path.parent).free, "bad length or no space")
    with path.open("xb") as out:
        while size:
            buf = stream.read(min(BLOCK, size))
            check(buf, "truncated ledger")
            out.write(buf)
            size -= len(buf)
        out.flush()
        os.fsync(out.fileno())


def unpack(stream, root, authority):
    with gzip.GzipFile(fileobj=stream, mode="rb") as src:
        meta = json.loads(src.readline(8192))
        check(meta["schema"] == FORMAT, "unexpected ledger response")
        names = members(meta["pointer"],authority)
        db = root/"ledger.sqlite"
        portion(src, db, meta["bytes"])
        check(digest(db)==meta["sha256"], "SQLite transfer digest mismatch")
        for expected in names:
            if expected == db.name:
                continue
            name,size = json.loads(src.readline(8192))
            check(name==expected, "unexpected file")
            portion(src, root/name, size)
        check(not src.read(1), "extra bytes")
    check(parse(root/names[0])==meta["pointer"], "mismatched pointer")
    return meta


def verify(root, authority):
    pointer = parse(root/"current-reviewed.json")
    names = members(pointer, authority)
    check(all((root/name).is_file() and (root/name).resolve()==root/name for name in names),
          "missing or linked ledger")
    frozen = parse(root/"frozen.json")
    check(frozen["authority"]["id"] == authority and frozen["data_kind"]=="recorded", "wrong freeze")
    check(digest(root/pointer["ledger"])==pointer["sha256"], "publication mismatch")
    check(digest(root/names[-1])==pointer["delta_sha256"], "delta mismatch")
    with closing(sqlite3.connect((root/"ledger.sqlite").as_uri()+"?immutable=1&mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        check(db.execute("PRAGMA integrity_check").fetchall()==[("ok",)], "broken SQLite")
        check(matches(db,pointer), "incorrect SQLite revision")
        # Standalone verifier, including a cold backup made before proof
        # replacement existed. An unpublished replacement cannot leak in.
        choice, batch, evidence = "", "s.first_batch", ""
        if db.execute("""SELECT 1 FROM sqlite_master WHERE type='table'
                AND name='discovery_evidence_events'""").fetchone():
            choice = """LEFT JOIN discovery_evidence_events e ON e.hostname=s.hostname AND e.year=s.year
                AND e.revision=(SELECT max(v.revision) FROM discovery_evidence_events v
                    WHERE v.hostname=s.hostname AND v.year=s.year AND v.revision<=:revision)"""
            batch = "coalesce(e.batch_id,s.first_batch)"
            evidence = "AND (e.batch_id IS NULL OR r.evidence_id=e.evidence_id)"
        rows = db.execute(f"""SELECT min(r.record),s.hostname,s.year FROM discovery_seen s
            JOIN source_reviewed_publication_batches p ON p.batch_id=s.first_batch {choice}
            JOIN discovery_reviewed_records r ON r.batch_id={batch} AND r.hostname=s.hostname
            AND r.year=s.year {evidence} WHERE p.revision<=:revision
            GROUP BY s.hostname,s.year ORDER BY s.hostname,s.year""", {"revision": pointer["revision"]})
        members_sha, content_sha, count = hashlib.sha256(),hashlib.sha256(),0
        for raw,host,year in rows:
            members_sha.update(canonical([host,year]))
            content_sha.update(raw.encode("utf8"))
            count += 1
        check(count==pointer["host_years"] and members_sha.hexdigest()==pointer["membership_sha256"]
              and content_sha.hexdigest()==pointer["sha256"], "A does not reproduce its approved ledger")
    return dict(revision=pointer["revision"], host_years=count, authority=authority,
                published=pointer["sha256"], files={name:digest(root/name) for name in names})

def ssh_args(cfg):
    ip = ipaddress.ip_address(cfg["address"])
    check(ip in ipaddress.ip_network("100.64.0.0/10"), "outside tailnet")
    check(re.fullmatch(r"[a-zA-Z0-9_-]+",cfg["login"]) and
          re.fullmatch(r"[a-zA-Z0-9_.:-]+",cfg["alias"]), "invalid SSH identity")
    for key in ("ssh","identity","known_hosts"):
        path=Path(cfg[key])
        check(path.is_absolute() and path.is_file(), "missing pinned route")
    check(" " not in cfg["known_hosts"] and not re.search(r"[\r\n]",cfg["known_hosts"]), "bad hosts path")
    return [cfg["ssh"],"-F","none","-T","-o","BatchMode=yes","-o","IdentitiesOnly=yes",
            "-o","StrictHostKeyChecking=yes","-o","ConnectTimeout=25","-o","HostKeyAlias="+cfg["alias"],
            "-o","UserKnownHostsFile="+cfg["known_hosts"],"-i",cfg["identity"],cfg["login"]+"@"+str(ip),
            "python3 -IB -"]


@contextmanager
def lock(root):
    with (root/"pull.lock").open("a+b") as file:
        file.seek(0)
        if os.name=="nt":
            import msvcrt
            msvcrt.locking(file.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(file,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def local_date():
    return dt.datetime.now().astimezone().date().isoformat()


def save(path, obj):
    with path.open("xb") as f:
        f.write(canonical(obj))
        f.flush()
        os.fsync(f.fileno())


def pull(opts, base, *, date=None, fetch=None, check_only=False):
    base=Path(base).resolve(strict=True)
    auth=opts["authority"]
    day = date or local_date()
    check(dt.date.fromisoformat(day).isoformat()==day,"bad ledger date")
    final=base/day
    with lock(base):
        if final.exists() or check_only:
            check(final.is_dir() and final.resolve()==final, "daily ledger missing")
            receipt = parse(final/"verified.json")
            check(receipt["day"]==day and receipt["schema"]==FORMAT and
                  receipt["proof"]==verify(final,auth), "invalid cold copy")
            return dict(state="verified", **receipt)
        # Never replace an older successful date. Temp and final must be
        # neighbours, so power loss cannot publish half a directory.
        with tempfile.TemporaryDirectory(prefix=".daily-",dir=base) as td:
            staging=Path(td)/"data"
            staging.mkdir()
            if fetch is not None:
                response=fetch(opts, staging)
            else:
                inbound=Path(td)/"incoming.gz"
                with inbound.open("xb") as out:
                    result=subprocess.run(ssh_args(opts), input=sender_source(opts), stdout=out,
                                          stderr=subprocess.PIPE, timeout=1800, check=False)
                if result.returncode:
                    # No private command line, token, destination path or URL in routine logs.
                    tail=result.stderr.decode(errors="replace").strip().splitlines()[-1:]
                    summary=tail[0] if tail and re.fullmatch(r"(?:ValueError|RuntimeError|MemoryError): [ a-zA-Z0-9.-]+",tail[0]) else "SSH transport"
                    raise RuntimeError(f"{summary} failed ({result.returncode})")
                with inbound.open("rb") as f:
                    response=unpack(f,staging,auth)
            proof=verify(staging,auth)
            previous=sorted(p for p in base.glob("????-??-??") if p.is_dir() and p.name<day)
            if previous:
                before=parse(previous[-1]/"verified.json")["proof"]
                check(before["authority"]==auth and before["revision"]<=proof["revision"] and
                      before["host_years"]<=proof["host_years"] and
                      (before["revision"] != proof["revision"] or before["published"]==proof["published"]),
                      "publication moved backwards")
            summary=dict(schema=FORMAT, day=day, captured=response["at"], verified=time.time(),
                         size=sum((staging/p).stat().st_size for p in proof["files"]),proof=proof)
            save(staging/"verified.json",summary)
            staging.rename(final)
        return dict(state="received", **summary)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--config",required=True,type=Path)
    parser.add_argument("--verify",action="store_true")
    args=parser.parse_args()
    options=parse(args.config)
    root=Path(options["output"])
    result=pull(options,root,check_only=args.verify)
    print(json.dumps({k:result[k] for k in ("day","state","size","verified")} |
                     {k:result["proof"][k] for k in ("revision","host_years")},sort_keys=True))


if __name__=="__main__":
    main()
