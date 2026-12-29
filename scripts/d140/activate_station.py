"""Install a qualified station overlay from the live controller directory.

stdin is a private JSON object with qualification, files, previous and optional
prior (verbatim private knowledge file). No Frontier or ledger writer is run.
Use the same Python and base paths as the running directory station.
"""
import hashlib
import importlib
import json
import os
from contextlib import ExitStack
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

from creeperman.locking import collector_lock

HOME = Path("private/cloud/search-factory")
UNIT = "creeperman-d140-directory-station.service"


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def require(value, detail):
    if not value:
        raise ValueError(detail)


def unit(*args):
    return subprocess.check_output(["sudo", "-n", "systemctl", *args, UNIT],
                                   text=True, timeout=35).strip()


def atomic(path, raw):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def activate(request):
    import creeperman.d140 as pkg
    q = request["qualification"]
    files = request["files"]
    manifest = (json.dumps(q["program"], sort_keys=True) + "\n").encode()
    require(q["schema"] == "d140.station-qualification.v1" and q["tests"] > 0
            and q["suites"] and q["pin"] == digest(manifest), "unqualified build")
    require(all(k.isidentifier() for k in files) and
            {k:digest(v.encode()) for k,v in files.items()} == q["program"], "changed build")
    lib = HOME/"lib"
    original = HOME/"program.json"
    drain = HOME/"DRAIN"
    old = json.loads(original.read_bytes())
    require(old.keys() <= files.keys() and all(digest((lib/(m+".py")).read_bytes()) == h
            for m,h in old.items()), "prior station differs")
    require(Path(pkg.__path__[0]).resolve() == lib.resolve(), "wrong import order")
    require(shutil.disk_usage(HOME).free > 4<<30, "disk reserve")
    if digest(original.read_bytes()) == q["pin"]:
        require(unit("is-active") == "active", "matching version is not active")
        return "already active"
    require(digest(original.read_bytes()) == request["previous"] and unit("is-active") == "active",
            "different station owner")
    require(not any(p.exists() for p in (drain, Path("PAUSE-directory"), Path("STOP-directory"))),
            "station already paused")
    pins = {p:digest(p.read_bytes()) for p in (HOME/"initial.json", HOME/"earlier-publishers.json",
                                                 Path("state/consumer/authority/frozen.json"))}
    updates = {lib/(m+".py"):v.encode() for m,v in files.items()}
    if "prior" in request:
        raw = request["prior"].encode()
        path = HOME/"work-search-prior.json"
        require(digest(raw) == request["prior_sha256"] and
                (not path.exists() or path.read_bytes() == raw), "different prior")
        updates[path] = raw
    if "knowledge" in request:
        history = request["knowledge"]
        path = HOME/"knowledge-hosts.json"
        require(history["schema"]=="d141.historical-hosts.v1" and history["sources"]
                and history["hosts"]==sorted(set(history["hosts"]))
                and (not path.exists() or json.loads(path.read_bytes())==history), "changed prior identities")
        updates[path] = json.dumps(history,sort_keys=True).encode()
    updates[original] = manifest
    require(all(not p.is_symlink() and p.resolve().is_relative_to(HOME.resolve())
                for p in updates), "unexpected install path")
    before = {p:p.read_bytes() if p.exists() else None for p in updates}
    trail = HOME/"station-releases.jsonl"
    def log(event):
        with trail.open("ab") as dst:
            dst.write((json.dumps(dict(event=event, at=time.time(), previous=request["previous"],
                                  qualification=q, prior=request.get("prior_sha256")), sort_keys=True)+"\n").encode())
            dst.flush()
            os.fsync(dst.fileno())

    log("verified")
    with drain.open("x") as d:
        d.write(q["pin"])
    stopped = False
    try:
        deadline = time.monotonic()+95
        while unit("show", "-p", "MainPID", "--value") != "0":
            require(time.monotonic() < deadline, "station still working")
            time.sleep(1)
        stopped = True
        with ExitStack() as stack:
            for name in ("station","factory","probe","search","metrics","checkpoint"):
                stack.enter_context(collector_lock(HOME/name))
            require(all(digest(p.read_bytes()) == h for p,h in pins.items())
                    and digest(original.read_bytes()) == request["previous"], "live authority changed")
            try:
                for path, raw in updates.items():
                    atomic(path, raw)
                importlib.invalidate_caches()
                for name in files:
                    if name in ("competition_export","competition_replay","growth_checkpoint","frozen_reconciliation"):
                        path=lib/(name+".py")
                        require(digest(path.read_bytes())==q["program"][name], "unbound audit dependency")
                        compile(path.read_bytes(),str(path),"exec")
                        continue
                    mod = importlib.import_module("creeperman.d140."+name)
                    path = Path(mod.__file__).resolve()
                    require(path == (lib/(name+".py")).resolve()
                            and digest(path.read_bytes()) == q["program"][name], "unbound module")
                log("installed")
            except BaseException:
                for path, raw in before.items():
                    if raw is None:
                        path.unlink(missing_ok=True)
                    else:
                        atomic(path, raw)
                log("rolled_back")
                raise
    finally:
        if drain.exists() and drain.read_text() == q["pin"]:
            drain.unlink()
        if stopped or unit("show", "-p", "MainPID", "--value") == "0":
            unit("start")
    require(unit("is-active") == "active", "station not running")
    log("active")
    return q["pin"]


if __name__ == "__main__":
    print(activate(json.load(sys.stdin)))
