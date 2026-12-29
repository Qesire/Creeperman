"""Run the controller's audited export when credit or a closed hour changes."""
from pathlib import Path
import subprocess
import sys
import time

from .common import decode, fingerprint, require, save, sha

AUTHORITY = Path("state/consumer/authority")


def basis(report):
    # Credit identity, not just the numerical score. A newly found earlier
    # observation can reattribute an existing award at the same revision.
    return fingerprint([report["program"],report["baseline"],report["knowledge_sha256"],
                        report["credit_trace"],report["excluded_published"],
                        report.get("peer_pending_trace",[])])


def verified(home, report):
    try:
        stamp=decode((home/"growth-checkpoint.json").read_bytes())
        return (stamp["schema"]=="d141.growth-checkpoint.v1" and stamp["basis"]==basis(report)
                and stamp["export"]["verified"]==len(report["credit_trace"])
                and stamp["ledger_sha256"]==decode((AUTHORITY/"current-reviewed.json").read_bytes())["sha256"])
    except (OSError,ValueError,KeyError,TypeError):
        return False


def due(home,report):
    if not verified(home,report):
        return True
    stamp=decode((home/"growth-checkpoint.json").read_bytes())
    return sum(bool(h["closed"]) for h in report["hours"]) > sum(bool(h["closed"]) for h in stamp["hours"])


def run(home):
    import creeperman.d140 as pkg
    from ..locking import collector_lock
    path=home/"fresh.json"
    if not path.is_file():
        return
    with collector_lock(home/"checkpoint"):
        report=decode(path.read_bytes())
        if report["program"]!=sha(home/"program.json") or not due(home,report):
            return
        # The worker is an isolated, read-only ledger consumer. Do not import
        # overlay export dependencies into the live Frontier owner's namespace.
        code = """
import os,sys
from pathlib import Path
os.nice(8)
sys.path.insert(0,sys.argv[1])
import creeperman.d140 as pkg
import creeperman
lib=Path(sys.argv[2])
pkg.__path__[:]=sys.argv[2:]
from creeperman.d140.common import decode,require,sha
expected=decode((lib.parent/'program.json').read_bytes())
require(all(k.isidentifier() and sha(lib/(k+'.py'))==v for k,v in expected.items()),'changed worker')
sys.path.insert(0,str(lib))
creeperman.__path__.insert(0,str(lib))
from growth_checkpoint import checkpoint
report=checkpoint(persist=True)
print(report['revision'],report['export']['verified'])
"""
        paths=[str(Path(p).resolve()) for p in pkg.__path__]
        require(paths[0]==str((home/"lib").resolve()),"wrong station library")
        base=Path(pkg.__file__).resolve().parents[2]
        before=time.monotonic()
        proc=subprocess.run([sys.executable,"-IB","-c",code,str(base),*paths],
                            timeout=300,check=False,capture_output=True,text=True)
        if proc.returncode:
            # Only expose known failure classes, never row data, paths or identifiers.
            message=next((name for name in ("station scan predates latest publication",
                "publication advanced","different checkpoint snapshots","publication changed or program advanced",
                "first publication not unique","missing or reweighted first credit","unbound delivery times",
                "quarantine leaked to main","quarantine ledger mismatch") if name in proc.stderr), "audit error")
            raise ValueError(message)
        save(home/"checkpoint-status.json",dict(at=time.time(),elapsed=time.monotonic()-before,
             revision=int(proc.stdout.split()[-2]),verified=int(proc.stdout.split()[-1])),replace=True)
