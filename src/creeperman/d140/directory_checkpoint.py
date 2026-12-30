"""Run the controller's audited export when credit or a closed hour changes."""
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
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


def verified(home, report, *, history=False):
    try:
        stamp=decode((home/"growth-checkpoint.json").read_bytes())
        if (stamp["schema"]!="d141.growth-checkpoint.v1" or stamp["basis"]!=basis(report)
                or stamp["export"]["verified"]!=len(report["credit_trace"])):
            return False
        current=decode((AUTHORITY/"current-reviewed.json").read_bytes())
        if stamp["ledger_sha256"]==current["sha256"]:
            return True
        # Only the search strategy may reuse a verified historical observation.
        # Both immutable releases must be identified in this same authority.
        # A changed credit, attribution, exclusion or program fails above.
        if (not history or stamp["revision"]>=current["revision"]
                or stamp["authority"]!=current["authority"]
                or stamp["freeze"]!=sha(AUTHORITY/"frozen.json")):
            return False
        from .portal import readonly
        with readonly(AUTHORITY/"ledger.sqlite") as db:
            rows=dict(db.execute("SELECT revision,sha256 FROM source_reviewed_publications WHERE revision IN (?,?)",
                                 (stamp["revision"],current["revision"])))
        return rows=={stamp["revision"]:stamp["ledger_sha256"],current["revision"]:current["sha256"]}
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
        return False


def due(home,report):
    if not verified(home,report,history=True):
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
pkg.__path__[:]=sys.argv[2:-1]
from creeperman.d140.common import decode,require,sha
expected=decode((lib.parent/'program.json').read_bytes())
require(all(k.isidentifier() and sha(lib/(k+'.py'))==v for k,v in expected.items()),'changed worker')
sys.path.insert(0,str(lib))
creeperman.__path__.insert(0,str(lib))
from growth_checkpoint import checkpoint
report=checkpoint(persist=True,scratch=Path(sys.argv[-1]))
print(report['revision'],report['export']['verified'])
"""
        paths=[str(Path(p).resolve()) for p in pkg.__path__]
        require(paths[0]==str((home/"lib").resolve()),"wrong station library")
        base=Path(pkg.__file__).resolve().parents[2]
        before=time.monotonic()
        # Keep lifetime ownership in the parent even if a slow export is killed.
        with TemporaryDirectory(prefix="audit-",dir=home) as work:
            proc=subprocess.run([sys.executable,"-IB","-c",code,str(base),*paths,work],
                                timeout=1800,check=False,capture_output=True,text=True)
        if proc.returncode:
            # Only expose known failure classes, never row data, paths or identifiers.
            message=next((name for name in ("station scan predates latest publication",
                "publication advanced","different checkpoint snapshots","publication changed or program advanced",
                "first publication not unique","missing or reweighted first credit","unbound delivery times",
                "published keys absent from reviewed file","station credit missing from publication",
                "station and publication disagree","publication count mismatch","different review authority",
                "quarantine leaked to main","quarantine ledger mismatch") if name in proc.stderr), "audit error")
            if proc.returncode<0:
                message=f"audit worker terminated by signal {-proc.returncode}"
            elif message=="audit error":
                import re
                loc=re.findall(r'/(\w+\.py)", line (\d+), in ',proc.stderr)
                if loc:
                    message+=" at "+":".join(loc[-1])
            raise ValueError(message)
        save(home/"checkpoint-status.json",dict(at=time.time(),elapsed=time.monotonic()-before,
             revision=int(proc.stdout.split()[-2]),verified=int(proc.stdout.split()[-1])),replace=True)
