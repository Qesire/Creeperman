"""Validate the automatic search, publisher admission and settlement code before installation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from xml.etree import ElementTree

ROOT=Path(__file__).resolve().parents[2]
AUXILIARY={"growth_checkpoint":"scripts/d140/growth_checkpoint.py",
           "frozen_reconciliation":"scripts/d140/frozen_reconciliation.py",
           "competition_export":"src/creeperman/competition_export.py",
           "competition_replay":"src/creeperman/competition_replay.py"}
MODULES=("proposal_overlap","directory_checkpoint","directory_station","directory_fresh","directory_forager","directory_found","directory_engine",
         "directory_validation","directory_peers","directory_outcomes","directory_exploration","directory_search","publisher_directories","adminet_directory",
         "directory_pattern","historical_review","directory_feedback","directory_attribution","directory_edition_flow",
         "directory_editions","directory_rulebook","webwatch_directory")
TESTS=("proposal_overlap","directory_checkpoint","directory_validation","directory_peers","outcomes","adminet_directory","factory","date_scope","search_delivery","directory_attribution","edition_flow","directory_rulebook","directory_growth",
       "directory_feed","directory_registry","directory_stock","directory_watch","edition_awards","edition_hour",
       "directory_direct","webwatch_directory")


def normalized(path):
    return hashlib.sha256(path.read_bytes().replace(b"\r\n",b"\n")).hexdigest()


def proof(files):
    return ({m:normalized(ROOT/"src/creeperman/d140"/(m+".py")) for m in MODULES} | {k:normalized(ROOT/v) for k,v in AUXILIARY.items()},
            {f:normalized(ROOT/f) for f in files})


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt",type=Path)
    args=parser.parse_args()
    if args.receipt.exists():
        raise FileExistsError("Use a new qualification receipt")
    files=["tests/test_d140_"+name+".py" for name in TESTS]
    files.append("tests/test_competition_export.py")
    before=proof(files)
    env=dict(os.environ,PYTHONDONTWRITEBYTECODE="1",
             PYTHONPATH=os.pathsep.join(filter(None,(str(ROOT/"src"),os.environ.get("PYTHONPATH")))))
    env.pop("PYTEST_ADDOPTS",None)
    with TemporaryDirectory() as tmp:
        report=Path(tmp)/"cases.xml"
        subprocess.run([sys.executable,"-B","-m","pytest","-q","--disable-warnings",
                        "--junitxml",str(report),"--basetemp",str(Path(tmp)/"suite"),"-p","no:cacheprovider",*files],cwd=ROOT,env=env,check=True)
        tests=ElementTree.parse(report).findall(".//testcase")
        if (any(t.find(tag) is not None for t in tests for tag in ("skipped","error","failure"))
            or not all(any(t.get("classname","").endswith(Path(f).stem) for t in tests) for f in files)
            or before!=proof(files)):
            raise ValueError("Changed inputs or missing checks")
    manifest=json.dumps(before[0],sort_keys=True)+"\n"
    data=dict(schema="d140.station-qualification.v1",tests=len(tests),program=before[0],
              suites=before[1],pin=hashlib.sha256(manifest.encode()).hexdigest())
    with args.receipt.open("x",encoding="utf8") as out:
        json.dump(data,out,sort_keys=True)
    print("Station SHA256",data["pin"])


if __name__=="__main__":
    main()
