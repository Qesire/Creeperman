"""Run deterministic directory release checks from a checkout.

Usage: python scripts/d140/qualify_editions.py /new/path/qa.json
Use an environment containing pytest and the D140 dependencies. No controller,
network requests to providers, credentials or production ledger are needed.
"""
from pathlib import Path
import argparse
import os
import subprocess
import sys
from tempfile import TemporaryDirectory
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[2]
SUITES = ("directory_rulebook","edition_flow","directory_bot","directory_direct",
          "site_awards","philweb_directory","watch_retained","adminet_directory",
          "botany_directory","proposal_overlap")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output",type=Path)
    args = parser.parse_args()
    sys.path.insert(0,str(ROOT/"src"))
    from creeperman.d140.common import fingerprint, require, save, sha
    from creeperman.d140.directory_rulebook import manifest
    tests = [f"tests/test_d140_{key}.py" for key in SUITES]
    def snapshot():
        return dict(program=manifest(),suites={name:sha(ROOT/name) for name in tests})
    before = snapshot()
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1",
               PYTHONPATH=os.pathsep.join(filter(None,(str(ROOT/"src"),os.environ.get("PYTHONPATH")))))
    env.pop("PYTEST_ADDOPTS",None)
    with TemporaryDirectory() as work:
        xml = Path(work)/"result.xml"
        subprocess.run([sys.executable,"-B","-m","pytest","-q","--disable-warnings",
                        "-p","no:cacheprovider","--junitxml",str(xml),*tests],
                       cwd=ROOT,env=env,check=True)
        cases = ElementTree.parse(xml).findall(".//testcase")
        require(cases and not any(c.find(tag) is not None for c in cases
                                for tag in ("failure","error","skipped")),"incomplete checks")
        require(all(any(c.get("classname","").endswith(Path(t).stem) for c in cases)
                    for t in tests),"suite not executed")
    require(snapshot()==before,"rule or test changed during qualification")
    pin = fingerprint(before["program"])
    qa = dict(schema="d140.directory-qa.v1",rule_pin=pin,checked=len(cases),**before)
    save(args.output,qa)
    print("Verified build",pin,"QA",fingerprint(qa))


if __name__=="__main__":
    main()
