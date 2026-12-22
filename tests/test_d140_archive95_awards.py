"""Verify retained archive proposals end-to-end through the single writer."""
import json
import os
from pathlib import Path

import pytest

from creeperman.d140 import archive95_directory as ar, custodian_awards as ca
from test_d140_archive95_directory import release
from test_d140_custodian_awards import drain, enqueue
from test_d140_local import start, current


def check(tmp_path, proof, cert, receipt, wanted):
    _, cfg, box = start(tmp_path, cold=False, records=20)

    def compile_plan(r, profile="archive95"):
        return ca.propose(box, cfg, profile=profile, original=proof, certificate=cert,
                          receipt=r, reviewer="test", wanted=wanted)

    with pytest.raises(ValueError):
        compile_plan(dict(receipt, http=200))
    with pytest.raises(ValueError):
        compile_plan(receipt, "boardwatch")
    with pytest.raises(ValueError):
        compile_plan(dict(receipt, inventory_id="f" * 32))
    with pytest.raises(ValueError):
        compile_plan(dict(receipt, sha256="1" * 64))

    plan = compile_plan(receipt)
    assert ca.preview(box, cfg, plan)["prospective_keys"] == len(wanted)
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, dict(receipt, inventory_sha1="3" * 40), certificate=cert)
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "queued"
    assert drain(box, cfg)["net"] == len(wanted)
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "settled"
    assert not drain(box, cfg)
    rows = current(box.root)
    for host, year in wanted:
        row = rows[host, year]
        assert row["evidence"]["witness"]["metadata_receipt"] == receipt["inventory_id"]
        assert row["verification_receipt"]["sha256"] == receipt["sha256"]
        assert "http" not in row["verification_receipt"]


def test_verified_archive_credit_and_replay(tmp_path, monkeypatch):
    path, metadata, inspected = release(tmp_path, monkeypatch)
    wanted = [("www.town.com", 1997)]
    proof, cert = ar.extract(path, metadata, inspected, wanted=wanted)
    check(tmp_path, proof, cert, ar.receipt(metadata, inspected), wanted)


@pytest.mark.skipif(not os.getenv("D140_RETAINED_ARCHIVE95"), reason="archive certificate unavailable")
def test_real_certificate(tmp_path):
    root = Path(os.environ["D140_RETAINED_ARCHIVE95"])
    check(tmp_path, *(json.loads((root / (name + ".json")).read_bytes())
                      for name in ("proof", "certificate", "receipt", "wanted")))
