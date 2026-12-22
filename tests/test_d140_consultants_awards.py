"""Multiple editions and a single publication ledger."""
import json
import os
from pathlib import Path

import pytest

from creeperman.d140 import consultants_directory as cd, custodian_awards as ca
from test_d140_consultants_directory import release
from test_d140_custodian_awards import drain, enqueue
from test_d140_local import start, current


def propose(box, cfg, proof, cert, receipt, wanted):
    return ca.propose(box, cfg, profile="consultants", original=proof, certificate=cert,
                      receipt=receipt, reviewer="machine:creeperman.d140/" + cd.VERSION, wanted=wanted)


def test_one_decision_even_when_two_urls_are_listed(tmp_path, monkeypatch):
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path, field=b"http://firm.com/, http://firm.com/b")
    proof, cert = cd.extract(path, metadata)
    assert len(proof["rows"]) == 2
    receipt = kwargs["receipt"]
    _, cfg, box = start(tmp_path, cold=False, records=5)
    wanted = [("firm.com", 1998)]
    plan = propose(box, cfg, proof, cert, receipt, wanted)
    assert len(plan["entries"]) == 1
    with pytest.raises(ValueError):
        propose(box, cfg, proof, cert, dict(receipt, http=200), wanted)
    with pytest.raises(ValueError):
        ca.propose(box, cfg, profile="archive95", original=proof, certificate=cert,
                   receipt=receipt, reviewer="test", wanted=wanted)
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "queued"
    assert drain(box, cfg)["net"] == 1
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "settled"
    row = current(box.root)[wanted[0]]
    assert row["evidence_type"] == "historical_directory"
    assert row["evidence"]["witness"]["member_sha256"] == ed.member


@pytest.mark.skipif(not os.getenv("D140_CONSULTANTS"), reason="archived Consultants directory not mounted")
def test_three_retained_editions(tmp_path):
    root = Path(os.environ["D140_CONSULTANTS"])
    _, cfg, box = start(tmp_path, cold=False, records=256)
    expected = set()
    for ed in cd.EDITIONS:
        files = root / ed.release
        original, cert, receipt, wanted = [json.loads((files / (name + ".json")).read_bytes())
                                            for name in ("proof", "certificate", "receipt", "wanted")]
        plan = propose(box, cfg, original, cert, receipt, wanted)
        assert ca.preview(box, cfg, plan)["prospective_keys"] == len(wanted)
        assert expected.isdisjoint(map(tuple, wanted))
        expected.update(map(tuple, wanted))
        assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "queued"
    assert len(expected) == 91
    while drain(box, cfg):
        pass
    assert set(current(box.root)) >= expected
