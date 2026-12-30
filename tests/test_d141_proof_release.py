import hashlib
from pathlib import Path
import runpy

import pytest


def test_projection_before_release():
    live = runpy.run_path(str(Path(__file__).resolve().parents[1]/"scripts/d140/activate_annual.py"))
    check = live["proof_deployment"]
    files = {k:k for k in ("discovery_policy","source_review","source_settlement")}
    pins = {k:hashlib.sha256(v.encode()).hexdigest() for k,v in files.items()}
    audit = dict(schema="d141.offline-evidence-precheck.v1", modules=pins, duplicate_publish=False,
                 membership=123, first_credit_sha256="e"*64, new_income=0, controller_revision=42,
                 simulated_revision=43, audit_revision=38, simulated_replacements=1,
                 quarantine_keys=4, still_held=3, no_longer_held=1)
    assert check(files,audit)["hashes"] == pins
    for bad in (dict(new_income=1), dict(audit_revision=43), dict(no_longer_held=2),
                dict(simulated_revision=42),dict(duplicate_publish=True),dict(membership=0)):
        with pytest.raises(ValueError):
            check(files,dict(audit,**bad))
    with pytest.raises(ValueError):
        check(dict(files,source_review="new"),audit)
