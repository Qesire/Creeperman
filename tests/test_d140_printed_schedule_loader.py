"""Rotation pins the scheduler only. Proof stays with the selected writer."""
import hashlib
from pathlib import Path
import runpy

import pytest


def test_schedule_loader_pins_execution_and_keeps_writer(tmp_path):
    from creeperman.d140 import printed_sites

    script = Path(__file__).resolve().parents[1] / "scripts/d140/attach_periodicals.py"
    install = runpy.run_path(str(script))["schedule_loader"]
    source = "from . import printed_sites\ndef run(home): return printed_sites, home\n"
    digest = hashlib.sha256(source.encode()).hexdigest()
    with pytest.raises(ValueError):
        install(tmp_path, source, "0" * 64)
    init = install(tmp_path, source, digest)
    assert init == install(tmp_path, source, digest)
    ns = {"Path": Path}
    exec(init, ns)
    assert ns["run"](tmp_path) == (printed_sites, tmp_path)
    module, = tmp_path.glob("printed-schedule-*.py")
    module.write_bytes(b"raise AssertionError()")
    with pytest.raises(ValueError):
        exec(init, {"Path": Path})
    with pytest.raises(ValueError):
        install(tmp_path, source, digest)
