import gzip
import runpy
from pathlib import Path

import pytest

from creeperman.core import audit_binding, canonical

pytest.importorskip("duckdb")
ROOT = Path(__file__).resolve().parents[1]
make = runpy.run_path(str(ROOT / "examples/make_fixture.py"))["make"]
pilot_module = runpy.run_path(str(ROOT / "scripts/edge_transfer_pilot.py"))


def test_exact_transfer_preserves_every_witness_and_rechecks_current_ledger(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "fixture")
    ledger = tmp_path / "ledger"
    ledger.write_bytes(b"")
    a = tmp_path / "a.cdxj"
    rows = [
        b'- 19960101000000 {"url":"http://example.com/"}\r\n',
        b'\r',
        b'- 19970101000000 {"url":"http://example.com/"}\n',
        b'- 19970102000000 {"url":"http://example.com/other"}',
    ]
    a.write_bytes(b"".join(rows))
    b = tmp_path / "b.cdxj"
    b.write_bytes(rows[2] + b'- 19970103000000 {"url":"http://www.example.com/"}\n')
    packed, count = pilot_module["requested_rows"](a, {(1997, "example.com")})
    assert count == 2
    assert gzip.decompress(packed) == b"3\t" + rows[2] + b"4\t" + rows[3]
    run = pilot_module["pilot"]
    args = ([a, b], baseline, audit, model, ledger)
    result = run(*args)
    assert result == run(*args)
    assert result["unique_requested_keys"] == 2
    assert [r["requested_rows"] for r in result["shards"]] == [2, 2]
    assert result["qualified_new_eed"] is None
    binding, _ = audit_binding(audit, model)
    ledger.write_bytes(canonical(dict(hostname="example.com", year=1997, authority=binding["id"],
                                      validation_status="verified_web_year")))
    updated = run(*args)
    assert updated["reviewed_sha256"] != result["reviewed_sha256"]
    assert updated["unique_requested_keys"] == 1
    assert [r["requested_rows"] for r in updated["shards"]] == [0, 1]


def test_partial_or_duplicate_input_cannot_yield_a_successful_report(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "fixture")
    ledger = tmp_path / "ledger"
    ledger.write_bytes(b"")
    source = tmp_path / "shard"
    source.write_bytes(b'- 19970101000000 {"url":"http://example.com/"}\ncorrupt row\n')
    with pytest.raises(ValueError, match="line 2"):
        pilot_module["pilot"]([source], baseline, audit, model, ledger)
    source.write_bytes(b'')
    with pytest.raises(ValueError, match="duplicate shard content"):
        pilot_module["pilot"]([source, source], baseline, audit, model, ledger)


def test_ledger_update_during_transfer_invalidates_reply(tmp_path, monkeypatch):
    baseline, audit, model, _ = make(tmp_path / "fixture")
    ledger = tmp_path / "ledger"
    ledger.write_bytes(b"")
    source = tmp_path / "shard"
    source.write_bytes(b'- 19970101000000 {"url":"http://example.com/"}\n')
    original = pilot_module["requested_rows"]

    def advance_ledger(path, wanted):
        result = original(path, wanted)
        binding, _ = audit_binding(audit, model)
        ledger.write_bytes(canonical(dict(hostname="example.com", year=1997, authority=binding["id"],
                                          validation_status="verified_web_year")))
        return result

    run = pilot_module["pilot"]
    monkeypatch.setitem(run.__globals__, "requested_rows", advance_ledger)
    with pytest.raises(ValueError, match="ledger changed"):
        run([source], baseline, audit, model, ledger)
