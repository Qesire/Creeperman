"""Synthetic UKWA host linkage, from a retained gzip through the real authority writer."""
import gzip
import json
from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import custodian_awards as ca
from creeperman.d140.common import Limits, decode, fingerprint, save, wire
from test_d140_cloud import setup_controller
from test_d140_custodian_awards import JISC, acquired, drain, enqueue, settled
from test_d140_local import current, start


URL = "https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/host-linkage.tsv.gz"
PREFIX = b"2004|alpha.com|www.beta.org\t1\r\n"
# The native JISC parser trims fields. The proof must retain their original bytes.
EDGE = b" 1999 |Alpha.com|www.beta.org\t3\r\n"
REVERSE = b"1999|www.beta.org|alpha.com\t5\n"
OTHER = b"1997 |omitted.com|alpha.com\t7\n"
GRAPH = PREFIX + EDGE + REVERSE + OTHER
EXPECTED = {
    ("alpha.com", 1999): ("source", 2, 3),
    ("www.beta.org", 1999): ("target", 2, 3),
    ("alpha.com", 1997): ("target", 4, 7),
}


def _archive(root, graph=GRAPH):
    raw = gzip.compress(graph, mtime=0)
    path = root / "host-linkage.tsv.gz"
    path.write_bytes(raw)
    return path, acquired(raw, URL)


def _facts(rows):
    return {key: (row["evidence"]["graph_role"], row["parser_record_line"], row["evidence"]["link_count"])
            for key, row in rows.items()}


def test_narrow_gzip_proof_matches_direct_jisc_and_survives_source_release(tmp_path):
    _, cfg, box = start(tmp_path / "direct", cold=False, records=3)
    direct = acquired(GRAPH, JISC)
    small = ca.propose(box, cfg, profile="jisc", original=GRAPH, receipt=direct,
                       reviewer="graph operator", wanted=set(EXPECTED))
    enqueue(box, cfg, small, direct)
    assert drain(box, cfg)["net"] == 3
    reference = _facts(current(box.root))
    assert reference == EXPECTED

    _, cfg, box = start(tmp_path / "selected", cold=False, records=3)
    # Scale down the packet ceiling, keeping the original larger than it.
    box.limits = Limits(compressed=4096, records=3)
    tail = b"".join(f"2000|left-{i}.org|right-{i}.com\t1\n".encode() for i in range(1500))
    source, receipt = _archive(tmp_path, GRAPH + tail)
    assert receipt["bytes"] > box.limits.compressed
    with pytest.raises(ca.ResearchOnly):
        ca.propose(box, cfg, profile="jisc", original=source, receipt=receipt, reviewer="graph operator")
    proof, cert = ca.extract_jisc(source, receipt, set(EXPECTED), limits=box.limits)
    assert len(wire(proof)) <= box.limits.compressed and cert["proof_sha256"] == fingerprint(proof)
    assert proof["expanded"] == len(GRAPH + tail)
    assert [(row["line"], row["offset"], row["raw"], row["roles"]) for row in proof["rows"]] == [
        (2, len(PREFIX), EDGE.hex(), ["source", "target"]),
        (4, len(PREFIX + EDGE + REVERSE), OTHER.hex(), ["target"]),
    ]
    source.unlink()
    plan = ca.propose(box, cfg, profile="jisc", original=proof, certificate=cert,
                      receipt=receipt, reviewer="graph operator")
    preview = ca.preview(box, cfg, plan)
    assert preview["qualified"] == preview["prospective_keys"] == 3
    for _ in range(2):
        assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "queued"
    assert not current(box.root)
    assert drain(box, cfg)["net"] == 3
    rows = current(box.root)
    assert _facts(rows) == reference
    assert len({row["evidence_id"] for row in rows.values()}) == 3
    for (hostname, year), row in rows.items():
        evidence = row["evidence"]
        assert row["source_sha256"] == receipt["sha256"] and row["source_url"] == URL
        assert row["evidence_type"] == "historical_graph" and row["original_url"] is None
        assert row["record_locator"] == f'line:{row["parser_record_line"]}'
        assert row["date_semantics"] == "source_capture_year" and evidence["graph_crawl_year"] == year
        assert evidence[evidence["graph_role"] + "_hostname"] == hostname
        assert evidence["link_count_unit"] == "linking_urls"
    assert settled(box, plan)["new_count"] == 3 and not drain(box, cfg)
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "settled"
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 0 and not drain(box, cfg)


def test_jisc_proposal_and_approval_require_the_independent_certificate(tmp_path):
    _, cfg, box = start(tmp_path, cold=False, records=3)
    source, receipt = _archive(tmp_path)
    proof, cert = ca.extract_jisc(source, receipt, set(EXPECTED))
    args = dict(profile="jisc", original=proof, receipt=receipt, reviewer="graph operator")
    changed = dict(cert, proof_sha256="0"*64)
    for invalid in (None, changed):
        with pytest.raises(ValueError):
            ca.propose(box, cfg, certificate=invalid, **args)
    plan = ca.propose(box, cfg, certificate=cert, **args)
    for invalid in (None, changed):
        with pytest.raises(ValueError):
            enqueue(box, cfg, plan, receipt, certificate=invalid)
    for key, value in (("line", 3), ("offset", 1), ("raw", REVERSE.hex()), ("roles", ["target"])):
        altered = deepcopy(plan)
        altered["material"]["extract"]["rows"][0][key] = value
        with pytest.raises(ValueError):
            ca.preview(box, cfg, altered)
    assert not ca.next_request(box) and not current(box.root)


def test_jisc_rejects_unbound_origin_receipt_or_missing_host_year(tmp_path):
    source, receipt = _archive(tmp_path)
    for change in (dict(url=URL.replace("www.webarchive.org.uk", "example.org")),
                   dict(url=URL.replace("ukwa.ds.2", "ukwa.ds.1")), dict(url=URL + "?copy=1"),
                   dict(sha256="0"*64), dict(bytes=receipt["bytes"] + 1), dict(http=206)):
        with pytest.raises(ValueError):
            ca.extract_jisc(source, {**receipt, **change}, set(EXPECTED))
    for wanted in (set(), {("beta.org", 1999)}, {("alpha.com", 1998)}, {("alpha.com", 2004)}):
        with pytest.raises(ValueError):
            ca.extract_jisc(source, receipt, wanted)


@pytest.mark.parametrize("truncated", [True, False])
def test_jisc_verifies_the_gzip_trailer_even_after_all_selected_keys(tmp_path, truncated):
    source, _ = _archive(tmp_path, GRAPH + REVERSE * 5000)
    raw = source.read_bytes()
    # Match the receipt to the damaged file so the gzip check itself must fail.
    damaged = raw[:-4] if truncated else raw[:-8] + bytes([raw[-8] ^ 1]) + raw[-7:]
    source.write_bytes(damaged)
    with pytest.raises(ValueError):
        ca.extract_jisc(source, acquired(damaged, URL), set(EXPECTED))


def test_jisc_cli_extract_compile_preview_and_authorize_without_the_volume(tmp_path, capsys):
    controller, _, _, _ = setup_controller(tmp_path)
    source, receipt = _archive(tmp_path)
    copy, selection = tmp_path / "copy.json", tmp_path / "selection.json"
    proof, cert, proposal = (tmp_path / name for name in ("rows.json", "certificate.json", "plan.json"))
    save(copy, receipt)
    save(selection, {"keys": sorted(EXPECTED)})
    config = ["--config", str(tmp_path / "node.json")]
    trusted = ["--receipt", str(copy), "--certificate", str(cert)]
    capsys.readouterr()
    ca.main(["extract-jisc", "--source", str(source), "--selection", str(selection), "--out", str(proof), *trusted])
    extracted = json.loads(capsys.readouterr().out)
    assert extracted["rows"] == 2 and extracted["proof"] == fingerprint(decode(proof.read_bytes()))
    source.unlink()
    ca.main([*config, "compile", "--profile", "jisc", "--source", str(proof), "--out", str(proposal),
             "--reviewer", "graph operator", *trusted])
    created = json.loads(capsys.readouterr().out)
    ca.main([*config, "preview", "--proposal", str(proposal)])
    preview = json.loads(capsys.readouterr().out)
    assert preview["approval"] == created["approval"] and preview["prospective_keys"] == 3
    ca.main([*config, "approve", "--proposal", str(proposal), "--expected", preview["approval"], *trusted])
    assert json.loads(capsys.readouterr().out)["state"] == "queued"
    assert not set(EXPECTED).intersection(current(controller.root))
    assert ca.drain(controller.inbox, controller.settings, fence=controller.fence)["net"] == 3
    assert set(EXPECTED) <= set(current(controller.root))
