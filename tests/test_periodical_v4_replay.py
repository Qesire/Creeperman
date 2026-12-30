"""Check the same retained bytes against the historical packet and the new wire."""
import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, edition, ref
from d140_support import config
from test_d140_periodical_lists import FIELD
from test_d140_documents import unpack
from test_d140_periodical_v3 import submit_version
from creeperman.core import canonical
from creeperman.d140 import native, ocr, replay
from creeperman.d140.common import MIB, database, decode


# Canonical result sequences emitted by the archived 0b14253 role itself.
LEGACY = {
    False: (12, "55f7692c80fdd28f10b4323e54e15be3485205d5b4a9825eaa5ff848a39cbb9d"),
    True: (14, "a97e59afb65525734cecbf86c9037802f573ffd9b20402af44b263da17c3ad53"),
}


def corpus(reviewed):
    raw = ("说明\nOther prior.org\nWebsite: alpha.org\n網址：cn.example.org\n"
           "URL: alpha.org/page/www.inside.org\n"
           "https://legit.org/page/www.also.org\nwww.also.org\n"
           "ftp://www.store.org/a\nhttps://archive.org/?ref=www.extra.org\n"
           "Email: me@nowhere.org\nhttp://fix.me.org . com/path\nhttp://fix.me.org/\n")
    return (raw + (FIELD * 2 if reviewed else "") + "\n" + " " * 2100).encode()


@pytest.mark.parametrize("reviewed", [False, True])
def test_old_wire_remains_identical_to_the_archived_worker(tmp_path, monkeypatch, reviewed):
    fleet = Documents(tmp_path)
    body = corpus(reviewed)
    source, md = edition(tmp_path, body)
    submit_version(fleet, source, monkeypatch, native.EDITION_V3)
    assert fleet.collect(md, body)["state"] == "complete"
    entry, = fleet.pending()
    assert (len(unpack(fleet)), entry["manifest"]["binding"]["result"]["sha256"]) == LEGACY[reviewed]


@pytest.mark.parametrize("reviewed", [False, True])
def test_v4_offline_replay_rejects_unjustified_changes(tmp_path, reviewed):
    body = corpus(reviewed)
    source, md = edition(tmp_path, body)
    source.update(metadata=ref(md), input=ref(body))
    metadata, original = tmp_path / "metadata", tmp_path / "original"
    metadata.write_bytes(md)
    original.write_bytes(body)
    root = tmp_path / "comparison"
    options = dict(source=source, provider="fixture", contract="fixture", output_max_bytes=MIB, transport="retained")
    result = replay.compare(root, config(tmp_path), options, original, metadata=metadata,
                            periodical_pages=tmp_path / "pages")
    assert result["v3_result_sha256"] == LEGACY[reviewed][1]
    assert result["production_contribution"] == "0" and result["repaired_references"] == 1
    assert result["labelled_addresses"] == 2 and result["nested_web_hosts"] == 4
    assert result["independently_printed"] == 1
    with database(root / "frontier/frontier.sqlite") as db:
        task = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
    labels = ocr.load_labels()[1]
    ordered = (root / "reconstructed" / (result["result"]["sha256"] + ".jsonl")).read_bytes().splitlines(True)
    forged = tmp_path / "changed.jsonl"
    swapped = [decode(x) for x in ordered]
    swapped[0]["record"], swapped[1]["record"] = swapped[1]["record"], swapped[0]["record"]
    raw = b"".join(ordered)
    for changed in (raw.replace(b"Website: alpha.org", b"Website: other.org"),
                    raw.replace(b'"publication_year":1999', b'"publication_year":1998', 1),
                    b"".join(canonical(v) for v in swapped), b"".join(ordered[:-1]), raw + ordered[-1]):
        assert changed != raw
        forged.write_bytes(changed)
        with pytest.raises(ValueError, match="V4 differs"):
            replay._compare_ocr_v4(root / "parser.jsonl", forged, task, root / "inputs", labels)
