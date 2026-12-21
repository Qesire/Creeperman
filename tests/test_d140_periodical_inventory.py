import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ia_metadata
from d140_periodical_support import witness

from creeperman.d140.common import database, fingerprint, wire


@pytest.mark.parametrize("paired", [False, True])
def test_verified_inventory_cannot_dispatch_or_inject_http_permissions(tmp_path, monkeypatch, paired):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from audit_periodical_inventory import match, scan
    from read_periodical_unread import snapshot

    fleet = Documents(tmp_path)
    original = witness(tmp_path)
    task, = fleet.submit(original)["created"]
    with database(fleet.central.path, write=True) as db:
        ed = original["edition"]
        db.execute("""INSERT INTO discovery_attempts(attempt_id,lane,reported,url_sha256)
                      VALUES('example','periodical',10,?)""", (fingerprint(ed["query_url"]),))
        db.execute("INSERT INTO discovery_responses VALUES('example',?,120)", (ed["query_sha256"],))
        db.execute("""UPDATE tasks SET description=json_set(description,'$.edition.query_attempt','example')
                      WHERE task_id=?""", (task,))
    root, out = tmp_path / "old", tmp_path / "inventory"
    root.mkdir()
    with closing(sqlite3.connect(root / "source-ledger.sqlite3")) as db:
        db.execute("CREATE TABLE issues(id TEXT PRIMARY KEY)")
    body = b"Weekly news http://www.example.org/\n"
    raw = ia_metadata("issue-1999", "Weekly", body, date="1-Jun-1999")

    def retain(name, data, url):
        (root / name).write_bytes(data)
        (root / (name + ".json")).write_bytes(wire({
            "url": url, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}))

    retain("issue-1999.meta", raw, "https://archive.org/metadata/issue-1999")
    if paired:
        retain("issue-1999.ocr", body, "https://archive.org/download/issue-1999/issue_djvu.txt")
    scan(root, out)
    keys = out / ("pair-keys.gz" if paired else "lookup-keys.gz")
    response = snapshot(fleet.central.path, keys)
    assert response["task_counts"] == {"unread": 1}
    local = out / "gcp.json"
    local.write_bytes(wire(response))
    row, = match(root, out, local)["entries"]
    assert row["v1"] == "periodical_publication_date_invalid" and row["v2"] == "ocr_selected"
    assert row["route"] == ("offline_pair_only" if paired else "existing_task_only")
    assert row["http_reuse_authorized"] is False
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    (root / "issue-1999.meta").write_bytes(raw[::-1])
    with pytest.raises(ValueError, match="receipt_mismatch"):
        match(root, out, local)
