"""D140 may rebuild transient SQL tables but cannot lose the proof or change policy identity."""
import pytest

from creeperman.d140 import local, policies
from creeperman.d140.common import decode, fingerprint
from d140_document_support import Documents, edition, ref, source
from d140_support import cdx
from test_d140_local import start, current


def collected(tmp_path, fmt="periodical", raw=None):
    _, cfg, inbox = start(tmp_path, cold=False, records=256)
    cfg["pool_policies"] = True
    f = Documents(tmp_path / "cloud", limits=inbox.limits)
    if fmt == "periodical":
        raw = raw or b"Before https://one.com/ after www.new.com and http://two.org/info\n" + b" " * 2200
        task, metadata = edition(f.root, raw)
        f.submit(task)
        result = f.collect(metadata, raw)
    else:
        raw = raw or (b"No hostname here." if fmt == "text" else cdx("new.com"))
        f.submit(source(fmt))
        result = f.collect(raw)
    assert result["state"] == "complete"
    cfg["source_review"]["rules"][0]["input_sha256"] = ref(raw)["sha256"]
    inbox.pull(f.central, {"w": f.box})
    r = local.consume(inbox, cfg, processes=1)
    assert len(r["batches"]) == 1
    row = r["batches"][0]
    return cfg, inbox, inbox.root / "reviews" / row["batch_id"] / row["review_version"] / "prepared.json"


@pytest.mark.parametrize("fmt", ["text", "periodical", "cdxj"])
def test_packet_materializes_the_same_full_signed_manifest(tmp_path, fmt):
    cfg, inbox, path = collected(tmp_path, fmt)
    item = policies.load(path)
    assert decode(path.read_bytes())["full_sha256"] == fingerprint(item)
    assert not path.with_name("review.manifest.json").exists()
    assert not list(path.parent.glob("*.sqlite*"))
    assert set(current(inbox.root)) == ({("new.com", 1999)} if fmt == "cdxj" else set())
    known = policies.snapshot(item["review"]["review_policy"])
    assert local._item(path, known=known)["review"] == item["review"]
    assert not local.consume(inbox, cfg, processes=1)["batches"]
    key = item["review"]["policy_sha256"]
    policies.reference(inbox.root / "policies", key).write_bytes(b"{}\n")
    with pytest.raises(ValueError):
        local._item(path, known=known)


def test_nested_policy_name_never_changes_bytes(tmp_path):
    _, _, path = collected(tmp_path, "text")
    item = policies.load(path)
    item["nested"] = {"review_policy": None}
    assert policies.compact(item)[0]["full_sha256"] == fingerprint(item)
