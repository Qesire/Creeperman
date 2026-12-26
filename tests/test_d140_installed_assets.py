"""Exercise pip --target's relocated data and a conventional prefix independently."""

import zipfile

import pytest

from creeperman.core import sha
from creeperman.d140 import assets, deployment

MARKER = "share/creeperman/scripts/d139/autosupply61/SHA256SUMS"


def distribution(target, prefix, monkeypatch):
    metadata = target / "creeperman-0.2.0.dist-info"
    metadata.mkdir(parents=True)
    (metadata / "METADATA").write_text("Name: creeperman\nVersion: 0.2.0\n", encoding="utf8")
    (metadata / "RECORD").write_text(prefix + MARKER + ",,\n", encoding="utf8")
    monkeypatch.setattr(assets, "__file__", str(target / "creeperman/d140/assets.py"))


@pytest.mark.parametrize("layout", ["installed", "src", "Lib/site-packages"])
def test_target_owns_adjacent_assets_even_with_stale_record(tmp_path, monkeypatch, layout):
    target = tmp_path / "base" / layout
    distribution(target, "../../", monkeypatch)
    ancestor = target.parent.parent / MARKER
    ancestor.parent.mkdir(parents=True)
    ancestor.write_bytes(b"another installation")
    adjacent = target / MARKER
    adjacent.parent.mkdir(parents=True)
    adjacent.write_bytes(b"this installation")
    assert assets.release_root() == target / "share/creeperman"
    adjacent.unlink()
    with pytest.raises(FileNotFoundError, match="incomplete"):
        assets.release_root()


@pytest.mark.parametrize("prefix", [None, "other-"])
def test_adjacent_data_requires_an_exact_record_declaration(tmp_path, monkeypatch, prefix):
    target = tmp_path / "target"
    distribution(target, prefix or "", monkeypatch)
    if prefix is None:
        (target / "creeperman-0.2.0.dist-info" / "RECORD").unlink()
    adjacent = target / MARKER
    adjacent.parent.mkdir(parents=True)
    adjacent.write_bytes(b"unbound data")
    with pytest.raises(FileNotFoundError, match="reinstall"):
        assets.release_root()


def test_prefix_record_and_wheel_cover_the_release_data(tmp_path, monkeypatch):
    target = tmp_path / "Lib/site-packages"
    distribution(target, "../../", monkeypatch)
    shared = tmp_path / MARKER
    shared.parent.mkdir(parents=True)
    shared.write_bytes(b"release")
    assert assets.release_root() == tmp_path / "share/creeperman"
    worker = target / "creeperman/d140/worker.py"
    worker.parent.mkdir(parents=True)
    worker.write_bytes(b"# fixture")
    archive = tmp_path / "fixture.whl"
    with zipfile.ZipFile(archive, "x") as z:
        z.write(worker, "creeperman/d140/worker.py")
        z.write(shared, "creeperman-0.2.0.data/data/" + MARKER)
    assert deployment.check_wheel(archive, sha(archive), package=target / "creeperman") == 1
    shared.write_bytes(b"same path but different bytes")
    with pytest.raises(ValueError, match="release asset"):
        deployment.check_wheel(archive, sha(archive), package=target / "creeperman")
