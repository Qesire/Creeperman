"""Offline wheel layout regression, including sites with an editable checkout also installed."""
import csv
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest


@pytest.mark.parametrize("layout_name", ["venv", "target", "relocated"])
def test_release_data_is_shared_by_discovery_ocr_and_review(tmp_path, layout_name):
    # Exercise data-files and RECORD paths without pip, network or a build environment.
    repo = Path(__file__).resolve().parents[1]
    layout = tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["setuptools"]
    prefix = tmp_path / "installed package"
    site = prefix if layout_name != "venv" else prefix / "lib/python3/site-packages"
    shutil.copytree(repo / "src/creeperman", site / "creeperman", ignore=shutil.ignore_patterns("__pycache__"))
    info = site / "creeperman-0.2.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text("Name: creeperman\nVersion: 0.2.0\n", encoding="ascii")
    with (info / "RECORD").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        for directory, paths in layout["data-files"].items():
            folder = prefix / directory
            folder.mkdir(parents=True, exist_ok=True)
            for name in paths:
                file = folder / Path(name).name
                shutil.copyfile(repo / name, file)
                recorded = Path(os.path.relpath(file, site)).as_posix()
                if layout_name == "relocated":
                    # pip --target can retain paths relative to its vanished
                    # staging prefix. No unrelated ancestor installation exists.
                    recorded = "../../" + recorded
                    assert not (site / recorded).exists()
                writer.writerow([recorded, "", ""])

    result = subprocess.run([sys.executable, "-I", "-B", "-c", """
import sys
from pathlib import Path
site, prefix = map(Path, sys.argv[1:])
sys.path.insert(0, str(site))
from creeperman import source_review
from creeperman.d140 import ocr, periodical
root = prefix / 'share/creeperman'
assert Path(source_review.__file__).parent == site / 'creeperman'
assert periodical.generator().REFERENCE112 and len(ocr.load_labels()[1]) == 1435
assert source_review.DEFAULT_TLDS == root / 'config/iana_tlds_2026-12-02.txt'
for damaged in (False, True):
    if damaged:
        source_review.DEFAULT_TLDS.write_bytes(b'COM\\n')
    review = source_review.ReviewContext({}, prefix, prefix / ('cache-' + str(damaged)))
    try:
        assert len(review.tlds) == (0 if damaged else 1435)
        if damaged:
            assert 'hostname_semantics_unavailable: TLD snapshot digest mismatch' in review.diagnostics
    finally:
        review.close()
""", str(site.resolve()), str(prefix.resolve())], cwd=tmp_path, capture_output=True, timeout=60, check=False)
    assert result.returncode == 0, result.stderr.decode(errors="replace")
