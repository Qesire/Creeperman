"""Public D139 release resources for a fixed checkout or an installed wheel."""
from __future__ import annotations

import csv
from importlib.metadata import distributions
from io import StringIO
from pathlib import Path


def release_root():
    base = Path(__file__).resolve().parents[2]
    if base.is_file():
        # Parser Factory freezes the Python engine into a zip without any
        # release data. Keep imports usable inside it and never look up
        # the host installation's TLDs, scripts or policy by accident.
        return base
    if base.name == "src" and not (base / "share/creeperman").is_dir():
        return base.parent
    # pip --target can leave ../../share in RECORD after relocating share/
    # next to the package. Some Python versions filter missing paths out of
    # Distribution.files. Check the declaration before resolving its location.
    marker = "share/creeperman/scripts/d139/autosupply61/SHA256SUMS"
    for package in distributions(name="creeperman", path=[str(base)]):
        record = package.read_text("RECORD")
        if not record:
            continue
        for row in csv.reader(StringIO(record)):
            if not row:
                continue
            path = row[0].replace("\\", "/")
            if path != marker and not path.endswith("/" + marker):
                continue
            adjacent = base / marker
            if (base / "share/creeperman").is_dir():
                if not adjacent.is_file() or adjacent.is_symlink():
                    raise FileNotFoundError("incomplete local D139 release data")
                return adjacent.parents[3]
            installed = Path(package.locate_file(path)).resolve()
            if installed.is_file():
                return installed.parents[3]
    raise FileNotFoundError("reinstall Creeperman with its pinned D139 release data")
