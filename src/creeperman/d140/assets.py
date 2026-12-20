"""Public D139 release resources for a fixed checkout or an installed wheel."""
from __future__ import annotations

from importlib.metadata import distributions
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
    # pip --target relocates share/ next to the package, but on Windows its RECORD
    # may still contain ../../share from the staging prefix. Never prefer a similarly
    # named directory in an ancestor over this distribution's adjacent data files.
    marker = "share/creeperman/scripts/d139/autosupply61/SHA256SUMS"
    for package in distributions(name="creeperman", path=[str(base)]):
        for path in package.files or ():
            if path.as_posix().endswith(marker):
                adjacent = base / marker
                if (base / "share/creeperman").is_dir():
                    if not adjacent.is_file() or adjacent.is_symlink():
                        raise FileNotFoundError("incomplete local D139 release data")
                    return adjacent.parents[3]
                installed = Path(package.locate_file(path)).resolve()
                if installed.is_file():
                    return installed.parents[3]
    raise FileNotFoundError("reinstall Creeperman with its pinned D139 release data")
