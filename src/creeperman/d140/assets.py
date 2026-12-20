"""Public D139 release resources for a fixed checkout or an installed wheel."""
from __future__ import annotations

from importlib.metadata import distribution
from pathlib import Path


def release_root():
    base = Path(__file__).resolve().parents[2]
    if base.name == "src" and (base.parent / "pyproject.toml").is_file():
        return base.parent
    # The RECORD of this installation gives the correct target even for
    # per-user installs, virtual environments and --target installations.
    package = distribution("creeperman")
    marker = "share/creeperman/scripts/d139/autosupply61/SHA256SUMS"
    for path in package.files or ():
        if path.as_posix().endswith(marker):
            return Path(package.locate_file(path)).resolve().parents[3]
    raise FileNotFoundError("reinstall Creeperman with its pinned D139 release data")
