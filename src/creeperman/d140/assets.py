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
    if base.name == "src":
        return base.parent
    # The RECORD of this installation gives the correct target even for
    # per-user installs, virtual environments and --target installations.
    # Restrict lookup to the imported package's directory. An unrelated
    # editable install elsewhere on sys.path must not supply this data.
    marker = "share/creeperman/scripts/d139/autosupply61/SHA256SUMS"
    for package in distributions(name="creeperman", path=[str(base)]):
        for path in package.files or ():
            if path.as_posix().endswith(marker):
                return Path(package.locate_file(path)).resolve().parents[3]
    raise FileNotFoundError("reinstall Creeperman with its pinned D139 release data")
