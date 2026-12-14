"""Locate gitignored measured data for the tests that can use it.

``EMS_DATA_DIR`` points at a folder holding the real CSV/SQLite files (for
example the data folder of the main checkout). Without it the repo's own
``data/`` folder is used. Tests only ever open these files for reading, and
a missing file skips the test with a message naming the variable, so a skip is
never mistaken for a pass.
"""

from __future__ import annotations

import os
from pathlib import Path


ENV_VAR = "EMS_DATA_DIR"
REPO_DATA = Path(__file__).resolve().parents[1] / "data"


def data_dir(environ: dict[str, str] | None = None) -> Path:
    env = os.environ if environ is None else environ
    value = env.get(ENV_VAR)
    if value is None or not value.strip():
        return REPO_DATA
    return Path(value)


def real_data_path(name: str, environ: dict[str, str] | None = None) -> Path:
    if not name or Path(name).name != name:
        raise ValueError("name must be a bare file name")
    return data_dir(environ) / name


def skip_reason(path: Path) -> str:
    return (f"real data not present: {path} "
            f"(set {ENV_VAR} to a folder that holds it; files are only read)")
