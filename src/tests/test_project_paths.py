"""Scripts locate data/ relative to their own file; check they get it right."""

import re
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PATTERN = re.compile(r"^PROJECT_ROOT = Path\(__file__\)\.resolve\(\)\.parents\[(\d+)\]", re.M)

SCRIPTS = sorted(
    path
    for path in (REPOSITORY_ROOT / "src").rglob("*.py")
    if PATTERN.search(path.read_text(encoding="utf-8"))
)


@pytest.mark.parametrize(
    "script",
    SCRIPTS,
    ids=[path.relative_to(REPOSITORY_ROOT).as_posix() for path in SCRIPTS],
)
def test_project_root_is_the_repository_root(script):
    depth = int(PATTERN.search(script.read_text(encoding="utf-8"))[1])

    assert script.parents[depth] == REPOSITORY_ROOT
