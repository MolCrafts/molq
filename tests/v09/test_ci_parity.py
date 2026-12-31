"""CI and the git hooks run the checks of .github/ci.toml, and those are the tasks
of tools/ci.sh: none is missing, and none bypasses the script."""

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CHECKS = tomllib.loads((ROOT / ".github/ci.toml").read_text(encoding="utf-8"))["check"]
# The commit hooks on every file; they are not a task of the script.
HOOKS = "lint"


def test_ci_runs_checks_only_through_the_shared_script():
    stray = {
        name: check["run"]
        for name, check in CHECKS.items()
        if name != HOOKS and check["run"] != f"tools/ci.sh {name}"
    }
    assert stray == {}


def test_ci_runs_every_task():
    script = (ROOT / "tools/ci.sh").read_text(encoding="utf-8")
    defined = set(re.findall(r"^task_([a-z]+)\(\)", script, re.MULTILINE))
    assert set(CHECKS) - {HOOKS} == defined
