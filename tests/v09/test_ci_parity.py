"""CI and the git hooks run the same checks: both call tools/ci.sh, and a push
CI would reject is rejected locally first."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TASK_CALL = re.compile(r"tools/ci\.sh((?: [a-z]+)+)")
# Jobs a developer machine cannot reproduce: the Windows runner and the
# summary of the other jobs' results.
CI_ONLY_JOBS = {"windows", "result"}


def _tasks(text: str, key: str) -> set[str]:
    """Collect the tasks named by tools/ci.sh calls on `key:` lines."""
    lines = (line for line in text.splitlines() if f"{key}: " in line)
    return {
        task
        for line in lines
        for call in TASK_CALL.findall(line)
        for task in call.split()
    }


def _workflow_runs() -> dict[str, list[str]]:
    runs: dict[str, list[str]] = {}
    job = None
    for line in (ROOT / ".github/workflows/test.yml").read_text().splitlines():
        if match := re.fullmatch(r"  ([a-z][\w-]*):", line):
            job = match.group(1)
        elif job and re.match(r"\s+(- )?run: ", line):
            runs.setdefault(job, []).append(line.split("run: ", 1)[1])
    return runs


def test_ci_runs_checks_only_through_the_shared_script():
    runs = _workflow_runs()
    stray = {
        job: commands
        for job, commands in runs.items()
        if job not in CI_ONLY_JOBS
        and any(not command.startswith("tools/ci.sh ") for command in commands)
    }
    assert stray == {}


def test_hooks_run_every_ci_task():
    workflow = _tasks((ROOT / ".github/workflows/test.yml").read_text(), "run")
    script = (ROOT / "tools/ci.sh").read_text()
    defined = set(re.findall(r"^task_([a-z]+)\(\)", script, re.MULTILINE))
    hooks = _tasks((ROOT / ".pre-commit-config.yaml").read_text(), "entry")
    assert workflow == defined == hooks
