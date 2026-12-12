"""The pre-commit hooks run the same checks as CI, so a push CI rejects is
rejected locally first."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
# Commands whose arguments decide what is checked; CI adds reporting flags to
# pytest, so only its common prefix is compared.
CHECKED = ("uv run ruff ", "uv run ty ", "uv run python tools/check_generated.py")
REQUIRED = (
    "go test ./...",
    "go build -o src/molq/_bin/molq ./cmd/molq",
    "uv run pytest -q",
    "npm --prefix sdk/typescript test",
)


def _workflow_commands() -> list[str]:
    text = (ROOT / ".github/workflows/test.yml").read_text()
    lines = (line.strip().removeprefix("- run: ") for line in text.splitlines())
    return [line for line in lines if line.startswith(CHECKED)]


def test_hooks_run_every_ci_lint_command():
    hooks = (ROOT / ".pre-commit-config.yaml").read_text()
    commands = _workflow_commands()
    assert len(commands) >= 4
    assert [c for c in commands if c not in hooks] == []


def test_hooks_run_ci_test_commands():
    workflow = (ROOT / ".github/workflows/test.yml").read_text()
    hooks = (ROOT / ".pre-commit-config.yaml").read_text()
    for command in REQUIRED:
        assert command in workflow, f"CI no longer runs {command!r}"
        assert command in hooks, f"hooks do not run {command!r}"
