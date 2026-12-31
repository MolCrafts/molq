"""The contract holds every error kind once, with its exit code."""

import re
from pathlib import Path

from molq.protocol import contract

ROOT = Path(__file__).resolve().parents[2]
KIND = r'"([A-Z]+(?:_[A-Z]+)*)"'
RAISED = {
    "*.go": rf"\b(?:Fail|FailOutcome)\(\s*{KIND}|\bkind\s*:?=\s*{KIND}",
    "*.py": rf"\bMolqError\(\s*{KIND}",
    "*.ts": rf"\bkind:\s*{KIND}",
}


def _sources():
    for pattern, raised in RAISED.items():
        for path in ROOT.rglob(pattern):
            relative = path.relative_to(ROOT)
            hidden = any(
                part.startswith((".", "node_modules")) for part in relative.parts
            )
            if hidden or relative.parts[0] in ("tests", "tools", "dist", "build"):
                continue
            if not path.name.endswith(("_test.go", ".d.ts")):
                yield raised, path.read_text(encoding="utf-8")


def test_the_contract_lists_exactly_the_kinds_in_use():
    raised, text = set(), ""
    for pattern, source in _sources():
        text += source
        for groups in re.findall(pattern, source):
            raised.update(filter(None, [groups] if isinstance(groups, str) else groups))
    listed = set(contract()["errors"])
    assert raised <= listed
    assert {kind for kind in listed if f'"{kind}"' not in text} == set()


def test_the_cli_page_documents_every_kind_at_its_exit_code():
    page = (ROOT / "docs/cli.md").read_text(encoding="utf-8")
    documented = {
        kind: int(code)
        for code, row in re.findall(r"^\| (\d+) \|(.*)\|$", page, re.MULTILINE)
        for kind in re.findall(r"`([A-Z_]+)`", row)
    }
    assert documented == contract()["errors"]
