"""The version has one source, and the sdist has every Go package."""

import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import molq
from molq.protocol import contract

ROOT = Path(__file__).resolve().parents[2]


def document(path):
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def test_every_version_is_the_one_of_pyproject():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    command = subprocess.run(
        [sys.executable, "-m", "molq", "--version"],
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    lock = document("sdk/typescript/package-lock.json")
    versions = {
        "molq.__version__": molq.__version__,
        "packaged contract": contract()["release"],
        "Go contract": document("protocol/contract.json")["release"],
        "molq --version": json.loads(command.stdout)["result"]["version"],
        "package.json": document("sdk/typescript/package.json")["version"],
        "package-lock.json": lock["version"],
        "package-lock.json, root package": lock["packages"][""]["version"],
    }
    assert versions == dict.fromkeys(versions, project["project"]["version"])


def test_the_sdist_has_every_go_package():
    manifest = (ROOT / "MANIFEST.in").read_text(encoding="utf-8")
    listed = set(
        re.findall(r"^recursive-include (\S+) \*\.go$", manifest, re.MULTILINE)
    )
    packages = {
        item.name
        for item in ROOT.iterdir()
        if item.is_dir()
        and not item.name.startswith(".")
        and item.name != "sdk"
        and any(item.rglob("*.go"))
    }
    assert listed == packages
