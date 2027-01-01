"""The directory that remembers the one ImageBuild of a build key."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from molq.lavas.failures import refused


class Receipt:
    """``receipt.json`` and the evidence beside it; hold ``lock`` to write.

    A receipt that no longer counts is renamed to ``receipt.<reason>-<time>.json``.
    """

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.path = directory / "receipt.json"
        self.lock = directory.with_suffix(".lock")

    def read(self) -> dict[str, Any] | None:
        return _read(self.path)

    def write(self, record: Mapping[str, Any]) -> None:
        _write(self.path, dict(record))

    def save(self, name: str, value: Any) -> Path:
        """Keep a piece of evidence and return where it is."""
        path = self.directory / name
        _write(path, value)
        return path

    def set_aside(self, reason: str) -> None:
        """Let the next build of this key start anew."""
        self.path.replace(self.path.with_suffix(f".{reason}-{time.time_ns()}.json"))

    def given_up(self) -> set[str]:
        """The builds that molq cancelled; none of them is the image."""
        records = map(_read, self.directory.glob("receipt.cancelled-*.json"))
        return {str(record["id"]) for record in records if record}


def _read(path: Path) -> dict[str, Any] | None:
    """The object in ``path``, or ``None`` without such a file."""
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        raise refused("build receipt is unreadable", path=str(path)) from error
    return value if isinstance(value, dict) else None


def _write(path: Path, value: Any) -> None:
    """Replace the file as a whole."""
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        temp.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)
