"""The directory that remembers the one ImageBuild of a build key."""

from __future__ import annotations

import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from molq.lavas.files import read_json, write_json


class Receipt:
    """``receipt.json`` and the evidence beside it; hold ``lock`` to write.

    A receipt that no longer counts is renamed to ``receipt.<reason>-<time>.json``.
    """

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.path = directory / "receipt.json"
        self.lock = directory.with_suffix(".lock")

    def read(self) -> dict[str, Any] | None:
        return read_json(self.path)

    def write(self, record: Mapping[str, Any]) -> None:
        write_json(self.path, dict(record))

    def save(self, name: str, value: Any) -> Path:
        """Keep a piece of evidence and return where it is."""
        path = self.directory / name
        write_json(path, value)
        return path

    def set_aside(self, reason: str) -> None:
        """Let the next build of this key start anew."""
        self.path.replace(self.path.with_suffix(f".{reason}-{time.time_ns()}.json"))

    def given_up(self) -> set[str]:
        """The builds that molq cancelled; none of them is the image."""
        records = map(read_json, self.directory.glob("receipt.cancelled-*.json"))
        return {str(record["id"]) for record in records if record}
