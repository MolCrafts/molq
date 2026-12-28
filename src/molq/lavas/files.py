"""JSON files that are replaced whole, and locks between processes."""

from __future__ import annotations

import fcntl
import json
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.lavas.failures import refused


def read_json(path: Path) -> dict[str, Any] | None:
    """The object in ``path``, or ``None`` without such a file."""
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        raise refused("build receipt is unreadable", path=str(path)) from error
    return value if isinstance(value, dict) else None


def write_json(path: Path, value: Any) -> None:
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        temp.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def locked(path: Path, wait: Callable[[], None] | None = None) -> Iterator[None]:
    """Hold the lock file ``path`` against every other process.

    ``wait`` is called each time that another one holds it, and ends the attempt
    by raising. Without it there is no limit.
    """
    with path.open("a") as handle:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | (fcntl.LOCK_NB if wait else 0))
                break
            except BlockingIOError:
                assert wait is not None
                wait()
        yield


def patience(
    what: str,
    seconds: float,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> Callable[[], None]:
    """A ``wait`` for :func:`locked` that gives up after ``seconds``."""
    deadline = clock() + seconds

    def wait() -> None:
        if clock() >= deadline:
            raise MolqError("STATE_BUSY", f"another process still {what}")
        sleep(1.0)

    return wait
