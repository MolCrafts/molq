"""Waiting with a limit, and locks between processes."""

from __future__ import annotations

import fcntl
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from molq.errors import MolqError


def pause(seconds: float) -> None:
    time.sleep(seconds)


class Limit:
    """A point in time, ``seconds`` from now."""

    def __init__(self, seconds: float) -> None:
        self.end = time.monotonic() + seconds

    @property
    def reached(self) -> bool:
        return time.monotonic() >= self.end

    def pause(self, seconds: float) -> None:
        """Wait, but not beyond the limit."""
        pause(min(seconds, max(0.0, self.end - time.monotonic())))


@contextmanager
def locked(path: Path, busy: str = "", seconds: float = 0) -> Iterator[None]:
    """Hold the lock file ``path`` against every other process.

    With ``busy``, which says what the other one does, this gives up after
    ``seconds``; without it there is no limit.
    """
    limit = Limit(seconds)
    with path.open("a") as handle:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | (fcntl.LOCK_NB if busy else 0))
                break
            except BlockingIOError:
                if limit.reached:
                    raise MolqError(
                        "STATE_BUSY", f"another process still {busy}"
                    ) from None
                limit.pause(1.0)
        yield
