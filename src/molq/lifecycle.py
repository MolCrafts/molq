"""Open and close the machines behind a cluster: override three methods.

A cluster definition names a program as ``lifecycle.command``. molq runs it as
``<command> open|status|close`` with a JSON request on stdin and reads one JSON
answer from stdout. It decides when to call; the program only knows how. Files,
commands and jobs are none of its business: molq reaches an open machine over
SSH.

Example:
    >>> class MyMachines(Lifecycle):  # doctest: +SKIP
    ...     def open(self, id, capacity, image): ...
    ...     def status(self, id): ...
    ...     def close(self, id): ...
    >>> main(MyMachines)  # doctest: +SKIP
"""

from __future__ import annotations

import json
import sys
import traceback
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from typing import Any, NoReturn

from molq.errors import MolqError
from molq.protocol.types import Capacity, Connection

__all__ = ["Lifecycle", "closed", "main", "opened", "opening"]


def opening() -> dict[str, Any]:
    """The machine was asked for and cannot be used yet."""
    return {"state": "opening"}


def opened(connection: Connection) -> dict[str, Any]:
    """The machine runs, and ``ssh`` needs no answer to a question there.

    Its SSH server may still be starting: molq waits until it answers.
    """
    return {"state": "open", "connection": connection}


def closed(reason: str = "") -> dict[str, Any]:
    """There is no machine; ``reason`` says why one ended by itself."""
    return {"state": "closed", "reason": reason}


class Lifecycle(ABC):
    """Machines, each with an ``id`` that molq chose.

    A cluster has one for its jobs, and one more for each job that brings its
    own image; every machine is opened, observed and closed by its ``id``.

    Args:
        config: The cluster's ``lifecycle.config``, which molq does not read.

    Every method may be called again at any time, also by another process, and
    has 90 seconds. Raise MolqError when a call fails. With
    ``SCHEDULER_UNAVAILABLE``, ``TRANSPORT_UNAVAILABLE``, ``CONNECTION_TIMEOUT``,
    ``STATE_BUSY`` or ``OUTCOME_UNKNOWN`` molq tries again later, as it does after a
    ``ConnectionError`` or ``TimeoutError``; any other error ends the jobs that
    wait for the machine.
    """

    def __init__(self, config: Mapping[str, Any]) -> None:
        self.config = config

    @abstractmethod
    def open(self, id: str, capacity: Capacity, image: str | None) -> None:
        """Ask for the machine ``id``. Do nothing if it already exists.

        ``image`` is the one a job named, or ``None`` for the cluster's machine.
        """

    @abstractmethod
    def status(self, id: str) -> dict[str, Any]:
        """Return ``opening()``, ``opened(connection)`` or ``closed(reason)``.

        Never answer ``closed`` when the platform cannot be asked: raise.
        """

    @abstractmethod
    def close(self, id: str) -> None:
        """Ask for the end of the machine. Do nothing if there is none."""


def _answer(
    factory: Callable[[Mapping[str, Any]], Lifecycle], arguments: list[str]
) -> dict[str, Any]:
    request = json.load(sys.stdin)
    machine = factory(request["config"])
    match arguments:
        case ["open"]:
            machine.open(request["id"], request["capacity"], request.get("image"))
        case ["status"]:
            return machine.status(request["id"])
        case ["close"]:
            machine.close(request["id"])
        case _:
            raise MolqError("INVALID_INPUT", "Expected open, status or close")
    return {}


def main(factory: Callable[[Mapping[str, Any]], Lifecycle]) -> NoReturn:
    """Answer the one call named on the command line and exit."""
    stdout, sys.stdout = sys.stdout, sys.stderr  # stdout carries the answer only
    try:
        reply: dict[str, Any] = {"result": _answer(factory, sys.argv[1:])}
    except MolqError as error:
        reply = {"error": error.to_wire()}
    except Exception as error:
        traceback.print_exc()
        passing = isinstance(error, ConnectionError | TimeoutError)
        failure = MolqError(
            "SCHEDULER_UNAVAILABLE" if passing else "INTERNAL_ERROR",
            "The lifecycle program failed",
            detail=f"{type(error).__name__}: {error}"[:500],
        )
        reply = {"error": failure.to_wire()}
    print(json.dumps(reply), file=stdout, flush=True)
    raise SystemExit(0)
