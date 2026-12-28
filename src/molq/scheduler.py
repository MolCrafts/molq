"""Teach molq another batch system: override five methods.

A cluster definition names a program as ``scheduler.command``. molq runs it as
``<command> validate|submit|recover|query|cancel``. molq writes the job script,
keeps the queue, the budgets, the files and the output; the program only
translates to the batch system and back.

Example:
    >>> class MySystem(Scheduler):  # doctest: +SKIP
    ...     def submit(self, spec, directory, script):
    ...         size = str(len(script.encode()))
    ...         # SUBMIT compares the size first; see docs/programs.md.
    ...         done = self.run(["sh", "-c", SUBMIT, "sh", size], input=script)
    ...         return {"native_id": done.stdout.strip(), "state": "queued"}
    >>> main(MySystem)  # doctest: +SKIP
"""

from __future__ import annotations

import json
import sys
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from subprocess import CompletedProcess
from typing import Any, NoReturn

from molq._program import answer, say
from molq.errors import MolqError
from molq.protocol.types import JobSpec, ProgramJob

__all__ = ["Scheduler", "main"]


class Scheduler(ABC):
    """One batch system.

    Args:
        config: The cluster's ``scheduler.config``, which molq does not read.

    A call has 90 seconds. Raise MolqError when it fails. For ``submit`` and
    ``cancel`` that means that nothing was changed, unless its ``outcome`` is
    ``unknown``; after any other exception molq takes the outcome as unknown and
    looks for the job with ``recover``.

    A job is a mapping with ``native_id`` and ``state``: queued, running,
    succeeded, failed, cancelled, timed_out or unknown. Optional are
    ``raw_state``, ``exit_code``, ``failure_reason``, ``submitted_at``,
    ``started_at``, ``ended_at`` and, where the system gives an ID to a second
    job later, ``incarnation``, which tells the two apart. ``failure_reason`` is
    out_of_memory, node_failure, preempted, timeout, cancelled, boot_failure,
    deadline or failed.
    """

    def __init__(self, config: Mapping[str, Any]) -> None:
        self.config = config

    def run(
        self, argv: list[str], *, input: str | None = None
    ) -> CompletedProcess[str]:
        """Run a command where the jobs run; molq brings it there.

        When the connection breaks off, the command reads the end of ``input``
        early. One that must have all of it has to check the size.
        """
        request: dict[str, Any] = {"argv": argv}
        if input is not None:
            request["input"] = input
        say({"run": request})
        line = sys.stdin.readline()
        if not line:
            raise SystemExit(1)  # molq could not run it and has given up.
        done = json.loads(line)
        return CompletedProcess(
            argv, done["returncode"], done["stdout"], done["stderr"]
        )

    def validate(self, spec: JobSpec) -> None:
        """Refuse what the batch system cannot represent; never drop it."""

    @abstractmethod
    def submit(self, spec: JobSpec, directory: str, script: str) -> ProgramJob:
        """Submit ``script`` with the resources and scheduling of ``spec``.

        The script is complete: it enters ``directory``, which exists, and
        writes its output there.
        """

    @abstractmethod
    def recover(
        self, directory: str, native_id: str, name: str, since: str
    ) -> ProgramJob | None:
        """Find a job whose submission was cut off, or return ``None``.

        ``directory`` belongs to this job alone. ``native_id`` and ``name`` may
        be empty.
        """

    @abstractmethod
    def query(self, ids: list[str]) -> Iterable[ProgramJob]:
        """Describe jobs, also ended ones; leave out the ones nobody knows."""

    @abstractmethod
    def cancel(self, id: str, incarnation: str) -> None:
        """Ask for the end of a job. Do nothing if it has ended."""


def _answer(factory: type[Scheduler], verb: str, request: dict[str, Any]) -> dict:
    system = factory(request.pop("config"))
    match verb:
        case "validate":
            system.validate(**request)
        case "cancel":
            system.cancel(**request)
        case "submit":
            return {"jobs": [system.submit(**request)]}
        case "recover":
            job = system.recover(**request)
            return {"jobs": [job] if job else []}
        case "query":
            return {"jobs": list(system.query(**request))}
        case _:
            raise MolqError("INVALID_INPUT", "Unknown call", call=verb)
    return {}


def main(factory: type[Scheduler]) -> NoReturn:
    """Answer the one call named on the command line and exit."""
    verb = sys.argv[1] if len(sys.argv) == 2 else ""
    answer(
        lambda: _answer(factory, verb, json.loads(sys.stdin.readline())),
        uncertain=verb in ("submit", "cancel"),
    )
