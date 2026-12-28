"""What every program that molq runs has in common: how it answers."""

from __future__ import annotations

import json
import os
import sys
import traceback
from collections.abc import Callable
from typing import Any, NoReturn, TextIO

from molq.errors import MolqError

_molq: TextIO | None = None  # The stdout that molq reads, once answer() has begun.


def say(message: dict[str, Any]) -> None:
    """Print one message to molq as a line of JSON."""
    _print(_encode(message))


def _encode(message: dict[str, Any]) -> str:
    return json.dumps(message, allow_nan=False)


def _print(line: str) -> None:
    print(line, file=_molq or sys.__stdout__, flush=True)


def _failure(error: MolqError) -> str:
    """The error as a message; what JSON cannot hold of its context, as text."""
    wire = error.to_wire()
    try:
        return _encode({"error": wire})
    except (TypeError, ValueError):
        context = {str(key): str(value) for key, value in error.context.items()}
        return _encode({"error": {**wire, "context": context}})


def _keep_stdout() -> None:
    """Leave stdout to ``say``; what others write to descriptor 1 goes to stderr."""
    global _molq
    _molq = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)
    sys.stdout = sys.stderr


def answer(call: Callable[[], dict[str, Any]], *, uncertain: bool = False) -> NoReturn:
    """Print the result of ``call``, or why it failed, and exit.

    Everything else that the program and its commands print goes to stderr. ``uncertain`` marks a call
    that may have had its effect when it fails with an unforeseen exception.
    """
    _keep_stdout()
    try:
        reply = _encode({"result": call()})
    except MolqError as error:
        reply = _failure(error)
    except Exception as error:
        traceback.print_exc()
        kind = "INTERNAL_ERROR"
        if isinstance(error, ConnectionError | TimeoutError):
            kind = "SCHEDULER_UNAVAILABLE"
        failure = MolqError(
            "OUTCOME_UNKNOWN" if uncertain else kind,
            "The program failed",
            outcome="unknown" if uncertain else "not_applied",
            detail=f"{type(error).__name__}: {error}"[:500],
        )
        reply = _failure(failure)
    _print(reply)
    raise SystemExit(0)
