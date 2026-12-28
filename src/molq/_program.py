"""What every program that molq runs has in common: how it answers."""

from __future__ import annotations

import json
import sys
import traceback
from collections.abc import Callable
from typing import Any, NoReturn

from molq.errors import MolqError


def say(message: dict[str, Any]) -> None:
    """Print one message to molq as a line of JSON."""
    print(json.dumps(message), file=sys.__stdout__, flush=True)


def answer(call: Callable[[], dict[str, Any]], *, uncertain: bool = False) -> NoReturn:
    """Print the result of ``call``, or why it failed, and exit.

    Everything else the program prints goes to stderr. ``uncertain`` marks a call
    that may have had its effect when it fails with an unforeseen exception.
    """
    sys.stdout = sys.stderr
    try:
        reply = {"result": call()}
    except MolqError as error:
        reply = {"error": error.to_wire()}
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
        reply = {"error": failure.to_wire()}
    say(reply)
    raise SystemExit(0)
