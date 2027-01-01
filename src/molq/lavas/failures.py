"""The errors of the Lavas programs; all of them are what molq expects to get."""

from __future__ import annotations

from typing import Any, Literal

from molq.errors import MolqError

UNAVAILABLE = "IMAGE_BACKEND_UNAVAILABLE"  # an image program could not ask
HIDDEN = {401, 403}  # what Harbor answers for a private project

Verdict = Literal["unsent", "denied", "refused", "uncertain"]
_REFUSALS = {"denied": "AUTH_REQUIRED", "refused": "INVALID_INPUT"}


class RequestFailure(MolqError):
    """A request without a usable result; ``verdict`` says what that proves.

    - ``unsent``: it never got there and may be sent again;
    - ``denied``: refused, for want of a valid key;
    - ``refused``: refused as it stands; the same request fails again;
    - ``uncertain``: it may have had its effect.

    Args:
        service: Who was asked, and ``call``: for what.
        unavailable: The kind that lets the caller try again later.
        status: The HTTP status, if there was one that says why.
    """

    def __init__(
        self,
        service: str,
        call: str,
        unavailable: str,
        detail: str,
        *,
        verdict: Verdict = "uncertain",
        status: int | None = None,
    ) -> None:
        said = "refused" if verdict in _REFUSALS else "did not answer"
        super().__init__(
            _REFUSALS.get(verdict, unavailable),
            f"{service} {said} {call}",
            detail=detail[:500],
        )
        self.verdict = verdict
        self.status = status


def refused(message: str, **context: Any) -> MolqError:
    """The request cannot be carried out as given; nothing was changed."""
    return MolqError("INVALID_INPUT", message, **context)


def why(error: MolqError) -> str:
    """An error with its cause in one line."""
    return f"{error} ({error.context.get('detail')})"
