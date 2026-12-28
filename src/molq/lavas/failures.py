"""Errors that the Lavas image program reports."""

from __future__ import annotations

from typing import Any

from molq.errors import MolqError

UNAVAILABLE = "IMAGE_BACKEND_UNAVAILABLE"


def refused(message: str, **context: Any) -> MolqError:
    """The request cannot be built as given; nothing was sent."""
    return MolqError("INVALID_INPUT", message, **context)


def unavailable(message: str, **context: Any) -> MolqError:
    """Lavas or Harbor could not answer a read; nothing was changed."""
    return MolqError(UNAVAILABLE, message, **context)


def base_changed(message: str, **context: Any) -> MolqError:
    """A base's transport tag no longer names its pinned digest."""
    return MolqError("IMAGE_BASE_CHANGED", message, **context)


def detail(error: Exception) -> str:
    return f"{type(error).__name__}: {error}"[:500]


def why(error: MolqError) -> str:
    """An error with its cause in one line."""
    return f"{error} ({error.context.get('detail')})"
