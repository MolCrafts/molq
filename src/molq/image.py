"""Teach molq how a site makes container images: override three methods.

A cluster definition names a program as ``image.command``. ``molq image plan``,
``build`` and ``resolve`` run it as ``<command> plan|build|resolve`` on the
computer where they are typed; ``molq serve`` never does. molq reads nothing of
a profile and only checks that an image is named by its digest.

Example:
    >>> class MyImages(ImageBuilder):  # doctest: +SKIP
    ...     def plan(self, request): ...
    ...     def build(self, request): ...
    >>> main(MyImages)  # doctest: +SKIP
"""

from __future__ import annotations

import json
import sys
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, NoReturn

from molq._program import answer
from molq.errors import MolqError

__all__ = ["ImageBuilder", "ImagePlan", "ImageRequest", "PreparedImage", "main"]


@dataclass(frozen=True)
class ImageRequest:
    """What image is needed.

    Args:
        profile (Mapping[str, Any]): Description of the image, as the builder
            defines it.
        lock (Mapping[str, Any] | None): ``details`` of an earlier image to reuse.
    """

    profile: Mapping[str, Any]
    lock: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class ImagePlan:
    """What a build would do; nothing was built.

    Args:
        details (Mapping[str, Any]): Anything the builder wants to say.
    """

    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PreparedImage:
    """An image that jobs can name as ``container.image``.

    Args:
        reference (str): ``repo@sha256:<64 hex>`` or ``repo:tag@sha256:<64 hex>``;
            molq refuses anything else.
        details (Mapping[str, Any]): Evidence, and the ``lock`` of a later build.
    """

    reference: str
    details: Mapping[str, Any] = field(default_factory=dict)


class ImageBuilder(ABC):
    """The image service of a site.

    Args:
        config: The cluster's ``image.config``, which molq does not read.

    A call has no time limit. Raise MolqError when it fails.
    """

    def __init__(self, config: Mapping[str, Any]) -> None:
        self.config = config

    @abstractmethod
    def plan(self, request: ImageRequest) -> ImagePlan:
        """Say what a build would do, without building anything."""

    @abstractmethod
    def build(self, request: ImageRequest) -> PreparedImage:
        """Return the image, building it if it does not exist yet."""

    def resolve(self, reference: str) -> PreparedImage:
        """Return the digest that a tag names now, building nothing."""
        raise MolqError(
            "IMAGE_RESOLVE_UNSUPPORTED",
            f"{type(self).__name__} does not resolve image tags",
            reference=reference,
        )


def _answer(
    factory: Callable[[Mapping[str, Any]], ImageBuilder], arguments: list[str]
) -> dict[str, Any]:
    request = json.load(sys.stdin)
    builder = factory(request["config"])
    match arguments:
        case ["plan"]:
            plan = builder.plan(ImageRequest(request["profile"], request.get("lock")))
            return {"details": dict(plan.details)}
        case ["build"]:
            image = builder.build(ImageRequest(request["profile"], request.get("lock")))
        case ["resolve"]:
            image = builder.resolve(request["reference"])
        case _:
            raise MolqError("INVALID_INPUT", "Expected plan, build or resolve")
    return {"reference": image.reference, "details": dict(image.details)}


def main(factory: Callable[[Mapping[str, Any]], ImageBuilder]) -> NoReturn:
    """Answer the one call named on the command line and exit."""
    answer(lambda: _answer(factory, sys.argv[1:]))
