"""Client-side image preparation hook.

molq never builds images. An installed preparer turns a compute profile into an
image reference that a Scheduler can run; molq only discovers the preparer,
calls it, and checks that the result is addressed by digest. This module is not
part of the serve process or the public RPC contract.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from typing import Any

from molq.errors import MolqError
from molq.protocol import contract

ENTRY_POINT_GROUP = "molq.image_preparers"


@dataclass(frozen=True)
class ImageRequest:
    """What image is needed and where it will run.

    Args:
        profile (Mapping[str, Any]): Parsed compute profile content, not a path.
        platform (str): OCI platform of the target, such as ``linux/amd64``.
        target (str | None): Cluster name the image will run on, letting the
            preparer choose a backend.
        lock (Mapping[str, Any] | None): Existing lock content to reuse.
    """

    profile: Mapping[str, Any]
    platform: str = "linux/amd64"
    target: str | None = None
    lock: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class ImagePlan:
    """Dry-run result: nothing was built or submitted.

    Args:
        details (Mapping[str, Any]): Preparer-specific plan, such as the lock or
            backend request a build would use. molq does not interpret it.
    """

    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PreparedImage:
    """An image a Scheduler can run.

    Args:
        reference (str): ``repo@sha256:<64 hex>``; molq rejects anything else.
        details (Mapping[str, Any]): Preparer-specific evidence, such as the
            lock or backend receipt. molq does not interpret it.
    """

    reference: str
    details: Mapping[str, Any] = field(default_factory=dict)


class ImagePreparer(ABC):
    """Turn a compute profile into an image the target can run, or fail.

    Implementations are registered under the ``molq.image_preparers`` entry point
    group and constructed with no arguments; they read their own configuration.
    """

    @abstractmethod
    def plan(self, request: ImageRequest) -> ImagePlan:
        """Resolve the request without building or submitting anything."""

    @abstractmethod
    def prepare(self, request: ImageRequest) -> PreparedImage:
        """Return a digest-addressed image, building it if the backend must."""

    def resolve(self, reference: str, target: str | None = None) -> PreparedImage:
        """Return the digest a tagged ``reference`` names now, building nothing.

        Preparers whose registry needs the user's own account (a private
        project) read the tag through their backend. The default refuses.

        Raises:
            MolqError: ``IMAGE_RESOLVE_UNSUPPORTED`` when the preparer cannot
                resolve tags.
        """
        raise MolqError(
            "IMAGE_RESOLVE_UNSUPPORTED",
            f"{type(self).__name__} does not resolve image tags",
            reference=reference,
        )


def _reference_pattern() -> re.Pattern[str]:
    image = contract()["$defs"]["Container"]["properties"]["image"]
    return re.compile(image["pattern"])


def validate_reference(reference: object) -> str:
    """Check that an image reference is addressed by digest.

    Args:
        reference: Candidate ``repo@sha256:<64 hex>`` string.

    Returns:
        str: The unchanged reference.

    Raises:
        MolqError: ``IMAGE_REFERENCE_INVALID`` for tags or malformed references.
    """
    if not isinstance(reference, str) or not _reference_pattern().fullmatch(reference):
        raise MolqError(
            "IMAGE_REFERENCE_INVALID",
            "Image reference must be repo@sha256:<64 hex>; tags are not accepted",
            reference=reference if isinstance(reference, str) else repr(reference),
        )
    return reference


def available_preparers() -> list[str]:
    """Names registered in the ``molq.image_preparers`` entry point group."""
    return sorted({item.name for item in entry_points(group=ENTRY_POINT_GROUP)})


def get_preparer(name: str) -> ImagePreparer:
    """Load and construct one registered preparer.

    Args:
        name: Entry point name, for example ``wisehub-lavas``.

    Returns:
        ImagePreparer: A new preparer instance.

    Raises:
        MolqError: ``IMAGE_PREPARER_UNAVAILABLE`` when no such preparer is
            installed, or ``INVALID_INPUT`` when the entry point is not an
            ImagePreparer. There is no fallback preparer.
    """
    matches = [
        item for item in entry_points(group=ENTRY_POINT_GROUP) if item.name == name
    ]
    if not matches:
        raise MolqError(
            "IMAGE_PREPARER_UNAVAILABLE",
            f"No image preparer named {name!r} is installed",
            preparer=name,
            installed=available_preparers(),
        )
    loaded = matches[0].load()
    if not (isinstance(loaded, type) and issubclass(loaded, ImagePreparer)):
        raise MolqError(
            "INVALID_INPUT",
            f"Entry point {name!r} is not an ImagePreparer class",
            preparer=name,
        )
    return loaded()


def plan_image(request: ImageRequest, preparer: str | ImagePreparer) -> ImagePlan:
    """Ask a preparer what it would build, without building.

    Preparer exceptions propagate unchanged.
    """
    item = get_preparer(preparer) if isinstance(preparer, str) else preparer
    result = item.plan(request)
    if not isinstance(result, ImagePlan):
        raise MolqError(
            "INVALID_INPUT",
            "Image preparer plan() must return ImagePlan",
            returned=type(result).__name__,
        )
    return result


def prepare_image(
    request: ImageRequest, preparer: str | ImagePreparer
) -> PreparedImage:
    """Prepare an image and verify that it is addressed by digest.

    Preparer exceptions propagate unchanged; a result without a digest
    reference is rejected rather than reported as success.
    """
    item = get_preparer(preparer) if isinstance(preparer, str) else preparer
    result = item.prepare(request)
    if not isinstance(result, PreparedImage):
        raise MolqError(
            "INVALID_INPUT",
            "Image preparer prepare() must return PreparedImage",
            returned=type(result).__name__,
        )
    validate_reference(result.reference)
    return result


def resolve_image(
    reference: str, preparer: str | ImagePreparer, target: str | None = None
) -> PreparedImage:
    """Resolve a tagged reference to a digest reference through a preparer.

    A reference already addressed by digest is returned unchanged without
    calling the preparer. The preparer's result must be addressed by digest.
    """
    if isinstance(reference, str) and _reference_pattern().fullmatch(reference):
        return PreparedImage(reference=reference, details={"source": "already pinned"})
    item = get_preparer(preparer) if isinstance(preparer, str) else preparer
    result = item.resolve(reference, target)
    if not isinstance(result, PreparedImage):
        raise MolqError(
            "INVALID_INPUT",
            "Image preparer resolve() must return PreparedImage",
            returned=type(result).__name__,
        )
    validate_reference(result.reference)
    return result
