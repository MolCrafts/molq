"""What an image build would do: context, target, bases and rendered Dockerfile."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.image import ImageRequest
from molq.lavas.config import BuildSettings
from molq.lavas.dockerfile import pinned_bases
from molq.lavas.failures import HIDDEN, RequestFailure, refused
from molq.lavas.harbor import PIPELINE_PREFIX, Harbor, parse
from molq.lavas.image_context import (
    context_digest,
    load_mirrors,
    preferred_entry,
    snapshot,
)

PROFILE_KEYS = {"context", "family"}
_FAMILY = re.compile(r"[a-z0-9][a-z0-9-]{0,48}")


@dataclass(frozen=True)
class BuildPlan:
    """One build, resolved; nothing was built."""

    context: str
    files: Mapping[str, str]
    context_sha256: str
    family: str
    target: str
    tag: str
    build_key: str
    name: str
    base_images: list[dict[str, Any]]
    rendered_dockerfile: str
    rendered_dockerfile_sha256: str
    resources: Mapping[str, Any]
    receipt_dir: str

    def public(self) -> dict[str, Any]:
        """The plan as ``molq image plan`` shows it, without the Dockerfile text."""
        return {
            field.name: getattr(self, field.name)
            for field in fields(self)
            if field.name != "rendered_dockerfile"
        }


class Planner:
    """Resolves requests with the settings of a cluster; reads Harbor only."""

    def __init__(self, build: BuildSettings, harbor: Harbor) -> None:
        self.build = build
        self.harbor = harbor

    def plan(self, request: ImageRequest) -> BuildPlan:
        """Resolve the target and every base."""
        context, family = _profile(request)
        files = snapshot(context)
        source_bytes = (context / "Dockerfile").read_bytes()
        if hashlib.sha256(source_bytes).hexdigest() != files["Dockerfile"]:
            raise refused("build context changed during preparation")
        digest = context_digest(files)
        tag = PIPELINE_PREFIX + digest[:16]
        build, host = self.build, self.harbor.settings.host
        target = f"{host}/{build.repository_prefix}-{family}:{tag}"
        build_key = hashlib.sha256(target.encode()).hexdigest()
        mirrors = load_mirrors(build.mirrors, self.harbor.settings)
        rendered, bases = self._render(mirrors, source_bytes.decode("utf-8"))
        return BuildPlan(
            context=str(context),
            files=files,
            context_sha256=digest,
            family=family,
            target=target,
            tag=tag,
            build_key=build_key,
            name="wm-image-" + family[:24] + "-" + build_key[:16],
            base_images=bases,
            rendered_dockerfile=rendered,
            rendered_dockerfile_sha256=hashlib.sha256(rendered.encode()).hexdigest(),
            resources={
                "cpu": build.cpu,
                "memory_gib": build.memory_gib,
                "resource_groups": list(build.resource_groups),
            },
            receipt_dir=str(Path(build.receipts) / family / build_key),
        )

    def tag_digest(self, reference: str) -> tuple[bool, str | None]:
        """``(readable, digest)`` of a tag in Harbor.

        A 401/403 answer means a private project: with
        ``digest_from_build_log`` it is ``(False, None)``, otherwise an error.
        """
        try:
            return True, self.harbor.digest(parse(reference))
        except RequestFailure as error:
            if error.status in HIDDEN and self.build.digest_from_build_log:
                return False, None
            raise

    # -- bases (willmat ``resolve_build_base`` / ``check_build_bases``) --------------

    def _resolve_base(
        self, mirrors: Mapping[str, dict[str, Any]], reference: str
    ) -> dict[str, Any]:
        selected = preferred_entry({"image": reference}, mirrors)
        pinned = self.harbor.canonical(selected["image"])
        expected = str(pinned.digest)
        tags = selected.get("tags") or [
            str(tag["name"]) for tag in self.harbor.tags(pinned)
        ]
        if not tags:
            raise refused(
                "pinned base has no tag accepted by the build API", base=reference
            )
        transport = pinned.tagged(min(tags, key=lambda tag: (tag == "latest", tag)))
        self._unmoved(
            transport, expected, "build base tag changed from its pinned digest"
        )
        identity = {"requested": reference, "transport": transport, "digest": expected}
        if "mirrored_from" in selected:
            identity["mirrored_from"] = selected["mirrored_from"]
            identity["mirror_receipt"] = selected["mirror_receipt"]
        return identity

    def _render(
        self, mirrors: Mapping[str, dict[str, Any]], source: str
    ) -> tuple[str, list[dict[str, Any]]]:
        """willmat ``render_backend_dockerfile``: pinned bases become tags."""
        bases = pinned_bases(source)
        identities = [self._resolve_base(mirrors, base.reference) for base in bases]
        parts, end = [], 0
        for base, identity in zip(bases, identities, strict=True):
            parts += [source[end : base.start], identity["transport"]]
            end = base.end
        return "".join([*parts, source[end:]]), identities

    def check_bases(self, identities: list[dict[str, Any]]) -> None:
        for identity in identities:
            self._unmoved(
                identity["transport"],
                identity["digest"],
                "build base tag changed during build; image cannot be approved",
            )

    def _unmoved(self, transport: str, expected: str, otherwise: str) -> None:
        actual = self.harbor.digest(parse(transport))
        if actual != expected:
            raise MolqError(
                "IMAGE_BASE_CHANGED",
                otherwise,
                transport=transport,
                actual=actual,
                expected=expected,
            )


def _profile(request: ImageRequest) -> tuple[Path, str]:
    profile = dict(request.profile)
    unknown = sorted(set(profile) - PROFILE_KEYS)
    if unknown:
        raise refused("unknown profile fields " + ", ".join(unknown), fields=unknown)
    family = profile.get("family")
    if not isinstance(family, str) or not _FAMILY.fullmatch(family):
        raise refused("unsafe family name", family=family)
    context = profile.get("context")
    if not isinstance(context, str) or not context.startswith("/"):
        raise refused("profile.context must be an absolute directory path")
    directory = Path(context).resolve()
    if not directory.is_dir():
        raise refused("build context is not a directory", context=context)
    return directory, family
