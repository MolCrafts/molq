"""What an image build would do: context, target, bases and rendered Dockerfile."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

from molq.image import ImageRequest
from molq.lavas.config import BuildSettings
from molq.lavas.dockerfile import pinned_bases
from molq.lavas.failures import base_changed, detail, refused, unavailable
from molq.lavas.harbor import PIPELINE_PREFIX, Harbor, Refused, base_tag, parse
from molq.lavas.http import HTTPFailure, NotSent, Uncertain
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
        mirrors = load_mirrors(build.mirrors, self.harbor)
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

    # -- bases (willmat ``resolve_build_base`` / ``check_build_bases``) --------------

    def _ask(self, call: Callable[[], Any], what: str) -> Any:
        try:
            return call()
        except (NotSent, Uncertain, HTTPFailure) as error:
            raise unavailable(f"Harbor {what} failed", detail=detail(error)) from None

    def _resolve_base(
        self, mirrors: Mapping[str, dict[str, Any]], reference: str
    ) -> dict[str, Any]:
        selected = preferred_entry({"image": reference}, mirrors)
        try:
            pinned = self.harbor.canonical(selected["image"])
        except Refused as error:
            raise refused(
                "Lavas build bases must use the configured internal Harbor",
                base=reference,
                detail=str(error),
            ) from None
        expected = str(pinned.digest)
        tags = list(selected.get("tags", []))
        if not tags:
            found = self._ask(lambda: self.harbor.artifact(pinned), "base lookup")
            if found is None:
                raise refused("pinned build base is not in Harbor", base=reference)
            if found["digest"] != expected:
                raise base_changed(
                    "registry digest differs from pinned build base", base=reference
                )
            tags = [str(t["name"]) for t in found.get("tags") or [] if t.get("name")]
        try:
            tag = base_tag(tags)
        except Refused as error:
            raise refused(str(error), base=reference) from None
        transport = pinned.tagged(tag)
        actual = self._ask(lambda: self.harbor.digest(parse(transport)), "base check")
        if actual != expected:
            raise base_changed(
                "build base tag changed from its pinned digest",
                base=reference,
                transport=transport,
                actual=actual,
                expected=expected,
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
            transport = identity["transport"]
            actual = self._ask(
                lambda: self.harbor.digest(parse(transport)), "base check"
            )
            if actual != identity["digest"]:
                raise base_changed(
                    "build base tag changed during build; image cannot be approved",
                    transport=transport,
                    actual=actual,
                    expected=identity["digest"],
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
