"""Anonymous reads of the internal Harbor registry.

Follows willmat-pipeline ``images/build.py`` ``registry``: a reference through
a configured alias is rewritten to the Harbor host, any other registry is
refused, and an artifact is read from
``GET <api>/api/v2.0/projects/<project>/repositories/<repo, URL-encoded
twice>/artifacts/<tag or sha256:digest>`` without credentials. The answer
carries the manifest ``digest`` and the ``tags`` that point at it (with
Harbor's ``immutable`` flag).

Lavas pulls ``repo:tag`` and refuses digests, so molq needs, for a pinned
``repo@sha256:...``, a tag that names exactly that digest. Two choices exist:

- a build base (willmat ``resolve_build_base``): Harbor's tags sorted with
  ``latest`` last, the first one, then re-read by tag and required to be the
  pinned digest;
- a job image (:meth:`Harbor.pull_name`): a content-addressed tag first (the image
  preparer's ``pipeline-*``, then willmat's ``mirror-*``), then a tag Harbor
  marks immutable, then any other tag; ``latest`` and an untagged artifact are
  refused. The tag is re-read and checked against the digest before every
  machine is opened.
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlencode

from molq.lavas.config import LavasConfig
from molq.lavas.failures import HIDDEN, RequestFailure, refused
from molq.lavas.http import Service

_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_TAG = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
PIPELINE_PREFIX = "pipeline-"
MIRROR_PREFIX = "mirror-"


@dataclass(frozen=True)
class Reference:
    """A parsed Harbor reference ``<host>/<project>/<repository>[:tag][@digest]``."""

    host: str
    project: str
    repository: str
    tag: str | None
    digest: str | None

    @property
    def repo(self) -> str:
        """``host/project/repository`` without tag or digest."""
        return f"{self.host}/{self.project}/{self.repository}"

    def tagged(self, tag: str) -> str:
        """``repo:tag``."""
        return f"{self.repo}:{tag}"

    def pinned(self, digest: str) -> str:
        """``repo@sha256:...``."""
        return f"{self.repo}@{digest}"


def parse(reference: str) -> Reference:
    """Split a reference; it must name a project, a repository and a tag or digest."""
    host, sep, rest = reference.partition("/")
    if not sep or not rest:
        raise refused(f"image reference {reference!r} has no repository")
    digest = None
    if "@" in rest:
        rest, digest = rest.split("@", 1)
        if not _DIGEST.match(digest):
            raise refused(f"image reference {reference!r} has a malformed digest")
    tag = None
    name, colon, candidate = rest.rpartition(":")
    if colon and "/" not in candidate:
        rest, tag = name, candidate
        if not _TAG.match(tag):
            raise refused(f"image reference {reference!r} has a malformed tag")
    project, sep, repository = rest.partition("/")
    if not sep or not project or not repository:
        raise refused(f"image reference {reference!r} has no Harbor project")
    if tag is None and digest is None:
        raise refused(f"image reference {reference!r} has neither tag nor digest")
    return Reference(host, project, repository, tag, digest)


def _run_tag(tags: list[dict[str, Any]]) -> str | None:
    """The tag a machine pulls for a digest, or ``None`` when none is acceptable."""

    def rank(tag: dict[str, Any]) -> tuple[int, str]:
        name = str(tag["name"])
        if name.startswith(PIPELINE_PREFIX):
            return 0, name
        if name.startswith(MIRROR_PREFIX):
            return 1, name
        return (2 if tag.get("immutable") is True else 3), name

    usable = [tag for tag in tags if tag["name"] != "latest"]
    return min(usable, key=rank)["name"] if usable else None


class Harbor:
    """Read-only, credential-free client of the configured Harbor.

    Args:
        config: Lavas settings with the ``harbor`` section.
        unavailable: The kind of an error that may go away by itself. Every
            answer that is no artifact is one, as nobody is logged in here; its
            ``status`` is in ``HIDDEN`` for a private project.
    """

    def __init__(self, config: LavasConfig, unavailable: str) -> None:
        self.settings = config.harbor
        self.service = Service(
            "Harbor",
            self.settings.base_url,
            self.settings.pin_sha256,
            config,
            unavailable,
        )

    def canonical(self, reference: str) -> Reference:
        """Parse ``reference`` with any alias rewritten to the Harbor host."""
        host, _, rest = reference.partition("/")
        if host in self.settings.aliases:
            host = self.settings.host
        if host != self.settings.host:
            raise refused(
                f"image {reference!r} is not on the configured internal Harbor "
                + self.settings.host,
                image=reference,
            )
        return parse(f"{host}/{rest}")

    def digest(self, reference: Reference) -> str | None:
        """Digest a tag or digest reference resolves to now (``None``: absent)."""
        found = self._artifact(reference)
        return None if found is None else str(found["digest"])

    def tags(self, reference: Reference) -> list[dict[str, Any]]:
        """The named tags of a pinned artifact, which must be in Harbor."""
        found = self._artifact(reference)
        pinned = reference.pinned(str(reference.digest))
        if found is None:
            raise refused(f"{pinned} is not in Harbor", image=pinned)
        if found["digest"] != reference.digest:
            raise refused(
                "registry digest differs from the pinned digest", image=pinned
            )
        tags = found.get("tags") or []
        return [tag for tag in tags if isinstance(tag, dict) and tag.get("name")]

    def pull_name(self, reference: str) -> str:
        """The ``repo:tag`` Lavas pulls for an image a job named.

        A pinned image is opened only by a tag that names exactly this digest:
        Harbor confirms it, or, in a private project, the tag is derived from
        the content of the image.
        """
        wanted = self.canonical(reference)
        tag = wanted.tag
        if wanted.digest is None:
            return wanted.tagged(str(tag))
        try:
            tag = tag or _run_tag(self.tags(wanted))
            found = tag and self.digest(parse(wanted.tagged(tag)))
        except RequestFailure as error:
            if error.status not in HIDDEN:
                raise
            if not tag or not tag.startswith(PIPELINE_PREFIX):
                raise refused(
                    "Harbor does not show this project; name a pipeline-... tag "
                    "with the digest, repo:tag@sha256:...",
                    image=reference,
                ) from None
            print(
                f"{reference}: Harbor does not show this project, so the "
                "digest is not checked and Lavas pulls the tag",
                file=sys.stderr,
            )
            return wanted.tagged(tag)
        if not tag or found != wanted.digest:
            raise refused("no tag in Harbor names this digest", image=reference)
        return wanted.tagged(tag)

    def _artifact(self, reference: Reference) -> dict[str, Any] | None:
        """The Harbor artifact a tag or digest names, or ``None`` when absent."""
        name = reference.digest or reference.tag or ""
        path = (
            f"/api/v2.0/projects/{quote(reference.project, safe='')}"
            "/repositories/"
            + quote(quote(reference.repository, safe=""), safe="")
            + "/artifacts/"
            + quote(name, safe="")
            + "?"
            + urlencode({"with_tag": "true", "with_immutable_status": "true"})
        )
        call = f"the lookup of {reference.repo}"
        headers = {"Accept": "application/json"}
        status, data = self.service.request(call, "GET", path, None, headers)
        if status == 404:
            return None
        if status != 200:
            said = data[:300].decode("utf-8", "replace")
            raise self.service.failure(call, f"HTTP {status} {said}", status=status)
        decoded = self.service.decode(call, data)
        if not isinstance(decoded.get("digest"), str):
            raise self.service.failure(call, "the artifact has no digest")
        return decoded
