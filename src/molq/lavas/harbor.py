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
- a job image (:func:`run_tag`): a content-addressed tag first (the image
  preparer's ``pipeline-*``, then willmat's ``mirror-*``), then a tag Harbor
  marks immutable, then any other tag; ``latest`` and an untagged artifact are
  refused. The tag is re-read and checked against the digest before every
  sandbox is created.
"""

from __future__ import annotations

import http.client
import json
import re
import ssl
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

from molq.lavas.config import LavasConfig
from molq.lavas.http import MAX_RESPONSE, HTTPFailure, NotSent, Uncertain, tls_context

_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_TAG = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
PIPELINE_PREFIX = "pipeline-"
MIRROR_PREFIX = "mirror-"


class Refused(Exception):
    """The reference is not an image on the internal Harbor, or not usable."""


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
        raise Refused(f"image reference {reference!r} has no repository")
    digest = None
    if "@" in rest:
        rest, digest = rest.split("@", 1)
        if not _DIGEST.match(digest):
            raise Refused(f"image reference {reference!r} has a malformed digest")
    tag = None
    name, colon, candidate = rest.rpartition(":")
    if colon and "/" not in candidate:
        rest, tag = name, candidate
        if not _TAG.match(tag):
            raise Refused(f"image reference {reference!r} has a malformed tag")
    project, sep, repository = rest.partition("/")
    if not sep or not project or not repository:
        raise Refused(f"image reference {reference!r} has no Harbor project")
    if tag is None and digest is None:
        raise Refused(f"image reference {reference!r} has neither tag nor digest")
    return Reference(host, project, repository, tag, digest)


def run_tag(tags: list[dict[str, Any]]) -> str | None:
    """The tag a sandbox pulls for a digest, or ``None`` when none is acceptable."""

    def rank(tag: dict[str, Any]) -> tuple[int, str]:
        name = str(tag["name"])
        if name.startswith(PIPELINE_PREFIX):
            return 0, name
        if name.startswith(MIRROR_PREFIX):
            return 1, name
        return (2 if tag.get("immutable") is True else 3), name

    usable = [t for t in tags if t.get("name") and t["name"] != "latest"]
    return min(usable, key=rank)["name"] if usable else None


def base_tag(tags: list[str]) -> str:
    """willmat ``resolve_build_base``: ``sorted(tags, key=(tag == 'latest', tag))[0]``."""
    if not tags:
        raise Refused("pinned base has no tag accepted by the build API")
    return sorted(tags, key=lambda tag: (tag == "latest", tag))[0]


class Harbor:
    """Read-only, credential-free client of the configured Harbor."""

    def __init__(self, config: LavasConfig) -> None:
        self.config = config
        self.settings = config.harbor
        parts = urlsplit(self.settings.base_url)
        self.secure = parts.scheme == "https"
        self.host = parts.hostname or ""
        self.port = parts.port
        self.base = parts.path.rstrip("/")

    def canonical(self, reference: str) -> Reference:
        """Parse ``reference`` with any alias rewritten to the Harbor host.

        Raises:
            Refused: the reference names another registry or is malformed.
        """
        host = self.settings.host
        for alias in self.settings.aliases:
            if reference.startswith(alias + "/"):
                reference = host + "/" + reference.split("/", 1)[1]
        if not reference.startswith(host + "/"):
            raise Refused(
                f"image {reference!r} is not on the configured internal Harbor {host}"
            )
        return parse(reference)

    def artifact(self, reference: Reference) -> dict[str, Any] | None:
        """The Harbor artifact a tag or digest names, or ``None`` when absent."""
        name = reference.digest or reference.tag or ""
        path = (
            f"{self.base}/api/v2.0/projects/{quote(reference.project, safe='')}"
            "/repositories/"
            + quote(quote(reference.repository, safe=""), safe="")
            + "/artifacts/"
            + quote(name, safe="")
            + "?"
            + urlencode({"with_tag": "true", "with_immutable_status": "true"})
        )
        if self.secure:
            context = (
                tls_context(self.config)
                if self.config.insecure_skip_verify or self.config.ca_file
                else ssl.create_default_context()
            )
            connection: http.client.HTTPConnection = http.client.HTTPSConnection(
                self.host,
                self.port,
                context=context,
                timeout=self.config.timeout_seconds,
            )
        else:
            connection = http.client.HTTPConnection(
                self.host, self.port, timeout=self.config.timeout_seconds
            )
        try:
            connection.request("GET", path, headers={"Accept": "application/json"})
            response = connection.getresponse()
            data = response.read(MAX_RESPONSE + 1)
        except (OSError, http.client.HTTPException) as error:
            raise NotSent(f"{type(error).__name__}: {error}") from None
        finally:
            connection.close()
        if response.status == 404:
            return None
        if response.status != 200:
            raise HTTPFailure(response.status, data[:512].decode("utf-8", "replace"))
        try:
            decoded = json.loads(data)
        except ValueError:
            raise Uncertain("Harbor answer is not JSON") from None
        if not isinstance(decoded, dict) or not isinstance(decoded.get("digest"), str):
            raise Uncertain("Harbor artifact has no digest")
        return decoded

    def digest(self, reference: Reference) -> str | None:
        """Digest a tag or digest reference resolves to now (``None``: absent)."""
        found = self.artifact(reference)
        return None if found is None else str(found["digest"])

    def tags(self, reference: Reference) -> list[dict[str, Any]]:
        """Tags of a pinned artifact, after checking Harbor reports that digest.

        Raises:
            Refused: the digest is not in Harbor, or Harbor answers another one.
        """
        found = self.artifact(reference)
        if found is None:
            raise Refused(f"{reference.pinned(str(reference.digest))} is not in Harbor")
        if found["digest"] != reference.digest:
            raise Refused("registry digest differs from the pinned digest")
        return [t for t in found.get("tags") or [] if isinstance(t, dict)]
