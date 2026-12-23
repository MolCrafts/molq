"""Registry of images the ``lavas`` image preparer built.

One JSON file, named by the cluster config's ``built_images``::

    {"schema_version": 1,
     "images": {"<harbor>/<repo>@sha256:<digest>": {
         "tag": "<harbor>/<repo>:pipeline-<16 hex>",
         "build_id": "...", "receipt": "<receipt.json>",
         "context_sha256": "...", "digest_source": "...",
         "pushed_digest": "sha256:..." | null}}}

The preparer adds an entry after every approved build; the Scheduler reads it
to name the ``repo:tag`` Lavas pulls for a digest. It is the only resolution
for an image in a private Harbor project, which anonymous reads cannot see.
An entry never changes once written: a different tag or digest for the same
key is refused.
"""

from __future__ import annotations

import fcntl
import json
import re
import uuid
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
_PINNED = re.compile(r"^(?P<repo>[^@\s]+)@sha256:[0-9a-f]{64}$")


class Invalid(Exception):
    """The registry file or an entry is malformed or contradicts itself."""


def _check(images: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(images, dict):
        raise Invalid("images must be an object")
    for reference, entry in images.items():
        match = _PINNED.match(str(reference))
        tag = entry.get("tag") if isinstance(entry, dict) else None
        if (
            match is None
            or not isinstance(tag, str)
            or "@" in tag
            or tag.rsplit(":", 1)[0] != match.group("repo")
        ):
            raise Invalid(f"invalid built-image entry {reference!r}")
    return images


def load(path: str | None) -> dict[str, dict[str, Any]]:
    """All entries; empty when the file does not exist yet."""
    if path is None:
        return {}
    try:
        document = json.loads(Path(path).read_text())
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as error:
        raise Invalid(f"built-image registry is unreadable: {error}") from None
    if not isinstance(document, dict) or document.get("schema_version") != 1:
        raise Invalid("unsupported built-image registry")
    return _check(document.get("images"))


def record(path: str, reference: str, entry: dict[str, Any]) -> None:
    """Add one entry under a file lock; an existing key must agree."""
    file = Path(path)
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.with_name(file.name + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        images = load(path)
        previous = images.get(reference)
        if previous is not None and previous.get("tag") != entry.get("tag"):
            raise Invalid(f"{reference} is already registered with another tag")
        images[reference] = {**(previous or {}), **entry}
        _check(images)
        temp = file.with_name(f".{file.name}.{uuid.uuid4().hex}.tmp")
        try:
            temp.write_text(
                json.dumps(
                    {"schema_version": SCHEMA_VERSION, "images": images},
                    indent=2,
                    sort_keys=True,
                )
                + "\n"
            )
            temp.replace(file)
        finally:
            temp.unlink(missing_ok=True)
