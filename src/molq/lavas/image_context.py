"""Build context, mirrors, errors and receipt files of the ``lavas`` image preparer.

willmat-pipeline ``images/build.py`` ``prepare`` (context rules) and
``images/mirrors.py`` (verified mirror map), without importing willmat.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import re
import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.lavas.config import LavasConfig
from molq.lavas.harbor import Harbor

_PIN = re.compile(r".+@sha256:[0-9a-f]{64}")
_PRIVATE = {"private", ".git", ".env", "auth.json", "credentials.json"}


def refused(message: str, **context: Any) -> MolqError:
    """The request cannot be built as given; nothing was sent."""
    return MolqError("INVALID_INPUT", message, **context)


def unavailable(message: str, **context: Any) -> MolqError:
    """Lavas or Harbor could not answer a read; nothing was changed."""
    return MolqError("IMAGE_BACKEND_UNAVAILABLE", message, **context)


def base_changed(message: str, **context: Any) -> MolqError:
    """A base's transport tag no longer names its pinned digest."""
    return MolqError("IMAGE_BASE_CHANGED", message, **context)


def detail(error: Exception) -> str:
    return f"{type(error).__name__}: {error}"[:500]


def load_cluster(path: str) -> tuple[str | None, LavasConfig]:
    """Read a molq cluster definition (or a bare Lavas config) file."""
    try:
        document = json.loads(Path(path).read_text())
    except (OSError, ValueError) as error:
        raise MolqError(
            "IMAGE_PREPARER_UNAVAILABLE",
            "Lavas cluster definition is unreadable",
            path=path,
            detail=detail(error),
        ) from None
    if not isinstance(document, dict):
        raise refused("Lavas cluster definition must be a JSON object", path=path)
    name = None
    if isinstance(document.get("lifecycle"), dict):
        name = document.get("name")
        document = document["lifecycle"].get("config") or {}
    return name, LavasConfig.parse(document)


# -- build context (willmat ``prepare``) -----------------------------------------


def snapshot(context: Path) -> dict[str, str]:
    """``{relative path: sha256}`` of an ordinary, unlinked, public context."""
    files: dict[str, str] = {}
    for path in sorted(context.rglob("*")):
        if path.is_symlink() or (
            not path.is_dir() and (not path.is_file() or path.stat().st_nlink != 1)
        ):
            raise refused(
                "build context must contain ordinary unlinked files",
                path=str(path),
            )
        if path.is_file():
            relative = path.relative_to(context)
            if any(part in _PRIVATE for part in relative.parts):
                raise refused("private material in build context", path=str(path))
            files[str(relative)] = hashlib.sha256(path.read_bytes()).hexdigest()
    if "Dockerfile" not in files:
        raise refused("missing Dockerfile", context=str(context))
    return files


def context_digest(files: Mapping[str, str]) -> str:
    """willmat's context identity: SHA-256 of the sorted file-digest JSON."""
    return hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()


def _instructions(text: str) -> Iterator[str]:
    """Logical Dockerfile lines (continuations joined, comments dropped)."""
    current = ""
    for line in text.splitlines():
        stripped = line.strip()
        if not current and (not stripped or stripped.startswith("#")):
            continue
        if stripped.endswith("\\"):
            current += stripped[:-1] + " "
            continue
        yield current + stripped
        current = ""
    if current:
        yield current


def check_dockerfile(text: str) -> None:
    """Pinned external bases only, and nothing read from a local context."""
    bases = re.findall(r"^FROM\s+(\S+)", text, re.I | re.M)
    aliases = re.findall(r"^FROM\s+\S+\s+AS\s+(\S+)", text, re.I | re.M)
    if not bases or any(
        not _PIN.fullmatch(base) and base not in aliases for base in bases
    ):
        raise refused("all external FROM images must be digest pinned", bases=bases)
    for line in _instructions(text):
        words = line.split()
        verb = words[0].upper()
        if verb not in {"COPY", "ADD"}:
            continue
        flags = [w for w in words[1:] if w.startswith("--")]
        if any(flag.startswith("--from=") for flag in flags):
            continue
        sources = [w for w in words[1:] if not w.startswith("--")][:-1]
        remote = (
            verb == "ADD"
            and sources
            and all(re.match(r"^(https?://|git@)", s) for s in sources)
        )
        if not remote and not all(s.startswith("<<") for s in sources):
            raise refused(
                "Lavas ImageBuild receives only the Dockerfile text, so "
                f"{verb} cannot read the local build context",
                instruction=line[:200],
            )


# -- willmat mirrors (``images/mirrors.py``) ---------------------------------------


def load_mirrors(path: str | None, harbor: Harbor) -> dict[str, dict[str, Any]]:
    """Verified mirrors from a willmat ``mirrors.json``; empty without one."""
    if path is None:
        return {}
    try:
        records = json.loads(Path(path).read_text())
    except OSError:
        return {}
    except ValueError:
        raise refused("image mirror map is not JSON", path=path) from None
    if not isinstance(records, dict) or records.get("schema_version") != 1:
        raise refused("unsupported image mirror map", path=path)
    settings = harbor.settings
    if not settings.mirror_project:
        raise refused("harbor.mirror_project is required with image_build.mirrors")
    host = re.escape(settings.host)
    pin = re.compile(host + r"/[a-z0-9._/-]+@sha256:[0-9a-f]{64}")
    prefix = f"{settings.host}/{settings.mirror_project}/"
    result: dict[str, dict[str, Any]] = {}
    for source, record in (records.get("images") or {}).items():
        target = record.get("image", "")
        if (
            not pin.fullmatch(source)
            or not pin.fullmatch(target)
            or not target.startswith(prefix)
            or not record.get("tags")
            or not record.get("receipt")
        ):
            raise refused("unverified image mirror: " + source)
        if record.get("verification") == "identical_manifest_digest":
            if source.rsplit("@", 1)[1] != target.rsplit("@", 1)[1]:
                raise refused("mirror manifest identity differs: " + source)
        elif record.get("verification") == "identical_rootfs_and_runtime_config":
            proof = record.get("content_proof") or {}
            if (
                proof.get("source") != source
                or proof.get("image") != target
                or not re.fullmatch("[0-9a-f]{64}", proof.get("rootfs_sha256", ""))
                or not re.fullmatch(
                    "[0-9a-f]{64}", proof.get("runtime_config_sha256", "")
                )
            ):
                raise refused("mirror content proof missing or mismatched: " + source)
        else:
            raise refused("unverified image mirror: " + source)
        result[source] = record
    return result


def preferred_entry(
    entry: dict[str, Any], mapping: Mapping[str, dict[str, Any]]
) -> dict[str, Any]:
    """willmat ``preferred_entry``: a verified mirror replaces its source."""
    mirror = mapping.get(entry["image"])
    if not mirror:
        return dict(entry)
    return dict(
        entry,
        image=mirror["image"],
        tags=list(mirror["tags"]),
        mirrored_from=entry["image"],
        mirror_receipt=mirror["receipt"],
    )


# -- receipt files -----------------------------------------------------------------


def read_json(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        raise refused("build receipt is unreadable", path=str(path)) from error
    return value if isinstance(value, dict) else None


def write_json(path: Path, value: Any) -> None:
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        temp.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def locked(path: Path) -> Iterator[None]:
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield
