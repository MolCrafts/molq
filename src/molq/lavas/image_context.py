"""Build context and mirrors of the Lavas image program.

willmat-pipeline ``images/build.py`` ``prepare`` (context rules) and
``images/mirrors.py`` (verified mirror map), without importing willmat.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from molq.lavas.failures import detail, refused
from molq.lavas.harbor import Harbor

_PRIVATE = {"private", ".git", ".env", "auth.json", "credentials.json"}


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


# -- willmat mirrors (``images/mirrors.py``) ---------------------------------------


def load_mirrors(path: str | None, harbor: Harbor) -> dict[str, dict[str, Any]]:
    """Verified mirrors from a willmat ``mirrors.json``; empty without one."""
    if path is None:
        return {}
    try:
        records = json.loads(Path(path).read_text())
    except OSError as error:
        raise refused(
            "image mirror map is unreadable", path=path, detail=detail(error)
        ) from None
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
