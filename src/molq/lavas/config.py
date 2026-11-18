"""Cluster ``external.config`` for the Lavas Scheduler.

molq passes this object verbatim; only this package interprets it. It names the
environment variable that holds the API key and never contains the key itself.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from molq.errors import MolqError

DEFAULT_API = "http://api.lavas.will"
_PIN = re.compile(r"^[0-9a-f]{64}$")
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def invalid(message: str, **context: Any) -> MolqError:
    """Configuration errors are input errors of the cluster definition."""
    return MolqError("INVALID_INPUT", f"Lavas cluster config: {message}", **context)


@dataclass(frozen=True)
class Storage:
    """Shared storage the job container sees.

    Args:
        types: Lavas storage types to mount (``StorageSpec.WithStorageTypes``).
        exclude_mount_paths: Mount paths to leave out
            (``StorageSpec.ExcludeMountPaths``).
        mount_paths: Every mount path the selected storage types bring into a
            job, declared by the operator. Isolation is a deny-list on Lavas
            (``ExcludeMountPaths``), so with ``isolate="job_dir"`` submission
            is refused while this list is empty (fail closed).
        isolate: ``"job_dir"`` (default) mounts only the job's own run
            directory (and declared read-only inputs) through
            ``StorageSpec.MountOverrides``, and excludes every other configured
            root; ``"project"`` mounts only the job's project root (the
            experiment folder passed as ``--project-root``) at the shared root
            that contains it, with no further mounts; ``"none"`` mounts the
            selected storage types whole.
        shared_roots: Exact Lavas mount paths (``MountOverride.MountPath``
            values from the user's data permissions); the selected storage mounts at the
            same path in the container and on the hosts that read job files.
            Every job directory must lie below one of them.
    """

    types: tuple[str, ...]
    exclude_mount_paths: tuple[str, ...]
    shared_roots: tuple[str, ...]
    isolate: str = "job_dir"
    mount_paths: tuple[str, ...] = ()

    def root_of(self, path: str) -> str | None:
        """The longest shared root that ``path`` is equal to or below."""
        best = None
        for root in self.shared_roots:
            base = root.rstrip("/")
            if (path == base or path.startswith(base + "/")) and (
                best is None or len(base) > len(best)
            ):
                best = base
        return best

    def contains(self, directory: str) -> bool:
        """Whether ``directory`` lies strictly below a shared root."""
        return any(
            directory.startswith(root.rstrip("/") + "/") for root in self.shared_roots
        )


@dataclass(frozen=True)
class LavasConfig:
    """Validated Lavas cluster configuration.

    Args:
        api: Base URL of the Lavas API. The internal API is plain
            ``http://api.lavas.will`` (the SDK default); ``https://`` URLs are
            verified with the system store, ``ca_file`` and/or ``pin_sha256``,
            unless ``insecure_skip_verify`` is set.
        api_key_env: Name of the environment variable holding the API key.
        resource_group: Lavas resource group for jobs.
        user_group: Lavas user group for jobs.
        storage: Shared storage selection and roots.
        ttl_seconds: Platform retention after a job finishes; after it the job
            is deleted and its final state is no longer observable.
        ca_file: PEM bundle used to verify the server certificate chain.
        pin_sha256: Hex SHA-256 of the server's DER leaf certificate.
        timeout_seconds: Per-HTTP-request deadline.
        insecure_skip_verify: Skip TLS certificate and hostname verification
            for ``https://`` URLs, as the Lavas manual prescribes for the
            internal ``*.will`` services. Exclusive with ``ca_file`` and
            ``pin_sha256``.
    """

    api: str
    api_key_env: str
    resource_group: str
    user_group: str
    storage: Storage
    ttl_seconds: int = 600
    ca_file: str | None = None
    pin_sha256: str | None = None
    timeout_seconds: float = 30.0
    insecure_skip_verify: bool = False

    @classmethod
    def parse(cls, raw: Mapping[str, Any]) -> LavasConfig:
        """Validate the raw cluster config."""

        def text(key: str, required: bool = True) -> str | None:
            value = raw.get(key)
            if value is None and not required:
                return None
            if not isinstance(value, str) or not value:
                raise invalid(f"{key} must be a nonempty string", field=key)
            return value

        known = {
            "api",
            "api_key_env",
            "resource_group",
            "user_group",
            "storage",
            "ttl_seconds",
            "ca_file",
            "pin_sha256",
            "timeout_seconds",
            "insecure_skip_verify",
        }
        unknown = sorted(set(raw) - known)
        if unknown:
            raise invalid("unknown fields " + ", ".join(unknown), fields=unknown)
        api = text("api", required=False) or DEFAULT_API
        parts = urlsplit(api)
        if parts.scheme not in {"http", "https"} or not parts.hostname:
            raise invalid("api must be an http:// or https:// URL", field="api")
        key_env = text("api_key_env") or ""
        if not _ENV_NAME.match(key_env):
            raise invalid("api_key_env must name an environment variable")
        pin = text("pin_sha256", required=False)
        if pin is not None:
            pin = pin.replace(":", "").lower()
            if not _PIN.match(pin):
                raise invalid("pin_sha256 must be 64 hex digits", field="pin_sha256")
        if parts.scheme == "http" and (pin or raw.get("ca_file")):
            raise invalid("ca_file and pin_sha256 apply only to https:// URLs")
        insecure = raw.get("insecure_skip_verify", False)
        if not isinstance(insecure, bool):
            raise invalid("insecure_skip_verify must be true or false")
        if insecure and (pin or raw.get("ca_file")):
            raise invalid("insecure_skip_verify excludes ca_file and pin_sha256")
        storage = raw.get("storage")
        if not isinstance(storage, Mapping):
            raise invalid("storage must be an object", field="storage")
        roots = tuple(_strings(storage, "shared_roots", required=True))
        for root in roots:
            if not root.startswith("/") or posixpath.normpath(root) != root.rstrip("/"):
                raise invalid("storage.shared_roots must be clean absolute paths")
        isolate = storage.get("isolate", "job_dir")
        if isolate not in {"job_dir", "project", "none"}:
            raise invalid('storage.isolate must be "job_dir", "project" or "none"')
        paths = tuple(p.rstrip("/") for p in _strings(storage, "mount_paths"))
        if any(not p.startswith("/") for p in paths):
            raise invalid("storage.mount_paths must be absolute paths")
        missing = [r.rstrip("/") for r in roots if paths and r.rstrip("/") not in paths]
        if missing:
            raise invalid(
                "storage.mount_paths must include every shared root", roots=missing
            )
        ttl = raw.get("ttl_seconds", 600)
        timeout = raw.get("timeout_seconds", 30)
        if not isinstance(ttl, int) or isinstance(ttl, bool) or ttl < 0:
            raise invalid("ttl_seconds must be a nonnegative integer")
        if not isinstance(timeout, (int, float)) or not 0 < timeout <= 600:
            raise invalid("timeout_seconds must be in (0, 600]")
        return cls(
            api=api.rstrip("/"),
            api_key_env=key_env,
            resource_group=text("resource_group") or "",
            user_group=text("user_group") or "",
            storage=Storage(
                types=tuple(_strings(storage, "types")),
                exclude_mount_paths=tuple(_strings(storage, "exclude_mount_paths")),
                shared_roots=roots,
                isolate=isolate,
                mount_paths=paths,
            ),
            ttl_seconds=ttl,
            ca_file=text("ca_file", required=False),
            pin_sha256=pin,
            timeout_seconds=float(timeout),
            insecure_skip_verify=insecure,
        )


def _strings(source: Mapping[str, Any], key: str, required: bool = False) -> list[str]:
    value = source.get(key, [] if not required else None)
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        raise invalid(f"storage.{key} must be a list of strings")
    if required and not value:
        raise invalid(f"storage.{key} must not be empty")
    known = {"types", "exclude_mount_paths", "shared_roots", "isolate", "mount_paths"}
    extra = sorted(set(source) - known)
    if extra:
        raise invalid("unknown storage fields " + ", ".join(extra))
    return value
