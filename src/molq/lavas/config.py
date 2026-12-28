"""The Lavas part of a cluster definition: ``lifecycle.config``.

molq passes this object on without reading it. It names the environment
variable that holds the API key and never contains the key itself.
"""

from __future__ import annotations

import os
import posixpath
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from molq.errors import MolqError

DEFAULT_API = "http://api.lavas.will"
# willmat configs/deployment.example.json ``harbor``: the internal registry.
DEFAULT_HARBOR = "harbor.will"
DEFAULT_HARBOR_ALIASES = ("harbor.will.wq",)
# willmat deployment ``lavas.build_cpu`` / ``build_memory_gib``.
DEFAULT_BUILD_CPU, DEFAULT_BUILD_MEMORY_GIB = 4, 16
DEFAULT_BUILD_SECONDS = 86400
_PIN = re.compile(r"^[0-9a-f]{64}$")
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_HOST = re.compile(r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]+)?$")
# willmat images/build.py: the repository prefix of built images.
_PREFIX = re.compile(r"^[a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)+$")
_PROJECT = re.compile(r"^[a-z0-9][a-z0-9._-]*$")


def invalid(message: str, **context: Any) -> MolqError:
    """Configuration errors are input errors of the cluster definition."""
    return MolqError("INVALID_INPUT", f"Lavas cluster config: {message}", **context)


def _clean_path(path: str) -> bool:
    return path.startswith("/") and posixpath.normpath(path) == path.rstrip("/")


@dataclass(frozen=True)
class HarborSettings:
    """The internal Harbor registry (willmat deployment ``harbor``).

    Args:
        host: Registry host that Lavas pulls from and pushes to.
        aliases: Other names of the same registry; references through an alias
            are rewritten to ``host``. Any other registry is refused.
        api: Base URL of the Harbor API, default ``https://<host>``. Requests
            are anonymous; TLS follows ``insecure_skip_verify``/``ca_file``.
        mirror_project: Harbor project of willmat's verified mirrors; needed
            only with ``image_build.mirrors``.
        pin_sha256: Hex SHA-256 of Harbor's DER leaf certificate, checked
            instead of a chain (``pin_sha256`` of the cluster is the API's).
    """

    host: str = DEFAULT_HARBOR
    aliases: tuple[str, ...] = DEFAULT_HARBOR_ALIASES
    api: str | None = None
    mirror_project: str | None = None
    pin_sha256: str | None = None

    @property
    def base_url(self) -> str:
        """Base URL of the Harbor API."""
        return self.api or f"https://{self.host}"


@dataclass(frozen=True)
class BuildSettings:
    """Image builds through Lavas ImageBuild (willmat ``images/build.py``).

    Args:
        repository_prefix: Built images are pushed to
            ``<harbor>/<prefix>-<family>:pipeline-<context digest[:16]>``.
        resource_groups: Resource groups of the build machine; default the
            cluster's ``resource_group``.
        cpu: CPUs of the build machine (willmat ``build_cpu``).
        memory_gib: Memory of the build machine (willmat ``build_memory_gib``).
        receipts: Directory of build plans and receipts, one directory per
            build key below ``<receipts>/<family>/``.
        timeout_seconds: Longest wait for one build; on expiry
            a build this call created is cancelled.
        poll_seconds: Interval between build state reads (willmat: up to 30).
        mirrors: Optional willmat ``images/mirrors.json``; a pinned base with a
            verified mirror is built from the mirror.
        digest_from_build_log: The target project is private (anonymous
            Harbor reads answer 401/403). Existence and reuse are then decided
            by ImageBuild records and receipts, the outcome may be read from
            the build log, the pushed digest is parsed from it, and the tag's
            final digest is confirmed by a Lavas resolve probe (wisehub
            ``[harbor] digest_from_build_log``).
        resolve_timeout_seconds: Longest wait for that resolve probe.
    """

    repository_prefix: str
    receipts: str
    resource_groups: tuple[str, ...] = ()
    cpu: int = DEFAULT_BUILD_CPU
    memory_gib: int = DEFAULT_BUILD_MEMORY_GIB
    timeout_seconds: int = DEFAULT_BUILD_SECONDS
    poll_seconds: float = 30.0
    mirrors: str | None = None
    digest_from_build_log: bool = False
    resolve_timeout_seconds: int = 900


@dataclass(frozen=True)
class LavasConfig:
    """Validated Lavas settings of one cluster.

    Args:
        api_key_env: Name of the environment variable holding the API key.
        owner: The Lavas account (``/api_keys/verify`` username) the key must
            belong to. Nothing is opened or closed under another account.
        resource_group: Lavas resource group (machine pool).
        user_group: Lavas user group (account) of the devbox; images need none.
        image: Image of the devbox, ``repo:tag``. It needs ``rsync`` and ``bash``.
        machine_type: Machine types to choose from, for example ``["G5090"]``.
        storage_types: Shared storage mounted in the devbox.
        exclude_mount_paths: Shared mounts to leave out (exact mount paths).
        identity_file: Private SSH key for the devbox, its ``.pub`` beside it.
            Default: ``~/.ssh/molq-lavas``, made on first use.
        priority: Lavas priority.
        preemption_class: ``normal``, ``protected`` or ``critical``.
        api: Base URL of the Lavas API. The internal API is plain
            ``http://api.lavas.will`` (the SDK default); ``https://`` URLs are
            verified with the system store, ``ca_file`` and/or ``pin_sha256``,
            unless ``insecure_skip_verify`` is set.
        ca_file: PEM bundle used to verify the server certificate chain.
        pin_sha256: Hex SHA-256 of the server's DER leaf certificate.
        insecure_skip_verify: Skip TLS certificate and hostname verification
            for ``https://`` URLs (Lavas API and Harbor), as the Lavas manual
            prescribes for the internal ``*.will`` services. Exclusive with
            ``ca_file`` and ``pin_sha256``.
        timeout_seconds: Deadline of one whole HTTP request.
        harbor: The internal Harbor registry.
        image_build: Settings of the ``lavas`` image preparer; ``None`` when
            the cluster builds no images.
    """

    api_key_env: str
    owner: str
    resource_group: str
    user_group: str | None = None
    image: str | None = None
    machine_type: tuple[str, ...] = ()
    storage_types: tuple[str, ...] = ("all-flash",)
    exclude_mount_paths: tuple[str, ...] = ()
    identity_file: str | None = None
    priority: int = 5
    preemption_class: str = "NORMAL"
    api: str = DEFAULT_API
    ca_file: str | None = None
    pin_sha256: str | None = None
    insecure_skip_verify: bool = False
    timeout_seconds: float = 30.0
    harbor: HarborSettings = field(default_factory=HarborSettings)
    image_build: BuildSettings | None = None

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

        known = {f for f in cls.__dataclass_fields__}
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
        pin = _pin(raw.get("pin_sha256"))
        harbor = _harbor(raw.get("harbor", {}))
        skip = raw.get("insecure_skip_verify", False)
        if not isinstance(skip, bool):
            raise invalid("insecure_skip_verify must be true or false")
        if skip and (pin or harbor.pin_sha256 or raw.get("ca_file")):
            raise invalid("insecure_skip_verify excludes ca_file and pin_sha256")
        excluded = tuple(_strings(raw, "exclude_mount_paths"))
        if any(not _clean_path(path) for path in excluded):
            raise invalid("exclude_mount_paths must be clean absolute paths")
        timeout = raw.get("timeout_seconds", 30)
        if not isinstance(timeout, (int, float)) or not 0 < timeout <= 60:
            raise invalid("timeout_seconds must be in (0, 60]")
        priority = raw.get("priority", 5)
        if type(priority) is not int or priority < 1:
            raise invalid("priority must be a positive integer")
        preemption = (text("preemption_class", required=False) or "normal").upper()
        if preemption not in {"NORMAL", "PROTECTED", "CRITICAL"}:
            raise invalid("preemption_class must be normal, protected or critical")
        # Harbor is https unless told otherwise, even where the API is not.
        plain = harbor.base_url.startswith("http://")
        if parts.scheme == "http" and (pin or (plain and raw.get("ca_file"))):
            raise invalid("ca_file and pin_sha256 apply only to https:// URLs")
        if plain and harbor.pin_sha256:
            raise invalid("harbor.pin_sha256 applies only to an https:// URL")
        group = text("resource_group") or ""
        return cls(
            api_key_env=key_env,
            owner=text("owner") or "",
            resource_group=group,
            user_group=text("user_group", required=False),
            image=text("image", required=False),
            machine_type=tuple(_strings(raw, "machine_type")),
            storage_types=tuple(_strings(raw, "storage_types", ["all-flash"])),
            exclude_mount_paths=excluded,
            identity_file=text("identity_file", required=False),
            priority=priority,
            preemption_class=preemption,
            api=api.rstrip("/"),
            ca_file=text("ca_file", required=False),
            pin_sha256=pin,
            insecure_skip_verify=skip,
            timeout_seconds=float(timeout),
            harbor=harbor,
            image_build=_image_build(raw.get("image_build"), group),
        )


def _pin(value: Any) -> str | None:
    if value is None:
        return None
    pin = value.replace(":", "").lower() if isinstance(value, str) else ""
    if not _PIN.match(pin):
        raise invalid("pin_sha256 must be 64 hex digits", field="pin_sha256")
    return pin


def _harbor(raw: Any) -> HarborSettings:
    if not isinstance(raw, Mapping):
        raise invalid("harbor must be an object", field="harbor")
    unknown = sorted(
        str(k) for k in set(raw) - set(HarborSettings.__dataclass_fields__)
    )
    if unknown:
        raise invalid("unknown harbor fields " + ", ".join(unknown), fields=unknown)
    host = raw.get("host", DEFAULT_HARBOR)
    aliases = _strings(raw, "aliases", list(DEFAULT_HARBOR_ALIASES))
    for name in (host, *aliases):
        if not isinstance(name, str) or not _HOST.match(name):
            raise invalid("harbor host and aliases must be registry hosts")
    api = raw.get("api")
    if api is not None:
        parts = urlsplit(api) if isinstance(api, str) else None
        if parts is None or parts.scheme not in {"http", "https"} or not parts.hostname:
            raise invalid("harbor.api must be an http:// or https:// URL")
        api = api.rstrip("/")
    project = raw.get("mirror_project")
    if project is not None and (
        not isinstance(project, str) or not _PROJECT.match(project)
    ):
        raise invalid("harbor.mirror_project must be a Harbor project name")
    return HarborSettings(
        host=host,
        aliases=tuple(aliases),
        api=api,
        mirror_project=project,
        pin_sha256=_pin(raw.get("pin_sha256")),
    )


def default_receipts() -> str:
    """``$XDG_STATE_HOME/molq-lavas/image-builds`` (``~/.local/state`` default)."""
    state = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    return os.path.join(state, "molq-lavas", "image-builds")


def _image_build(raw: Any, resource_group: str) -> BuildSettings | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise invalid("image_build must be an object", field="image_build")
    unknown = sorted(str(k) for k in set(raw) - set(BuildSettings.__dataclass_fields__))
    if unknown:
        raise invalid(
            "unknown image_build fields " + ", ".join(unknown), fields=unknown
        )
    prefix = raw.get("repository_prefix")
    if not isinstance(prefix, str) or not _PREFIX.match(prefix):
        raise invalid(
            "image_build.repository_prefix must be <project>/<name>[/...] in "
            "lowercase letters, digits and dashes"
        )
    receipts = raw.get("receipts", default_receipts())
    if not isinstance(receipts, str) or not _clean_path(receipts):
        raise invalid("image_build.receipts must be a clean absolute path")
    groups = _strings(raw, "resource_groups", [resource_group])
    numbers = {}
    for key, default, high in (
        ("cpu", DEFAULT_BUILD_CPU, None),
        ("memory_gib", DEFAULT_BUILD_MEMORY_GIB, None),
        ("timeout_seconds", DEFAULT_BUILD_SECONDS, None),
        ("resolve_timeout_seconds", 900, 7200),
    ):
        value = raw.get(key, default)
        if type(value) is not int or value < 1 or (high and value > high):
            bound = f"in [1, {high}]" if high else "at least 1"
            raise invalid(f"image_build.{key} must be an integer {bound}")
        numbers[key] = value
    poll = raw.get("poll_seconds", 30)
    if (
        isinstance(poll, bool)
        or not isinstance(poll, (int, float))
        or not (0 < poll <= 300)
    ):
        raise invalid("image_build.poll_seconds must be in (0, 300]")
    from_log = raw.get("digest_from_build_log", False)
    if not isinstance(from_log, bool):
        raise invalid("image_build.digest_from_build_log must be true or false")
    mirrors = raw.get("mirrors")
    if mirrors is not None and (
        not isinstance(mirrors, str) or not mirrors.startswith("/")
    ):
        raise invalid("image_build.mirrors must be an absolute path")
    return BuildSettings(
        repository_prefix=prefix,
        receipts=receipts.rstrip("/"),
        resource_groups=tuple(groups),
        poll_seconds=float(poll),
        mirrors=mirrors,
        digest_from_build_log=from_log,
        **numbers,
    )


def _strings(
    source: Mapping[str, Any], key: str, default: list[str] | None = None
) -> list[str]:
    value = source.get(key, default or [])
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        raise invalid(f"{key} must be a list of strings", field=key)
    return value
