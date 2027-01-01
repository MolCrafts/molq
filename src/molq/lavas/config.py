"""The Lavas part of a cluster definition: ``lifecycle.config`` and ``image.config``.

molq passes this object on without reading it. It names the environment
variable that holds the API key and never contains the key itself.
"""

from __future__ import annotations

import dataclasses
import os
import posixpath
import re
from collections.abc import Callable, Mapping
from dataclasses import MISSING, dataclass, field
from typing import Any
from urllib.parse import urlsplit

from molq.errors import MolqError

Check = Callable[[Any], Any]


def invalid(message: str, **context: Any) -> MolqError:
    """Configuration errors are input errors of the cluster definition."""
    return MolqError("INVALID_INPUT", f"Lavas cluster config: {message}", **context)


# -- checks ------------------------------------------------------------------------
#
# A check returns the value as the programs use it, or raises ValueError with what
# it must be.


def _setting(check: Check, default: Any = MISSING) -> Any:
    """A field read by ``check``; one without a default is required."""
    return field(default=default, metadata={"check": check})


def _matching(pattern: str, what: str) -> Check:
    def check(value: Any) -> str:
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise ValueError(f"must be {what}")
        return value

    return check


def _number(
    kinds: type | tuple[type, ...], what: str, low: float, high: float
) -> Check:
    def check(value: Any) -> Any:
        if (
            isinstance(value, bool)
            or not isinstance(value, kinds)
            or not low <= value <= high
        ):
            raise ValueError(f"must be {what}")
        return value

    return check


def _tuple(check: Check, what: str) -> Check:
    def checked(value: Any) -> tuple[Any, ...]:
        if not isinstance(value, list):
            raise ValueError(f"must be a list of {what}")
        return tuple(map(check, value))

    return checked


def _flag(value: Any) -> bool:
    if not isinstance(value, bool):
        raise ValueError("must be true or false")
    return value


def _url(value: Any) -> str:
    parts = urlsplit(value) if isinstance(value, str) else None
    if parts is None or parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError("must be an http:// or https:// URL")
    return value.rstrip("/")


def _path(value: Any) -> str:
    path = value.rstrip("/") if isinstance(value, str) else ""
    if not path.startswith("/") or posixpath.normpath(path) != path:
        raise ValueError("must be a clean absolute path")
    return value


def _pin(value: Any) -> str:
    pin = value.replace(":", "").lower() if isinstance(value, str) else ""
    if not re.fullmatch("[0-9a-f]{64}", pin):
        raise ValueError("must be 64 hex digits")
    return pin


def _preemption(value: Any) -> str:
    if value not in ("normal", "protected", "critical"):
        raise ValueError("must be normal, protected or critical")
    return value.upper()


_text = _matching(r"(?s).+", "a nonempty string")
_texts = _tuple(_text, "strings")
_count = _number(int, "a positive integer", 1, float("inf"))
_host = _matching(r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]+)?", "a registry host")


def _read[T](kind: type[T], raw: Any, where: str = "") -> T:
    """The settings ``kind`` of ``raw``; an unknown or unusable field is an error."""
    if not isinstance(raw, Mapping):
        raise invalid(f"{where.rstrip('.') or 'it'} must be an object")
    fields = {item.name: item for item in dataclasses.fields(kind)}  # ty: ignore[invalid-argument-type]
    unknown = sorted(where + str(key) for key in set(raw) - set(fields))
    if unknown:
        raise invalid("unknown fields " + ", ".join(unknown), fields=unknown)
    values = {}
    for name, item in fields.items():
        value = raw.get(name)
        if value is None:
            if item.default is MISSING and item.default_factory is MISSING:
                raise invalid(f"{where}{name} is required", field=where + name)
            continue
        try:
            values[name] = item.metadata["check"](value)
        except ValueError as error:
            raise invalid(f"{where}{name} {error}", field=where + name) from None
    return kind(**values)


# -- settings ----------------------------------------------------------------------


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

    host: str = _setting(_host, "harbor.will")
    aliases: tuple[str, ...] = _setting(
        _tuple(_host, "registry hosts"), ("harbor.will.wq",)
    )
    api: str | None = _setting(_url, None)
    mirror_project: str | None = _setting(
        _matching(r"[a-z0-9][a-z0-9._-]*", "a Harbor project name"), None
    )
    pin_sha256: str | None = _setting(_pin, None)

    @property
    def base_url(self) -> str:
        """Base URL of the Harbor API."""
        return self.api or f"https://{self.host}"


def default_receipts() -> str:
    """``$XDG_STATE_HOME/molq-lavas/image-builds`` (``~/.local/state`` default)."""
    state = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    return os.path.join(state, "molq-lavas", "image-builds")


@dataclass(frozen=True)
class BuildSettings:
    """Image builds through Lavas ImageBuild (willmat ``images/build.py``).

    Args:
        repository_prefix: Built images are pushed to
            ``<harbor>/<prefix>-<family>:pipeline-<context digest[:16]>``.
        receipts: Directory of build plans and receipts, one directory per
            build key below ``<receipts>/<family>/``.
        resource_groups: Resource groups of the build machine; default the
            cluster's ``resource_group``.
        cpu: CPUs of the build machine (willmat ``build_cpu``).
        memory_gib: Memory of the build machine (willmat ``build_memory_gib``).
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

    repository_prefix: str = _setting(
        _matching(
            r"[a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)+",
            "<project>/<name>[/...] in lowercase letters, digits and dashes",
        )
    )
    receipts: str = field(default_factory=default_receipts, metadata={"check": _path})
    resource_groups: tuple[str, ...] = _setting(_texts, ())
    cpu: int = _setting(_count, 4)
    memory_gib: int = _setting(_count, 16)
    timeout_seconds: int = _setting(_count, 86400)
    poll_seconds: float = _setting(
        _number((int, float), "above 0 and at most 300", 1e-3, 300), 30.0
    )
    mirrors: str | None = _setting(_path, None)
    digest_from_build_log: bool = _setting(_flag, False)
    resolve_timeout_seconds: int = _setting(
        _number(int, "an integer from 1 to 7200", 1, 7200), 900
    )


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
        image_build: Settings of the image program; ``None`` when the cluster
            builds no images.
    """

    api_key_env: str = _setting(
        _matching(r"[A-Za-z_][A-Za-z0-9_]*", "the name of an environment variable")
    )
    owner: str = _setting(_text)
    resource_group: str = _setting(_text)
    user_group: str | None = _setting(_text, None)
    image: str | None = _setting(_text, None)
    machine_type: tuple[str, ...] = _setting(_texts, ())
    storage_types: tuple[str, ...] = _setting(_texts, ("all-flash",))
    exclude_mount_paths: tuple[str, ...] = _setting(
        _tuple(_path, "clean absolute paths"), ()
    )
    identity_file: str | None = _setting(_text, None)
    priority: int = _setting(_count, 5)
    preemption_class: str = _setting(_preemption, "NORMAL")
    api: str = _setting(_url, "http://api.lavas.will")
    ca_file: str | None = _setting(_text, None)
    pin_sha256: str | None = _setting(_pin, None)
    insecure_skip_verify: bool = _setting(_flag, False)
    timeout_seconds: float = _setting(
        _number((int, float), "above 0 and at most 60", 1e-3, 60), 30.0
    )
    harbor: HarborSettings = _setting(
        lambda raw: _read(HarborSettings, raw, "harbor."), HarborSettings()
    )
    image_build: BuildSettings | None = _setting(
        lambda raw: _read(BuildSettings, raw, "image_build."), None
    )

    def __post_init__(self) -> None:
        pinned = self.pin_sha256 or self.harbor.pin_sha256
        if self.insecure_skip_verify and (pinned or self.ca_file):
            raise invalid("insecure_skip_verify excludes ca_file and pin_sha256")
        # Harbor is https unless told otherwise, even where the API is not.
        plain = self.harbor.base_url.startswith("http://")
        if self.api.startswith("http://") and (
            self.pin_sha256 or (plain and self.ca_file)
        ):
            raise invalid("ca_file and pin_sha256 apply only to https:// URLs")
        if plain and self.harbor.pin_sha256:
            raise invalid("harbor.pin_sha256 applies only to an https:// URL")

    @classmethod
    def parse(cls, raw: Mapping[str, Any]) -> LavasConfig:
        """Validate the ``config`` of a program."""
        config = _read(cls, raw)
        build = config.image_build
        if build is None or build.resource_groups:
            return config
        build = dataclasses.replace(build, resource_groups=(config.resource_group,))
        return dataclasses.replace(config, image_build=build)
