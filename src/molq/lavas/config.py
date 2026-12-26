"""Cluster ``external.config`` for the Lavas Scheduler.

molq passes this object verbatim; only this package interprets it. It names the
environment variable that holds the API key and never contains the key itself.

Jobs run on Lavas agent sandboxes, following the willmat-pipeline sandbox
specification: a sandbox mounts no shared storage, so files are staged in and
out through the sandbox file API.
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
# willmat make_config: the sandbox excludes every shared-storage mount path.
DEFAULT_EXCLUDE_MOUNT_PATHS = ("/mdata", "/mdata_ec", "/WillRawData4")
DEFAULT_LIFETIME = 86400
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_PIN = re.compile(r"^[0-9a-f]{64}$")
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_HOST = re.compile(r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]+)?$")
# willmat images/build.py: the repository prefix of built images.
_PREFIX = re.compile(r"^[a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)+$")
_PROJECT = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
# Removed keys, rejected with what replaces them.
_REMOVED = {
    "storage": "agent sandboxes mount no shared storage; use shared_roots "
    "(host roots of job directories) and exclude_mount_paths",
    "ttl_seconds": "a sandbox is deleted after its results are staged out; "
    "use lifetime_seconds for its maximum life",
    "ttl_unit": "Lavas reads CreateAgentSandbox.TtlSeconds in seconds and molq "
    "always sends seconds; delete the key",
}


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
    """

    host: str = DEFAULT_HARBOR
    aliases: tuple[str, ...] = DEFAULT_HARBOR_ALIASES
    api: str | None = None
    mirror_project: str | None = None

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
    """Validated Lavas cluster configuration.

    Args:
        api: Base URL of the Lavas API. The internal API is plain
            ``http://api.lavas.will`` (the SDK default); ``https://`` URLs are
            verified with the system store, ``ca_file`` and/or ``pin_sha256``,
            unless ``insecure_skip_verify`` is set. Sandbox endpoints are paths
            below the same base URL.
        api_key_env: Name of the environment variable holding the API key.
        resource_group: Default Lavas resource group (machine pool) of a
            sandbox; ``scheduling.partition`` overrides it per job.
        user_group: Default Lavas user group of a sandbox;
            ``scheduling.account`` overrides it per job.
        owner: The Lavas account (``/api_keys/verify`` username) that owns the
            sandboxes. Cleanup refuses to delete anything under another account.
        shared_roots: Host directories that contain job directories. The
            plugin reads and writes run directories there, and before a job
            starts it checks that none of them is visible inside the sandbox.
        exclude_mount_paths: ``StorageSpec.ExcludeMountPaths`` of every
            sandbox. Each shared root must lie at or below one of them.
        input_cache: Host directory of input packs.
        input_cache_bytes: Size above which unused packs are dropped.
        stage_step_seconds: Longest time one query spends sending inputs. The
            next query continues. Keep it below the cluster's
            ``external.timeout_seconds``.
        lifetime_seconds: Sandbox lifetime when a job sets no
            ``time_limit_seconds``; more than ``stage_reserve_seconds``.
        stage_reserve_seconds: Part of the lifetime kept for staging results
            out: the job command is stopped this long before the sandbox
            expires.
        max_output_bytes: Largest run directory staged back (uncompressed).
        transfer_timeout_seconds: Deadline of one sandbox command or file
            transfer.
        cpu_budget: Path of a willmat ``cpu-budget`` settings file
            (``{"enabled", "max_cpu", "state"}``). When set, submit reserves
            the sandbox CPUs in that shared ledger and releases them only
            after verified cleanup.
        harbor_check: Before creating a sandbox, ask the image's Harbor
            registry that the tag still resolves to the pinned digest.
        ca_file: PEM bundle used to verify the server certificate chain.
        pin_sha256: Hex SHA-256 of the server's DER leaf certificate.
        timeout_seconds: Per-HTTP-request deadline of control-plane calls.
        insecure_skip_verify: Skip TLS certificate and hostname verification
            for ``https://`` URLs (Lavas API and Harbor), as the Lavas manual
            prescribes for the internal ``*.will`` services. Exclusive with
            ``ca_file`` and ``pin_sha256``.
        image_tags: Optional explicit overrides of image resolution. Lavas
            pulls only ``repo:tag`` references and refuses digests, while a job
            spec names ``repo@sha256:...``; normally the tag is looked up in
            Harbor by digest. An entry here maps a digest reference to the tag
            to use instead (checked against Harbor only with ``harbor_check``).
        harbor: The internal Harbor registry.
        image_build: Settings of the ``lavas`` image preparer; ``None`` when
            the cluster builds no images.
        built_images: Registry file of images the ``lavas`` preparer built
            (``repo@sha256:...`` -> target tag and build evidence). The
            preparer writes it; the Scheduler resolves images from it before
            asking Harbor, which is the only way for a private project.
    """

    api: str
    api_key_env: str
    resource_group: str
    user_group: str
    owner: str
    shared_roots: tuple[str, ...]
    exclude_mount_paths: tuple[str, ...] = DEFAULT_EXCLUDE_MOUNT_PATHS
    input_cache: str = field(default_factory=lambda: default_input_cache())
    input_cache_bytes: int = 20 * 1024**3
    stage_step_seconds: int = 40
    lifetime_seconds: int = DEFAULT_LIFETIME
    stage_reserve_seconds: int = 600
    max_output_bytes: int = 20 * 1024**3
    transfer_timeout_seconds: float = 300.0
    cpu_budget: str | None = None
    harbor_check: bool = False
    ca_file: str | None = None
    pin_sha256: str | None = None
    timeout_seconds: float = 30.0
    insecure_skip_verify: bool = False
    image_tags: Mapping[str, str] = field(default_factory=dict)
    harbor: HarborSettings = field(default_factory=HarborSettings)
    image_build: BuildSettings | None = None
    built_images: str | None = None
    image: str | None = None
    machine_type: tuple[str, ...] = ()
    storage_types: tuple[str, ...] = ("all-flash",)
    identity_file: str | None = None
    priority: int = 5
    preemption_class: str = "NORMAL"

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

        def integer(key: str, default: int, low: int, high: int | None = None) -> int:
            value = raw.get(key, default)
            if not isinstance(value, int) or isinstance(value, bool):
                raise invalid(f"{key} must be an integer", field=key)
            if value < low or (high is not None and value > high):
                bound = f"at least {low}" if high is None else f"in [{low}, {high}]"
                raise invalid(f"{key} must be {bound}", field=key)
            return value

        removed = sorted(set(raw) & set(_REMOVED))
        if removed:
            raise invalid(
                "removed fields: "
                + "; ".join(f"{key}: {_REMOVED[key]}" for key in removed),
                fields=removed,
            )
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
        pin = text("pin_sha256", required=False)
        if pin is not None:
            pin = pin.replace(":", "").lower()
            if not _PIN.match(pin):
                raise invalid("pin_sha256 must be 64 hex digits", field="pin_sha256")
        if parts.scheme == "http" and (pin or raw.get("ca_file")):
            raise invalid("ca_file and pin_sha256 apply only to https:// URLs")
        flags = {}
        for key in ("insecure_skip_verify", "harbor_check"):
            flags[key] = raw.get(key, False)
            if not isinstance(flags[key], bool):
                raise invalid(f"{key} must be true or false", field=key)
        if flags["insecure_skip_verify"] and (pin or raw.get("ca_file")):
            raise invalid("insecure_skip_verify excludes ca_file and pin_sha256")
        roots = tuple(r.rstrip("/") for r in _strings(raw, "shared_roots", default=[]))
        if any(not _clean_path(r) or r == "" for r in roots):
            raise invalid("shared_roots must be clean absolute paths")
        excluded = tuple(
            p.rstrip("/")
            for p in _strings(
                raw,
                "exclude_mount_paths",
                default=list(DEFAULT_EXCLUDE_MOUNT_PATHS) if roots else [],
            )
        )
        if any(not _clean_path(p) for p in excluded):
            raise invalid("exclude_mount_paths must be clean absolute paths")
        cache = text("input_cache", required=False) or default_input_cache()
        if not _clean_path(cache):
            raise invalid("input_cache must be a clean absolute path")
        uncovered = [
            r
            for r in roots
            if not any(r == p or r.startswith(p + "/") for p in excluded)
        ]
        if uncovered:
            raise invalid(
                "every shared root must lie below an exclude_mount_paths entry, "
                "so the sandbox cannot mount it",
                roots=uncovered,
            )
        reserve = integer("stage_reserve_seconds", 600, 60)
        lifetime = integer("lifetime_seconds", DEFAULT_LIFETIME, reserve + 1)
        max_output = integer("max_output_bytes", 20 * 1024**3, 1, 1024**5)
        timeout = raw.get("timeout_seconds", 30)
        if not isinstance(timeout, (int, float)) or not 0 < timeout <= 600:
            raise invalid("timeout_seconds must be in (0, 600]")
        transfer = raw.get("transfer_timeout_seconds", 300)
        if not isinstance(transfer, (int, float)) or not 0 < transfer <= 3600:
            raise invalid("transfer_timeout_seconds must be in (0, 3600]")
        harbor = _harbor(raw.get("harbor", {}))
        budget = text("cpu_budget", required=False)
        if budget is not None and not budget.startswith("/"):
            raise invalid("cpu_budget must be an absolute path", field="cpu_budget")
        built = text("built_images", required=False)
        if built is not None and not _clean_path(built):
            raise invalid("built_images must be a clean absolute path")
        return cls(
            api=api.rstrip("/"),
            api_key_env=key_env,
            resource_group=text("resource_group") or "",
            user_group=text("user_group") or "",
            owner=text("owner") or "",
            shared_roots=roots,
            exclude_mount_paths=excluded,
            input_cache=cache,
            input_cache_bytes=integer("input_cache_bytes", 20 * 1024**3, 0),
            stage_step_seconds=integer("stage_step_seconds", 40, 5, 3600),
            lifetime_seconds=lifetime,
            stage_reserve_seconds=reserve,
            max_output_bytes=max_output,
            transfer_timeout_seconds=float(transfer),
            cpu_budget=budget,
            harbor_check=flags["harbor_check"],
            ca_file=text("ca_file", required=False),
            pin_sha256=pin,
            timeout_seconds=float(timeout),
            insecure_skip_verify=flags["insecure_skip_verify"],
            image_tags=_image_tags(raw.get("image_tags", {})),
            harbor=harbor,
            image_build=_image_build(
                raw.get("image_build"), text("resource_group") or ""
            ),
            built_images=built,
            image=text("image", required=False),
            machine_type=tuple(_strings(raw, "machine_type", default=[])),
            storage_types=tuple(_strings(raw, "storage_types", default=["all-flash"])),
            identity_file=text("identity_file", required=False),
            priority=integer("priority", 5, 1, 10),
            preemption_class=(
                text("preemption_class", required=False) or "normal"
            ).upper(),
        )


def _image_tags(tags: Any) -> dict[str, str]:
    if not isinstance(tags, Mapping):
        raise invalid("image_tags must be an object", field="image_tags")
    for digest_ref, tag_ref in tags.items():
        repo, sep, digest = str(digest_ref).partition("@sha256:")
        if not sep or not _DIGEST.match(digest):
            raise invalid(
                "image_tags keys must be repo@sha256:<64 hex>", key=digest_ref
            )
        if (
            not isinstance(tag_ref, str)
            or "@" in tag_ref
            or ":" not in tag_ref.rsplit("/", 1)[-1]
        ):
            raise invalid("image_tags values must be repo:tag", key=digest_ref)
        if tag_ref.rsplit(":", 1)[0] != repo:
            raise invalid(
                "an image tag must name the same repository as its digest",
                key=digest_ref,
            )
    return dict(tags)


def _harbor(raw: Any) -> HarborSettings:
    if not isinstance(raw, Mapping):
        raise invalid("harbor must be an object", field="harbor")
    unknown = sorted(
        str(k) for k in set(raw) - set(HarborSettings.__dataclass_fields__)
    )
    if unknown:
        raise invalid("unknown harbor fields " + ", ".join(unknown), fields=unknown)
    host = raw.get("host", DEFAULT_HARBOR)
    aliases = _strings(raw, "aliases", default=list(DEFAULT_HARBOR_ALIASES))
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
        host=host, aliases=tuple(aliases), api=api, mirror_project=project
    )


def default_input_cache() -> str:
    """``$XDG_CACHE_HOME/molq-lavas/inputs`` (``~/.cache`` default)."""
    cache = os.environ.get("XDG_CACHE_HOME") or os.path.expanduser("~/.cache")
    return os.path.join(cache, "molq-lavas", "inputs")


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
    groups = _strings(raw, "resource_groups", default=[resource_group])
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
    source: Mapping[str, Any],
    key: str,
    required: bool = False,
    default: list[str] | None = None,
) -> list[str]:
    value = source.get(key, None if required else (default or []))
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        raise invalid(f"{key} must be a list of strings", field=key)
    if required and not value:
        raise invalid(f"{key} must not be empty", field=key)
    return value
