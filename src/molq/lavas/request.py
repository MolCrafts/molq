"""The only module that knows Lavas wire field names.

Shapes are confirmed from the official SDK source (lavas 0.12.0:
``resources/job/job.py``, ``models/job.py``): ``CreateJob`` posts
``{"Action": "CreateJob", "job": <Job by PascalCase alias>}``; ``GetJob`` and
``CancelJob`` take a lowercase ``id``; ``ListJobs`` is a GET whose ``filter`` is
the SDK's ``JobFilter.model_dump_json()`` (pydantic default: field names, i.e.
snake_case keys such as ``name``, ``id``, ``label``), with ``page``,
``pageSize`` and ``orderBy``. Results come back as ``JobItem`` (PascalCase).
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import shlex
from typing import Any, cast

from molq.errors import MolqError
from molq.lavas.config import LavasConfig
from molq.scheduler_plugin import JobWire

REQUEST_KEY_LABEL = "molq-request-key"
RUN_ID_LABEL = "molq-run-id"
NAME_LABEL = "molq-name"
MANAGED_LABEL = "managed-by"
GIB = 1024**3

# JOB_STATE_* (SDK JobState) -> molq canonical state.
STATES = {
    "UNSPECIFIED": "unknown",
    "ACCEPTED": "queued",
    "PENDING": "queued",
    # Pods are being created; the user command has not started.
    "INITIALIZING": "queued",
    "RUNNING": "running",
    # The allocation still exists; the platform reports a degraded or restarting
    # pod. Retries are off, so a restart is visible as a later terminal state.
    "UNHEALTHY": "running",
    "RESTARTING": "running",
    "RECOVERING": "running",
    "SUCCEEDED": "succeeded",
    "FINISHED": "succeeded",
    "FAILED": "failed",
    "ERROR_FINISHED": "failed",
    "CANCELLED": "cancelled",
    # EVICTED and DELETED do not prove an outcome (an eviction may still end
    # either way; a TTL deletion hides the final state): non-terminal unknown.
    "EVICTED": "unknown",
    "DELETED": "unknown",
}

_LABEL_VALUE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$")


def job_name(run_id: str) -> str:
    """Deterministic platform name for one molq run."""
    return "molq-" + run_id


def label_value(value: str) -> str:
    """A Kubernetes-style label value that identifies ``value`` exactly."""
    if _LABEL_VALUE.match(value):
        return value
    return "sha256-" + hashlib.sha256(value.encode()).hexdigest()[:56]


def memory_gib(memory_bytes: str | None) -> int | None:
    """Bytes per node rounded up to whole GiB (Lavas Resources.Memory)."""
    if memory_bytes is None:
        return None
    return max(1, math.ceil(int(memory_bytes) / GIB))


def check_mounts(config: LavasConfig, spec: dict[str, Any]) -> None:
    """Reject container mounts that Lavas cannot place exactly.

    Lavas can only show storage at its own mount paths: a ``MountOverride``
    replaces what appears at ``MountPath`` with ``<that mount>/<SubPath>``
    (Kubernetes ``volumeMount.subPath`` semantics, assumed from the SDK field
    description). So a mount's ``target`` must equal the shared root that
    contains its ``source``, and each root carries at most one override.
    """
    mounts = (spec["execution"].get("container") or {}).get("mounts") or []
    if mounts and config.storage.isolate != "job_dir":
        raise unsupported_error(
            "Container mounts need storage.isolate=job_dir on this cluster "
            "(isolate=project shows only the job's project folder)"
        )
    roots: set[str] = set()
    for mount in mounts:
        source = mount["source"].rstrip("/") or "/"
        root = config.storage.root_of(source)
        if root is None:
            raise unsupported_error(
                f"Mount source {source} is not under the cluster's shared storage"
            )
        if mount["target"].rstrip("/") != root:
            raise unsupported_error(
                f"Lavas shows {source} only at its storage mount path {root}; "
                "set target to that path"
            )
        if root in roots:
            raise unsupported_error(f"Lavas allows one mount per storage path {root}")
        roots.add(root)


def unsupported_error(message: str) -> MolqError:
    """The request cannot be represented on Lavas."""
    return MolqError("SCHEDULER_UNSUPPORTED", message)


def storage_layout(
    config: LavasConfig, spec: dict[str, Any], directory: str
) -> tuple[dict[str, Any], str]:
    """``StorageSpec`` for one job and the run directory's path in the container.

    With ``isolate="job_dir"`` the job sees only its own run directory (read
    write, at the root that contains it) plus declared mounts; every other
    configured root is excluded.
    """
    storage = config.storage
    result: dict[str, Any] = {
        "WithStorageTypes": list(storage.types),
        "ExcludeMountPaths": list(storage.exclude_mount_paths),
    }
    if storage.isolate == "none":
        return result, directory
    check_mounts(config, spec)
    home = storage.root_of(directory)
    if home is None:
        raise MolqError("INVALID_INPUT", "Job directory is not under shared storage")
    # isolate=project: the project folder (molq places the job directory at
    # <project>/.molq/jobs/<run_id>) appears at the shared root; nothing else.
    shown = directory
    if storage.isolate == "project":
        project = directory.rstrip("/").rsplit("/.molq/jobs/", 1)[0]
        if project == home:
            raise unsupported_error(
                f"isolate=project needs a project folder below {home}, not the root itself"
            )
        shown = project
    overrides = [
        {
            "MountPath": home,
            "SubPath": shown[len(home) :].lstrip("/"),
            "ReadOnly": False,
        }
    ]
    for mount in (spec["execution"].get("container") or {}).get("mounts") or []:
        source = mount["source"].rstrip("/") or "/"
        root = storage.root_of(source) or ""
        if root == home:
            raise unsupported_error(
                f"Mount source {source} shares storage path {home} with the job "
                "directory; Lavas allows one mount per storage path"
            )
        overrides.append(
            {
                "MountPath": root,
                "SubPath": source[len(root) :].lstrip("/"),
                "ReadOnly": bool(mount.get("read_only", False)),
            }
        )
    used = {item["MountPath"] for item in overrides}
    excluded = list(storage.exclude_mount_paths)
    # Lavas has no allow-list: storage types mount their paths unless excluded.
    # Exclude every declared mount path and shared root this job does not use.
    for path in (*storage.mount_paths, *storage.shared_roots):
        path = path.rstrip("/")
        if path not in used and path not in excluded:
            excluded.append(path)
    result["ExcludeMountPaths"] = excluded
    result["MountOverrides"] = overrides
    if storage.isolate == "project":
        return result, home + directory[len(shown) :]
    return result, home


def container_command(
    spec: dict[str, Any],
    directory: str,
    allocation_script: str,
    isolated: bool = False,
) -> str:
    """Shell command string the container runs.

    ``directory`` is the run directory as the container sees it. The wrapper
    sends the job's stdout/stderr to ``<directory>/stdout`` and ``/stderr`` on
    shared storage. A single plain argv unit is executed directly; anything
    else runs the allocation script that molq rendered.
    """
    execution = spec["execution"]
    container = execution.get("container") or {}
    units = execution["units"]
    lines = ["umask 022"]
    if not isolated:
        lines.append(f"mkdir -p -- {shlex.quote(directory)} || exit 126")
    workdir = container.get("workdir") or (directory if isolated else None)
    if workdir:
        lines.append(f"cd -- {shlex.quote(workdir)} || exit 126")
    lines.append(
        f"exec >>{shlex.quote(directory + '/stdout')} "
        f"2>>{shlex.quote(directory + '/stderr')}"
    )
    unit = units[0]
    direct = (
        len(units) == 1
        and unit["command"]["kind"] == "argv"
        and not any(
            unit.get(key) for key in ("env", "cwd", "launch", "stdout", "stderr")
        )
        and not execution.get("env")
        and not execution.get("cwd")
    )
    if direct:
        lines.append("exec " + shlex.join(unit["command"]["argv"]))
    else:
        lines.append("exec bash -c " + shlex.quote(allocation_script))
    return "bash -c " + shlex.quote("\n".join(lines))


def create_job(
    config: LavasConfig,
    spec: dict[str, Any],
    directory: str,
    allocation_script: str,
    request_key: str | None,
) -> dict[str, Any]:
    """The exact ``CreateJob`` request body that submit sends."""
    run_id = directory.rstrip("/").rsplit("/", 1)[-1]
    storage, inside = storage_layout(config, spec, directory)
    execution = spec["execution"]
    container = execution["container"]
    resources = spec.get("resources") or {}
    cpus = int(resources.get("tasks", 1)) * int(resources.get("cpus_per_task", 1))
    labels = {MANAGED_LABEL: "molq", RUN_ID_LABEL: run_id}
    if request_key:
        labels[REQUEST_KEY_LABEL] = label_value(request_key)
    name = (spec.get("scheduling") or {}).get("name")
    if name:
        labels[NAME_LABEL] = label_value(name)
    head: dict[str, Any] = {
        "Image": container["image"],
        "Command": container_command(
            spec, inside, allocation_script, config.storage.isolate != "none"
        ),
        "MaxRetryTimes": 0,
        "Resources": {  # Memory is whole GiB (SDK Resources: int, ge=1)
            "Cpu": cpus,
            "Gpu": 0,
        },
        "StorageSpec": storage,
    }
    memory = memory_gib(resources.get("memory_bytes"))
    if memory is not None:
        head["Resources"]["Memory"] = memory
    if container.get("env"):
        head["Env"] = dict(sorted(container["env"].items()))
    return {
        "Action": "CreateJob",
        "job": {
            "Name": job_name(run_id),
            "Framework": "custom",
            "ResourceGroup": config.resource_group,
            "UserGroup": config.user_group,
            "Labels": labels,
            "RetryCount": 0,  # platform retries are always off
            "TtlAfterSucceeded": config.ttl_seconds,
            "TtlAfterFailed": config.ttl_seconds,
            "HeadSpec": head,
        },
    }


def list_jobs(
    *,
    ids: list[str] | None = None,
    name: str | None = None,
    label: str | None = None,
    states: list[str] | None = None,
    page: int = 1,
    page_size: int = 100,
) -> dict[str, str]:
    """Query parameters of ``GET /dynamic?Action=ListJobs``.

    ``label`` is one ``key=value`` string (SDK ``JobFilter.label``).
    """
    query: dict[str, Any] = {}
    if name:
        query["name"] = name
    if ids:
        query["id"] = ids
    if label:
        query["label"] = label
    if states:
        query["state"] = states
    params = {"Action": "ListJobs", "page": str(page), "pageSize": str(page_size)}
    params["orderBy"] = json.dumps({"create_time": -1})
    if query:
        params["filter"] = json.dumps(query)
    return params


def cancel_job(native_id: str) -> dict[str, Any]:
    """``CancelJob`` body."""
    return {"Action": "CancelJob", "id": native_id}


def job_items(result: Any) -> tuple[list[dict[str, Any]], int | None]:
    """Jobs and ``Total`` from a ``ListJobs`` result."""
    if not isinstance(result, dict):
        return [], None
    items = [item for item in result.get("Jobs") or [] if isinstance(item, dict)]
    total = result.get("Total")
    return items, total if isinstance(total, int) else None


def _diagnostic(item: dict[str, Any]) -> dict[str, Any]:
    pods = []
    for pod in item.get("Pods") or []:
        if not isinstance(pod, dict):
            continue
        entry = {
            key: pod[key]
            for key in ("PodName", "Role", "Phase", "Reason", "Message", "NodeName")
            if pod.get(key) not in (None, "")
        }
        if entry:
            pods.append(entry)
    return {"Pods": pods} if pods else {}


def normalize(item: dict[str, Any], project_root: str | None) -> JobWire:
    """Convert one platform job into the molq wire job.

    With a project root, the run directory is derived from the run-ID label
    that submit attached, so log paths point into shared storage.
    """
    native_id = str(item.get("Id") or "")
    raw = str(item.get("State") or "")
    bare = raw.removeprefix("JOB_STATE_")
    state = STATES.get(bare, "unknown")
    run_id = (item.get("Labels") or {}).get(RUN_ID_LABEL)
    job: dict[str, Any] = {
        "native_id": native_id,
        "incarnation": native_id,
        "state": state,
        "source": "queue",
        "raw_state": raw,
        "exit_code": None,
        "name": item.get("Name"),
        "submitted_at": item.get("CreateTime") or None,
        "started_at": item.get("StartTime") or None,
        "ended_at": item.get("EndTime") or item.get("FinishTime") or None,
    }
    if state == "failed":
        job["failure_reason"] = "failed"
    elif state == "cancelled":
        job["failure_reason"] = "cancelled"
    diagnostic = _diagnostic(item)
    if diagnostic:
        job["native_diagnostic"] = diagnostic
    directory = None
    if (
        project_root
        and isinstance(run_id, str)
        and re.fullmatch(r"[0-9a-f]{32}", run_id)
    ):
        directory = project_root.rstrip("/") + "/.molq/jobs/" + run_id
    if directory:
        job["workdir"] = directory
        job["stdout_path"] = directory + "/stdout"
        job["stderr_path"] = directory + "/stderr"
    for key in ("submitted_at", "started_at", "ended_at", "name"):
        if job[key] is not None:
            job[key] = str(job[key])
    return cast(JobWire, job)
