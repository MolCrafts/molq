"""The only module that knows Lavas wire field names (agent sandboxes, ImageBuild).

Shapes are confirmed from the official SDK source (lavas 0.12.0:
``resources/agent_sandbox/{template,sandbox}.py``, ``models/agent_sandbox.py``)
and from how runara's Lavas backend drives it for willmat/taskpipeline:

- ``CreateSandboxTemplate`` posts ``{"Action", "Name", "Spec": TemplateSpec,
  "Replicas", "IsPublic", "Description", "Labels", "PreemptionClass"}``
  (``SandboxTemplateSpec`` by PascalCase alias, ``exclude_none``, an empty
  ``Namespace`` dropped).
- ``CreateAgentSandbox`` posts ``{"Action", "TemplateRef", "TtlSeconds",
  "Labels"}`` and answers an ``AgentSandboxItem``. ``TtlSeconds`` is counted
  in minutes by the platform despite its name (see :func:`ttl`).
- ``ListAgentSandboxes`` posts snake_case ``page_size``, ``page_number``,
  ``id``, ``label_selector`` (an object) and answers ``{"Sandboxes",
  "TotalCount", ...}``.
- ``DeleteAgentSandbox`` takes ``{"id"}``; ``DeleteSandboxTemplate`` and
  ``GetSandboxTemplate`` take ``{"name"}``.
- ``Status.State`` is ``SANDBOX_STATE_<PENDING|RUNNING|EXPIRED|FAILED|DELETED|
  CHECKPOINTING|SUSPENDED|RESTORING>``.
"""

from __future__ import annotations

import hashlib
import math
import re
from typing import Any

from molq.errors import MolqError
from molq.lavas.config import LavasConfig
from molq.scheduler_plugin import unsupported

REQUEST_KEY_LABEL = "molq-request-key"
RUN_ID_LABEL = "molq-run-id"
NAME_LABEL = "molq-name"
MANAGED_LABEL = "managed-by"
IMAGE_DIGEST_LABEL = "molq.image-digest"
GIB = 1024**3
# willmat make_config: thread pools off, MPI may run as root.
SANDBOX_ENV = {
    "OMP_NUM_THREADS": "1",
    "OPENBLAS_NUM_THREADS": "1",
    "MKL_NUM_THREADS": "1",
    "OMPI_ALLOW_RUN_AS_ROOT": "1",
    "OMPI_ALLOW_RUN_AS_ROOT_CONFIRM": "1",
}
# A sandbox in one of these states holds no resources any more.
GONE = {"DELETED", "EXPIRED"}

_LABEL_VALUE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$")


def template_name(run_id: str) -> str:
    """Deterministic template name for one molq run (k8s name, <= 63 chars)."""
    return "molq-" + run_id


def label_value(value: str) -> str:
    """A Kubernetes-style label value that identifies ``value`` exactly."""
    if _LABEL_VALUE.match(value):
        return value
    return "sha256-" + hashlib.sha256(value.encode()).hexdigest()[:56]


def job_labels(run_id: str) -> dict[str, str]:
    """Labels that select every sandbox and template of one run."""
    return {MANAGED_LABEL: "molq", RUN_ID_LABEL: run_id}


def state_of(item: dict[str, Any]) -> str:
    """Bare ``SandboxState`` of a sandbox item (``RUNNING``, ``DELETED``, ...)."""
    raw = (item.get("Status") or {}).get("State")
    numeric = {1: "PENDING", 2: "RUNNING", 3: "EXPIRED", 4: "FAILED", 5: "DELETED"}
    if isinstance(raw, int) and not isinstance(raw, bool):
        return numeric.get(raw, "UNSPECIFIED")
    return str(raw or "UNSPECIFIED").upper().removeprefix("SANDBOX_STATE_")


def sandbox_resources(resources: dict[str, Any]) -> dict[str, int]:
    """The CPUs and memory the job asks for, exactly.

    ``tasks x cpus_per_task`` CPUs and ``memory_bytes`` rounded up to GiB.
    Nothing is added, floored or capped here: Lavas decides what fits its
    machines and quotas. Without ``memory_bytes`` no memory is named.
    """
    cpu = int(resources.get("tasks", 1)) * int(resources.get("cpus_per_task", 1))
    memory = resources.get("memory_bytes")
    sized = {"cpu": cpu}
    if memory is not None:
        sized["memory_gib"] = math.ceil(int(memory) / GIB)
    return sized


def lifetime(config: LavasConfig, resources: dict[str, Any]) -> int:
    """``TtlSeconds``: ``time_limit_seconds``, else the cluster's default.

    The lifetime includes staging out, so it must be longer than
    ``stage_reserve_seconds`` or the command would get no time at all.
    """
    limit = resources.get("time_limit_seconds")
    value = config.lifetime_seconds if limit is None else int(limit)
    if value <= config.stage_reserve_seconds:
        raise unsupported(
            "Lavas sandboxes need time_limit_seconds > stage_reserve_seconds "
            f"({config.stage_reserve_seconds}): the lifetime includes staging out"
        )
    return value


def ttl(config: LavasConfig, resources: dict[str, Any]) -> int:
    """The wire ``TtlSeconds`` value, in the unit the cluster reads it in.

    The field's name is the SDK's; the platform reads the number as minutes
    (operator, 2026-12-01: a sandbox sent 86400 was given sixty days). The
    lifetime is rounded up to a whole minute so the sandbox never expires
    before the job's own limit. Clusters that read seconds (``ttl_unit``)
    get the lifetime unchanged.
    """
    if config.ttl_unit == "seconds":
        return lifetime(config, resources)
    return math.ceil(lifetime(config, resources) / 60)


def check_accelerators(accelerators: Any) -> None:
    """Lavas gives a container whole GPUs of its machine type: kind ``gpu`` only."""
    for accelerator in accelerators or ():
        if accelerator.get("kind") != "gpu":
            raise unsupported(
                "Lavas allocates whole GPUs only; accelerator kind "
                f"{accelerator.get('kind')!r} cannot be represented"
            )


def gpu_count(resources: dict[str, Any]) -> int:
    """GPUs for the one container (``per_node`` and ``total`` agree on one node)."""
    return sum(
        int(item["quantity"])
        for item in resources.get("accelerators") or ()
        if item.get("kind") == "gpu"
    )


def machine_types(resources: dict[str, Any]) -> list[str]:
    """Exact machine types an accelerator ``model`` names, in request order."""
    seen: list[str] = []
    for item in resources.get("accelerators") or ():
        model = item.get("model")
        if model and model not in seen:
            seen.append(model)
    return seen


def environment(spec: dict[str, Any]) -> dict[str, str]:
    """Container env: the willmat defaults, overridden by ``container.env``."""
    container = spec["execution"].get("container") or {}
    return dict(sorted({**SANDBOX_ENV, **(container.get("env") or {})}.items()))


def create_template(
    config: LavasConfig,
    spec: dict[str, Any],
    run_id: str,
    request_key: str | None,
    image: str,
) -> dict[str, Any]:
    """The exact ``CreateSandboxTemplate`` body that submit sends.

    ``image`` is the ``repo:tag`` Lavas pulls for the job's pinned image
    (resolved through Harbor or the ``image_tags`` override by the plugin).

    ``Storage`` carries only ``ExcludeMountPaths``: willmat's
    ``storage_types: []`` and ``mount_overrides: []`` are dropped by runara
    (empty means unset), so no storage type is selected and no override sent.
    """
    resources = spec.get("resources") or {}
    sized = sandbox_resources(resources)
    group = (spec.get("scheduling") or {}).get("partition") or config.resource_group
    wanted: dict[str, Any] = {"Cpu": sized["cpu"]}
    if "memory_gib" in sized:
        wanted["Memory"] = sized["memory_gib"]
    wanted["Gpu"] = gpu_count(resources)
    types = machine_types(resources)
    if types:
        wanted["MachineTypes"] = types
    wanted.update(ResourceGroup=group, UserGroup=config.user_group)
    return {
        "Action": "CreateSandboxTemplate",
        "Name": template_name(run_id),
        "Spec": {
            "Image": image,
            "Resources": wanted,
            "Env": environment(spec),
            "Storage": {"ExcludeMountPaths": list(config.exclude_mount_paths)},
            "Port": 0,
            "NetworkPolicy": "default",
        },
        "Replicas": 0,
        "IsPublic": False,
        "Description": "",
        "Labels": labels(spec, run_id, request_key),
        "PreemptionClass": "PREEMPTION_CLASS_PROTECTED",
    }


def labels(
    spec: dict[str, Any], run_id: str, request_key: str | None
) -> dict[str, str]:
    """Labels of a run's template and sandbox."""
    image = spec["execution"]["container"]["image"]
    result = {
        **job_labels(run_id),
        IMAGE_DIGEST_LABEL: image.rsplit(":", 1)[-1][:63],
    }
    if request_key:
        result[REQUEST_KEY_LABEL] = label_value(request_key)
    name = (spec.get("scheduling") or {}).get("name")
    if name:
        result[NAME_LABEL] = label_value(name)
    return result


def create_sandbox(
    config: LavasConfig,
    spec: dict[str, Any],
    run_id: str,
    request_key: str | None,
) -> dict[str, Any]:
    """The exact ``CreateAgentSandbox`` body that submit sends."""
    return {
        "Action": "CreateAgentSandbox",
        "TemplateRef": template_name(run_id),
        "TtlSeconds": ttl(config, spec.get("resources") or {}),
        "Labels": labels(spec, run_id, request_key),
    }


def list_sandboxes(
    *,
    sandbox_id: str | None = None,
    selector: dict[str, str] | None = None,
    page: int = 1,
    page_size: int = 100,
) -> dict[str, Any]:
    """``ListAgentSandboxes`` body."""
    body: dict[str, Any] = {
        "Action": "ListAgentSandboxes",
        "page_size": page_size,
        "page_number": page,
    }
    if sandbox_id:
        body["id"] = sandbox_id
    if selector:
        body["label_selector"] = dict(selector)
    return body


def delete_sandbox(sandbox_id: str) -> dict[str, Any]:
    """``DeleteAgentSandbox`` body."""
    return {"Action": "DeleteAgentSandbox", "id": sandbox_id}


def delete_template(name: str) -> dict[str, Any]:
    """``DeleteSandboxTemplate`` body."""
    return {"Action": "DeleteSandboxTemplate", "name": name}


def get_template(name: str) -> dict[str, Any]:
    """``GetSandboxTemplate`` body."""
    return {"Action": "GetSandboxTemplate", "name": name}


def sandbox_items(result: Any) -> tuple[list[dict[str, Any]], int | None]:
    """Sandboxes and ``TotalCount`` from a ``ListAgentSandboxes`` result."""
    if not isinstance(result, dict):
        return [], None
    items = [i for i in result.get("Sandboxes") or [] if isinstance(i, dict)]
    total = result.get("TotalCount")
    return items, total if isinstance(total, int) else None


def runtime_env(item: dict[str, Any]) -> dict[str, str]:
    """The sandbox's resolved container env (runtime limits and workdir)."""
    spec = (item.get("Status") or {}).get("ResolvedSpec") or {}
    env = spec.get("Env") or {}
    return {str(k): str(v) for k, v in env.items()} if isinstance(env, dict) else {}


def diagnostic(item: dict[str, Any]) -> dict[str, Any]:
    """Sandbox state, reason and message, for an error a person reads."""
    status = item.get("Status") or {}
    result = {
        key: status[key]
        for key in ("State", "Reason", "Message", "Cluster", "ShutdownTime")
        if status.get(key) not in (None, "")
    }
    node = (status.get("Runtime") or {}).get("NodeName")
    if node:
        result["NodeName"] = node
    return result


def invalid_directory(directory: str) -> MolqError:
    """The job directory is not one molq-lavas can serve."""
    return MolqError(
        "INVALID_INPUT",
        "Job directory must be <project_root>/.molq/jobs/<run_id> under a shared root",
        directory=directory,
    )


# -- ImageBuild (image preparer) ------------------------------------------------
#
# Shapes from the lavas 0.12.0 SDK (``models/image.py``,
# ``resources/image/image_build.py``) as willmat-pipeline ``images/lavas_api.py``
# sends them: ``ImageBuild`` dumped by PascalCase alias without ``None``s.

BUILD_STATES = (
    "UNSPECIFIED",
    "ACCEPTED",
    "PENDING",
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "CANCELLED",
    "DELETED",
)
BUILD_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "DELETED"}


def create_image_build(
    *,
    name: str,
    target: str,
    dockerfile: str,
    cpu: int,
    memory_gib: int,
    resource_groups: list[str],
    labels: dict[str, str],
    comment: str,
) -> dict[str, Any]:
    """``CreateImageBuild`` body: the Dockerfile travels as text, no context."""
    return {
        "Action": "CreateImageBuild",
        "ImageBuild": {
            "Resources": {
                "Cpu": cpu,
                "Memory": memory_gib,
                "Gpu": 0,
                "ResourceGroups": list(resource_groups),
                "MachineType": [],
            },
            "Dockerfile": dockerfile,
            "Name": name,
            "ImageNames": [target],
            "Comment": comment,
            "Labels": dict(labels),
        },
    }


def list_image_builds(name: str) -> dict[str, Any]:
    """``ListImageBuilds`` body filtered by exact build name (willmat page)."""
    return {
        "Action": "ListImageBuilds",
        "Page": 1,
        "PageSize": 100,
        "Sort": None,
        "Name": name,
    }


def get_image_build(build_id: str) -> dict[str, str]:
    """``GET /dynamic`` parameters of ``GetImageBuild``."""
    return {"Action": "GetImageBuild", "Id": build_id}


def cancel_image_build(build_id: str) -> dict[str, str]:
    """``CancelImageBuild`` body."""
    return {"Action": "CancelImageBuild", "Id": build_id}


def image_build_logs(build_id: str, namespace: str) -> dict[str, str]:
    """``GET /dynamic`` parameters of ``GetLogs`` for an image build."""
    return {
        "Action": "GetLogs",
        "ResourceID": build_id,
        "ResourceType": "image-build",
        "ResourceNamespace": namespace,
    }


def build_state(raw: Any) -> str:
    """Bare ``ImageBuildState`` (``SUCCEEDED``, ...) of a state value."""
    if isinstance(raw, int) and not isinstance(raw, bool):
        return BUILD_STATES[raw] if 0 <= raw < len(BUILD_STATES) else "UNSPECIFIED"
    return str(raw or "UNSPECIFIED").upper().removeprefix("IMAGE_BUILD_STATE_")


def build_row(item: Any) -> dict[str, Any]:
    """willmat ``lavas_api.row``: ID, name, state, image names, namespace."""
    if not isinstance(item, dict) or not item.get("Id"):
        raise ValueError("image build without Id")
    return {
        "id": str(item["Id"]),
        "name": item.get("Name"),
        "state": build_state(item.get("State")),
        "image_names": list(item.get("ImageNames") or []),
        "namespace": item.get("Namespace") or "",
    }
