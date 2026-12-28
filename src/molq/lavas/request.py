"""Wire shapes of Lavas ImageBuild.

From the lavas 0.12.0 SDK (``models/image.py``, ``resources/image/image_build.py``)
as willmat-pipeline ``images/lavas_api.py`` sends them: ``ImageBuild`` dumped by
PascalCase alias without ``None``s.
"""

from __future__ import annotations

from typing import Any

from molq.lavas.http import PAGE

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


def list_image_builds(name: str, page: int) -> dict[str, Any]:
    """``ListImageBuilds`` body filtered by exact build name."""
    return {
        "Action": "ListImageBuilds",
        "Page": page,
        "PageSize": PAGE,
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
