"""The Lavas devbox behind a molq cluster: open, status, close.

A cluster definition runs it as its lifecycle::

    {"name": "gpu-box", "scheduler": "shell",
     "capacity": {"cpus": 16, "memory_bytes": "64000000000", "gpus": 1},
     "lifecycle": {"command": ["<python>", "-m", "molq.lavas.devbox"],
                   "config": {"api_key_env": "LAVAS_API_KEY", "owner": "me",
                              "resource_group": "...", "user_group": "...",
                              "machine_type": ["..."], "image": "harbor.will/...:tag"}}}

A job that names an image gets a devbox of its own. Each devbox is found again by
a label with the ID molq gave it, so nothing is stored here. Lavas gives each
devbox a login password; it is used to put an SSH key there.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from molq.errors import MolqError
from molq.lavas import ssh
from molq.lavas.api import PAGE, Lavas
from molq.lavas.config import LavasConfig, invalid
from molq.lavas.harbor import Harbor
from molq.lifecycle import Lifecycle, closed, main, opened, opening
from molq.protocol.types import Capacity, Connection

LABEL = "molq-cluster"
# States that hold no machine any more. An unknown state is not one of them.
ENDED = {
    "DELETED",
    "CANCELLED",
    "SUCCEEDED",
    "FINISHED",
    "FAILED",
    "ERROR_FINISHED",
    "EVICTED",
}
GIB = 1024**3
UNAVAILABLE = "SCHEDULER_UNAVAILABLE"  # molq asks again


class Devbox(Lifecycle):
    """Devboxes owned by the configured Lavas account."""

    def __init__(self, config: Mapping[str, Any]) -> None:
        super().__init__(config)
        self.settings = LavasConfig.parse(config)
        self.lavas = Lavas(self.settings, UNAVAILABLE)

    def open(self, id: str, capacity: Capacity, image: str | None) -> None:
        settings = self.settings
        if image:
            image = Harbor(settings, UNAVAILABLE).pull_name(image)
        else:
            image = settings.image
        needed = {
            "image": image,
            "machine_type": settings.machine_type,
            "user_group": settings.user_group,
        }
        missing = [name for name, value in needed.items() if not value]
        if missing:
            raise invalid("a devbox needs " + ", ".join(missing), fields=missing)
        if "memory_bytes" not in capacity:
            raise invalid("the cluster's capacity needs memory_bytes")
        # Both keys now, not only once a devbox runs and waits for them.
        ssh.public_key(ssh.private_key(settings.identity_file))
        self.lavas.check_owner()
        if any(_state(box) not in ENDED for box in self._boxes(id)):
            return
        self.lavas.post(
            {
                "Action": "CreateLLMDevBox",
                "llm_devbox": {
                    "Name": f"molq-{id.removeprefix('molq-')[:8]}",
                    "Labels": {"managed-by": "molq", LABEL: id},
                    "ContainerSpec": {"Image": image},
                    "Resources": {
                        "Cpu": capacity["cpus"],
                        "Gpu": capacity.get("gpus", 0),
                        "Memory": -(-int(capacity["memory_bytes"]) // GIB),
                    },
                    "MachineType": list(settings.machine_type),
                    "ResourceGroup": [settings.resource_group],
                    "UserGroup": settings.user_group,
                    "StorageSpec": {
                        "WithStorageTypes": list(settings.storage_types),
                        "ExcludeMountPaths": list(settings.exclude_mount_paths),
                    },
                    "Mode": "MODE_WORKSPACE",
                    "Priority": settings.priority,
                    "PreemptionClass": "PREEMPTION_CLASS_" + settings.preemption_class,
                    "EnableSshAccess": True,
                },
            }
        )

    def status(self, id: str) -> dict[str, Any]:
        boxes = self._boxes(id)
        live = [box for box in boxes if _state(box) not in ENDED]
        if not live:
            # Another account is shown no devboxes, or others.
            self.lavas.check_owner()
            return closed(f"Lavas state {_state(boxes[-1])}" if boxes else "")
        box, *extra = live
        self._drop(extra)
        address = urlsplit((box.get("Uris") or {}).get("Ssh") or "")
        if _state(box) != "RUNNING" or not address.hostname:
            return opening()
        connection: Connection = {
            "host": address.hostname,
            "port": address.port or 22,
            "user": address.username or "root",
            "identity_file": str(ssh.private_key(self.settings.identity_file)),
        }
        if ssh.login(connection) == "refused":
            ssh.install(connection, self._password(box))
        # It may still be starting. molq tries to log in, and gives up in the end.
        return opened(connection)

    def close(self, id: str) -> None:
        self.lavas.check_owner()
        failures = []
        for box in self._boxes(id):
            try:
                self._delete(box)
            except MolqError as error:
                failures.append(error)
        if failures:
            raise failures[0]

    def _delete(self, box: dict[str, Any]) -> None:
        if _state(box) == "DELETED":  # Lavas goes on listing it.
            return
        if _state(box) not in ENDED:
            self.lavas.post({"Action": "CancelLLMDevBox", "id": box["Id"]})
        self.lavas.post({"Action": "DeleteLLMDevBox", "id": box["Id"]})

    def _drop(self, boxes: list[dict[str, Any]]) -> None:
        """Delete what a creation without an answer made beside the machine."""
        if not boxes:
            return
        try:
            self.lavas.check_owner()
            for box in boxes:
                self._delete(box)
        except MolqError as error:  # The next status and ``close`` try again.
            print(f"cannot delete an extra devbox: {error}", file=sys.stderr)

    def _boxes(self, id: str) -> list[dict[str, Any]]:
        """All devboxes with this ID, oldest first."""
        query = {
            "Action": "ListLLMDevBoxs",
            "filter": json.dumps({"Label": f"{LABEL}={id}"}),
            "pageSize": PAGE,
        }
        items = self.lavas.every(
            "LLMDevBoxs", lambda page: self.lavas.get({**query, "page": page})
        )
        own = [
            item
            for item in items
            if (item.get("Labels") or {}).get(LABEL) == id
            and item.get("Creator") == self.settings.owner
        ]
        return sorted(own, key=lambda item: (str(item.get("CreateTime")), item["Id"]))

    def _password(self, box: dict[str, Any]) -> str:
        secret = box.get("Secret")
        if not secret:
            box = self.lavas.get({"Action": "GetLLMDevBox", "id": box["Id"]}) or {}
            secret = box.get("Secret")
        if not secret:
            raise MolqError(
                "AUTH_REQUIRED",
                "Lavas gave no password for the devbox and its image has no key",
            )
        return str(secret)


def _state(box: Mapping[str, Any]) -> str:
    return str(box.get("State") or "").rpartition("LLM_DEVBOX_STATE_")[2]


if __name__ == "__main__":
    main(Devbox)
