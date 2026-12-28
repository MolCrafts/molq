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
devbox a login password; it is used once, to put an SSH key there.
"""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from molq.errors import MolqError
from molq.lavas.config import LavasConfig, invalid
from molq.lavas.harbor import PIPELINE_PREFIX, Harbor, Refused, parse, run_tag
from molq.lavas.http import (
    HTTPFailure,
    LavasHTTP,
    MissingCredential,
    NotSent,
    ReturnFailure,
    Uncertain,
)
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
SSH_SECONDS = 20


class Devbox(Lifecycle):
    """Devboxes owned by the configured Lavas account."""

    def __init__(self, config: Mapping[str, Any]) -> None:
        super().__init__(config)
        self.settings = LavasConfig.parse(config)
        self.http = LavasHTTP(self.settings)

    def open(self, id: str, capacity: Capacity, image: str | None) -> None:
        settings = self.settings
        image = self._pull_name(image) if image else settings.image
        if not image or not settings.machine_type:
            raise invalid("image and machine_type are required to open a devbox")
        if "memory_bytes" not in capacity:
            raise invalid("the cluster's capacity needs memory_bytes")
        self._check_owner()
        if any(_state(box) not in ENDED for box in self._boxes(id)):
            return
        self._call(
            "POST",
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
            },
        )

    def status(self, id: str) -> dict[str, Any]:
        boxes = self._boxes(id)
        live = [box for box in boxes if _state(box) not in ENDED]
        if not live:
            return closed(f"Lavas state {_state(boxes[0])}" if boxes else "")
        box = live[0]
        address = urlsplit((box.get("Uris") or {}).get("Ssh") or "")
        if _state(box) != "RUNNING" or not address.hostname:
            return opening()
        connection: Connection = {
            "host": address.hostname,
            "port": address.port or 22,
            "user": address.username or "root",
            "identity_file": str(self._key()),
        }
        if not _login(connection):
            self._install_key(box, connection)
        return opened(connection)  # molq checks that it answers.

    def close(self, id: str) -> None:
        self._check_owner()
        for box in self._boxes(id):
            if _state(box) not in ENDED:
                self._call("POST", {"Action": "CancelLLMDevBox", "id": box["Id"]})
            self._call("POST", {"Action": "DeleteLLMDevBox", "id": box["Id"]})

    # -- Lavas ------------------------------------------------------------------

    def _boxes(self, id: str) -> list[dict[str, Any]]:
        """The devboxes with this ID, newest first."""
        result = self._call(
            "GET",
            {
                "Action": "ListLLMDevBoxs",
                "filter": json.dumps({"Label": f"{LABEL}={id}"}),
                "page": 1,
                "pageSize": 100,
            },
        )
        items = (result or {}).get("LLMDevBoxs") or []
        own = [
            item
            for item in items
            if (item.get("Labels") or {}).get(LABEL) == id
            and item.get("Creator") == self.settings.owner
        ]
        return sorted(own, key=lambda item: str(item.get("CreateTime")), reverse=True)

    def _pull_name(self, reference: str) -> str:
        """The ``repo:tag`` Lavas pulls for an image a job named.

        Lavas takes no digest. A pinned image is therefore opened only by a tag
        that names exactly this digest: Harbor confirms it, or, in a private
        project, the tag is derived from the content of the image.
        """
        harbor = Harbor(self.settings)
        try:
            wanted = harbor.canonical(reference)
            if wanted.digest is None:
                return wanted.tagged(str(wanted.tag))
            tag = wanted.tag
            try:
                if tag is None:
                    tag = run_tag(harbor.tags(wanted))
                found = tag and harbor.digest(parse(wanted.tagged(tag)))
            except HTTPFailure as error:
                if error.status not in (401, 403) or not (tag or "").startswith(
                    PIPELINE_PREFIX
                ):
                    raise
                return wanted.tagged(str(tag))
            if not tag or found != wanted.digest:
                raise Refused("no tag in Harbor names this digest")
            return wanted.tagged(tag)
        except Refused as error:
            raise MolqError("INVALID_INPUT", str(error), image=reference) from None
        except HTTPFailure as error:
            if error.status in (401, 403):
                raise MolqError(
                    "INVALID_INPUT",
                    "Harbor does not show this project; name a pipeline-... tag "
                    "with the digest, repo:tag@sha256:...",
                    image=reference,
                ) from None
            raise MolqError(
                "SCHEDULER_UNAVAILABLE", "Harbor did not answer", detail=str(error)
            ) from None
        except (NotSent, Uncertain) as error:
            raise MolqError(
                "SCHEDULER_UNAVAILABLE", "Harbor did not answer", detail=str(error)
            ) from None

    def _check_owner(self) -> None:
        answer = self._call("VERIFY", {})
        if answer.get("valid") is not True or (
            answer.get("username") != self.settings.owner
        ):
            raise MolqError(
                "PERMISSION_DENIED",
                "The Lavas API key does not belong to the configured owner",
                owner=self.settings.owner,
            )

    def _call(self, method: str, body: dict[str, Any]) -> Any:
        action = str(body.get("Action", "whoami"))
        try:
            if method == "VERIFY":
                return self.http.verify_key()
            return self.http.get(body) if method == "GET" else self.http.post(body)
        except MissingCredential as error:
            raise MolqError(
                "AUTH_REQUIRED",
                "The Lavas API key variable is not set where molq serve runs",
                variable=str(error),
            ) from None
        except ReturnFailure as error:
            kind = "SCHEDULER_UNAVAILABLE"
            if error.rejected():
                kind = "INVALID_INPUT" if error.code == 20001 else "AUTH_REQUIRED"
            raise MolqError(
                kind, f"Lavas refused {action}", code=error.code, detail=error.message
            ) from None
        except (NotSent, Uncertain, HTTPFailure) as error:
            raise MolqError(
                "SCHEDULER_UNAVAILABLE",
                f"Lavas did not answer {action}",
                detail=str(error)[:500],
            ) from None

    # -- SSH --------------------------------------------------------------------

    def _key(self) -> Path:
        """The private key for devboxes, made on first use unless configured."""
        if self.settings.identity_file:
            key = Path(self.settings.identity_file).expanduser()
            if not key.is_file():
                raise invalid("identity_file does not exist", path=str(key))
            return key
        key = Path.home() / ".ssh" / "molq-lavas"
        if not key.is_file():
            key.parent.mkdir(mode=0o700, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=key.parent) as work:
                made = Path(work) / key.name
                command = ["ssh-keygen", "-q", "-t", "ed25519", "-N", ""]
                subprocess.run(
                    [*command, "-C", "molq-lavas", "-f", made],
                    check=True,
                    stdin=subprocess.DEVNULL,
                )
                made.with_suffix(".pub").rename(key.with_suffix(".pub"))
                made.rename(key)
        return key

    def _install_key(self, box: dict[str, Any], connection: Connection) -> None:
        secret = box.get("Secret")
        if not secret:
            box = self._call("GET", {"Action": "GetLLMDevBox", "id": box["Id"]})
            secret = box.get("Secret")
        if not secret:
            raise MolqError(
                "AUTH_REQUIRED",
                "Lavas gave no password for the devbox and its image has no key",
            )
        public = Path(connection["identity_file"] + ".pub").read_bytes()
        with tempfile.TemporaryDirectory() as work:
            askpass = Path(work) / "askpass"
            askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$MOLQ_DEVBOX_PASSWORD"\n')
            askpass.chmod(0o700)
            environment = {
                **os.environ,
                "MOLQ_DEVBOX_PASSWORD": str(secret),
                "SSH_ASKPASS": str(askpass),
                "SSH_ASKPASS_REQUIRE": "force",
                "DISPLAY": ":0",
            }
            script = "umask 077; mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys"
            options = [
                *("-o", "PreferredAuthentications=password"),
                *("-o", "NumberOfPasswordPrompts=1"),
            ]
            _ssh(connection, options, script, public, environment)


def _state(box: Mapping[str, Any]) -> str:
    return str(box.get("State") or "").rpartition("LLM_DEVBOX_STATE_")[2]


def _login(connection: Connection) -> bool:
    options = ["-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes"]
    return _ssh(connection, [*options, "-i", connection["identity_file"]], "true")


def _ssh(
    connection: Connection,
    options: list[str],
    script: str,
    stdin: bytes = b"",
    environment: dict[str, str] | None = None,
) -> bool:
    """Run ``script`` on the devbox; ``False`` if it cannot be reached or refuses."""
    command = [
        *("ssh", "-T", "-o", "StrictHostKeyChecking=accept-new"),
        *("-o", "UserKnownHostsFile=/dev/null", "-o", "ConnectTimeout=10"),
        *("-p", str(connection["port"]), "-l", connection["user"]),
        *options,
        *("--", connection["host"], script),
    ]
    try:
        done = subprocess.run(
            command,
            input=stdin,
            env=environment,
            capture_output=True,
            timeout=SSH_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return False
    return done.returncode == 0


if __name__ == "__main__":
    main(Devbox)
