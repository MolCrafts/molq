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
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

from molq.errors import MolqError
from molq.lavas.config import LavasConfig, invalid
from molq.lavas.files import locked
from molq.lavas.harbor import PIPELINE_PREFIX, Harbor, Refused, parse, run_tag
from molq.lavas.http import (
    PAGE,
    HTTPFailure,
    LavasHTTP,
    MissingCredential,
    NotSent,
    RequestFailure,
    ReturnFailure,
    Uncertain,
    every,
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
LOCK = ".molq-lavas.lock"  # beside the key, while one is made

Login = Literal["ok", "refused", "silent"]

# Add the public key on stdin as a line of its own, unless it is there.
INSTALL = """umask 077; cd && mkdir -p .ssh && touch .ssh/authorized_keys || exit
key=$(cat)
grep -qxF -- "$key" .ssh/authorized_keys && exit
[ -z "$(tail -c 1 .ssh/authorized_keys)" ] || echo >> .ssh/authorized_keys
printf '%s\\n' "$key" >> .ssh/authorized_keys"""


class Devbox(Lifecycle):
    """Devboxes owned by the configured Lavas account."""

    def __init__(self, config: Mapping[str, Any]) -> None:
        super().__init__(config)
        self.settings = LavasConfig.parse(config)
        self.http = LavasHTTP(self.settings)

    def open(self, id: str, capacity: Capacity, image: str | None) -> None:
        settings = self.settings
        image = self._pull_name(image) if image else settings.image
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
        _public(self._key())  # Not only once a devbox runs and waits for it.
        self._call("VERIFY", {})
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
            # Another account is shown no devboxes, or others.
            self._call("VERIFY", {})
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
            "identity_file": str(self._key()),
        }
        if _login(connection) == "refused":
            self._install_key(box, connection)
        # It may still be starting. molq tries to log in, and gives up in the end.
        return opened(connection)

    def close(self, id: str) -> None:
        self._call("VERIFY", {})
        failures = []
        for box in self._boxes(id):
            try:
                self._delete(box)
            except MolqError as error:
                failures.append(error)
        if failures:
            raise failures[0]

    # -- Lavas ------------------------------------------------------------------

    def _delete(self, box: dict[str, Any]) -> None:
        if _state(box) == "DELETED":  # Lavas goes on listing it.
            return
        if _state(box) not in ENDED:
            self._call("POST", {"Action": "CancelLLMDevBox", "id": box["Id"]})
        self._call("POST", {"Action": "DeleteLLMDevBox", "id": box["Id"]})

    def _drop(self, boxes: list[dict[str, Any]]) -> None:
        """Delete what a creation without an answer made beside the machine."""
        if not boxes:
            return
        try:
            self._call("VERIFY", {})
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
        items = self._ask(
            query["Action"],
            lambda: every(
                lambda page: self.http.get({**query, "page": page}), "LLMDevBoxs"
            ),
        )
        own = [
            item
            for item in items
            if (item.get("Labels") or {}).get(LABEL) == id
            and item.get("Creator") == self.settings.owner
        ]
        return sorted(own, key=lambda item: (str(item.get("CreateTime")), item["Id"]))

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
                print(
                    f"{reference}: Harbor does not show this project, so the "
                    "digest is not checked and Lavas pulls the tag",
                    file=sys.stderr,
                )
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

    def _call(self, method: str, body: dict[str, Any]) -> Any:
        if method == "VERIFY":
            return self._ask("whoami", self.http.check_owner)
        send = self.http.get if method == "GET" else self.http.post
        return self._ask(str(body["Action"]), lambda: send(body))

    def _ask(self, action: str, call: Callable[[], Any]) -> Any:
        try:
            return call()
        except MissingCredential as error:
            raise MolqError(
                "AUTH_REQUIRED",
                "The Lavas API key variable is not set where molq serve runs",
                variable=str(error),
            ) from None
        except RequestFailure as error:
            kinds = {"denied": "AUTH_REQUIRED", "refused": "INVALID_INPUT"}
            context: dict[str, Any] = {"detail": str(error)[:500]}
            if isinstance(error, ReturnFailure):
                context = {"code": error.code, "detail": error.message}
            verb = "refused" if error.verdict in kinds else "did not answer"
            raise MolqError(
                kinds.get(error.verdict, "SCHEDULER_UNAVAILABLE"),
                f"Lavas {verb} {action}",
                **context,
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
        if key.is_file():
            return key
        key.parent.mkdir(mode=0o700, exist_ok=True)
        with locked(key.parent / LOCK):
            if key.is_file():  # Another program made it meanwhile.
                return key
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
        """Add the public key to the devbox, once, with the password from Lavas."""
        public = _public(Path(connection["identity_file"])).read_bytes()
        secret = box.get("Secret")
        if not secret:
            box = self._call("GET", {"Action": "GetLLMDevBox", "id": box["Id"]})
            secret = box.get("Secret")
        if not secret:
            raise MolqError(
                "AUTH_REQUIRED",
                "Lavas gave no password for the devbox and its image has no key",
            )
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
            options = [
                *("-o", "PreferredAuthentications=password"),
                *("-o", "NumberOfPasswordPrompts=1"),
            ]
            _ssh(connection, options, INSTALL, public, environment)


def _state(box: Mapping[str, Any]) -> str:
    return str(box.get("State") or "").rpartition("LLM_DEVBOX_STATE_")[2]


def _public(key: Path) -> Path:
    public = Path(f"{key}.pub")
    if not public.is_file():
        raise invalid("the public key beside the SSH key is missing", path=str(public))
    return public


def _login(connection: Connection) -> Login:
    options = ["-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes"]
    return _ssh(connection, [*options, "-i", connection["identity_file"]], "true")


def _ssh(
    connection: Connection,
    options: list[str],
    script: str,
    stdin: bytes = b"",
    environment: dict[str, str] | None = None,
) -> Login:
    """Run ``script`` on the devbox: ``silent`` if nothing there answers."""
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
        return "silent"
    if done.returncode == 0:
        return "ok"
    # ssh itself ends with 255; any other code comes from the script.
    denied = b"Permission denied" in done.stderr
    return "refused" if denied or done.returncode != 255 else "silent"


if __name__ == "__main__":
    main(Devbox)
