"""The SSH key for devboxes, and how it gets into one that does not know it."""

from __future__ import annotations

import os
import subprocess
import tempfile
from pathlib import Path
from typing import Literal

from molq.lavas.config import invalid
from molq.lavas.waiting import locked
from molq.protocol.types import Connection

SECONDS = 20
LOCK = ".molq-lavas.lock"  # beside the key, while one is made

Login = Literal["ok", "refused", "silent"]

# Add the public key on stdin as a line of its own, unless it is there.
INSTALL = """umask 077; cd && mkdir -p .ssh && touch .ssh/authorized_keys || exit
key=$(cat)
grep -qxF -- "$key" .ssh/authorized_keys && exit
[ -z "$(tail -c 1 .ssh/authorized_keys)" ] || echo >> .ssh/authorized_keys
printf '%s\\n' "$key" >> .ssh/authorized_keys"""


def private_key(configured: str | None) -> Path:
    """The key for devboxes, made on first use unless configured."""
    if configured:
        key = Path(configured).expanduser()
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


def public_key(key: Path) -> Path:
    public = Path(f"{key}.pub")
    if not public.is_file():
        raise invalid("the public key beside the SSH key is missing", path=str(public))
    return public


def login(connection: Connection) -> Login:
    """Try the key; ``silent`` if nothing there answers."""
    options = ["-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes"]
    return _ssh(connection, [*options, "-i", connection["identity_file"]], "true")


def install(connection: Connection, password: str) -> None:
    """Add the public key there, once. The password is never an argument."""
    public = public_key(Path(connection["identity_file"])).read_bytes()
    with tempfile.TemporaryDirectory() as work:
        askpass = Path(work) / "askpass"
        askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$MOLQ_DEVBOX_PASSWORD"\n')
        askpass.chmod(0o700)
        environment = {
            **os.environ,
            "MOLQ_DEVBOX_PASSWORD": password,
            "SSH_ASKPASS": str(askpass),
            "SSH_ASKPASS_REQUIRE": "force",
            "DISPLAY": ":0",
        }
        options = [
            *("-o", "PreferredAuthentications=password"),
            *("-o", "NumberOfPasswordPrompts=1"),
        ]
        _ssh(connection, options, INSTALL, public, environment)


def _ssh(
    connection: Connection,
    options: list[str],
    script: str,
    stdin: bytes = b"",
    environment: dict[str, str] | None = None,
) -> Login:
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
            timeout=SECONDS,
        )
    except subprocess.TimeoutExpired:
        return "silent"
    if done.returncode == 0:
        return "ok"
    # ssh itself ends with 255; any other code comes from the script.
    denied = b"Permission denied" in done.stderr
    return "refused" if denied or done.returncode != 255 else "silent"
