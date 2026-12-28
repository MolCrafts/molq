"""The devbox lifecycle against a fake Lavas and a fake ssh."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from fake_lavas import SECRET

from molq.errors import MolqError
from molq.lavas.config import LavasConfig
from molq.lavas.devbox import Devbox
from molq.lavas.harbor import Harbor, parse
from molq.lavas.http import NotSent
from molq.protocol.types import Capacity

ID = "0123456789abcdef0123456789abcdef"
CAPACITY: Capacity = {"cpus": 16, "memory_bytes": "64000000001", "gpus": 1}
# Logs in with a key that was installed, or once with the right password.
FAKE_SSH = """#!/bin/sh
here=$(dirname "$0")
echo "$*" >> "$here/log"
[ -e "$here/starting" ] && exit 255
case "$*" in
*PreferredAuthentications=password*)
  [ "$("$SSH_ASKPASS")" = "%s" ] || exit 255
  cat > "$here/installed";;
*) [ -s "$here/installed" ] || exit 255;;
esac
"""


@pytest.fixture
def box(lavas, tmp_path, monkeypatch):
    tools = tmp_path / "bin"
    tools.mkdir()
    (tools / "ssh").write_text(FAKE_SSH % SECRET)
    (tools / "ssh").chmod(0o755)
    monkeypatch.setenv("PATH", str(tools), prepend=":")
    lavas.tools = tools
    lavas.config.update(image="harbor.will/me/box:1", machine_type=["G5090"])
    return lavas


def test_open_status_and_close(box):
    machine = Devbox(box.config)
    assert machine.status(ID) == {"state": "closed", "reason": ""}
    machine.open(ID, CAPACITY, None)
    machine.open(ID, CAPACITY, None)  # A repeated call finds the first devbox.
    ((name, item),) = box.devboxes.items()
    assert item["Resources"] == {"Cpu": 16, "Gpu": 1, "Memory": 60}
    assert item["Labels"]["molq-cluster"] == ID and item["EnableSshAccess"] is True
    assert item["MachineType"] == ["G5090"] and item["UserGroup"] == "molq-test"
    # Lavas names the address before anything listens there.
    assert machine.status(ID) == {"state": "opening"}
    item["State"] = "LLM_DEVBOX_STATE_RUNNING"
    (box.tools / "starting").touch()
    assert machine.status(ID)["state"] == "open"  # molq waits until it answers.
    assert not (box.tools / "installed").exists()
    (box.tools / "starting").unlink()
    key = Path.home() / ".ssh" / "molq-lavas"
    connection = {
        "host": "10.0.0.9",
        "port": 31661,
        "user": "root",
        "identity_file": str(key),
    }
    assert machine.status(ID) == {"state": "open", "connection": connection}
    assert (box.tools / "installed").read_text() == Path(f"{key}.pub").read_text()
    assert key.stat().st_mode & 0o077 == 0
    # From now on the key is enough, and the password was never an argument.
    calls = (box.tools / "log").read_text()
    assert machine.status(ID)["state"] == "open"
    assert (box.tools / "log").read_text().count("password") == calls.count("password")
    assert SECRET not in calls
    machine.close(ID)
    assert box.actions()[-2:] == ["CancelLLMDevBox", "DeleteLLMDevBox"]
    assert box.devboxes == {} and name
    machine.close(ID)


def test_an_ended_devbox_is_closed_and_an_unknown_state_is_not(box):
    machine = Devbox(box.config)
    machine.open(ID, CAPACITY, None)
    (item,) = box.devboxes.values()
    item["State"] = "LLM_DEVBOX_STATE_EVICTED"
    assert machine.status(ID) == {"state": "closed", "reason": "Lavas state EVICTED"}
    item["State"] = "LLM_DEVBOX_STATE_SOMETHING_NEW"
    assert machine.status(ID)["state"] == "opening"


def test_a_devbox_opened_without_an_answer_is_found_again(box):
    machine = Devbox(box.config)
    box.mode = "drop"
    with pytest.raises(MolqError) as caught:
        machine.open(ID, CAPACITY, None)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"
    machine.open(ID, CAPACITY, None)
    assert len(box.devboxes) == 1


def test_another_account_opens_and_closes_nothing(box):
    machine = Devbox(box.config)
    machine.open(ID, CAPACITY, None)
    box.username = "someone-else"
    for call in (lambda: machine.open(ID, CAPACITY, None), lambda: machine.close(ID)):
        with pytest.raises(MolqError) as caught:
            call()
        assert caught.value.kind == "PERMISSION_DENIED"
    assert len(box.devboxes) == 1
    # Nor does this account take over what another one opened.
    box.username = "tester"
    next(iter(box.devboxes.values()))["Creator"] = "someone-else"
    assert machine.status(ID)["state"] == "closed"
    machine.close(ID)
    assert len(box.devboxes) == 1


@pytest.mark.parametrize("mode", ["status503", "ret20003"])
def test_no_answer_is_an_error_and_never_closed(box, mode):
    box.mode = mode
    with pytest.raises(MolqError) as caught:
        Devbox(box.config).status(ID)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"


@pytest.mark.parametrize(
    "change",
    [{"cpu": 4}, {"priority": 0}, {"machine_type": "G5090"}, {"owner": None}],
)
def test_bad_settings_are_refused(box, change):
    with pytest.raises(MolqError) as caught:
        Devbox({**box.config, **change})
    assert caught.value.kind == "INVALID_INPUT"


def test_the_program_answers_one_call(box, monkeypatch):
    """serve checks each answer against the contract; see serve/machine.go."""

    def ask(verb):
        request = {"id": ID, "config": box.config}
        if verb == "open":
            request["capacity"] = CAPACITY
        done = subprocess.run(
            [sys.executable, "-m", "molq.lavas.devbox", verb],
            input=json.dumps(request).encode(),
            capture_output=True,
            check=True,
            timeout=30,
        )
        return json.loads(done.stdout)

    assert ask("open") == {"result": {}}
    assert ask("status") == {"result": {"state": "opening"}}
    assert ask("close") == {"result": {}}
    refusal = ask("dance")["error"]
    assert set(refusal) == {"kind", "message", "outcome", "context"}
    assert refusal["kind"] == "INVALID_INPUT"
    monkeypatch.delenv(box.config["api_key_env"])
    assert ask("status")["error"]["kind"] == "AUTH_REQUIRED"


DIGEST = "sha256:" + "a" * 64
REPO = "harbor.will/me/task"


@pytest.mark.parametrize(
    ("image", "opened"),
    [
        (f"{REPO}:7", f"{REPO}:7"),
        ("harbor.will.wq/me/task:7", f"{REPO}:7"),
        (f"{REPO}@{DIGEST}", f"{REPO}:pipeline-1"),  # not by "latest" or "7"
        (f"{REPO}:7@{DIGEST}", f"{REPO}:7"),
        # A private project hides its digests; this tag is made from the content.
        (f"harbor.will/own/x:pipeline-2@{DIGEST}", "harbor.will/own/x:pipeline-2"),
    ],
)
def test_a_job_names_its_own_image(box, image, opened):
    for tag in ("latest", "7", "pipeline-1"):
        box.tag(REPO, tag, DIGEST)
    box.private.add("own")
    Devbox(box.config).open("molq-" + ID, CAPACITY, image)
    (item,) = box.devboxes.values()
    assert item["ContainerSpec"] == {"Image": opened}
    assert item["Name"] == "molq-01234567"


@pytest.mark.parametrize(
    "image",
    [
        "docker.io/me/task:7",
        REPO,
        f"{REPO}@{DIGEST}",  # nothing in Harbor
        f"{REPO}:8@{DIGEST}",  # moved
        f"harbor.will/own/x@{DIGEST}",
        f"harbor.will/own/x:7@{DIGEST}",
    ],
)
def test_an_image_lavas_cannot_be_sure_of_opens_nothing(box, image):
    box.tag(REPO, "8", "sha256:" + "b" * 64)
    box.private.add("own")
    with pytest.raises(MolqError) as caught:
        Devbox(box.config).open(ID, CAPACITY, image)
    assert caught.value.kind == "INVALID_INPUT"
    assert box.devboxes == {}


def test_harbor_has_a_pin_of_its_own(lavas):
    if not lavas.config["api"].startswith("https"):
        pytest.skip("needs a certificate")
    config = {k: v for k, v in lavas.config.items() if k != "ca_file"}

    def ask(pin):
        harbor = {**config["harbor"], "pin_sha256": pin}
        parsed = LavasConfig.parse({**config, "api": "http://x", "harbor": harbor})
        return Harbor(parsed).digest(parse("harbor.will/me/none:1"))

    assert ask(lavas.pin) is None  # An answer: there is no such image.
    with pytest.raises(NotSent, match="pin mismatch"):
        ask("a" * 64)


def test_settings_for_tls_need_a_server_with_tls(lavas):
    base = {k: v for k, v in lavas.config.items() if k != "ca_file"}
    base["api"] = "http://api.site"
    LavasConfig.parse({**base, "ca_file": "/ca.pem", "harbor": {}})
    plain = {"api": "http://harbor.site"}
    for wrong in (
        {"pin_sha256": "a" * 64, "harbor": {}},
        {"ca_file": "/ca.pem", "harbor": plain},
        {"harbor": {**plain, "pin_sha256": "a" * 64}},
    ):
        with pytest.raises(MolqError, match="https"):
            LavasConfig.parse({**base, **wrong})
