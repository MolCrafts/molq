"""The devbox lifecycle against a fake Lavas and a fake ssh."""

from __future__ import annotations

import copy
import json
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fake_lavas import SECRET

from molq.errors import MolqError
from molq.lavas import ssh
from molq.lavas.api import Lavas
from molq.lavas.config import LavasConfig
from molq.lavas.devbox import UNAVAILABLE, Devbox
from molq.lavas.failures import RequestFailure
from molq.lavas.harbor import Harbor, parse
from molq.lavas.http import Service
from molq.lavas.waiting import locked
from molq.protocol.types import Capacity

ID = "0123456789abcdef0123456789abcdef"
CAPACITY: Capacity = {"cpus": 16, "memory_bytes": "64000000001", "gpus": 1}
# Logs in with an installed key, or with the right password. "starting" and "slow"
# answer nobody; "nokeys" takes no key even when it is installed.
FAKE_SSH = """#!/bin/sh
here=$(dirname "$0")
echo "$*" >> "$here/log"
denied() { echo "root@10.0.0.9: Permission denied (publickey,password)." >&2; exit 255; }
[ ! -e "$here/starting" ] || { echo "ssh: connect: Connection refused" >&2; exit 255; }
case "$*" in
*PreferredAuthentications=password*)
  [ "$("$SSH_ASKPASS")" = "%s" ] || denied
  mkdir -p "$here/remote"
  for script; do :; done
  HOME="$here/remote" sh -c "$script";;
*)
  [ ! -e "$here/slow" ] || { echo "Connection timed out" >&2; exit 255; }
  [ ! -e "$here/nokeys" ] || denied
  [ -s "$here/remote/.ssh/authorized_keys" ] || denied;;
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
    assert machine.status(ID)["state"] == "open"  # molq itself waits for sshd.
    assert not (box.tools / "remote").exists()
    (box.tools / "starting").unlink()
    key = Path.home() / ".ssh" / "molq-lavas"
    connection = {
        "host": "10.0.0.9",
        "port": 31661,
        "user": "root",
        "identity_file": str(key),
    }
    assert machine.status(ID) == {"state": "open", "connection": connection}
    authorized = box.tools / "remote/.ssh/authorized_keys"
    assert authorized.read_text() == Path(f"{key}.pub").read_text()
    assert key.stat().st_mode & 0o077 == 0
    # From now on the key is enough, and the password was never an argument.
    calls = (box.tools / "log").read_text()
    assert machine.status(ID)["state"] == "open"
    assert (box.tools / "log").read_text().count("password") == calls.count("password")
    assert SECRET not in calls
    machine.close(ID)
    assert box.actions()[-2:] == ["CancelLLMDevBox", "DeleteLLMDevBox"]
    assert box.states() == ["DELETED"] and name
    machine.close(ID)  # Lavas still lists it, and has nothing left to delete.
    assert box.actions()[-1] == "ListLLMDevBoxs"
    assert machine.status(ID) == {"state": "closed", "reason": "Lavas state DELETED"}
    machine.open(ID, CAPACITY, None)
    assert box.states() == ["DELETED", "PENDING"]


@pytest.fixture
def running(box):
    """A devbox that runs, and its machine."""
    machine = Devbox(box.config)
    machine.open(ID, CAPACITY, None)
    (item,) = box.devboxes.values()
    item["State"] = "LLM_DEVBOX_STATE_RUNNING"
    return box, machine, item


def test_a_slow_login_does_not_install_the_key_again(running):
    box, machine, _ = running
    assert machine.status(ID)["state"] == "open"
    authorized = box.tools / "remote/.ssh/authorized_keys"
    key = authorized.read_text()
    (box.tools / "slow").touch()
    assert machine.status(ID)["state"] == "open"
    assert (box.tools / "log").read_text().count("password") == 1
    (box.tools / "slow").unlink()
    # Even when a login asks for it again, the key is there once.
    connection = machine.status(ID)["connection"]
    ssh.install(connection, SECRET)
    assert authorized.read_text() == key


@pytest.mark.parametrize("created", ["2026-01-01T00:00:00Z", "yesterday", None])
@pytest.mark.parametrize("trouble", ["starting", "nokeys", "password"])
def test_molq_limits_how_long_a_devbox_may_refuse(running, trouble, created):
    """``open`` starts the limit of serve/machine.go; ``opening`` has none.

    A devbox that waited an hour for its machine is not late when it starts.
    """
    box, machine, item = running
    if trouble == "password":
        item["Secret"] = "another"
    else:
        (box.tools / trouble).touch()
    item["CreateTime"] = created
    answer = machine.status(ID)
    assert answer["state"] == "open" and "another" not in str(answer)


def test_a_devbox_on_a_later_page_is_found(box):
    machine = Devbox(box.config)
    for _ in range(100):
        machine.open(ID, CAPACITY, None)
        list(box.devboxes.values())[-1]["State"] = "LLM_DEVBOX_STATE_DELETED"
    machine.open(ID, CAPACITY, None)
    assert machine.status(ID) == {"state": "opening"}
    machine.open(ID, CAPACITY, None)
    assert len(box.devboxes) == 101
    machine.close(ID)
    assert set(box.states()) == {"DELETED"}


def _pages(items, total, size=100):
    def ask(page):
        return {"X": items[(page - 1) * size :][:size], **total}

    return ask


def test_a_list_is_whole_or_an_error(lavas):
    every = Lavas(LavasConfig.parse(lavas.config), UNAVAILABLE).every
    items = [{"Id": str(number)} for number in range(250)]
    assert every("X", _pages(items, {"Total": 250})) == items
    assert every("X", _pages(items, {})) == items
    assert every("X", _pages(items, {"Total": 250}, size=50)) == items  # A lower cap.
    for nothing in (
        {},
        {"Total": 0},
        {"X": None, "Total": 0},
        # What Lavas says of no devbox and of no ImageBuild (2027-01-01).
        {"States": ["ACCEPTED", "RUNNING"]},
        {"Message": "Success"},
    ):
        assert every("X", lambda page, answer=nothing: answer) == []
    for partial in (
        _pages(items[:120], {"Total": 121}),
        lambda page: {"X": items[:100], "Total": 101},  # It ignores the page.
        lambda page: {"X": items[:100]},
        lambda page: {"Total": 1},
        lambda page: {"Renamed": items[:1]},
        lambda page: None,
        lambda page: {"X": [{"State": "RUNNING"}]},
    ):
        with pytest.raises(RequestFailure) as caught:
            every("X", partial)
        assert caught.value.verdict == "uncertain"


@pytest.mark.parametrize(
    "result", [{"Boxes": [{"Id": "a"}]}, None, {"LLMDevBoxs": [], "Total": 1}]
)
def test_a_list_that_shows_nothing_is_not_closed(box, result):
    box.replace["ListLLMDevBoxs"] = result
    with pytest.raises(MolqError) as caught:
        Devbox(box.config).status(ID)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"


def test_the_oldest_devbox_is_the_machine_and_others_go(running):
    box, machine, item = running
    extra = {"Id": "late", "CreateTime": "2999-01-01T00:00:00Z"}
    box.devboxes["late"] = {**copy.deepcopy(item), **extra}
    box.devboxes["late"]["Uris"] = {"Ssh": "ssh://root@10.0.0.10:22"}
    foreign = {**extra, "Id": "foreign", "Creator": "someone-else"}
    box.devboxes["foreign"] = {**copy.deepcopy(item), **foreign}
    box.undeletable.add("late")  # That does not keep the machine from its work.
    assert machine.status(ID)["connection"]["host"] == "10.0.0.9"
    box.undeletable.clear()
    box.devboxes["late"]["State"] = "LLM_DEVBOX_STATE_RUNNING"
    assert machine.status(ID)["connection"]["host"] == "10.0.0.9"
    assert box.states() == ["RUNNING", "DELETED", "RUNNING"]


def test_a_missing_key_file_opens_nothing(box, tmp_path):
    key = tmp_path / "key"
    machine = Devbox({**box.config, "identity_file": str(key)})
    for made in (key, tmp_path / "key.pub"):
        with pytest.raises(MolqError, match="key|identity_file") as caught:
            machine.open(ID, CAPACITY, None)
        assert caught.value.kind == "INVALID_INPUT"
        assert box.devboxes == {}
        made.touch()
    machine.open(ID, CAPACITY, None)
    assert len(box.devboxes) == 1


@pytest.mark.parametrize("whole", [True, False])
def test_a_slow_answer_ends_at_the_deadline(lavas, whole):
    """Each byte comes in time, and the answer does not."""
    server = socket.create_server(("127.0.0.1", 0))

    def drip():
        client, _ = server.accept()
        with client:
            client.recv(4096)
            length = b"Content-Length: 100000\r\n" if whole else b""
            client.sendall(b"HTTP/1.0 200 OK\r\n" + length + b"\r\n")
            try:
                for _ in range(100):
                    client.sendall(b" ")
                    time.sleep(0.1)
            except OSError:
                pass

    thread = threading.Thread(target=drip, daemon=True)
    thread.start()
    port = server.getsockname()[1]
    config = LavasConfig.parse({**lavas.config, "timeout_seconds": 0.5})
    service = Service("Slow", f"http://127.0.0.1:{port}", None, config, UNAVAILABLE)
    begun = time.monotonic()
    with pytest.raises(RequestFailure) as caught:
        service.request("a call", "GET", "/")
    assert "within 0.5 seconds" in caught.value.context["detail"]
    assert time.monotonic() - begun < 3
    server.close()


def test_close_tries_every_devbox_and_then_reports_the_failure(box):
    machine = Devbox(box.config)
    for _ in range(3):
        machine.open(ID, CAPACITY, None)
        list(box.devboxes.values())[-1]["State"] = "LLM_DEVBOX_STATE_FAILED"
    first, second, third = box.devboxes
    box.undeletable.add(second)
    with pytest.raises(MolqError) as caught:
        machine.close(ID)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"
    assert box.states() == ["DELETED", "FAILED", "DELETED"]
    box.undeletable.clear()
    machine.close(ID)
    assert box.states() == ["DELETED"] * 3


def test_two_programs_make_one_key():
    key = Path.home() / ".ssh" / "molq-lavas"
    key.parent.mkdir()
    with ThreadPoolExecutor() as pool:
        with locked(key.parent / ssh.LOCK):
            waiting = pool.submit(ssh.private_key, None)
            time.sleep(0.3)
            assert not waiting.done()
            key.with_suffix(".pub").write_text("theirs")
            key.write_text("theirs")
        assert waiting.result(10) == key
    assert key.read_text() == key.with_suffix(".pub").read_text() == "theirs"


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


def test_a_key_of_another_account_does_not_see_closed(box):
    machine = Devbox(box.config)
    machine.open(ID, CAPACITY, None)
    box.username = "someone-else"
    box.replace["ListLLMDevBoxs"] = {"LLMDevBoxs": [], "Total": 0}
    with pytest.raises(MolqError) as caught:
        machine.status(ID)
    assert caught.value.kind == "PERMISSION_DENIED"


@pytest.mark.parametrize("mode", ["status503", "ret20003"])
def test_no_answer_is_an_error_and_never_closed(box, mode):
    box.mode = mode
    with pytest.raises(MolqError) as caught:
        Devbox(box.config).status(ID)
    assert caught.value.kind == "SCHEDULER_UNAVAILABLE"


@pytest.mark.parametrize(
    ("status", "kind"),
    [
        (400, "INVALID_INPUT"),
        (401, "AUTH_REQUIRED"),
        (403, "AUTH_REQUIRED"),
        (422, "INVALID_INPUT"),
    ],
)
def test_a_refusal_is_not_tried_again(box, status, kind):
    box.mode = f"status{status}"
    with pytest.raises(MolqError) as caught:
        Devbox(box.config).open(ID, CAPACITY, None)
    assert caught.value.kind == kind


def test_a_key_that_is_not_valid_opens_nothing(box):
    box.valid = False
    with pytest.raises(MolqError) as caught:
        Devbox(box.config).open(ID, CAPACITY, None)
    assert caught.value.kind == "PERMISSION_DENIED"


@pytest.mark.parametrize("field", ["user_group", "machine_type", "image"])
def test_open_names_the_setting_it_needs(box, field):
    config = {k: v for k, v in box.config.items() if k != field}
    with pytest.raises(MolqError, match=field) as caught:
        Devbox(config).open(ID, CAPACITY, None)
    assert caught.value.kind == "INVALID_INPUT"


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
def test_a_job_names_its_own_image(box, image, opened, capsys):
    for tag in ("latest", "7", "pipeline-1"):
        box.tag(REPO, tag, DIGEST)
    box.private.add("own")
    Devbox(box.config).open("molq-" + ID, CAPACITY, image)
    (item,) = box.devboxes.values()
    assert item["ContainerSpec"] == {"Image": opened}
    assert item["Name"] == "molq-01234567"
    unchecked = "digest is not checked" in capsys.readouterr().err
    assert unchecked == image.startswith("harbor.will/own/")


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
        return Harbor(parsed, UNAVAILABLE).digest(parse("harbor.will/me/none:1"))

    assert ask(lavas.pin) is None  # An answer: there is no such image.
    with pytest.raises(RequestFailure) as caught:
        ask("a" * 64)
    assert caught.value.verdict == "unsent"
    assert "pin mismatch" in caught.value.context["detail"]


def test_harbor_answers_are_bounded(lavas, monkeypatch):
    monkeypatch.setattr("molq.lavas.http.MAX_RESPONSE", 10)
    harbor = Harbor(LavasConfig.parse(lavas.config), UNAVAILABLE)
    with pytest.raises(RequestFailure) as caught:
        harbor.digest(parse("harbor.will/me/none:1"))
    assert "exceeds 10 bytes" in caught.value.context["detail"]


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
