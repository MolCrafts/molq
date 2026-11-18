"""External Scheduler framework: handshake, dispatch, checks and error mapping."""

import io
import json
import sys

import pytest

from molq.errors import MolqError
from molq.protocol import contract
from molq.scheduler_plugin import (
    MAX_FRAME,
    OutcomeUnknown,
    SchedulerPlugin,
    contract_sha256,
    serve,
)


def job(native_id="j1", state="running", **extra):
    return {
        "native_id": native_id,
        "incarnation": "uid-" + native_id,
        "state": state,
        "source": "queue",
        "raw_state": "JOB_STATE_" + state.upper(),
        **extra,
    }


class Fake(SchedulerPlugin):
    name = "fake"

    def validate(self, spec):
        if "container" not in spec["execution"]:
            raise MolqError("SCHEDULER_UNSUPPORTED", "container required")

    def render(self, spec, directory, allocation_script):
        return json.dumps({"dir": directory, "script": allocation_script})

    def submit(self, spec, directory, allocation_script, request_key):
        mode = self.config.get("submit")
        if mode == "unknown":
            raise OutcomeUnknown("connection dropped", native_id="j9")
        if mode == "crash":
            raise ConnectionError("reset")
        if mode == "huge":
            return job(comment="x" * (MAX_FRAME + 10))
        return job(state="queued", name=request_key)

    def query_many(self, ids, project_root):
        if self.config.get("query") == "crash":
            raise ValueError("bad payload")
        return {item: job(item) for item in ids}

    def cancel(self, job):
        return {"outcome": "accepted"}

    def connect(self, job):
        mode = self.config.get("connect")
        if mode == "inherit":
            return super().connect(job)
        return {"host": f"{job['native_id']}.internal", "user": "root", "port": 2222}


def converse(requests, config=None, raw=None):
    frames = [
        {
            "jsonrpc": "2.0",
            "id": 0,
            "method": "scheduler.hello",
            "params": {
                "molq_version": "0.9.0",
                "contract_sha256": contract_sha256(),
                "config": config or {},
            },
        }
    ]
    lines = [json.dumps(frame).encode() + b"\n" for frame in frames]
    for index, (method, params) in enumerate(requests, start=1):
        envelope = {"jsonrpc": "2.0", "id": index, "method": method, "params": params}
        lines.append(json.dumps(envelope).encode() + b"\n")
    if raw:
        lines.extend(raw)
    stdout = io.BytesIO()
    assert serve(Fake, io.BytesIO(b"".join(lines)), stdout, log=io.StringIO()) == 0
    replies = [json.loads(line) for line in stdout.getvalue().splitlines()]
    return {reply["id"]: reply for reply in replies}


SPEC = {
    "execution": {
        "units": [{"id": "main", "command": {"kind": "argv", "argv": ["true"]}}]
    }
}


def test_handshake_and_dispatch():
    replies = converse(
        [
            ("scheduler.validate", {"spec": SPEC}),
            (
                "scheduler.render",
                {"spec": SPEC, "directory": "/d", "allocation_script": "true\n"},
            ),
            (
                "scheduler.submit",
                {
                    "spec": SPEC,
                    "directory": "/d",
                    "allocation_script": "true\n",
                    "request_key": "k",
                },
            ),
            ("scheduler.query_many", {"ids": ["a", "b"]}),
            ("scheduler.cancel", {"job": job()}),
            (
                "scheduler.recover_submission",
                {"directory": "/d", "since": "2026-01-01T00:00:00Z"},
            ),
            ("scheduler.list", {}),
            ("scheduler.history", {"ids": ["a"]}),
        ]
    )
    hello = replies[0]["result"]
    assert hello == {
        "name": "fake",
        "molq_version": "0.9.0",
        "contract_sha256": contract_sha256(),
    }
    assert replies[1]["error"]["data"]["kind"] == "SCHEDULER_UNSUPPORTED"
    assert json.loads(replies[2]["result"]["text"]) == {"dir": "/d", "script": "true\n"}
    assert replies[3]["result"]["job"]["name"] == "k"
    assert set(replies[4]["result"]["jobs"]) == {"a", "b"}
    assert replies[5]["result"] == {"result": {"outcome": "accepted"}}
    assert replies[6]["error"]["data"]["kind"] == "OUTCOME_UNKNOWN"
    assert replies[7]["error"]["data"]["kind"] == "SCHEDULER_UNSUPPORTED"
    assert replies[8]["result"]["jobs"]["a"]["state"] == "running"


def test_error_mapping():
    submit = (
        "scheduler.submit",
        {"spec": SPEC, "directory": "/d", "allocation_script": "x"},
    )
    unknown = converse([submit], {"submit": "unknown"})[1]["error"]["data"]
    assert unknown["kind"] == "OUTCOME_UNKNOWN" and unknown["outcome"] == "unknown"
    assert unknown["context"] == {"native_id": "j9"}
    crash = converse([submit], {"submit": "crash"})[1]["error"]["data"]
    assert crash["kind"] == "OUTCOME_UNKNOWN" and crash["outcome"] == "unknown"
    query = converse([("scheduler.query_many", {"ids": ["a"]})], {"query": "crash"})
    data = query[1]["error"]["data"]
    assert data["kind"] == "SCHEDULER_UNAVAILABLE" and data["outcome"] == "not_applied"
    states = converse([("scheduler.query_many", {"ids": ["a"]})], {})
    assert states[1]["result"]["jobs"]["a"]["state"] == "running"
    missing = converse([("scheduler.nope", {})])[1]["error"]["data"]
    assert missing["kind"] == "SCHEDULER_UNSUPPORTED"
    assert missing["context"] == {"method": "scheduler.nope"}
    allowed = set(contract()["scheduler_plugin"]["error_kinds"])
    emitted = {
        unknown["kind"],
        crash["kind"],
        data["kind"],
        missing["kind"],
    }
    assert emitted <= allowed, emitted - allowed


def test_frame_limits_and_order():
    submit = (
        "scheduler.submit",
        {"spec": SPEC, "directory": "/d", "allocation_script": "x"},
    )
    huge = converse([submit], {"submit": "huge"})[1]["error"]["data"]
    assert huge["kind"] == "OUTCOME_UNKNOWN"
    oversized = b'{"jsonrpc":"2.0","id":7,"pad":"' + b"x" * (MAX_FRAME + 5) + b'"}\n'
    stdout = io.BytesIO()
    hello = {
        "jsonrpc": "2.0",
        "id": 0,
        "method": "scheduler.hello",
        "params": {
            "molq_version": "0.9.0",
            "contract_sha256": contract_sha256(),
            "config": {},
        },
    }
    after = {
        "jsonrpc": "2.0",
        "id": 8,
        "method": "scheduler.query_many",
        "params": {"ids": ["z"]},
    }
    stream = (
        json.dumps(hello).encode()
        + b"\n"
        + oversized
        + b"not json\n"
        + json.dumps(after).encode()
        + b"\n"
    )
    serve(Fake, io.BytesIO(stream), stdout, log=io.StringIO())
    replies = [json.loads(line) for line in stdout.getvalue().splitlines()]
    assert [r["error"]["data"]["kind"] for r in replies[1:3]] == ["INVALID_INPUT"] * 2
    assert "frame" in replies[1]["error"]["message"]
    assert replies[3]["result"]["jobs"]["z"]["native_id"] == "z"
    stdout = io.BytesIO()
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "scheduler.query_many",
        "params": {"ids": ["a"]},
    }
    serve(
        Fake,
        io.BytesIO(json.dumps(request).encode() + b"\n"),
        stdout,
        log=io.StringIO(),
    )
    reply = json.loads(stdout.getvalue())
    assert reply["error"]["data"]["kind"] == "INVALID_INPUT"


PLUGIN = """
import json, sys
from molq.scheduler_plugin import SchedulerPlugin, serve_stdio


class Echo(SchedulerPlugin):
    name = "echo"

    def validate(self, spec):
        pass

    def render(self, spec, directory, allocation_script):
        return json.dumps({"Image": spec["execution"]["container"]["image"],
                           "Directory": directory, "Config": self.config}, indent=2)

    def submit(self, spec, directory, allocation_script, request_key):
        return self.machine("m1")

    def query_many(self, ids, project_root):
        return {item: self.machine(item) for item in ids}

    def cancel(self, job):
        return {"outcome": "accepted"}

    def connect(self, job):
        return {"host": job["native_id"] + ".machines", "port": 2222, "proxy_jump": "gw"}

    @staticmethod
    def machine(native_id):
        return {"native_id": native_id, "incarnation": "u-" + native_id,
                "state": "running", "source": "queue", "raw_state": "RUNNING"}


serve_stdio(Echo)
"""


def test_serve_previews_through_a_python_plugin(tmp_path):
    """The Go kernel and a Python plugin agree on the contract digest."""
    import subprocess
    import sys

    from molq import Molq

    plugin = tmp_path / "echo_plugin.py"
    plugin.write_text(PLUGIN)
    registry = tmp_path / "registry.db"
    with Molq(registry=registry) as mq:
        mq.clusters.register(
            name="echo",
            scheduler="external",
            transport={"kind": "none"},
            external={
                "command": [sys.executable, str(plugin)],
                "name": "echo",
                "config": {"api": "https://example.invalid"},
            },
        )
    image = "harbor.example/wise/compute@sha256:" + "b" * 64
    spec = {
        "execution": {
            "units": [{"id": "main", "command": {"kind": "argv", "argv": ["true"]}}],
            "container": {"image": image},
        }
    }
    command = [sys.executable, "-m", "molq", "--registry", str(registry), "--json"]
    response = subprocess.run(
        [*command, "job", "preview", "echo", "--project-root", "/shared/p"]
        + ["--spec", json.dumps(spec)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert response.returncode == 0, response.stdout + response.stderr
    rendered = json.loads(json.loads(response.stdout)["result"]["script"])
    assert rendered["Image"] == image
    assert rendered["Directory"].startswith("/shared/p/.molq/jobs/")
    assert rendered["Config"] == {"api": "https://example.invalid"}


def test_connect_returns_a_checked_ssh_destination():
    request = [("scheduler.connect", {"job": job()})]
    assert converse(request)[1]["result"] == {
        "connection": {"host": "j1.internal", "user": "root", "port": 2222}
    }
    inherited = converse(request, {"connect": "inherit"})[1]["error"]["data"]
    assert inherited["kind"] == "SCHEDULER_UNSUPPORTED"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX ssh stand-in")
def test_job_ssh_runs_system_ssh_against_a_plugin_allocation(tmp_path):
    """salloc-style flow: hold an allocation, then ssh into it with system ssh."""
    import os
    import subprocess

    from molq import Molq

    plugin = tmp_path / "echo_plugin.py"
    plugin.write_text(PLUGIN)
    registry = tmp_path / "registry.db"
    with Molq(registry=registry) as mq:
        mq.clusters.register(
            name="machines",
            scheduler="external",
            transport={"kind": "none"},
            external={"command": [sys.executable, str(plugin)], "name": "echo"},
        )
    fake = tmp_path / "bin"
    fake.mkdir()
    (fake / "ssh").write_text(
        '#!/bin/sh\nprintf "%s\\n" "$@" > "$SSH_ARGS_OUT"\nexit 7\n'
    )
    (fake / "ssh").chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{fake}{os.pathsep}{os.environ['PATH']}",
        "SSH_ARGS_OUT": str(tmp_path / "args"),
    }
    command = [sys.executable, "-m", "molq", "--registry", str(registry), "--json"]

    def molq(*args):
        return subprocess.run(
            [*command, *args], capture_output=True, text=True, check=False, env=env
        )

    submitted = molq(
        "job",
        "submit",
        "machines",
        "--project-root",
        "/shared/p",
        "--",
        "sleep",
        "infinity",
    )
    assert submitted.returncode == 0, submitted.stdout + submitted.stderr
    ref = json.dumps(json.loads(submitted.stdout)["result"]["ref"])
    connected = molq("job", "connect", "--ref", ref)
    assert json.loads(connected.stdout)["result"]["connection"] == {
        "host": "m1.machines",
        "port": 2222,
        "proxy_jump": "gw",
    }
    session = molq("job", "ssh", "--ref", ref, "--", "nvidia-smi", "-L")
    assert session.returncode == 7, session.stdout + session.stderr
    assert (tmp_path / "args").read_text().split("\n")[:-1] == [
        "-p",
        "2222",
        "-J",
        "gw",
        "--",
        "m1.machines",
        "nvidia-smi",
        "-L",
    ]
