"""molq serve renders through the real molq-scheduler-lavas process."""

from __future__ import annotations

import json
import subprocess
import sys

import pytest

from molq.client.binary import executable
from molq.errors import MolqError

IMAGE = "harbor.will/wise/compute@sha256:" + "d" * 64


def test_preview_through_molq_serve(tmp_path, lavas):
    try:
        molq = executable()
    except MolqError:
        pytest.skip("molq binary is not built")
    registry = str(tmp_path / "registry.db")
    definition = {
        "name": "lavas",
        "scheduler": "external",
        "transport": {"kind": "none"},
        "external": {
            "command": [sys.executable, "-m", "molq.lavas"],
            "name": "lavas",
            "timeout_seconds": 30,
            "max_concurrency": 2,
            "config": lavas.config,
        },
    }
    base = [molq, "--registry", registry, "--json"]
    registered = subprocess.run(
        [*base, "cluster", "register", "--definition", json.dumps(definition)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert registered.returncode == 0, registered.stdout + registered.stderr
    spec = {
        "resources": {"tasks": 2, "cpus_per_task": 1},
        "execution": {
            "container": {"image": IMAGE},
            "units": [{"id": "main", "command": {"kind": "argv", "argv": ["true"]}}],
        },
    }
    preview = subprocess.run(
        [*base, "job", "preview", "lavas", "--project-root", "/shared/project"]
        + ["--spec", json.dumps(spec)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert preview.returncode == 0, preview.stdout + preview.stderr
    body = json.loads(json.loads(preview.stdout)["result"]["script"])
    assert body["Action"] == "CreateJob"
    assert body["job"]["HeadSpec"]["Image"] == IMAGE
    assert body["job"]["Name"].startswith("molq-")
    assert lavas.requests == []
    tagged = json.loads(json.dumps(spec))
    tagged["execution"]["container"]["image"] = "harbor.will/wise/compute:latest"
    rejected = subprocess.run(
        [*base, "job", "preview", "lavas", "--project-root", "/shared/project"]
        + ["--spec", json.dumps(tagged)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert rejected.returncode == 2
    assert json.loads(rejected.stdout)["error"]["data"]["kind"] == "INVALID_INPUT"
    submitted = subprocess.run(
        [*base, "job", "submit", "lavas", "--project-root", "/shared/project"]
        + ["--spec", json.dumps(spec), "--request-key", "pilot-1"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert submitted.returncode == 0, submitted.stdout + submitted.stderr
    result = json.loads(submitted.stdout)["result"]
    ref = result["ref"]
    assert ref["project_root"] == "/shared/project" and ref["run_id"]
    sent = lavas.requests[0]["body"]["job"]
    assert sent["Labels"]["molq-request-key"] == "pilot-1"
    assert sent["Name"] == "molq-" + ref["run_id"]
    lavas.jobs[ref["native_id"]]["State"] = "JOB_STATE_SUCCEEDED"
    status = subprocess.run(
        [*base, "job", "status", "--ref", json.dumps(ref)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert status.returncode == 0, status.stdout + status.stderr
    snapshot = json.loads(status.stdout)["result"]["snapshots"][0]
    assert snapshot["state"] == "succeeded" and snapshot["terminal"] is True
    assert snapshot["raw_state"] == "JOB_STATE_SUCCEEDED"


def test_check_command_prints_no_secret(tmp_path, lavas):
    from fake_lavas import KEY

    definition = {"name": "lavas", "external": {"config": lavas.config}}
    path = tmp_path / "cluster.json"
    path.write_text(json.dumps(definition))
    done = subprocess.run(
        [sys.executable, "-m", "molq.lavas", "--check", "--config", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert json.loads(done.stdout) == {"username": "tester", "valid": True}
    assert KEY not in done.stdout + done.stderr
