"""The GPU watchdog value reaches the allocation script and its files come back.

Sampling and judgement are tested against the rendered script in Go.
"""

import json
import os
import sys

import pytest

from molq import GPUWatchdog, JobSpec, Molq, Watchdog


def test_watchdog_value_projects_onto_execution():
    spec = JobSpec.argv(
        ["true"], watchdog=Watchdog(GPUWatchdog(idle_seconds=60, action="terminate"))
    )
    assert spec.to_wire()["execution"]["watchdog"] == {
        "gpu": {"idle_seconds": 60, "action": "terminate"}
    }


@pytest.mark.skipif(sys.platform == "win32", reason="local Bash execution is POSIX")
def test_watchdog_files_are_read_through_logs(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "nvidia-smi"
    fake.write_text("#!/bin/sh\necho '0, GPU-abc, 90, 100, 8000'\n")
    fake.chmod(0o700)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    project = tmp_path / "project"
    project.mkdir()
    gpu = GPUWatchdog(interval_seconds=1, grace_seconds=0, idle_seconds=1)
    with Molq(registry=tmp_path / "registry.db", config=tmp_path / "c.json") as mq:
        local = mq.clusters.register(name="local", scheduler="shell")
        spec = JobSpec.argv(["sleep", "2"], watchdog=Watchdog(gpu))
        normalized = local.preview(spec, project_root=project)["spec"]
        assert normalized["execution"]["watchdog"]["gpu"]["action"] == "record"
        job = local.submit(spec, project_root=project)
        job.wait(timeout=30, interval=0.5)
        assert job.status()["snapshots"][0]["state"] == "succeeded"
        verdict = json.loads(job.logs(stream="watchdog")["text"])
        assert verdict["verdict"] == "not_idle" and verdict["samples"] >= 1
        samples = job.logs(stream="gpu")["text"].splitlines()
        assert samples[1].endswith("\t0\tGPU-abc\t90\t100\t8000")
