"""A site replaces the transport and the scheduler of a cluster by programs."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path as LocalPath

import pytest

from molq import (
    Accelerator,
    Execution,
    ExecutionUnit,
    JobSpec,
    Molq,
    MolqError,
    Path,
    Resources,
)

pytestmark = pytest.mark.skipif(os.name == "nt", reason="POSIX programs")

# A batch system of files: a job is a directory below config["spool"].
BATCH = '''
import os, sys
from molq.errors import MolqError
from molq.scheduler import Scheduler, main

class Batch(Scheduler):
    def validate(self, spec):
        if spec.get("resources", {}).get("accelerators"):
            raise MolqError("SCHEDULER_UNSUPPORTED", "no GPUs here")

    def submit(self, spec, directory, script):
        if self.config.get("full"):
            raise MolqError("SUBMISSION_REJECTED", "the queue is full")
        done = self.run(["sh", "-c", """
            id=$(date +%s%N); mkdir -p "$1/$id" && cat > "$1/$id/script" || exit
            [ $(wc -c < "$1/$id/script") -eq "$3" ] || { rm -r "$1/$id"; echo "the script is cut off" >&2; exit 1; }
            printf '%s' "$2" > "$1/$id/where"
            (perl -MPOSIX -e 'setsid; exec @ARGV' bash "$1/$id/script" >/dev/null 2>&1; echo $? > "$1/$id/code") >/dev/null 2>&1 &
            echo "$!" > "$1/$id/pid"; echo "$id" """, "sh", self.config["spool"], directory, str(len(script.encode()))], input=script)
        if done.returncode:
            raise MolqError("SUBMISSION_REJECTED", done.stderr)
        if self.config.get("breaks"):
            raise KeyError("after the job was submitted")
        return {"native_id": done.stdout.strip(), "state": "queued"}

    def recover(self, directory, native_id, name, since):
        done = self.run(["sh", "-c", 'grep -lxF -- "$2" "$1"/*/where', "sh", self.config["spool"], directory])
        for job in self.query([done.stdout.split("/")[-2]] if done.stdout else []):
            return job

    def query(self, ids):
        for id in ids:
            done = self.run(["sh", "-c", 'cd "$1" && cat code 2>/dev/null || echo run', "sh", self.config["spool"] + "/" + id])
            if done.returncode:
                continue
            code = done.stdout.strip()
            if code == "run":
                yield {"native_id": id, "state": "running", "raw_state": "R"}
            else:
                yield {"native_id": id, "state": "failed" if int(code) else "succeeded", "exit_code": int(code)}

    def cancel(self, id, incarnation):
        self.run(["sh", "-c", 'pkill -P "$(cat "$1/$2/pid")"', "sh", self.config["spool"], id])

main(Batch)
'''
# Another way to reach a host: this one, with a note in a log.
TRANSPORT = """#!/bin/sh
settings=$1; host=$2; shift 2
printf '%s %s\\n' "$host" "$settings" >> "$0.log"
[ ! -e "$0.down" ] || { echo "no route" >&2; exit 255; }
exec sh -c "$*"
"""


@pytest.fixture
def site(tmp_path):
    (tmp_path / "batch.py").write_text(BATCH)
    (tmp_path / "far").write_text(TRANSPORT)
    (tmp_path / "far").chmod(0o755)
    (tmp_path / "project").mkdir()
    return tmp_path


@pytest.fixture
def mq(site):
    with Molq(registry=site / "registry.db") as client:
        yield client


def _register(mq: Molq, site: LocalPath, name: str, **config):
    return mq.clusters.register(
        name=name,
        scheduler={
            "command": [sys.executable, str(site / "batch.py")],
            "config": {"spool": str(site / "spool"), **config},
        },
        transport={"command": [str(site / "far")], "config": {"region": "x'y"}},
    )


def _until(job, *states):
    for _ in range(150):
        (snapshot,) = job.status()["snapshots"]
        if snapshot["state"] in states:
            return snapshot
        time.sleep(0.1)
    raise AssertionError(snapshot)


def _shell(text: str) -> JobSpec:
    return JobSpec(Execution((ExecutionUnit.shell("main", text),)))


def test_jobs_run_through_two_programs(site, mq):
    cluster = _register(mq, site, "own")
    project = site / "project"
    job = cluster.submit(_shell("echo out; echo err >&2; exit 3"), project_root=project)
    assert _until(job, "failed")["exit_code"] == 3
    assert job.logs()["text"] == "out\n"
    assert job.logs(stream="stderr")["text"] == "err\n"
    long = cluster.submit(_shell("sleep 60"), project_root=project)
    assert _until(long, "running")["raw_state"] == "R"
    (listed,) = cluster.list(project_root=project)["snapshots"]
    assert listed["ref"] == long.ref
    long.cancel()
    _until(long, "failed")
    with pytest.raises(MolqError, match="no GPUs here"):
        gpu = Accelerator("gpu", 1)
        cluster.validate(
            JobSpec.argv(["true"], resources=Resources(accelerators=(gpu,)))
        )
    settings = json.dumps({"config": {"region": "x'y"}}, separators=(",", ":"))
    log = (site / "far.log").read_text().splitlines()
    assert log and set(log) == {"target " + settings}


def test_files_move_over_the_transport_program(site, mq):
    (site / "data").write_text("data")
    remote = _register(mq, site, "own")
    local = mq.clusters.register(name="local", scheduler="shell")
    if shutil.which("rsync"):
        local.transfer(str(site / "data"), remote, str(site / "copy"), "-a")
        remote.transfer(str(site / "copy"), local, str(site / "back"), "-a")
        assert (site / "back").read_text() == "data"
    path = Path(f"own:{site}/data", molq=mq)
    assert path.read_text() == "data"
    path.write_text("changed")
    assert (site / "data").read_text() == "changed"
    (site / "far.down").touch()
    with pytest.raises(MolqError) as caught:
        path.read_text()
    assert caught.value.kind == "TRANSPORT_UNAVAILABLE"
    assert caught.value.context["diagnostic"] == "no route"


def test_a_broken_off_submission_is_found_again(site, mq):
    project, spec = site / "project", _shell("echo once")
    with pytest.raises(MolqError) as caught:
        _register(mq, site, "full", full=True).submit(spec, project_root=project)
    assert caught.value.kind == "SUBMISSION_REJECTED"
    cluster = _register(mq, site, "breaks", breaks=True)
    with pytest.raises(MolqError) as caught:
        cluster.submit(spec, project_root=project, request_key="k")
    assert (caught.value.kind, caught.value.outcome) == ("OUTCOME_UNKNOWN", "unknown")
    job = cluster.submit(spec, project_root=project, request_key="k")
    _until(job, "succeeded")
    assert len(list((site / "spool").iterdir())) == 1


def test_the_documented_program_submits_only_a_whole_script(tmp_path):
    """The example of docs/programs.md, with a connection that breaks off."""
    page = LocalPath(__file__).parents[2] / "docs" / "programs.md"
    example = page.read_text().split('SUBMIT = """')[1].split('"""')[0]
    submit = tmp_path / "mysubmit"
    submit.write_text('#!/bin/sh\n[ "$1" = --label ] && cat "$3" > "$2/submitted"\n')
    submit.chmod(0o755)
    script = "#!/bin/sh\necho ä\nwork\n".encode()

    def run(sent):
        path = f"{tmp_path}:{os.environ['PATH']}"
        return subprocess.run(
            ["sh", "-c", example, "sh", str(tmp_path), str(len(script))],
            input=sent,
            capture_output=True,
            env={**os.environ, "PATH": path},
            timeout=30,
        )

    cut = run(script[:-5])
    assert cut.returncode and b"cut off" in cut.stderr
    assert not (tmp_path / "submitted").exists()
    assert run(script).returncode == 0
    assert (tmp_path / "submitted").read_bytes() == script


def test_a_program_may_move_but_not_its_destination(site, mq):
    cluster = _register(mq, site, "own")
    definition = cluster.definition()
    revision = definition.pop("revision")
    del definition["id"]
    definition["scheduler"]["command"] = ["/new/python", "batch.py"]
    cluster.update(definition, expected_revision=revision)
    definition["scheduler"]["config"] = {"spool": "/elsewhere"}
    with pytest.raises(MolqError, match="new Cluster"):
        cluster.update(definition, expected_revision=revision + 1)
