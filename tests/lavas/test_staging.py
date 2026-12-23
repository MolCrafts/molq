"""The in-sandbox control scripts run for real under bash, on this host.

The control root is moved into a temporary directory and the "sandbox" run
directory is a temporary path, so the scripts touch nothing else. This proves
the shell (lock, guard, detached start, exit-code recording, timeout, packing)
but not the Lavas runtime itself.
"""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import pytest

from molq.lavas import staging
from molq.lavas.staging import UnsafeArchive

RUN = "0123456789abcdef0123456789abcdef"


@pytest.fixture
def box(tmp_path, monkeypatch):
    monkeypatch.setattr(staging, "CONTROL_ROOT", str(tmp_path / "ctl"))
    app = tmp_path / "app"
    app.mkdir()
    directory = tmp_path / "box" / "proj" / ".molq" / "jobs" / RUN
    return tmp_path, app, str(directory)


def sh(script: str, app: Path) -> str:
    env = {**os.environ, "AGENT_SANDBOX_WORKDIR": str(app)}
    done = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True, check=True
    )
    return done.stdout


def spec(argv=None, units=None):
    return {
        "execution": {
            "units": units
            or [{"id": "main", "command": {"kind": "argv", "argv": argv}}],
            "container": {"image": "x"},
        }
    }


def launch(app: Path, directory: str, job: dict, deadline: int, guards=(), script=""):
    ctl = staging.control_dir(RUN)
    files = {
        f"{ctl}/run.sh": staging.runner(
            job, directory, deadline, {"OMP_NUM_THREADS": "1"}
        ),
        f"{ctl}/allocation.sh": script,
    }
    (app / "in.0000").write_bytes(staging.bundle(directory, [], files))
    return sh(staging.start_script(RUN, ["in.0000"], list(guards)), app)


def wait(app: Path) -> list[str]:
    for _ in range(200):
        words = staging.marker(sh(staging.probe_script(RUN), app), staging.STATE_MARKER)
        if words and words[0] != "running":
            return words
        time.sleep(0.05)
    raise AssertionError("job did not finish")


def test_start_runs_detached_records_exit_and_packs(box):
    tmp, app, directory = box
    code = "open('out.txt','w').write('7'); print('hi'); import os; print(os.environ['OMP_NUM_THREADS'])"
    job = spec([sys.executable, "-c", code])
    out = launch(app, directory, job, int(time.time()) + 600, [str(tmp / "absent")])
    assert staging.marker(out, staging.STATE_MARKER) == ["started"]
    assert not (app / "in.0000").exists()  # the upload is consumed
    assert wait(app) == ["exit", "0"]
    assert Path(directory, "out.txt").read_text() == "7"
    assert Path(directory, "stdout").read_text() == "hi\n1\n"
    # Idempotent: a second start finds the lock and only drops its upload.
    out = launch(app, directory, job, int(time.time()) + 600)
    assert staging.marker(out, staging.STATE_MARKER) == ["already-started"]
    assert not (app / "in.0000").exists()
    packed = sh(staging.pack_script(directory, "o.tgz", 1 << 30, 1 << 20), app)
    digest, size = staging.marker(packed, staging.ARCHIVE_MARKER)
    assert int(size) == (app / "o.tgz").stat().st_size
    home = tmp / "home" / RUN
    home.mkdir(parents=True)
    staging.write_receipt(str(home), {"state": "mine"})
    staging.extract(app / "o.tgz", str(home), 1 << 20)
    assert (home / "out.txt").read_text() == "7"
    assert staging.read_receipt(str(home)) == {"state": "mine"}


def test_guard_blocks_before_anything_is_unpacked(box):
    tmp, app, directory = box
    visible = tmp / "mdata"
    visible.mkdir()
    out = launch(app, directory, spec(["true"]), int(time.time()) + 600, [str(visible)])
    assert staging.marker(out, staging.STATE_MARKER) == ["guard"]
    assert not Path(directory).exists()
    assert staging.marker(sh(staging.probe_script(RUN), app), staging.STATE_MARKER) == [
        "guard"
    ]


def test_allocation_script_exit_code(box):
    _, app, directory = box
    units = [
        {"id": "a", "command": {"kind": "argv", "argv": ["true"]}},
        {"id": "b", "command": {"kind": "argv", "argv": ["false"]}},
    ]
    launch(
        app,
        directory,
        spec(units=units),
        int(time.time()) + 600,
        script="echo alloc\nexit 3\n",
    )
    assert wait(app) == ["exit", "3"]
    assert Path(directory, "stdout").read_text() == "alloc\n"


def test_deadline_stops_the_command_as_a_timeout(box):
    _, app, directory = box
    launch(app, directory, spec(["sleep", "30"]), int(time.time()) + 2)
    assert wait(app) == ["exit", "124", "timeout"]


def test_split_archive_pieces(box):
    tmp, app, directory = box
    Path(directory).mkdir(parents=True)
    Path(directory, "blob").write_bytes(os.urandom(5000))
    packed = sh(staging.pack_script(directory, "o.tgz", 1000, 1000), app)
    _, size = staging.marker(packed, staging.ARCHIVE_MARKER)
    pieces = sorted(app.glob("o.tgz.part*"))
    assert len(pieces) == -(-int(size) // 1000) and not (app / "o.tgz").exists()


def _tar(tmp: Path, *members) -> Path:
    path = tmp / "a.tgz"
    with tarfile.open(path, "w:gz") as tar:
        for name, kind, data, link in members:
            info = tarfile.TarInfo(name)
            info.type = kind
            info.linkname = link
            info.size = len(data) if kind == tarfile.REGTYPE else 0
            tar.addfile(info, io.BytesIO(data) if kind == tarfile.REGTYPE else None)
    return path


def test_links_inside_the_archive_become_copies(tmp_path):
    archive = _tar(
        tmp_path,
        ("./data/a.txt", tarfile.REGTYPE, b"A", ""),
        ("./ln", tarfile.SYMTYPE, b"", "data/a.txt"),
        ("./hard", tarfile.LNKTYPE, b"", "./data/a.txt"),
        (f"./{staging.RECEIPT}", tarfile.REGTYPE, b'{"forged": true}', ""),
    )
    target = tmp_path / "jobs" / RUN
    target.mkdir(parents=True)
    staging.extract(archive, str(target), 100)
    assert (target / "ln").read_text() == "A" and not (target / "ln").is_symlink()
    assert (target / "hard").read_text() == "A"
    assert not (target / staging.RECEIPT).exists()  # never taken from a job


@pytest.mark.parametrize(
    "member",
    [
        ("./ln", tarfile.SYMTYPE, b"", "missing"),
        ("./dup", tarfile.REGTYPE, b"x" * 200, ""),
    ],
)
def test_extract_refusals_leave_the_directory_unchanged(tmp_path, member):
    archive = _tar(tmp_path, ("./ok", tarfile.REGTYPE, b"o", ""), member)
    target = tmp_path / "jobs" / RUN
    target.mkdir(parents=True)
    with pytest.raises(UnsafeArchive):
        staging.extract(archive, str(target), 100)
    assert list(target.iterdir()) == []
    assert [p.name for p in target.parent.iterdir()] == [RUN]  # no scratch left
