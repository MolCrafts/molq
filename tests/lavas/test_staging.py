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

from molq.lavas import inputs, staging
from molq.lavas.staging import UnsafeArchive

RUN = "0123456789abcdef0123456789abcdef"


@pytest.fixture
def box(tmp_path, monkeypatch):
    if sys.platform != "linux":
        pytest.skip(
            "a sandbox is Linux: its scripts use GNU timeout, stat and sha256sum"
        )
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


def launch(
    app: Path,
    directory: str,
    job: dict,
    deadline: int,
    guards=(),
    script="",
    prepare=None,
):
    ctl = staging.control_dir(RUN)
    files = {
        f"{ctl}/run.sh": staging.runner(
            job, directory, deadline, {"OMP_NUM_THREADS": "1"}
        ),
        f"{ctl}/allocation.sh": script,
        f"{ctl}/prepare.sh": prepare or staging.prepare_script(RUN, []),
    }
    (app / "in.0000").write_bytes(staging.bundle(directory, files))
    guard = staging.isolation_guard(list(guards) or ["/nonexistent"])
    return sh(staging.start_script(RUN, ["in.0000"], guard), app)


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
    words = staging.marker(sh(staging.probe_script(RUN), app), staging.STATE_MARKER)
    assert words and words[0] == "guard" and words[-1] == str(visible)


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


def tree(root: Path) -> dict[str, tuple]:
    """Name -> (mode, content or link target) of everything below ``root``."""
    found = {}
    for path in sorted(root.rglob("*")):
        body = os.readlink(path) if path.is_symlink() else None
        if body is None and path.is_file():
            body = path.read_bytes()
        found[str(path.relative_to(root))] = (path.lstat().st_mode, body)
    return found


def make_input(root: Path) -> Path:
    source = root / "src tree"
    for index in range(600):
        path = source / f"d{index % 20}" / f"f {index}.txt"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"content {index}")
    (source / "d0" / "f 0.txt").chmod(0o755)
    (source / "empty").mkdir(mode=0o750)
    (source / "big").write_bytes(os.urandom(300_000))
    (source / "link").symlink_to("d1")
    (source / "dangling").symlink_to("/nowhere")
    os.link(source / "big", source / "big hardlink")
    return source


def send(store, layers, app: Path, chunk: int) -> list:
    """Upload every piece as the plugin does; return what is to be unpacked."""
    result = []
    for layer in layers:
        entries = []
        for pack in layer.all():
            path, size = store.ensure(pack)
            data, names = path.read_bytes(), []
            for name, offset, length in inputs.pieces(pack, path, size, chunk):
                (app / name).write_bytes(data[offset : offset + length])
                names.append(name)
            entries.append((pack.root, names))
        result.append(entries)
    return result


def test_packs_reproduce_the_inputs_and_only_changes_are_packed_again(box):
    tmp, app, directory = box
    source = make_input(tmp)
    single = tmp / "one.dat"
    single.write_text("one")
    mounts = [
        {"source": str(source), "target": str(tmp / "in" / "a")},
        {"source": str(source), "target": str(tmp / "in" / "b")},
        {"source": str(single), "target": str(tmp / "in" / "renamed.dat")},
    ]
    store = inputs.Store(str(tmp / "cache"), 1 << 30)
    entries = send(store, inputs.plan(mounts), app, 50_000)
    assert max(len(names) for layer in entries for _, names in layer) > 1
    listed = staging.uploaded(sh(staging.pieces_script(), app))
    assert set(listed) == {p.name for p in app.iterdir()}
    code = f"import os; print(len(os.listdir({str(tmp / 'in' / 'a')!r})))"
    launch(
        app,
        directory,
        spec([sys.executable, "-c", code]),
        int(time.time()) + 600,
        prepare=staging.unpack_script(RUN, entries),
    )
    assert wait(app) == ["exit", "0"]
    for name in "ab":
        assert tree(tmp / "in" / name) == tree(source)
    assert (tmp / "in" / "renamed.dat").read_text() == "one"
    assert list(app.iterdir()) == []  # every piece is consumed
    assert Path(directory, "stdout").read_text() == "25\n"

    before = {p.name: p.stat().st_ino for p in (tmp / "cache").iterdir()}
    for layer in inputs.plan(mounts):
        for pack in layer.all():
            store.ensure(pack)
    assert {p.name: p.stat().st_ino for p in (tmp / "cache").iterdir()} == before
    (source / "d3" / "f 3.txt").write_text("changed")
    (packs,) = {
        sum(f"{pack.key}.tgz" not in before for pack in layer.packs)
        for layer in inputs.plan(mounts[:1])
    }
    assert packs == 1


def test_corrupt_input_stops_the_job(box):
    tmp, app, directory = box
    source = make_input(tmp)
    store = inputs.Store(str(tmp / "cache"), 1 << 30)
    mount = {"source": str(source), "target": str(tmp / "in")}
    entries = send(store, inputs.plan([mount]), app, 1 << 20)
    victim = app / entries[0][0][1][0]
    victim.write_bytes(victim.read_bytes()[:-20])
    prepare = staging.unpack_script(RUN, entries)
    launch(app, directory, spec(["true"]), int(time.time()) + 600, prepare=prepare)
    assert wait(app) == ["stage-in-failed", "unpacking", "an", "input"]
    assert not Path(directory, "stdout").exists()


def test_a_file_that_changes_while_packed_is_cached_as_it_is_now(tmp_path):
    source = tmp_path / "in"
    source.mkdir()
    (source / "log").write_text("old")
    (layer,) = inputs.plan([{"source": str(source), "target": "/in"}])
    (source / "log").write_text("newer")
    path, _ = inputs.Store(str(tmp_path / "cache"), 1 << 30).ensure(layer.packs[0])
    with tarfile.open(path) as tar:
        member = tar.extractfile("log")
        assert member is not None and member.read() == b"newer"
    assert path.stem != layer.packs[0].key


def test_trim_drops_only_old_packs(tmp_path):
    for index in range(4):
        path = tmp_path / f"{index}.tgz"
        path.write_bytes(b"x" * 100)
        if index < 3:
            os.utime(path, (index + 1, index + 1))
    inputs.Store(str(tmp_path), 250).trim()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["2.tgz", "3.tgz"]
    inputs.Store(str(tmp_path), 0).trim()
    assert [p.name for p in tmp_path.iterdir()] == ["3.tgz"]
