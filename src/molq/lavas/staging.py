"""What runs inside a sandbox, and how files move in and out of it.

A sandbox mounts no shared storage. Inputs arrive as packs (``molq.lavas.inputs``), the run directory
in a small bundle, and results travel back as one tar of the run directory,
checked member by member before anything lands on the host (willmat
``collect_submission`` + ``extract_submission``).

Inside the sandbox the run directory keeps its host path, so absolute paths in the job
stay valid. Control files live in ``/var/tmp/molq-lavas/<run_id>``: creating
that directory is the start lock; the detached ``prepare.sh`` puts the inputs
in place and becomes ``run.sh``, which writes ``exit_code`` when the command
ends; ``guard_failed`` records shared storage that was visible when the job
was about to start.
"""

from __future__ import annotations

import io
import json
import os
import posixpath
import shlex
import shutil
import tarfile
import uuid
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from molq.lavas.inputs import PIECE

CONTROL_ROOT = "/var/tmp/molq-lavas"
RECEIPT = ".molq-lavas.json"
# The job description submit leaves for the start step.
SUBMISSION = ".molq-lavas-submit.json"
PRIVATE = frozenset({RECEIPT, SUBMISSION})
STATE_MARKER = "molq-state"
ARCHIVE_MARKER = "molq-archive"
PIECE_MARKER = "molq-piece"


class UnsafeArchive(Exception):
    """The staged-out archive breaks a rule; nothing of it is kept."""


def control_dir(run_id: str) -> str:
    """The sandbox-side control directory of one run."""
    return f"{CONTROL_ROOT}/{run_id}"


def _env_lines(env: dict[str, str]) -> list[str]:
    return [f"export {name}={shlex.quote(value)}" for name, value in env.items()]


def runner(
    spec: dict[str, Any],
    directory: str,
    deadline: int,
    env: dict[str, str],
) -> str:
    """The detached runner script: run the job, then record its exit code.

    ``deadline`` (epoch seconds) is when the command is stopped so results can
    still be staged out before the sandbox expires. Exit 124 at or after the
    deadline is recorded as a timeout.
    """
    execution = spec["execution"]
    container = execution.get("container") or {}
    ctl = shlex.quote(control_dir(directory.rstrip("/").rsplit("/", 1)[-1]))
    workdir = container.get("workdir") or directory
    units = execution["units"]
    unit = units[0]
    direct = (
        len(units) == 1
        and unit["command"]["kind"] == "argv"
        and not any(unit.get(k) for k in ("env", "cwd", "launch", "stdout", "stderr"))
        and not execution.get("env")
        and not execution.get("cwd")
    )
    command = (
        shlex.join(unit["command"]["argv"]) if direct else f"bash {ctl}/allocation.sh"
    )
    out = shlex.quote(directory + "/stdout")
    err = shlex.quote(directory + "/stderr")
    record = (
        f'echo "$rc" > {ctl}/exit_code.tmp && mv -f {ctl}/exit_code.tmp {ctl}/exit_code'
    )
    return "\n".join(
        [
            "#!/bin/bash",
            f"echo $$ > {ctl}/pid",
            "umask 022",
            *_env_lines(env),
            f"cd -- {shlex.quote(workdir)} || {{ rc=126; {record}; exit 0; }}",
            f"budget=$(( {deadline} - $(date +%s) ))",
            f'if [ "$budget" -le 0 ]; then : > {ctl}/timed_out; rc=124; {record}; exit 0; fi',
            f'timeout -k 30 "$budget" {command} >>{out} 2>>{err} </dev/null',
            "rc=$?",
            f'if [ "$rc" -eq 124 ] && [ "$(date +%s)" -ge {deadline} ]; then : > {ctl}/timed_out; fi',
            record,
            "",
        ]
    )


def prepare_script(run_id: str, steps: list[str]) -> str:
    """The detached script that runs ``steps``, then becomes the runner.

    A step calls ``fail`` when an input cannot be put in place; the job then
    does not start.
    """
    ctl = shlex.quote(control_dir(run_id))
    return "\n".join(
        [
            "#!/bin/bash",
            f"echo $$ > {ctl}/pid",
            "set -o pipefail",
            f'fail() {{ echo "$1" > {ctl}/stage_failed; exit 0; }}',
            *steps,
            f"exec bash {ctl}/run.sh",
            "",
        ]
    )


def unpack_script(run_id: str, layers: Iterable[list[tuple[str, list[str]]]]) -> str:
    """Unpack the uploaded pieces of each input layer.

    A layer is a list of ``(root, piece names)``; its last entry holds the
    directories and is unpacked after the rest, which run eight at a time.
    """
    ctl = shlex.quote(control_dir(run_id))
    steps = [
        'cd "${AGENT_SANDBOX_WORKDIR:-/app}" || fail workdir',
        'unpack() { root=$1; shift; mkdir -p "$root" && cat -- "$@" | '
        'tar -xz --no-same-owner -C "$root" -f - && rm -f -- "$@" || '
        f": > {ctl}/unpack_failed; }}",
        f'settle() {{ wait; [ ! -e {ctl}/unpack_failed ] || fail "unpacking an input"; }}',
    ]
    for layer in layers:
        for index, (root, names) in enumerate(layer, 1):
            line = "unpack " + shlex.join([root, *names])
            if index == len(layer):
                steps += ["settle", line, "settle"]
            else:
                steps.append(line + " &")
                if index % 8 == 0:
                    steps.append("settle")
    return prepare_script(run_id, steps)


def pieces_script() -> str:
    """List the uploaded pieces: ``molq-piece <size> <name>`` lines."""
    return "\n".join(
        [
            'cd "${AGENT_SANDBOX_WORKDIR:-/app}" || exit 3',
            f"stat -c '{PIECE_MARKER} %s %n' {PIECE}* 2>/dev/null",
            f"echo {STATE_MARKER} listed",
        ]
    )


def uploaded(output: str) -> dict[str, int]:
    """Piece name -> size, from the output of :func:`pieces_script`."""
    found = {}
    for line in output.splitlines():
        words = line.split()
        if len(words) == 3 and words[0] == PIECE_MARKER and words[1].isdigit():
            found[words[2]] = int(words[1])
    return found


def bundle(directory: str, files: dict[str, str]) -> bytes:
    """The start tarball, with members named relative to ``/``.

    It holds ``files`` (sandbox path -> text, for the control directory) and
    the host run directory (minus the plugin's own files). Symbolic links are stored as links, never followed.
    """
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:

        def skip(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
            info.uid = info.gid = 0
            info.uname = info.gname = "root"
            folder, name = posixpath.split(info.name)
            if name in PRIVATE and folder == directory.lstrip("/"):
                return None
            return info

        if os.path.isdir(directory):
            tar.add(directory, arcname=directory.lstrip("/"), filter=skip)
        else:
            entry = tarfile.TarInfo(directory.lstrip("/"))
            entry.type = tarfile.DIRTYPE
            entry.mode = 0o755
            tar.addfile(entry)
        for path, text in files.items():
            data = text.encode()
            entry = tarfile.TarInfo(path.lstrip("/"))
            entry.size = len(data)
            entry.mode = 0o755
            tar.addfile(entry, io.BytesIO(data))
    return buffer.getvalue()


def isolation_guard(roots: Iterable[str]) -> str:
    """Name the first shared root that is visible (willmat's ``test ! -e``)."""
    checks = " ".join(shlex.quote(root) for root in roots)
    return (
        f'for p in {checks}; do if [ -e "$p" ] || [ -L "$p" ]; then '
        'echo "host shared storage is visible in the sandbox: $p"; break; fi; done'
    )


def start_script(run_id: str, parts: list[str], guard: str) -> str:
    """Take the start lock, run the guard, unpack the bundle, detach the job.

    Idempotent: a second call finds the lock and only removes its own upload.
    ``guard`` prints a reason when the sandbox's storage is not what the job
    requires; it runs before anything is unpacked, and the job never starts.
    """
    ctl = shlex.quote(control_dir(run_id))
    uploads = " ".join('"$wd"/' + shlex.quote(p) for p in parts)
    return "\n".join(
        [
            'wd="${AGENT_SANDBOX_WORKDIR:-/app}"',
            f"drop() {{ rm -f -- {uploads}; }}",
            f"mkdir -p {CONTROL_ROOT} || {{ drop; echo {STATE_MARKER} control-failed; exit 0; }}",
            f"if ! mkdir {ctl} 2>/dev/null; then drop; echo {STATE_MARKER} already-started; exit 0; fi",
            f"date +%s > {ctl}/started",
            f"reason=$({guard}\n)",
            f'if [ -n "$reason" ]; then echo "$reason" > {ctl}/guard_failed; drop; '
            f"echo {STATE_MARKER} guard; exit 0; fi",
            f"if ! {{ cat {uploads} > {ctl}/bundle.tgz && tar -xzf {ctl}/bundle.tgz -C / "
            "--no-same-owner; }; then",
            f"  echo stage-in > {ctl}/stage_failed; drop; echo {STATE_MARKER} stage-in-failed; exit 0",
            "fi",
            f"rm -f {ctl}/bundle.tgz; drop",
            "if command -v setsid >/dev/null 2>&1; then detach=setsid; else detach=; fi",
            f"date +%s > {ctl}/launched",
            f"{{ nohup $detach bash {ctl}/prepare.sh >/dev/null 2>&1 </dev/null & }}",
            f"echo {STATE_MARKER} started",
        ]
    )


def probe_script(run_id: str) -> str:
    """Print ``molq-state <new|running|guard|stage-in-failed|exit N [timeout]|lost>``."""
    ctl = shlex.quote(control_dir(run_id))
    failed = (
        f"if [ -f {ctl}/stage_failed ]; then "
        f'echo "{STATE_MARKER} stage-in-failed $(cat {ctl}/stage_failed)"; exit 0; fi'
    )
    done = (
        f"if [ -f {ctl}/exit_code ]; then t=; [ -f {ctl}/timed_out ] && t=timeout; "
        f'echo "{STATE_MARKER} exit $(cat {ctl}/exit_code) $t"; exit 0; fi'
    )
    return "\n".join(
        [
            f"if [ ! -d {ctl} ]; then echo {STATE_MARKER} new; exit 0; fi",
            f'if [ -f {ctl}/guard_failed ]; then echo "{STATE_MARKER} guard '
            f'$(head -n 1 {ctl}/guard_failed)"; exit 0; fi',
            failed,
            done,
            f'if [ -f {ctl}/pid ] && kill -0 "$(cat {ctl}/pid)" 2>/dev/null; then '
            f"echo {STATE_MARKER} running; exit 0; fi",
            failed,
            done,
            # Unpacking, or the runner has not written its PID yet.
            f"if [ ! -f {ctl}/launched ]; then echo {STATE_MARKER} running; exit 0; fi",
            f"if [ ! -f {ctl}/pid ] && [ $(( $(date +%s) - $(cat {ctl}/launched) )) -lt 120 ]; "
            f"then echo {STATE_MARKER} running; exit 0; fi",
            f"echo {STATE_MARKER} lost",
        ]
    )


def pack_script(directory: str, name: str, split_above: int, chunk: int) -> str:
    """Tar the run directory into the runtime workdir; split large archives.

    Prints ``molq-archive <sha256> <size>``; above ``split_above`` bytes the
    archive is replaced by ``<name>.partNNNNNN`` pieces of ``chunk`` bytes.
    """
    target = '"$wd"/' + shlex.quote(name)
    return "\n".join(
        [
            'wd="${AGENT_SANDBOX_WORKDIR:-/app}"',
            f"tar -czf {target} -C {shlex.quote(directory)} . || exit 3",
            f"sum=$(sha256sum {target} | cut -d' ' -f1) && size=$(stat -c %s {target}) || exit 4",
            f'if [ "$size" -gt {split_above} ]; then split -b {chunk} -d -a 6 {target} '
            f"{target}.part && rm -f {target} || exit 5; fi",
            f'echo "{ARCHIVE_MARKER} $sum $size"',
        ]
    )


def remove_script(names: list[str]) -> str:
    """Remove staged files from the runtime workdir."""
    files = " ".join('"$wd"/' + shlex.quote(n) for n in names)
    return f'wd="${{AGENT_SANDBOX_WORKDIR:-/app}}"; rm -f -- {files}'


def marker(output: str, name: str) -> list[str] | None:
    """The words after ``name`` on the first output line that starts with it."""
    for line in output.splitlines():
        words = line.split()
        if words and words[0] == name:
            return words[1:]
    return None


def extract(archive: Path, directory: str, max_bytes: int) -> int:
    """Validate and unpack a staged-out run directory into ``directory``.

    Every member must be a regular file or directory with a relative path that
    stays inside the archive; devices, FIFOs and links pointing outside are
    refused. A link to a regular file in the same archive is materialized as
    a copy (never as a host link). The total size is bounded by ``max_bytes``.
    The archive is unpacked into a fresh sibling directory first; only a fully
    valid archive replaces entries of ``directory``. The plugin's own files
    (receipt, submission) are never taken from the archive.

    Returns:
        The number of bytes unpacked.

    Raises:
        UnsafeArchive: The archive breaks a rule; ``directory`` is unchanged.
    """
    target = Path(directory)
    scratch = target.parent / f".{target.name}.stage-{uuid.uuid4().hex}"
    scratch.mkdir()
    try:
        total = _unpack(archive, scratch, max_bytes)
        target.mkdir(parents=True, exist_ok=True)
        for entry in scratch.iterdir():
            dest = target / entry.name
            if dest.is_dir() and not dest.is_symlink():
                shutil.rmtree(dest)
            elif dest.exists() or dest.is_symlink():
                dest.unlink()
            os.replace(entry, dest)
        return total
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def _unpack(archive: Path, scratch: Path, max_bytes: int) -> int:
    total = 0
    seen: set[str] = set()
    files: set[str] = set()
    links: dict[str, str] = {}
    try:
        with tarfile.open(archive, mode="r|gz") as tar:
            for item in tar:
                name = posixpath.normpath(item.name)
                if name == ".":
                    if not item.isdir():
                        raise UnsafeArchive("archive root is not a directory")
                    continue
                if name.startswith("./"):
                    name = name[2:]
                parts = name.split("/")
                if item.name.startswith("/") or ".." in parts or not name:
                    raise UnsafeArchive(f"invalid archive path {item.name!r}")
                if name in seen:
                    raise UnsafeArchive(f"duplicate archive member {name!r}")
                seen.add(name)
                if name in PRIVATE:
                    continue
                if item.issym() or item.islnk():
                    link = item.linkname
                    if link.startswith("/"):
                        raise UnsafeArchive(
                            f"link {name!r} points outside the run directory"
                        )
                    if item.issym():
                        link = posixpath.join(posixpath.dirname(name), link)
                    link = posixpath.normpath(link.removeprefix("./"))
                    if link.startswith("../") or link in ("..", "."):
                        raise UnsafeArchive(
                            f"link {name!r} points outside the run directory"
                        )
                    links[name] = link
                    continue
                if not (item.isfile() or item.isdir()):
                    raise UnsafeArchive(f"special archive member {name!r} refused")
                total += item.size
                if total > max_bytes:
                    raise UnsafeArchive("run directory exceeds max_output_bytes")
                item.name = name
                tar.extract(item, scratch, filter="data")
                if item.isfile():
                    files.add(name)
    except (tarfile.TarError, EOFError, OSError, ValueError) as error:
        if isinstance(error, UnsafeArchive):
            raise
        raise UnsafeArchive(f"unreadable archive: {error}") from None
    while links:
        ready = [name for name, link in links.items() if link in files]
        if not ready:
            raise UnsafeArchive("archive link target missing, cyclic, or not a file")
        for name in ready:
            source = scratch / links.pop(name)
            total += source.stat().st_size
            if total > max_bytes:
                raise UnsafeArchive("run directory exceeds max_output_bytes")
            (scratch / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, scratch / name)
            files.add(name)
    return total


def now() -> str:
    """UTC timestamp for receipts."""
    return datetime.now(UTC).isoformat(timespec="seconds")


def write_submission(
    directory: str,
    spec: dict[str, Any],
    script: str,
    image: dict[str, Any] | None = None,
) -> None:
    """Keep the job description where the stateless start step finds it.

    ``image`` records how the pulled tag was chosen and checked.
    """
    path = Path(directory) / SUBMISSION
    temp = path.with_name(f"{SUBMISSION}.{uuid.uuid4().hex}.tmp")
    record: dict[str, Any] = {"spec": spec, "allocation_script": script}
    if image is not None:
        record["image"] = image
    temp.write_text(json.dumps(record))
    temp.replace(path)


def read_json(path: str) -> dict[str, Any] | None:
    """A JSON object file, or ``None`` when absent or unreadable."""
    if not path:
        return None
    try:
        value = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def read_receipt(directory: str) -> dict[str, Any] | None:
    """The plugin's receipt in a host run directory, if present and readable."""
    try:
        value = json.loads((Path(directory) / RECEIPT).read_text())
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def write_receipt(directory: str, receipt: dict[str, Any]) -> None:
    """Atomically replace the receipt in a host run directory."""
    path = Path(directory) / RECEIPT
    temp = path.with_name(f"{RECEIPT}.{uuid.uuid4().hex}.tmp")
    temp.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    temp.replace(path)
