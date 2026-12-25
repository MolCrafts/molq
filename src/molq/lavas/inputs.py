"""Input packs: how declared inputs reach a sandbox that mounts no shared storage.

An input directory is cut into many small packs instead of one archive. Each
pack is a gzip tar of neighbouring files, named by the identity of its members
(path, size, mode, mtime, ctime, inode), and is kept in a cache on the serve
host. So a changed file rebuilds one pack, an unchanged input is never read
again, and an interrupted transfer continues with the pieces that are missing.

Cuts depend on the member paths, not on positions: adding a file changes the
pack it falls into and leaves the others as they are.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import posixpath
import stat
import tarfile
import time
import uuid
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PIECE = ".molq-pack-"
# A pack ends after a path whose hash hits one in PACK_FILES, or at PACK_BYTES.
PACK_FILES = 256
PACK_BYTES = 32 * 1024**2
_FORMAT = "molq-pack-1"
_GZIP_LEVEL = 1  # an internal network is faster than a better compression
_SCANNERS = 16
_KEEP_SECONDS = 3600


class InputChanged(Exception):
    """An input kept changing while it was packed; the next query tries again."""


@dataclass(frozen=True)
class Member:
    """One file, link or directory: where it is, its name in the pack, its identity."""

    path: str
    name: str
    identity: tuple[int, ...]

    @property
    def size(self) -> int:
        return self.identity[1] if stat.S_ISREG(self.identity[0]) else 0


@dataclass(frozen=True)
class Pack:
    """Members unpacked together below ``root`` in the sandbox."""

    root: str
    members: tuple[Member, ...]

    @property
    def key(self) -> str:
        rows = [[m.path, m.name, *m.identity] for m in self.members]
        text = json.dumps([_FORMAT, _GZIP_LEVEL, rows])
        return hashlib.sha256(text.encode()).hexdigest()[:40]


@dataclass(frozen=True)
class Layer:
    """One mount: its packs in any order, then its directories (modes, times)."""

    packs: tuple[Pack, ...]
    directories: Pack | None

    def all(self) -> Iterator[Pack]:
        yield from self.packs
        if self.directories:
            yield self.directories


def _member(path: str, name: str) -> Member:
    s = os.lstat(path)
    size = 0 if stat.S_ISDIR(s.st_mode) else s.st_size
    identity = (s.st_mode, size, s.st_mtime_ns, s.st_ctime_ns, s.st_ino, s.st_dev)
    return Member(path, name, identity)


def _listing(folder: tuple[str, str]) -> list[Member]:
    path, name = folder
    with os.scandir(path) as entries:
        return [_member(e.path, posixpath.join(name, e.name)) for e in entries]


def scan(source: str) -> list[Member]:
    """Everything below the directory ``source``; links are never followed."""
    found = [_member(source, ".")]
    level = [(source, "")]
    with ThreadPoolExecutor(_SCANNERS) as pool:
        while level:
            members = [m for batch in pool.map(_listing, level) for m in batch]
            found += [m for m in members if not stat.S_ISSOCK(m.identity[0])]
            level = [(m.path, m.name) for m in members if stat.S_ISDIR(m.identity[0])]
    return found


def cut(root: str, members: Iterable[Member]) -> tuple[Pack, ...]:
    """Group members into packs whose borders follow the paths."""
    packs: list[Pack] = []
    group: list[Member] = []
    size = 0
    for member in sorted(members, key=lambda m: m.name):
        group.append(member)
        size += member.size
        mark = hashlib.sha256(member.name.encode("utf-8", "surrogateescape")).digest()
        if size >= PACK_BYTES or int.from_bytes(mark[:4], "big") % PACK_FILES == 0:
            packs.append(Pack(root, tuple(group)))
            group, size = [], 0
    if group:
        packs.append(Pack(root, tuple(group)))
    return tuple(packs)


def plan(mounts: Iterable[dict[str, Any]]) -> list[Layer]:
    """The layers of a job's mounts, in the order they are declared."""
    layers = []
    for mount in mounts:
        source, target = mount["source"].rstrip("/"), mount["target"].rstrip("/")
        if os.path.islink(source) or not os.path.isdir(source):
            root, name = posixpath.split(target)
            layers.append(Layer(cut(root, [_member(source, name)]), None))
            continue
        folders, files = [], []
        for member in scan(source):
            is_dir = stat.S_ISDIR(member.identity[0])
            (folders if is_dir else files).append(member)
        folders.sort(key=lambda m: m.name)
        layers.append(Layer(cut(target, files), Pack(target, tuple(folders))))
    return layers


class Store:
    """The pack cache of one serve host."""

    def __init__(self, folder: str, max_bytes: int) -> None:
        self.folder = Path(folder)
        self.max_bytes = max_bytes

    def ensure(self, pack: Pack) -> tuple[Path, int]:
        """The cached archive of ``pack`` and its size, built when missing.

        A member that changed since the scan is taken as it is now, so the
        archive always matches the identity it is cached under.
        """
        for _ in range(5):
            path = self.folder / f"{pack.key}.tgz"
            try:
                os.utime(path)  # last use, for trim
                return path, path.stat().st_size
            except FileNotFoundError:
                pass
            built = self._build(pack, path)
            if built is not None:
                return path, built
            pack = Pack(pack.root, tuple(_member(m.path, m.name) for m in pack.members))
        raise InputChanged(f"{pack.members[0].path} and its neighbours keep changing")

    def _build(self, pack: Pack, path: Path) -> int | None:
        self.folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        temp = path.with_name(f".{pack.key}.{uuid.uuid4().hex}.tmp")
        try:
            with (
                temp.open("wb") as raw,
                gzip.GzipFile("", "wb", _GZIP_LEVEL, raw, mtime=0) as packed,
                tarfile.open(fileobj=packed, mode="w") as tar,
            ):
                for member in pack.members:
                    self._add(tar, member)
            if any(_member(m.path, m.name) != m for m in pack.members):
                return None
            size = temp.stat().st_size
            temp.replace(path)
            return size
        except (tarfile.TarError, OSError):
            if all(_member(m.path, m.name) == m for m in pack.members):
                raise
            return None  # a file shrank while it was read
        finally:
            temp.unlink(missing_ok=True)

    @staticmethod
    def _add(tar: tarfile.TarFile, member: Member) -> None:
        info = tar.gettarinfo(member.path, arcname=member.name)
        info.uid = info.gid = 0
        info.uname = info.gname = "root"
        if info.isreg():
            with open(member.path, "rb") as handle:
                tar.addfile(info, handle)
        else:
            tar.addfile(info)

    def trim(self) -> None:
        """Drop the longest unused packs above ``max_bytes``, never recent ones."""
        found = []
        for path in self.folder.glob("*.tgz"):
            try:
                info = path.stat()
            except FileNotFoundError:
                continue
            found.append((info.st_mtime, info.st_size, path))
        total = sum(size for _, size, _ in found)
        for used, size, path in sorted(found, key=lambda row: row[0]):
            if total <= self.max_bytes or time.time() - used < _KEEP_SECONDS:
                return
            path.unlink(missing_ok=True)
            total -= size


def pieces(pack: Pack, path: Path, size: int, chunk: int) -> list[tuple[str, int, int]]:
    """Upload pieces of an archive: ``(name in the sandbox, offset, length)``.

    The name carries the root, because a piece is removed once it is unpacked
    and two mounts may hold the same pack.
    """
    root = hashlib.sha256(pack.root.encode()).hexdigest()[:8]
    return [
        (
            f"{PIECE}{root}.{path.stem}.{offset // chunk:04d}",
            offset,
            min(chunk, size - offset),
        )
        for offset in range(0, size, chunk)
    ]
