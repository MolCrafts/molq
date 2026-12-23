"""Host-wide CPU reservations shared with willmat-pipeline.

willmat (``scheduler/service/cpu_budget.py``) keeps one SQLite ledger per host:
a settings file ``{"enabled", "max_cpu", "state"}`` names the database, whose
``reservations`` table holds one row per remote allocation. A row counts
against ``max_cpu`` until it is released, and only confirmed remote cleanup
releases it. This module writes rows in that schema, so molq sandboxes and
willmat sandboxes draw on one cap, without importing willmat.

Sandbox rows use ``kind='sandbox'`` and ``owner='molq:<run_id>'``; willmat's
reaper only touches ``kind='image'`` or ``owner='imported'`` rows, so it never
releases them. Image builds use ``kind='image'`` and
``owner='molq:image:<build key>'`` with the ImageBuild ID as ``remote_id``,
exactly like willmat's own build rows: its reaper may release them once Lavas
reports the build terminal, which is also when molq releases them. The plugin
keeps no state: rows are found again by owner.
"""

from __future__ import annotations

import fcntl
import json
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from molq.errors import MolqError

KIND = "sandbox"
IMAGE = "image"


def owner(run_id: str) -> str:
    """Ledger owner of one molq run."""
    return "molq:" + run_id


def settings(path: str) -> dict[str, Any] | None:
    """Read a willmat cpu-budget settings file; ``None`` when it is disabled."""
    try:
        config = json.loads(Path(path).read_text())
    except (OSError, ValueError) as error:
        raise MolqError(
            "SCHEDULER_UNAVAILABLE",
            "CPU budget settings are unreadable",
            path=path,
            detail=str(error),
        ) from None
    if (
        not isinstance(config, dict)
        or type(config.get("max_cpu")) is not int
        or config["max_cpu"] < 1
        or not isinstance(config.get("enabled"), bool)
        or not str(config.get("state", "")).startswith("/")
    ):
        raise MolqError(
            "SCHEDULER_UNAVAILABLE", "CPU budget settings are invalid", path=path
        )
    return config if config["enabled"] else None


@contextmanager
def database(config: dict[str, Any]) -> Iterator[sqlite3.Connection]:
    """Open the ledger exactly as willmat does (WAL, serialized creation)."""
    path = Path(config["state"])
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=60, isolation_level=None)
    db.row_factory = sqlite3.Row
    try:
        with path.with_suffix(path.suffix + ".init.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if db.execute("PRAGMA journal_mode").fetchone()[0].lower() != "wal":
                db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                """CREATE TABLE IF NOT EXISTS reservations (
                id TEXT PRIMARY KEY, cpu INTEGER NOT NULL, kind TEXT NOT NULL,
                owner TEXT NOT NULL, remote_id TEXT, created REAL NOT NULL,
                released REAL, release_reason TEXT)"""
            )
        yield db
    finally:
        db.close()


def acquire(path: str, cpu: int, run_id: str, kind: str = KIND) -> str | None:
    """Reserve ``cpu`` for a run without waiting; reuse its open reservation.

    Returns the reservation ID, or ``None`` when the budget is disabled.

    Raises:
        MolqError: ``SUBMISSION_REJECTED`` when the cap has no room now.
    """
    config = settings(path)
    if config is None:
        return None
    with database(config) as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT id FROM reservations WHERE owner=? AND kind=? AND released IS NULL",
            (owner(run_id), kind),
        ).fetchone()
        if row is not None:
            db.execute("COMMIT")
            return str(row["id"])
        used = db.execute(
            "SELECT COALESCE(sum(cpu),0) FROM reservations WHERE released IS NULL"
        ).fetchone()[0]
        if used + cpu > config["max_cpu"]:
            db.execute("ROLLBACK")
            raise MolqError(
                "SUBMISSION_REJECTED",
                f"Host CPU budget has no room for this {kind} now",
                cpu=cpu,
                used_cpu=used,
                max_cpu=config["max_cpu"],
            )
        token = uuid.uuid4().hex
        db.execute(
            "INSERT INTO reservations(id,cpu,kind,owner,created) VALUES(?,?,?,?,?)",
            (token, cpu, kind, owner(run_id), time.time()),
        )
        db.execute("COMMIT")
    return token


def bind(path: str, run_id: str, remote_id: str, kind: str = KIND) -> None:
    """Record the sandbox (or build) ID on the run's open reservation."""
    config = settings(path)
    if config is None:
        return
    with database(config) as db:
        db.execute(
            "UPDATE reservations SET remote_id=? WHERE owner=? AND kind=? "
            "AND released IS NULL AND (remote_id IS NULL OR remote_id=?)",
            (remote_id, owner(run_id), kind, remote_id),
        )


def release(path: str, run_id: str, reason: str, kind: str = KIND) -> None:
    """Release the run's open reservation (after confirmed cleanup only)."""
    config = settings(path)
    if config is None:
        return
    with database(config) as db:
        db.execute(
            "UPDATE reservations SET released=?,release_reason=? "
            "WHERE owner=? AND kind=? AND released IS NULL",
            (time.time(), reason, owner(run_id), kind),
        )
