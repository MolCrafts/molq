"""Framework for external Scheduler processes.

The serve process starts one external Scheduler process per cluster and speaks
JSON-RPC 2.0 over its stdin/stdout (``scheduler.*`` methods in the contract's
``scheduler_plugin`` section). A plugin implements platform calls only; this
module owns the handshake, dispatch, frame bounds and error mapping. The serve
process validates every result against the contract. Plugins never keep their
own job state: the platform is the truth.

Example:
    >>> class MyPlugin(SchedulerPlugin):  # doctest: +SKIP
    ...     name = "my-platform"
    ...     ...
    >>> serve_stdio(MyPlugin)  # doctest: +SKIP
"""

from __future__ import annotations

import hashlib
import json
import sys
import threading
import traceback
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from importlib.resources import files
from typing import IO, Any, ClassVar, NoReturn

from molq.errors import MolqError
from molq.protocol.types import Connection as ConnectionWire
from molq.protocol.types import JobSpec as JobSpecWire
from molq.protocol.types import SchedulerJob as JobWire

__all__ = [
    "ConnectionWire",
    "JobSpecWire",
    "JobWire",
    "OutcomeUnknown",
    "SchedulerPlugin",
    "contract_sha256",
    "serve",
    "serve_stdio",
]

MAX_FRAME = 1048576
MUTATIONS = frozenset({"scheduler.submit", "scheduler.cancel", "scheduler.requeue"})


class OutcomeUnknown(MolqError):
    """A platform mutation may or may not have happened.

    Raise it when a submit or cancel request reached the platform but its result
    could not be confirmed. The serve process does not resend; it reconciles
    through ``recover_submission`` or a later query.
    """

    def __init__(self, message: str, **context: Any) -> None:
        super().__init__("OUTCOME_UNKNOWN", message, outcome="unknown", **context)


def unsupported(message: str) -> MolqError:
    """Build the standard error for a request the platform cannot represent."""
    return MolqError("SCHEDULER_UNSUPPORTED", message)


class SchedulerPlugin(ABC):
    """One platform's Scheduler, running as an external process.

    Args:
        config: The cluster's ``external.config`` object, passed verbatim by the
            serve process. The kernel does not interpret it.

    Subclasses set ``name`` to the cluster's ``external.name``.

    Errors: raise MolqError with a kind listed in the contract's
    ``scheduler_plugin.error_kinds`` (for example ``SUBMISSION_REJECTED`` or
    ``SCHEDULER_UNSUPPORTED``) and it reaches clients unchanged. The serve
    process turns any other kind into ``SCHEDULER_UNAVAILABLE``
    (``OUTCOME_UNKNOWN`` for submit, cancel and requeue) and keeps the original
    in ``context.plugin_kind``. Other exceptions are mapped the same way.
    """

    name: ClassVar[str]

    def __init__(self, config: Mapping[str, Any]) -> None:
        self.config = config

    @abstractmethod
    def validate(self, spec: JobSpecWire) -> None:
        """Raise MolqError if the platform cannot exactly represent the Job."""

    @abstractmethod
    def render(self, spec: JobSpecWire, directory: str, allocation_script: str) -> str:
        """Return the platform-native request that submit would send."""

    @abstractmethod
    def submit(
        self,
        spec: JobSpecWire,
        directory: str,
        allocation_script: str,
        request_key: str | None,
    ) -> JobWire:
        """Submit one allocation and return its first observation."""

    @abstractmethod
    def query_many(
        self, ids: list[str], project_root: str | None
    ) -> dict[str, JobWire]:
        """Return live observations keyed by native ID; omit absent jobs."""

    @abstractmethod
    def cancel(self, job: JobWire) -> dict[str, str]:
        """Request cancellation; return ``{"outcome": "accepted"|"already_terminal"}``."""

    def recover_submission(
        self,
        directory: str,
        since: datetime,
        native_id: str | None,
        name: str | None,
        indices: list[int] | None,
        request_key: str | None,
    ) -> JobWire:
        """Find a submission whose outcome was unknown, from platform evidence."""
        raise OutcomeUnknown("Platform submission evidence is unavailable")

    def list_jobs(self, project_root: str | None) -> list[JobWire]:
        """List active jobs visible to this account."""
        raise unsupported(f"{self.name} does not list jobs")

    def history(self, ids: list[str]) -> dict[str, JobWire]:
        """Return finished-job observations keyed by native ID."""
        return self.query_many(ids, None)

    def history_range(self, since: datetime, until: datetime) -> list[JobWire]:
        """Return jobs that ended in ``[since, until)``."""
        raise unsupported(f"{self.name} does not support historical range queries")

    def requeue(self, job: JobWire) -> None:
        """Requeue a job natively."""
        raise unsupported(f"{self.name} does not support native requeue")

    def connect(self, job: JobWire) -> ConnectionWire:
        """Return the SSH destination of an unfinished allocation.

        The client runs system ssh as ``ssh [-l user] [-p port] [-J proxy_jump]
        host``; keys and other options come from the user's ``~/.ssh/config``.
        Raise MolqError when the allocation is not reachable yet, for example
        while it is still queued.
        """
        raise unsupported(f"{self.name} does not provide an SSH destination")


def contract_sha256() -> str:
    """SHA-256 of the packaged contract document, compared at handshake."""
    raw = files("molq.protocol").joinpath("contract.json").read_bytes()
    return hashlib.sha256(raw).hexdigest()


def _time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _dispatch(plugin: SchedulerPlugin, method: str, params: dict[str, Any]) -> Any:
    if method == "scheduler.validate":
        plugin.validate(params["spec"])
        return {}
    if method == "scheduler.render":
        text = plugin.render(
            params["spec"], params["directory"], params["allocation_script"]
        )
        return {"text": text}
    if method == "scheduler.submit":
        job = plugin.submit(
            params["spec"],
            params["directory"],
            params["allocation_script"],
            params.get("request_key"),
        )
        return {"job": job}
    if method == "scheduler.recover_submission":
        job = plugin.recover_submission(
            params["directory"],
            _time(params["since"]),
            params.get("native_id"),
            params.get("name"),
            params.get("indices"),
            params.get("request_key"),
        )
        return {"job": job}
    if method in {"scheduler.query_many", "scheduler.history"}:
        if method == "scheduler.history":
            jobs = plugin.history(params["ids"])
        else:
            jobs = plugin.query_many(params["ids"], params.get("project_root"))
        return {"jobs": jobs}
    if method in {"scheduler.list", "scheduler.history_range"}:
        if method == "scheduler.list":
            items = plugin.list_jobs(params.get("project_root"))
        else:
            items = plugin.history_range(_time(params["since"]), _time(params["until"]))
        return {"jobs": items}
    if method == "scheduler.requeue":
        plugin.requeue(params["job"])
        return {}
    if method == "scheduler.connect":
        return {"connection": plugin.connect(params["job"])}
    if method == "scheduler.cancel":
        return {"result": plugin.cancel(params["job"])}
    raise MolqError(
        "SCHEDULER_UNSUPPORTED", "Unknown external Scheduler method", method=method
    )


def _error(method: str, error: BaseException) -> dict[str, Any]:
    if isinstance(error, MolqError):
        data = error.to_wire()
    elif method in MUTATIONS:
        data = OutcomeUnknown(
            "Plugin failed during a mutation",
            detail=f"{type(error).__name__}: {error}",
        ).to_wire()
    else:
        data = MolqError(
            "SCHEDULER_UNAVAILABLE",
            "External Scheduler failed",
            detail=f"{type(error).__name__}: {error}",
        ).to_wire()
    return {"code": -32000, "message": data["message"], "data": data}


class _Server:
    def __init__(
        self,
        factory: Callable[[Mapping[str, Any]], SchedulerPlugin],
        stdin: IO[bytes],
        stdout: IO[bytes],
        log: IO[str],
        workers: int,
    ) -> None:
        self.factory = factory
        self.stdin = stdin
        self.stdout = stdout
        self.log = log
        self.workers = workers
        self.lock = threading.Lock()
        self.plugin: SchedulerPlugin | None = None

    def send(self, message: dict[str, Any]) -> None:
        method = message.pop("_method", "")
        encoded = json.dumps({"jsonrpc": "2.0", **message}).encode()
        if len(encoded) > MAX_FRAME:
            failure: BaseException = MolqError(
                "SCHEDULER_UNAVAILABLE", "Plugin response exceeds the 1 MiB frame"
            )
            if method in MUTATIONS:
                failure = OutcomeUnknown("Plugin response exceeds the 1 MiB frame")
            message = {"id": message.get("id"), "error": _error(method, failure)}
            encoded = json.dumps({"jsonrpc": "2.0", **message}).encode()
        with self.lock:
            self.stdout.write(encoded + b"\n")
            self.stdout.flush()

    def handle(self, request: dict[str, Any]) -> None:
        method = request.get("method", "")
        ident = request.get("id")
        params = request.get("params") or {}
        try:
            result = _dispatch(self._plugin(), method, params)
        except Exception as error:
            if not isinstance(error, MolqError):
                traceback.print_exc(file=self.log)
            self.send({"id": ident, "error": _error(method, error)})
            return
        self.send({"id": ident, "result": result, "_method": method})

    def _plugin(self) -> SchedulerPlugin:
        if self.plugin is None:
            raise MolqError("INVALID_INPUT", "scheduler.hello must come first")
        return self.plugin

    def hello(self, request: dict[str, Any]) -> None:
        params = request.get("params") or {}
        try:
            self.plugin = self.factory(params.get("config") or {})
            result = {
                "name": self.plugin.name,
                "molq_version": _version(),
                "contract_sha256": contract_sha256(),
            }
        except Exception as error:
            self.send({"id": request.get("id"), "error": _error("", error)})
            return
        self.send({"id": request.get("id"), "result": result})

    def run(self) -> int:
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            while True:
                line = self.stdin.readline(MAX_FRAME + 2)
                if not line:
                    return 0
                if len(line) > MAX_FRAME + 1 or not line.endswith(b"\n"):
                    if not line.endswith(b"\n"):
                        while (
                            more := self.stdin.readline(MAX_FRAME)
                        ) and not more.endswith(b"\n"):
                            pass
                    self.send(
                        {
                            "id": None,
                            "error": _error(
                                "",
                                MolqError(
                                    "INVALID_INPUT", "Request exceeds the 1 MiB frame"
                                ),
                            ),
                        }
                    )
                    continue
                try:
                    request = json.loads(line)
                except ValueError:
                    self.send(
                        {
                            "id": None,
                            "error": _error(
                                "", MolqError("INVALID_INPUT", "Invalid JSON-RPC frame")
                            ),
                        }
                    )
                    continue
                if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
                    self.send(
                        {
                            "id": None,
                            "error": _error(
                                "",
                                MolqError("INVALID_INPUT", "Invalid JSON-RPC envelope"),
                            ),
                        }
                    )
                    continue
                if request.get("method") == "scheduler.hello":
                    self.hello(request)
                elif self.plugin is None:
                    self.handle(request)
                else:
                    pool.submit(self.handle, request)


def _version() -> str:
    from molq import __version__

    return __version__


def serve(
    factory: Callable[[Mapping[str, Any]], SchedulerPlugin],
    stdin: IO[bytes],
    stdout: IO[bytes],
    *,
    log: IO[str] | None = None,
    workers: int = 4,
) -> int:
    """Serve one plugin over explicit byte streams until EOF.

    Dispatched calls finish before this returns.
    """
    return _Server(factory, stdin, stdout, log or sys.stderr, workers).run()


def serve_stdio(
    factory: Callable[[Mapping[str, Any]], SchedulerPlugin],
) -> NoReturn:
    """Run ``factory``'s plugin on this process's stdio and exit at EOF.

    stdout carries protocol frames only; anything a plugin prints goes to
    stderr, which the serve process forwards to its log.
    """
    stdin = sys.stdin.buffer
    stdout = sys.stdout.buffer
    sys.stdout = sys.stderr
    raise SystemExit(serve(factory, stdin, stdout))
