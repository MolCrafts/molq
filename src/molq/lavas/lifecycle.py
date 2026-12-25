"""The sandbox side of a molq-lavas run: observe, start, stage, clean up.

Every step is idempotent and keeps no memory between calls: the sandbox's
control directory (start lock, exit code), the host receipt in the run
directory, and a host-wide file lock per run are the only coordination.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shlex
import tempfile
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, cast

from molq.errors import MolqError
from molq.lavas import budget, inputs, staging
from molq.lavas import request as wire
from molq.lavas.config import LavasConfig
from molq.lavas.http import (
    HTTPFailure,
    LavasHTTP,
    MissingCredential,
    NotSent,
    ReturnFailure,
    Uncertain,
)
from molq.scheduler_plugin import JobWire

_RUN_ID = re.compile(r"^[0-9a-f]{32}$")
TRANSIENT = (MissingCredential, NotSent, Uncertain, ReturnFailure, HTTPFailure)
_SENDERS = 8  # parallel input uploads
_STATES = {
    "PENDING": "queued",
    "RUNNING": "running",
    "CHECKPOINTING": "running",
    "SUSPENDED": "running",
    "RESTORING": "running",
}


def unavailable(message: str, **context: Any) -> MolqError:
    """The platform could not answer; nothing was changed."""
    return MolqError("SCHEDULER_UNAVAILABLE", message, **context)


def detail(error: Exception) -> str:
    """A short, secret-free description of an error."""
    return f"{type(error).__name__}: {error}"[:500]


class Busy(Exception):
    """Another call is working on this run right now."""


class StepDone(Exception):
    """This query's share of the staging is done; the text is the progress."""


class Sandboxes:
    """Lavas agent-sandbox operations of the plugin."""

    def __init__(self, settings: LavasConfig, http: LavasHTTP) -> None:
        self.settings = settings
        self.http = http

    def read(self, action: str, body: dict[str, Any]) -> Any:
        """Send a read-only ``/dynamic`` action; any failure is unavailability."""
        try:
            return self.http.post(body)
        except MissingCredential as error:
            raise unavailable(
                "Lavas API key variable is not set", variable=str(error)
            ) from None
        except (NotSent, Uncertain) as error:
            raise unavailable("Lavas API unavailable", detail=str(error)) from None
        except ReturnFailure as error:
            raise unavailable(
                f"Lavas {action} failed", ret_code=error.code, msg=error.message
            ) from None
        except HTTPFailure as error:
            raise unavailable(
                "Lavas API error", status=error.status, body=error.body
            ) from None

    def owner(self) -> str | None:
        """The username of the API key (``whoami``)."""
        try:
            answer = self.http.verify_key()
        except TRANSIENT as error:
            raise unavailable("Lavas whoami failed", detail=detail(error)) from None
        name = answer.get("username") if answer.get("valid") is True else None
        return name if isinstance(name, str) else None

    def find(self, **filters: Any) -> list[dict[str, Any]]:
        """Every sandbox matching ``filters`` (``ListAgentSandboxes`` pages)."""
        items: list[dict[str, Any]] = []
        for page in range(1, 11):
            result = self.read(
                "ListAgentSandboxes", wire.list_sandboxes(page=page, **filters)
            )
            batch, total = wire.sandbox_items(result)
            items.extend(batch)
            if len(batch) < 100 or (total is not None and len(items) >= total):
                return items
        raise MolqError("PARTIAL_FAILURE", "More than 1000 matching Lavas sandboxes")

    def get(self, sandbox_id: str) -> dict[str, Any] | None:
        """One sandbox by ID, or ``None`` when Lavas does not list it."""
        for item in self.find(sandbox_id=sandbox_id):
            if item.get("Id") == sandbox_id:
                return item
        return None

    @staticmethod
    def run_id(item: dict[str, Any]) -> str | None:
        """The molq run ID of a sandbox this plugin created, else ``None``."""
        labels = item.get("Labels") or {}
        run_id = labels.get(wire.RUN_ID_LABEL)
        if labels.get(wire.MANAGED_LABEL) != "molq" or not isinstance(run_id, str):
            return None
        return run_id if _RUN_ID.match(run_id) else None

    def recorded(
        self, sandbox_id: str, project_root: str
    ) -> tuple[dict[str, Any], str, str] | None:
        """The run of this project whose receipt names ``sandbox_id``.

        Lavas drops deleted sandboxes from its listings, so a finished run is
        found again through its receipt. Returns a stand-in sandbox item, the
        run directory and the run ID.
        """
        jobs = Path(project_root) / ".molq" / "jobs"
        if self.settings.root_of(str(jobs)) is None:
            return None
        try:
            entries = sorted(jobs.iterdir())
        except OSError:
            return None
        for entry in entries:
            if not _RUN_ID.match(entry.name):
                continue
            receipt = staging.read_receipt(str(entry))
            if receipt and receipt.get("sandbox_id") == sandbox_id:
                item = {
                    "Id": sandbox_id,
                    "Labels": wire.job_labels(entry.name),
                    "Status": {"State": "SANDBOX_STATE_DELETED"},
                }
                return item, str(entry), entry.name
        return None

    # -- lifecycle ----------------------------------------------------------------

    @contextmanager
    def lock(self, run_id: str, wait: float = 0.0) -> Iterator[None]:
        """Host-wide exclusive lock of one run; released if the process dies."""
        folder = Path(tempfile.gettempdir()) / "molq-lavas-locks"
        folder.mkdir(mode=0o700, exist_ok=True)
        with (folder / f"{run_id}.lock").open("a") as handle:
            deadline = time.monotonic() + wait
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise Busy() from None
                    time.sleep(0.2)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def observe(self, item: dict[str, Any], directory: str, run_id: str) -> JobWire:
        """Advance one run under its lock; a busy run is reported as is."""
        try:
            with self.lock(run_id):
                return self.advance(item, directory, run_id)
        except Busy:
            return self.job(item, directory, None, phase="busy")

    def advance(self, item: dict[str, Any], directory: str, run_id: str) -> JobWire:
        """Take the next step of a run and report where it stands.

        Steps: start (stage in, guard, launch) once the sandbox runs; stage
        out when the command has ended; then delete and verify. A terminal
        state is reported only from a receipt whose cleanup is verified.
        Transient failures leave the run in its current, non-terminal state.
        """
        receipt = staging.read_receipt(directory)
        if receipt and receipt.get("sandbox_id") == item.get("Id"):
            if receipt.get("cleanup_verified"):
                return self.job(item, directory, receipt)
            return self.finish(item, directory, run_id, receipt)
        state = wire.state_of(item)
        endpoint = (item.get("Status") or {}).get("Endpoint")
        if state in wire.GONE or state == "FAILED":
            reason = {
                "EXPIRED": ("timed_out", "timeout"),
                "FAILED": ("failed", "failed"),
            }
            final, why = reason.get(state, ("failed", "failed"))
            receipt = self.receipt(item, final, None, why)
            receipt["diagnostic"] = {
                "error": f"sandbox {state} before the job's end was recorded",
                **wire.diagnostic(item),
            }
            return self.finish(item, directory, run_id, receipt)
        if state != "RUNNING":
            return self.job(item, directory, None)
        if not endpoint:
            # Without it molq can neither start the job nor see its end.
            return self.job(item, directory, None, phase="no-endpoint")
        try:
            words = self.exec(
                item, staging.probe_script(run_id), self.settings.timeout_seconds
            )
        except TRANSIENT as error:
            return self.job(item, directory, None, phase="probe", error=error)
        phase = words[0] if words else "unreadable"
        if phase == "new":
            return self.start(item, directory, run_id)
        if phase == "running":
            return self.job(item, directory, None, phase="running")
        if phase in ("guard", "stage-in-failed"):
            receipt = self.receipt(item, "failed", None, "failed")
            what = "storage check failed" if phase == "guard" else "staging in failed"
            reason = " ".join(words[1:])
            receipt["diagnostic"] = {
                "error": f"{what}; the job was not started"
                + (f": {reason}" if reason else "")
            }
            return self.finish(item, directory, run_id, receipt)
        code = (
            int(words[1])
            if phase == "exit" and len(words) > 1 and words[1].lstrip("-").isdigit()
            else None
        )
        if phase not in ("exit", "lost"):
            return self.job(item, directory, None, phase=f"probe:{phase}")
        try:
            staged = self.stage_out(item, directory, run_id)
        except staging.UnsafeArchive as error:
            receipt = self.receipt(item, "failed", code, "failed")
            receipt["diagnostic"] = {"error": f"stage-out refused: {error}"}
            return self.finish(item, directory, run_id, receipt)
        except (*TRANSIENT, OSError, ValueError) as error:
            return self.job(item, directory, None, phase="staging_out", error=error)
        if phase == "lost":
            final, why = "failed", "failed"
        elif "timeout" in words:
            final, why = "timed_out", "timeout"
        elif code == 0:
            final, why = "succeeded", None
        else:
            final, why = "failed", "failed"
        receipt = self.receipt(item, final, code, why)
        receipt["staged_out_bytes"] = staged
        if phase == "lost":
            receipt["diagnostic"] = {
                "error": "the job runner ended without an exit code"
            }
        return self.finish(item, directory, run_id, receipt)

    def exec(self, item: dict[str, Any], script: str, timeout: float) -> list[str]:
        """Run a control script; return the words of its ``molq-state`` line."""
        endpoint = str((item.get("Status") or {}).get("Endpoint") or "")
        stdout, stderr, code = self.http.sandbox_exec(
            endpoint, "bash -c " + _quote(script), timeout
        )
        words = staging.marker(stdout, staging.STATE_MARKER)
        if code != 0 or words is None:
            raise Uncertain(
                f"sandbox command exited {code}: {(stderr or stdout)[-300:]}"
            )
        return words

    def limits(self, item: dict[str, Any]) -> tuple[int, int]:
        """Upload and download piece sizes: half the runtime's limits."""
        env = wire.runtime_env(item)

        def number(key: str, default: int) -> int:
            value = env.get(key, "")
            return int(value) if value.isdigit() and int(value) > 0 else default

        upload = number("AGENT_SANDBOX_MAX_UPLOAD_BYTES", 32 * 1048576)
        download = number("AGENT_SANDBOX_MAX_DOWNLOAD_BYTES", 64 * 1048576)
        return max(1, upload // 2), max(1, download // 2)

    def start(self, item: dict[str, Any], directory: str, run_id: str) -> JobWire:
        """Put the inputs in place, then run the start script (idempotent).

        Missing input pieces are sent first, for at most ``stage_step_seconds``
        per query; the run directory and the control files go last.
        """
        spec, allocation_script = self.recorded_spec(directory)
        if spec is None:
            receipt = self.receipt(item, "failed", None, "failed")
            receipt["diagnostic"] = {
                "error": "the submitted job description is missing"
            }
            return self.finish(item, directory, run_id, receipt)
        shutdown = (item.get("Status") or {}).get("ShutdownTime")
        expires = (
            _epoch(shutdown)
            if shutdown
            else time.time() + wire.lifetime(self.settings, spec.get("resources") or {})
        )
        deadline = int(expires) - self.settings.stage_reserve_seconds
        ctl = staging.control_dir(run_id)
        files = {
            f"{ctl}/run.sh": staging.runner(
                spec, directory, deadline, wire.environment(spec)
            ),
            f"{ctl}/allocation.sh": allocation_script,
        }
        try:
            prepare, guard = self.deliver(item, spec, directory, run_id)
        except StepDone as step:
            job = self.job(item, directory, None, phase="staging_in")
            job["native_diagnostic"] = {
                **job.get("native_diagnostic", {}),
                "progress": str(step),
            }
            return job
        except (*TRANSIENT, OSError, inputs.InputChanged) as error:
            return self.job(item, directory, None, phase="staging_in", error=error)
        files[f"{ctl}/prepare.sh"] = prepare
        data = staging.bundle(directory, files)
        chunk, _ = self.limits(item)
        stem = f".molq-in-{run_id}-{uuid.uuid4().hex[:8]}"
        parts = [f"{stem}.{i:04d}" for i in range(max(1, -(-len(data) // chunk)))]
        endpoint = str((item.get("Status") or {}).get("Endpoint") or "")
        timeout = self.settings.transfer_timeout_seconds
        try:
            for index, part in enumerate(parts):
                piece = data[index * chunk : (index + 1) * chunk]
                self.http.sandbox_upload(endpoint, part, piece, timeout)
            words = self.exec(item, staging.start_script(run_id, parts, guard), timeout)
        except TRANSIENT as error:
            return self.job(item, directory, None, phase="staging_in", error=error)
        if words and words[0] in ("guard", "stage-in-failed"):
            return self.advance(item, directory, run_id)
        return self.job(item, directory, None, phase=words[0] if words else "starting")

    def deliver(
        self, item: dict[str, Any], spec: dict[str, Any], directory: str, run_id: str
    ) -> tuple[str, str]:
        """Bring the job's inputs to the sandbox, or raise :class:`StepDone`.

        Returns the detached script that puts them in place and the guard that
        must stay silent before it may run.
        """
        mounts = (spec["execution"].get("container") or {}).get("mounts") or []
        layers = self.send_inputs(item, mounts)
        return (
            staging.unpack_script(run_id, layers),
            staging.isolation_guard(sorted(self.settings.shared_roots)),
        )

    def send_inputs(
        self, item: dict[str, Any], mounts: list[dict[str, Any]]
    ) -> list[list[tuple[str, list[str]]]]:
        """Send missing input pieces until done or the step's time is up.

        Returns what :func:`staging.unpack_script` unpacks; raises
        :class:`StepDone` with the progress when pieces are left. Pieces already in the sandbox are not sent again,
        so a stopped step, call or plugin loses at most the pieces in flight.
        """
        if not mounts:
            return []
        config = self.settings
        until = time.monotonic() + config.stage_step_seconds
        endpoint = str((item.get("Status") or {}).get("Endpoint") or "")
        chunk, _ = self.limits(item)
        stdout, stderr, code = self.http.sandbox_exec(
            endpoint,
            "bash -c " + _quote(staging.pieces_script()),
            config.timeout_seconds,
        )
        if code != 0 or staging.marker(stdout, staging.STATE_MARKER) is None:
            raise Uncertain(f"listing uploaded inputs failed ({code}): {stderr[-300:]}")
        there = staging.uploaded(stdout)
        store = inputs.Store(config.input_cache, config.input_cache_bytes)
        stop = threading.Event()

        def send(pack: inputs.Pack) -> list[str] | None:
            try:
                if stop.is_set() or time.monotonic() >= until:
                    return None
                path, size = store.ensure(pack)
                names = []
                with path.open("rb") as archive:
                    for name, offset, length in inputs.pieces(pack, path, size, chunk):
                        names.append(name)
                        if there.get(name) == length:
                            continue
                        if stop.is_set() or time.monotonic() >= until:
                            return None
                        archive.seek(offset)
                        self.http.sandbox_upload(
                            endpoint,
                            name,
                            archive.read(length),
                            config.transfer_timeout_seconds,
                        )
                return names
            except BaseException:
                stop.set()
                raise

        layers = inputs.plan(mounts)
        packs = [pack for layer in layers for pack in layer.all()]
        with ThreadPoolExecutor(_SENDERS) as pool:
            sent = list(pool.map(send, packs))
        done = [names for names in sent if names is not None]
        if len(done) < len(packs):
            raise StepDone(f"{len(done)} of {len(packs)} input packs in the sandbox")
        store.trim()
        names = iter(done)
        return [[(p.root, next(names)) for p in layer.all()] for layer in layers]

    def stage_out(self, item: dict[str, Any], directory: str, run_id: str) -> int:
        """Pull the run directory as one archive, verify it, unpack it safely."""
        endpoint = str((item.get("Status") or {}).get("Endpoint") or "")
        timeout = self.settings.transfer_timeout_seconds
        name = f".molq-out-{run_id}-{uuid.uuid4().hex[:8]}.tgz"
        _, chunk = self.limits(item)
        stdout, stderr, code = self.http.sandbox_exec(
            endpoint,
            "bash -c " + _quote(staging.pack_script(directory, name, 2 * chunk, chunk)),
            timeout,
        )
        words = staging.marker(stdout, staging.ARCHIVE_MARKER)
        if code != 0 or not words or len(words) != 2 or not words[1].isdigit():
            raise Uncertain(
                f"packing the run directory failed ({code}): {stderr[-300:]}"
            )
        expected, size = words[0], int(words[1])
        if size > self.settings.max_output_bytes:
            raise staging.UnsafeArchive("archive exceeds max_output_bytes")
        pieces = (
            [name]
            if size <= 2 * chunk
            else [f"{name}.part{i:06d}" for i in range(-(-size // chunk))]
        )
        digest = hashlib.sha256()
        jobs_dir = Path(directory).parent
        handle, temp = tempfile.mkstemp(
            prefix=f".{run_id}.", suffix=".tgz", dir=jobs_dir
        )
        try:
            with os.fdopen(handle, "wb") as sink:
                for piece in pieces:
                    before = sink.tell()
                    self.http.sandbox_download(
                        endpoint, piece, sink, 2 * chunk + 1, timeout
                    )
                    sink.flush()
                    with open(temp, "rb") as check:
                        check.seek(before)
                        while block := check.read(1048576):
                            digest.update(block)
            if os.path.getsize(temp) != size or digest.hexdigest() != expected:
                raise Uncertain("downloaded archive does not match its checksum")
            total = staging.extract(
                Path(temp), directory, self.settings.max_output_bytes
            )
        finally:
            os.unlink(temp)
        try:
            self.http.sandbox_exec(
                endpoint, "bash -c " + _quote(staging.remove_script(pieces)), timeout
            )
        except TRANSIENT:
            pass
        return total

    def receipt(
        self, item: dict[str, Any], state: str, code: int | None, reason: str | None
    ) -> dict[str, Any]:
        """A new receipt for an outcome whose cleanup is still pending."""
        return {
            "sandbox_id": item.get("Id"),
            "state": state,
            "exit_code": code,
            "failure_reason": reason,
            "ended_at": staging.now(),
            "cleanup_verified": False,
        }

    def finish(
        self, item: dict[str, Any], directory: str, run_id: str, receipt: dict[str, Any]
    ) -> JobWire:
        """Record the outcome, delete and verify, and only then report it."""
        staging.write_receipt(directory, receipt)
        actual = None
        try:
            actual = self.owner()
        except MolqError as error:
            return self.job(item, directory, None, phase="cleanup", error=error)
        if actual != self.settings.owner:
            info = {"owner": self.settings.owner, "actual": actual}
            return self.unverified(item, directory, receipt, info)
        try:
            verified, info = self.cleanup(run_id)
        except MolqError as error:
            return self.job(item, directory, None, phase="cleanup", error=error)
        receipt = {**receipt, "cleanup_verified": verified}
        staging.write_receipt(directory, receipt)
        if not verified:
            return self.unverified(item, directory, receipt, info)
        self.release(run_id, "molq-lavas confirmed sandbox cleanup")
        return self.job(item, directory, receipt)

    def unverified(
        self,
        item: dict[str, Any],
        directory: str,
        receipt: dict[str, Any],
        info: dict[str, Any],
    ) -> JobWire:
        """An outcome whose cleanup is not verified is never reported as final."""
        job = self.job(item, directory, None, phase="cleanup_unverified")
        job["state"] = "unknown"
        job["native_diagnostic"] = {
            **job.get("native_diagnostic", {}),
            "cleanup_verified": False,
            "outcome": receipt.get("state"),
            **info,
        }
        return job

    def cleanup(self, run_id: str) -> tuple[bool, dict[str, Any]]:
        """willmat cleanup: delete every live sandbox of the run, then verify.

        The caller has checked the owner. Returns whether every sandbox with
        the run's labels is DELETED/EXPIRED and the run's template is gone.
        """
        selector = wire.job_labels(run_id)
        errors: list[str] = []
        for sandbox in self.find(selector=selector):
            if wire.state_of(sandbox) not in wire.GONE:
                try:
                    self.http.post(wire.delete_sandbox(str(sandbox.get("Id"))))
                except TRANSIENT as error:
                    errors.append(detail(error))
        name = wire.template_name(run_id)
        try:
            self.http.post(wire.delete_template(name))
        except TRANSIENT as error:
            if not _not_found(error):
                errors.append(detail(error))
        remaining = [
            str(s.get("Id"))
            for s in self.find(selector=selector)
            if wire.state_of(s) not in wire.GONE
        ]
        template_gone = self.template_gone(name)
        info: dict[str, Any] = {}
        if remaining:
            info["remaining_sandboxes"] = remaining
        if not template_gone:
            info["remaining_template"] = name
        if errors:
            info["errors"] = errors[:5]
        return not remaining and template_gone, info

    def template_gone(self, name: str) -> bool:
        """Whether ``GetSandboxTemplate`` proves the template no longer exists."""
        try:
            found = self.http.post(wire.get_template(name))
        except TRANSIENT as error:
            return _not_found(error)
        return not (
            isinstance(found, dict)
            and found.get("Name") == name
            and not found.get("DeleteTime")
        )

    def release(self, run_id: str, reason: str) -> None:
        """Release the run's CPU reservation (after verified cleanup only)."""
        if self.settings.cpu_budget:
            budget.release(self.settings.cpu_budget, run_id, reason)

    def recorded_spec(self, directory: str) -> tuple[dict[str, Any] | None, str]:
        """The job description submit left for the start step."""
        try:
            data = json.loads((Path(directory) / staging.SUBMISSION).read_text())
            return data["spec"], data["allocation_script"]
        except (OSError, ValueError, KeyError, TypeError):
            return None, ""

    def job_name(self, item: dict[str, Any], directory: str | None) -> str | None:
        """The name the job was submitted under, else its template's."""
        name = (item.get("Labels") or {}).get(wire.NAME_LABEL)
        if name and name.startswith("sha256-") and directory:
            # Too long for a label: submit recorded the whole name.
            spec, _ = self.recorded_spec(directory)
            name = ((spec or {}).get("scheduling") or {}).get("name") or name
        run_id = self.run_id(item)
        return name or (wire.template_name(run_id) if run_id else None)

    # -- wire job ------------------------------------------------------------------

    def job(
        self,
        item: dict[str, Any],
        directory: str | None,
        receipt: dict[str, Any] | None,
        phase: str | None = None,
        error: Exception | None = None,
    ) -> JobWire:
        """The molq wire job for a sandbox, its phase, and a final receipt."""
        native_id = str(item.get("Id") or "")
        raw = "SANDBOX_STATE_" + wire.state_of(item)
        state = _STATES.get(wire.state_of(item), "unknown")
        job: dict[str, Any] = {
            "native_id": native_id,
            "incarnation": native_id,
            "state": state,
            "source": "queue",
            "raw_state": raw if phase is None else f"{raw}/{phase}",
            "exit_code": None,
            "name": self.job_name(item, directory),
            "submitted_at": item.get("CreateTime") or None,
            "started_at": (item.get("Metrics") or {}).get("ReadyTime") or None,
            "ended_at": None,
        }
        diagnostic = wire.diagnostic(item)
        if phase:
            diagnostic["phase"] = phase
        if error is not None:
            diagnostic["error"] = detail(error)
        if receipt is not None:
            job.update(
                state=receipt.get("state", "failed"),
                exit_code=receipt.get("exit_code"),
                ended_at=receipt.get("ended_at"),
                # Verified cleanup proves the sandbox is gone, even when the
                # item was read before the delete.
                raw_state="SANDBOX_STATE_"
                + (
                    wire.state_of(item)
                    if wire.state_of(item) in wire.GONE
                    else "DELETED"
                )
                + "/finished",
            )
            if receipt.get("failure_reason"):
                job["failure_reason"] = receipt["failure_reason"]
            diagnostic["State"] = job["raw_state"].split("/", 1)[0]
            diagnostic.update(receipt.get("diagnostic") or {})
            diagnostic["cleanup_verified"] = True
        if diagnostic:
            job["native_diagnostic"] = diagnostic
        if directory:
            job["workdir"] = directory
            job["stdout_path"] = directory + "/stdout"
            job["stderr_path"] = directory + "/stderr"
        return cast(JobWire, job)


def _quote(script: str) -> str:
    return shlex.quote(script)


def _epoch(value: str) -> float:
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return time.time()


def _not_found(error: Exception) -> bool:
    """Lavas answers a missing object with gRPC ``code = NotFound`` (RetCode 20003)."""
    text = f"{getattr(error, 'message', '')} {getattr(error, 'body', '')}".lower()
    return getattr(error, "status", None) == 404 or "code = notfound" in text
