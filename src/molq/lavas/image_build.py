"""Lavas ImageBuild over raw HTTP, build-log evidence and the resolve probe.

The calls follow willmat-pipeline ``images/lavas_api.py`` and molq-lavas
outcome rules. The log helpers follow wisehub ``backends/lavas.py``, whose
behaviour was observed on live Lavas with a private Harbor project:

- ``GetImageBuild`` can stay ``ACCEPTED`` long after BuildKit pushed the
  target, so the build log is the earliest outcome evidence: the target's
  ``pushing manifest for <target>@sha256:... done`` line followed by Lavas'
  ``Scanning supported plugins`` is success; ``failed to solve`` or ``did not
  complete successfully: exit code`` is failure. What the steps themselves
  print (``#7 1.234 ...``) is no evidence of either.
- The pushed digest is not necessarily the digest the tag ends up naming:
  Lavas re-tags a relabelled image after its scan. The tag's digest is read by
  a *resolve probe*: a build ``FROM <tag>`` whose next step fails, whose log
  says ``resolve <tag>@sha256:... done``; it is cancelled at once and pushes
  nothing. Its name is derived from the tag, so that the next call finds and
  cancels one that a killed program left running.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.lavas import request as wire
from molq.lavas.config import LavasConfig
from molq.lavas.failures import UNAVAILABLE, detail, unavailable, why
from molq.lavas.files import locked, patience
from molq.lavas.http import (
    HTTPFailure,
    LavasHTTP,
    MissingCredential,
    RequestFailure,
    ReturnFailure,
    every,
)

# willmat images/build.py: backend validation failures that answer before any
# build exists (the exact name and target are then checked to be absent).
_VALIDATION = ("invalid docker image in FROM instruction", "insufficient target image")
_DIGEST = r"(sha256:[0-9a-f]{64})"
_PUSHED = re.compile(r"pushing manifest for (\S+)@" + _DIGEST + r"(?: [0-9.]+s)? done")
_SCANNED = re.compile(r"Scanning supported plugins")
_FAILED = re.compile(r"did not complete successfully: exit code|failed to solve")
_STEP_OUTPUT = re.compile(r"#\d+ \d+\.\d+ ")


def _builder_said(logs: str) -> str:
    """The log without the lines that commands of the Dockerfile printed."""
    return "\n".join(line for line in logs.split("\n") if not _STEP_OUTPUT.search(line))


def pushed_digest(logs: str, target: str) -> str | None:
    """The one digest the log shows pushed for exactly ``target``, else ``None``."""
    found = {d for name, d in _PUSHED.findall(_builder_said(logs)) if name == target}
    return found.pop() if len(found) == 1 else None


def log_outcome(logs: str, target: str) -> str | None:
    """``SUCCEEDED``/``FAILED`` as the build log shows it, or ``None``."""
    logs = _builder_said(logs)
    pushes = [m for m in _PUSHED.finditer(logs) if m.group(1) == target]
    if pushes and _SCANNED.search(logs, pushes[-1].end()):
        return "SUCCEEDED"
    if _FAILED.search(logs):
        return "FAILED"
    return None


def resolved_digests(logs: str, reference: str) -> set[str]:
    """Digests the builder reports resolving ``reference`` (``FROM``) to."""
    pattern = re.compile(
        r"resolve " + re.escape(reference) + "@" + _DIGEST + r"(?: [0-9.]+s)? done"
    )
    return set(pattern.findall(_builder_said(logs)))


def _not_created(error: RequestFailure) -> MolqError:
    """What a failed ``CreateImageBuild`` means for the caller."""
    context: dict[str, Any] = {"detail": detail(error)}
    known = False
    if isinstance(error, MissingCredential):
        return MolqError(
            "AUTH_REQUIRED", "Lavas API key variable is not set", **context
        )
    if isinstance(error, ReturnFailure):
        context = {"ret_code": error.code, "msg": error.message}
        known = any(message in error.message for message in _VALIDATION)
    elif isinstance(error, HTTPFailure):
        context = {"status": error.status, "body": error.body}
    if known or error.verdict in {"denied", "refused"}:
        return MolqError(
            "IMAGE_BUILD_REJECTED", "Lavas rejected the image build", **context
        )
    if error.verdict == "unavailable":
        return unavailable("Lavas API unreachable", **context)
    return MolqError(
        "OUTCOME_UNKNOWN",
        "Lavas image build creation outcome unknown",
        outcome="unknown",
        **context,
    )


class ImageBuilds:
    """ImageBuild calls with molq-lavas outcome rules."""

    def __init__(self, config: LavasConfig) -> None:
        self.config = config
        self.http = LavasHTTP(config)

    def _read(self, call: Callable[[], Any], what: str) -> Any:
        try:
            return call()
        except RequestFailure as error:
            message = f"Lavas {what} failed"
            if error.verdict == "denied":
                raise MolqError(
                    "AUTH_REQUIRED", message, detail=detail(error)
                ) from None
            if error.verdict == "refused":
                raise MolqError(
                    "INVALID_INPUT", message, detail=detail(error)
                ) from None
            raise unavailable(message, detail=detail(error)) from None

    def require_owner(self) -> None:
        """willmat ``require_lavas_owner``: act only as the configured account."""
        self._read(self.http.check_owner, "key check")

    def matching(self, name: str, target: str, quiet: bool = False) -> list[dict]:
        """ImageBuilds with exactly this name whose image names include target.

        With ``quiet``, a failed listing answers one placeholder row, so a
        caller that needs proof of absence never gets it from a failure.
        """
        try:
            items = self._read(
                lambda: every(
                    lambda page: self.http.post(wire.list_image_builds(name, page)),
                    "ImageBuilds",
                ),
                "build list",
            )
        except MolqError:
            if quiet:
                return [{"unknown": True}]
            raise
        rows = map(wire.build_row, items)
        return [r for r in rows if r["name"] == name and target in r["image_names"]]

    def create(self, body: dict[str, Any]) -> dict[str, Any]:
        """``CreateImageBuild``; failures carry the mutation outcome.

        ``UNAVAILABLE`` and ``AUTH_REQUIRED`` mean that nothing was even sent.
        """
        try:
            result = self.http.post(body)
        except RequestFailure as error:
            raise _not_created(error) from None
        try:
            return wire.build_row((result or {}).get("ImageBuild"))
        except ValueError:
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "Lavas CreateImageBuild returned no build ID",
                outcome="unknown",
            ) from None

    def get(self, build_id: str) -> dict[str, Any]:
        """The build. A read that may work later fails with ``UNAVAILABLE``."""
        result = self._read(
            lambda: self.http.get(wire.get_image_build(build_id)), "build read"
        )
        try:
            return wire.build_row((result or {}).get("ImageBuild"))
        except ValueError as error:
            raise unavailable("Lavas build read failed", detail=detail(error)) from None

    def cancel(self, build_id: str) -> bool:
        """``CancelImageBuild``; ``True`` when Lavas accepted it."""
        try:
            self.http.post(wire.cancel_image_build(build_id))
        except RequestFailure:
            return False
        return True

    def logs(self, build_id: str, namespace: str) -> tuple[str, Any]:
        """Build log text and the raw answer."""
        raw = self._read(
            lambda: self.http.get(wire.image_build_logs(build_id, namespace)),
            "build log read",
        )
        lines = (raw or {}).get("Logs") if isinstance(raw, dict) else None
        return "\n".join(str(line) for line in lines or []), raw

    def resolve(
        self,
        reference: str,
        *,
        timeout: float,
        poll: float,
        sleep: Callable[[float], None],
        clock: Callable[[], float],
    ) -> dict[str, Any]:
        """Run a resolve probe for ``reference`` (``repo:tag``); see the module.

        Returns ``{"digest", "build_id", "name", "cancel_settled", "log_error"}``;
        ``digest`` is ``None`` when the log named none or several, or could not
        be read (``log_error``). The probe build is always cancelled until it
        stays terminal (:meth:`settle`). Probes of one tag take turns, so any
        other one that still runs was left behind.
        """
        build = self.config.image_build
        assert build is not None
        name = "molq-resolve-" + hashlib.sha256(reference.encode()).hexdigest()[:12]
        locks = Path(build.receipts) / ".probes"
        locks.mkdir(parents=True, exist_ok=True)
        turn = patience(f"resolves {reference}", timeout, sleep, clock)
        with locked(locks / f"{name}.lock", turn):
            return self._probe(reference, name, timeout, poll, sleep, clock)

    def _probe(
        self,
        reference: str,
        name: str,
        timeout: float,
        poll: float,
        sleep: Callable[[float], None],
        clock: Callable[[], float],
    ) -> dict[str, Any]:
        build = self.config.image_build
        assert build is not None
        target = f"{reference.rsplit(':', 1)[0]}:{name}"
        earlier = self.matching(name, target)
        for left in earlier:
            if left["state"] not in wire.BUILD_TERMINAL:
                self.settle(left["id"], poll=poll, sleep=sleep)
        body = wire.create_image_build(
            name=name,
            target=target,
            dockerfile=f"FROM {reference}\nRUN exit 1\n",
            cpu=build.cpu,
            memory_gib=build.memory_gib,
            resource_groups=list(build.resource_groups),
            labels={
                "owner": self.config.owner,
                "managed-by": "molq",
                "purpose": "molq-resolve-tag",
            },
            comment=f"molq: resolve the digest of {reference}; fails on purpose, "
            "nothing pushed",
        )
        row = self._create_probe(body, name, target, {r["id"] for r in earlier})
        log_error: str | None = None
        found: set[str] = set()
        start = clock()
        try:
            while clock() - start < timeout:
                try:
                    row = self.get(row["id"])
                except MolqError as error:
                    if error.kind != UNAVAILABLE:
                        raise
                try:
                    text, _ = self.logs(row["id"], row["namespace"])
                    log_error = None
                except MolqError as error:
                    text, log_error = "", why(error)
                found = resolved_digests(text, reference)
                if found or _FAILED.search(_builder_said(text)):
                    break
                sleep(poll)
        finally:
            settled = self.settle(row["id"], poll=poll, sleep=sleep)
        digest = found.pop() if len(found) == 1 else None
        return {
            "digest": digest,
            "build_id": row["id"],
            "name": name,
            "cancel_settled": settled,
            "log_error": log_error,
        }

    def _create_probe(
        self, body: dict[str, Any], name: str, target: str, earlier: set[str]
    ) -> dict[str, Any]:
        """Create the probe, or find it if the answer was lost."""
        try:
            return self.create(body)
        except MolqError as error:
            if error.outcome != "unknown":
                raise
            found = [
                row
                for row in self.matching(name, target, quiet=True)
                if row.get("id") not in earlier
            ]
            if len(found) == 1 and "id" in found[0]:
                return found[0]
            raise MolqError(
                error.kind,
                "a resolve probe may still run in Lavas: " + str(error),
                outcome=error.outcome,
                probe=name,
                **error.context,
            ) from None

    def settle(
        self,
        build_id: str,
        *,
        poll: float,
        sleep: Callable[[float], None],
        reads: int = 3,
        attempts: int = 20,
    ) -> str | None:
        """Cancel a build until ``reads`` consecutive reads show it terminal.

        Lavas re-runs a failed build, which can move a just-cancelled probe
        back to ``PENDING`` (observed live): it is cancelled again. Returns the
        terminal state, or ``None`` when it never held.
        """
        self.cancel(build_id)
        stable = 0
        for _ in range(attempts):
            try:
                current = self.get(build_id)
            except MolqError:
                current = None
            if current is not None and current["state"] in wire.BUILD_TERMINAL:
                stable += 1
                if stable >= reads:
                    return current["state"]
            else:
                stable = 0
                if current is not None:
                    self.cancel(build_id)
            sleep(poll)
        return None
