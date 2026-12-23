"""Lavas ImageBuild over raw HTTP, build-log evidence and the resolve probe.

The calls follow willmat-pipeline ``images/lavas_api.py`` and molq-lavas
outcome rules. The log helpers follow wisehub ``backends/lavas.py``, whose
behaviour was observed on live Lavas with a private Harbor project:

- ``GetImageBuild`` can stay ``ACCEPTED`` long after BuildKit pushed the
  target, so the build log is the earliest outcome evidence: the target's
  ``pushing manifest for <target>@sha256:... done`` line followed by Lavas'
  ``Scanning supported plugins`` is success; ``failed to solve`` or ``did not
  complete successfully: exit code`` is failure.
- The pushed digest is not necessarily the digest the tag ends up naming:
  Lavas re-tags a relabelled image after its scan. The tag's digest is read by
  a *resolve probe*: a build ``FROM <tag>`` whose next step fails, whose log
  says ``resolve <tag>@sha256:... done``; it is cancelled at once and pushes
  nothing.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from typing import Any

from molq.errors import MolqError
from molq.lavas import budget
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
from molq.lavas.image_context import detail, unavailable

_REFUSED_STATUS = {400, 401, 403, 422}
# willmat images/build.py: backend validation failures that answer before any
# build exists (the exact name and target are then checked to be absent).
_VALIDATION = ("invalid docker image in FROM instruction", "insufficient target image")
_DIGEST = r"(sha256:[0-9a-f]{64})"
_PUSHED = re.compile(r"pushing manifest for (\S+)@" + _DIGEST + r"(?: [0-9.]+s)? done")
_SCANNED = re.compile(r"Scanning supported plugins")
_FAILED = re.compile(r"did not complete successfully: exit code|failed to solve")


def pushed_digest(logs: str, target: str) -> str | None:
    """The one digest the log shows pushed for exactly ``target``, else ``None``."""
    found = {d for name, d in _PUSHED.findall(logs) if name == target}
    return found.pop() if len(found) == 1 else None


def log_outcome(logs: str, target: str) -> str | None:
    """``SUCCEEDED``/``FAILED`` as the build log shows it, or ``None``."""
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
    return set(pattern.findall(logs))


class ImageBuilds:
    """ImageBuild calls with molq-lavas outcome rules."""

    def __init__(self, config: LavasConfig) -> None:
        self.config = config
        self.http = LavasHTTP(config)

    def _read(self, call: Callable[[], Any], what: str) -> Any:
        try:
            return call()
        except MissingCredential as error:
            raise MolqError(
                "IMAGE_BACKEND_UNAVAILABLE",
                "Lavas API key variable is not set",
                variable=str(error),
            ) from None
        except (NotSent, Uncertain, HTTPFailure, ReturnFailure) as error:
            raise unavailable(f"Lavas {what} failed", detail=detail(error)) from None

    def require_owner(self) -> None:
        """willmat ``require_lavas_owner``: act only as the configured account."""
        answer = self._read(self.http.verify_key, "key check")
        username = answer.get("username")
        if username != self.config.owner:
            raise MolqError(
                "PERMISSION_DENIED",
                "unexpected build owner",
                owner=self.config.owner,
                actual=username,
            )

    def matching(self, name: str, target: str, quiet: bool = False) -> list[dict]:
        """ImageBuilds with exactly this name whose image names include target.

        With ``quiet``, a failed listing answers one placeholder row, so a
        caller that needs proof of absence never gets it from a failure.
        """
        try:
            result = self._read(
                lambda: self.http.post(wire.list_image_builds(name)), "build list"
            )
        except MolqError:
            if quiet:
                return [{"unknown": True}]
            raise
        rows = []
        for item in (result or {}).get("ImageBuilds") or []:
            try:
                row = wire.build_row(item)
            except ValueError:
                continue
            if row["name"] == name and target in row["image_names"]:
                rows.append(row)
        return rows

    def create(self, body: dict[str, Any]) -> dict[str, Any]:
        """``CreateImageBuild``; failures carry the mutation outcome."""
        try:
            result = self.http.post(body)
        except MissingCredential as error:
            raise MolqError(
                "IMAGE_BACKEND_UNAVAILABLE",
                "Lavas API key variable is not set",
                variable=str(error),
            ) from None
        except NotSent as error:
            raise unavailable("Lavas API unreachable", detail=str(error)) from None
        except ReturnFailure as error:
            context: dict[str, Any] = {"ret_code": error.code, "msg": error.message}
            if error.rejected() or any(m in error.message for m in _VALIDATION):
                raise MolqError(
                    "IMAGE_BUILD_REJECTED", "Lavas rejected the image build", **context
                ) from None
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "Lavas image build creation failed after dispatch",
                outcome="unknown",
                **context,
            ) from None
        except HTTPFailure as error:
            if error.status in _REFUSED_STATUS:
                raise MolqError(
                    "IMAGE_BUILD_REJECTED",
                    "Lavas rejected the image build",
                    status=error.status,
                    body=error.body,
                ) from None
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "Lavas image build creation failed after dispatch",
                outcome="unknown",
                status=error.status,
            ) from None
        except Uncertain as error:
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "Lavas image build creation outcome unknown",
                outcome="unknown",
                detail=str(error),
            ) from None
        try:
            return wire.build_row((result or {}).get("ImageBuild"))
        except ValueError:
            raise MolqError(
                "OUTCOME_UNKNOWN",
                "Lavas CreateImageBuild returned no build ID",
                outcome="unknown",
            ) from None

    def get(self, build_id: str) -> dict[str, Any] | None:
        """The build, or ``None`` when this read failed (the poll retries)."""
        try:
            result = self.http.get(wire.get_image_build(build_id))
            return wire.build_row((result or {}).get("ImageBuild"))
        except (NotSent, Uncertain, HTTPFailure, ReturnFailure, ValueError):
            return None

    def cancel(self, build_id: str) -> bool:
        """``CancelImageBuild``; ``True`` when Lavas accepted it."""
        try:
            self.http.post(wire.cancel_image_build(build_id))
        except (NotSent, Uncertain, HTTPFailure, ReturnFailure, MissingCredential):
            return False
        return True

    def logs(self, build_id: str, namespace: str) -> tuple[str, Any] | None:
        """Build log text and the raw answer (best effort; ``None``: unavailable)."""
        try:
            raw = self.http.get(wire.image_build_logs(build_id, namespace))
        except (NotSent, Uncertain, HTTPFailure, ReturnFailure, MissingCredential):
            return None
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

        Returns ``{"digest", "build_id", "name", "cancel_settled"}``;
        ``digest`` is ``None`` when the log named none or several. The probe
        build is always cancelled until it stays terminal (:meth:`settle`);
        its CPU reservation is released only then (else it stays bound for
        willmat's reaper).
        """
        build = self.config.image_build
        assert build is not None
        stamp = hashlib.sha256(f"{reference} {clock()}".encode()).hexdigest()[:12]
        name = "molq-resolve-" + stamp
        repo = reference.rsplit(":", 1)[0]
        body = wire.create_image_build(
            name=name,
            target=f"{repo}:molq-resolve-{stamp}",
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
        ledger, owner = self.config.cpu_budget, "image-resolve:" + stamp
        if ledger:
            budget.acquire(ledger, build.cpu, owner, kind=budget.IMAGE)
        try:
            row = self.create(body)
        except MolqError as error:
            if ledger and error.outcome == "not_applied":
                budget.release(ledger, owner, "resolve probe not created", budget.IMAGE)
            raise
        if ledger:
            budget.bind(ledger, owner, row["id"], kind=budget.IMAGE)
        found: set[str] = set()
        start = clock()
        try:
            while clock() - start < timeout:
                current = self.get(row["id"]) or row
                text = self.logs(row["id"], current.get("namespace") or "")
                found = resolved_digests(text[0], reference) if text else set()
                if found or (text and _FAILED.search(text[0])):
                    break
                sleep(poll)
        finally:
            settled = self.settle(row["id"], poll=poll, sleep=sleep)
            if ledger and settled is not None:
                budget.release(
                    ledger,
                    owner,
                    "resolve probe confirmed " + settled,
                    kind=budget.IMAGE,
                )
        digest = found.pop() if len(found) == 1 else None
        return {
            "digest": digest,
            "build_id": row["id"],
            "name": name,
            "cancel_settled": settled,
        }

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
        terminal state, or ``None`` when it never held (the reservation then
        stays bound for willmat's reaper).
        """
        self.cancel(build_id)
        stable = 0
        for _ in range(attempts):
            current = self.get(build_id)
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
