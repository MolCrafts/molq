"""The ImageBuilds of Lavas: their calls, their log and the resolve probe.

The calls follow willmat-pipeline ``images/lavas_api.py``. The log helpers follow
wisehub ``backends/lavas.py``, whose behaviour was observed on live Lavas with a
private Harbor project:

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
from pathlib import Path
from typing import Any

from molq.errors import MolqError
from molq.lavas.api import PAGE, Lavas
from molq.lavas.config import BuildSettings, LavasConfig
from molq.lavas.failures import UNAVAILABLE, RequestFailure, why
from molq.lavas.waiting import Limit, locked, pause

# The states of a build, by their numbers in the lavas SDK.
STATES = (
    "UNSPECIFIED",
    "ACCEPTED",
    "PENDING",
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "CANCELLED",
    "DELETED",
)
ENDED = set(STATES[4:])
# willmat images/build.py: backend validation failures that answer before any
# build exists (the exact name and target are then checked to be absent).
_VALIDATION = ("invalid docker image in FROM instruction", "insufficient target image")
_DIGEST = r"(sha256:[0-9a-f]{64})"
_PUSHED = re.compile(r"pushing manifest for (\S+)@" + _DIGEST + r"(?: [0-9.]+s)? done")
_SCANNED = re.compile(r"Scanning supported plugins")
_FAILED = re.compile(r"did not complete successfully: exit code|failed to solve")
_STEP_OUTPUT = re.compile(r"#\d+ \d+\.\d+ ")


# -- what a build log proves ---------------------------------------------------------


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


def _resolved_digests(logs: str, reference: str) -> set[str]:
    """Digests the builder reports resolving ``reference`` (``FROM``) to."""
    pattern = (
        r"resolve " + re.escape(reference) + "@" + _DIGEST + r"(?: [0-9.]+s)? done"
    )
    return set(re.findall(pattern, _builder_said(logs)))


# -- calls -------------------------------------------------------------------------


class ImageBuilds:
    """The ImageBuilds of the configured account.

    A build is ``{"id", "name", "state", "image_names", "namespace"}`` (willmat
    ``lavas_api.row``), with the bare state, such as ``SUCCEEDED``.
    """

    def __init__(self, config: LavasConfig, settings: BuildSettings) -> None:
        self.owner = config.owner
        self.settings = settings
        self.lavas = Lavas(config, UNAVAILABLE)

    def request(
        self,
        *,
        name: str,
        target: str,
        dockerfile: str,
        purpose: str,
        comment: str,
        **labels: str,
    ) -> dict[str, Any]:
        """``CreateImageBuild``: the Dockerfile travels as text, no context."""
        return {
            "Action": "CreateImageBuild",
            "ImageBuild": {
                "Resources": {
                    "Cpu": self.settings.cpu,
                    "Memory": self.settings.memory_gib,
                    "Gpu": 0,
                    "ResourceGroups": list(self.settings.resource_groups),
                    "MachineType": [],
                },
                "Dockerfile": dockerfile,
                "Name": name,
                "ImageNames": [target],
                "Comment": comment,
                "Labels": {
                    "owner": self.owner,
                    "managed-by": "molq",
                    "purpose": purpose,
                    **labels,
                },
            },
        }

    def create(self, body: dict[str, Any]) -> dict[str, Any]:
        """Send a :meth:`request`.

        Raises:
            MolqError: ``IMAGE_BUILD_REJECTED`` if Lavas refused it,
                ``OUTCOME_UNKNOWN`` if there may be a build now; after anything
                else nothing was even sent.
        """
        try:
            return _build(self.lavas.post(body))
        except RequestFailure as error:
            if error.verdict == "unsent":
                raise
            said = str(error.context["detail"])
            if error.verdict != "uncertain" or any(
                text in said for text in _VALIDATION
            ):
                raise MolqError(
                    "IMAGE_BUILD_REJECTED",
                    "Lavas rejected the image build",
                    detail=said,
                ) from None
        except ValueError as error:
            said = str(error)
        raise MolqError(
            "OUTCOME_UNKNOWN",
            "Lavas image build creation outcome unknown",
            outcome="unknown",
            detail=said,
        )

    def matching(self, name: str, target: str) -> list[dict[str, Any]]:
        """ImageBuilds with exactly this name whose image names include target."""
        body = {"Action": "ListImageBuilds", "PageSize": PAGE, "Sort": None}
        items = self.lavas.every(
            "ImageBuilds",
            lambda page: self.lavas.post({**body, "Page": page, "Name": name}),
        )
        rows = [_build({"ImageBuild": item}) for item in items]
        return [r for r in rows if r["name"] == name and target in r["image_names"]]

    def get(self, build_id: str) -> dict[str, Any]:
        """The build. A read that may work later fails with ``UNAVAILABLE``."""
        result = self.lavas.get({"Action": "GetImageBuild", "Id": build_id})
        try:
            return _build(result)
        except ValueError as error:
            raise MolqError(
                UNAVAILABLE, "Lavas build read failed", detail=str(error)
            ) from None

    def cancel(self, build_id: str) -> bool:
        """``CancelImageBuild``; ``True`` when Lavas accepted it."""
        try:
            self.lavas.post({"Action": "CancelImageBuild", "Id": build_id})
        except MolqError:
            return False
        return True

    def logs(self, build: dict[str, Any]) -> tuple[str, Any]:
        """Build log text and the raw answer."""
        raw = self.lavas.get(
            {
                "Action": "GetLogs",
                "ResourceID": build["id"],
                "ResourceType": "image-build",
                "ResourceNamespace": build.get("namespace") or "",
            }
        )
        lines = raw.get("Logs") if isinstance(raw, dict) else None
        return "\n".join(str(line) for line in lines or []), raw

    def settle(self, build_id: str, reads: int = 3, attempts: int = 20) -> str | None:
        """Cancel a build until ``reads`` consecutive reads show it ended.

        Lavas re-runs a failed build, which can move a just-cancelled probe
        back to ``PENDING`` (observed live): it is cancelled again. Returns the
        last state, or ``None`` when it never held.
        """
        self.cancel(build_id)
        stable = 0
        for _ in range(attempts):
            try:
                state = self.get(build_id)["state"]
            except MolqError:
                state = None
            stable = stable + 1 if state in ENDED else 0
            if stable >= reads:
                return state
            if state is not None and state not in ENDED:
                self.cancel(build_id)
            pause(self.settings.poll_seconds)
        return None

    # -- the resolve probe -----------------------------------------------------------

    def resolve(self, reference: str) -> dict[str, Any]:
        """Run a resolve probe for ``reference`` (``repo:tag``); see the module.

        Returns ``{"digest", "build_id", "name", "cancel_settled", "log_error"}``;
        the probe build is always cancelled until it stays ended (:meth:`settle`).
        Probes of one tag take turns, so any other one that still runs was left
        behind.

        Raises:
            MolqError: ``IMAGE_DIGEST_UNVERIFIED`` when the log named no digest or
                several, or could not be read (``log_error``).
        """
        name = "molq-resolve-" + hashlib.sha256(reference.encode()).hexdigest()[:12]
        locks = Path(self.settings.receipts) / ".probes"
        locks.mkdir(parents=True, exist_ok=True)
        seconds = self.settings.resolve_timeout_seconds
        with locked(locks / f"{name}.lock", f"resolves {reference}", seconds):
            probe = self._probe(reference, name)
        if probe["digest"] is None:
            raise MolqError(
                "IMAGE_DIGEST_UNVERIFIED",
                "the resolve probe did not name one digest for the tag",
                reference=reference,
                probe_build_id=probe["build_id"],
                probe_cancel_settled=probe["cancel_settled"],
                log_error=probe["log_error"],
            )
        return probe

    def _probe(self, reference: str, name: str) -> dict[str, Any]:
        target = f"{reference.rsplit(':', 1)[0]}:{name}"
        earlier = self.matching(name, target)
        for left in earlier:
            if left["state"] not in ENDED:
                self.settle(left["id"])
        body = self.request(
            name=name,
            target=target,
            dockerfile=f"FROM {reference}\nRUN exit 1\n",
            purpose="molq-resolve-tag",
            comment=f"molq: resolve the digest of {reference}; fails on purpose, "
            "nothing pushed",
        )
        build = self._create_probe(body, name, target, {row["id"] for row in earlier})
        log_error: str | None = None
        found: set[str] = set()
        limit = Limit(self.settings.resolve_timeout_seconds)
        try:
            while not limit.reached:
                try:
                    build = self.get(build["id"])
                except MolqError as error:
                    if error.kind != UNAVAILABLE:
                        raise
                try:
                    (text, _), log_error = self.logs(build), None
                except MolqError as error:
                    text, log_error = "", why(error)
                found = _resolved_digests(text, reference)
                if found or _FAILED.search(_builder_said(text)):
                    break
                pause(self.settings.poll_seconds)
        finally:
            settled = self.settle(build["id"])
        return {
            "digest": found.pop() if len(found) == 1 else None,
            "build_id": build["id"],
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
            try:
                found = self.matching(name, target)
            except MolqError:
                found = []
            new = [row for row in found if row["id"] not in earlier]
            if len(new) == 1:
                return new[0]
            raise MolqError(
                error.kind,
                "a resolve probe may still run in Lavas: " + str(error),
                outcome=error.outcome,
                probe=name,
                **error.context,
            ) from None


def _build(result: Any) -> dict[str, Any]:
    item = (result or {}).get("ImageBuild")
    if not isinstance(item, dict) or not item.get("Id"):
        raise ValueError("Lavas answered with no build ID")
    state = item.get("State") or 0
    if state in range(len(STATES)):
        state = STATES[state]
    return {
        "id": str(item["Id"]),
        "name": item.get("Name"),
        "state": str(state).upper().removeprefix("IMAGE_BUILD_STATE_"),
        "image_names": list(item.get("ImageNames") or []),
        "namespace": item.get("Namespace") or "",
    }
