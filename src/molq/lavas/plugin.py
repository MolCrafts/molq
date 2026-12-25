"""Lavas Scheduler: one molq Job runs on one Lavas agent sandbox.

The lifecycle follows willmat-pipeline's agent-sandbox specification
(``scheduler/adapters/rollout.py``): a per-run template and sandbox are
created with no shared storage; when the sandbox runs, the run directory and
declared inputs are staged in, in as many queries as the inputs need;
isolation is checked, and the command starts detached; when it ends, the run directory is staged out, every sandbox of the
run is deleted and the deletion is verified, and only then is the terminal
state reported.

Platform state and the receipt in the run directory are the only job truth;
this process keeps no job records, so every step is idempotent across
repeated or concurrent queries and plugin restarts.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any, cast

from molq.errors import MolqError
from molq.lavas import budget, built, staging
from molq.lavas import request as wire
from molq.lavas.config import LavasConfig
from molq.lavas.harbor import Harbor, Refused, run_tag
from molq.lavas.http import (
    HTTPFailure,
    LavasHTTP,
    MissingCredential,
    NotSent,
    ReturnFailure,
    Uncertain,
)
from molq.lavas.lifecycle import TRANSIENT, Busy, Sandboxes, detail, unavailable
from molq.scheduler_plugin import (
    ConnectionWire,
    JobSpecWire,
    JobWire,
    OutcomeUnknown,
    SchedulerPlugin,
    unsupported,
)

_RUN_DIR = re.compile(r"^(/.+)/\.molq/jobs/([0-9a-f]{32})$")
_TERMINAL = {"succeeded", "failed", "cancelled", "timed_out"}
# HTTP statuses that prove a request was refused before it took effect.
# Others (408, 409, 425, 429, 5xx, ...) leave a mutation's outcome unknown.
_REFUSED = {400, 401, 403, 422}


class LavasPlugin(SchedulerPlugin):
    """External Scheduler for Lavas agent sandboxes."""

    name = "lavas"

    def __init__(self, config: Mapping[str, Any]) -> None:
        super().__init__(config)
        self.settings = LavasConfig.parse(config)
        self.http = LavasHTTP(self.settings)
        self.harbor = Harbor(self.settings)
        self.sandboxes = Sandboxes(self.settings, self.http)

    # -- validation and rendering ---------------------------------------------

    def validate(self, spec: JobSpecWire) -> None:
        execution: dict[str, Any] = dict(spec["execution"])
        container = execution.get("container")
        if not container:
            raise unsupported(
                "Lavas jobs require execution.container with a digest image"
            )
        resources: dict[str, Any] = dict(spec.get("resources") or {})
        wire.check_accelerators(resources.get("accelerators"))
        if container["image"] not in self.settings.image_tags and (
            self._built(container["image"]) is None
        ):
            try:
                self.harbor.canonical(container["image"])
            except Refused as error:
                raise unsupported(
                    f"{error}; Lavas pulls only from the internal Harbor (or "
                    "add the image to the cluster's image_tags)"
                ) from None
        if int(resources.get("nodes", 1)) != 1:
            raise unsupported("Lavas jobs run in one sandbox; nodes must be 1")
        wire.sandbox_resources(resources)
        wire.lifetime(self.settings, resources)
        scheduling: dict[str, Any] = dict(spec.get("scheduling") or {})
        extra = sorted(set(scheduling) - {"name", "partition", "account"})
        if extra:
            raise unsupported(
                "Lavas cannot represent scheduling fields: " + ", ".join(extra)
            )
        for mount in container.get("mounts") or []:
            source, target = mount["source"].rstrip("/"), mount["target"].rstrip("/")
            if not mount.get("read_only"):
                raise unsupported(
                    "Lavas sandboxes have no shared storage: a mount is a read-only "
                    "input copied in at start; set read_only"
                )
            if self.settings.root_of(source) is None:
                raise unsupported(f"Mount source {source} is not under a shared root")
            if not target.startswith("/") or os.path.normpath(target) != target:
                raise unsupported(
                    f"Mount target {target!r} must be a clean absolute path"
                )

    def _location(self, directory: str) -> tuple[str, str]:
        match = _RUN_DIR.match(directory)
        if not match or self.settings.root_of(directory) in (None, directory):
            raise wire.invalid_directory(directory)
        return match.group(1), match.group(2)

    def resolve_image(self, reference: str) -> tuple[str, str]:
        """The ``repo:tag`` Lavas pulls for ``reference``, and where it came from.

        An ``image_tags`` entry is an explicit override (source
        ``image_tags``). Next, an image the ``lavas`` preparer built is named
        by its ``built_images`` entry (source ``built_images``); this is the
        only way for a private Harbor project. Otherwise Harbor is asked for
        the artifact with this digest and its tags, and
        :func:`molq.lavas.harbor.run_tag` chooses one (source ``harbor``):
        ``pipeline-*``, then ``mirror-*``, then a Harbor-immutable tag, then
        any other tag; never ``latest``.
        """
        override = self.settings.image_tags.get(reference)
        if override is not None:
            return override, "image_tags"
        entry = self._built(reference)
        if entry is not None:
            return str(entry["tag"]), "built_images"
        try:
            parsed = self.harbor.canonical(reference)
            tags = self.harbor.tags(parsed)
        except Refused as error:
            raise unsupported(f"Cannot run image on Lavas: {error}") from None
        except (NotSent, Uncertain, HTTPFailure) as error:
            raise unavailable(
                "Harbor image lookup failed", image=reference, detail=detail(error)
            ) from None
        tag = run_tag(tags)
        if tag is None:
            raise unsupported(
                "Lavas pulls repo:tag images and refuses digests, and Harbor has "
                f"no usable tag for {reference!r} (only 'latest' or none); tag "
                "it, build it with the lavas image preparer, or add an "
                "image_tags override"
            )
        return parsed.tagged(tag), "harbor"

    def _built(self, reference: str) -> dict[str, Any] | None:
        """The ``built_images`` entry of ``reference`` (alias-insensitive)."""
        if not self.settings.built_images:
            return None
        try:
            images = built.load(self.settings.built_images)
        except built.Invalid as error:
            raise unavailable("built_images registry is invalid", detail=str(error))
        found = images.get(reference)
        if found is None:
            try:
                canonical = self.harbor.canonical(reference)
            except Refused:
                return None
            found = images.get(canonical.pinned(str(canonical.digest)))
        return found

    def _bodies(
        self, spec: JobSpecWire, directory: str, request_key: str | None
    ) -> tuple[dict[str, Any], dict[str, Any], str]:
        self.validate(spec)
        _, run_id = self._location(directory)
        image, source = self.resolve_image(spec["execution"]["container"]["image"])
        return (
            wire.create_template(self.settings, dict(spec), run_id, request_key, image),
            wire.create_sandbox(self.settings, dict(spec), run_id, request_key),
            source,
        )

    def render(self, spec: JobSpecWire, directory: str, allocation_script: str) -> str:
        """The exact template and sandbox requests submit sends, in order."""
        template, sandbox, _ = self._bodies(spec, directory, None)
        return json.dumps([template, sandbox], indent=2) + "\n"

    # -- mutations --------------------------------------------------------------
    #
    # Outcome rules, shared by every mutation:
    # - nothing sent (connect/TLS/pin failure, missing key) -> not applied;
    # - HTTP 400/401/403/422, or RetCode that proves refusal (auth,
    #   INVALID_PARAMS) -> rejected, not applied;
    # - sent but no trustworthy answer, any other HTTP status or RetCode
    #   -> unknown.

    def _mutate(self, action: str, body: dict[str, Any], rejected_kind: str) -> Any:
        try:
            return self.http.post(body)
        except MissingCredential as error:
            raise unavailable(
                "Lavas API key variable is not set", variable=str(error)
            ) from None
        except NotSent as error:
            raise unavailable("Lavas API unreachable", detail=str(error)) from None
        except Uncertain as error:
            raise OutcomeUnknown(
                f"Lavas {action} outcome unknown", detail=str(error)
            ) from None
        except ReturnFailure as error:
            context: dict[str, Any] = {"ret_code": error.code, "msg": error.message}
            if error.request_id:
                context["req_uuid"] = error.request_id
            if error.rejected():
                raise MolqError(
                    rejected_kind, f"Lavas rejected {action}", **context
                ) from None
            raise OutcomeUnknown(
                f"Lavas {action} failed after dispatch", **context
            ) from None
        except HTTPFailure as error:
            if error.status in _REFUSED:
                raise MolqError(
                    rejected_kind,
                    f"Lavas rejected {action}",
                    status=error.status,
                    body=error.body,
                ) from None
            raise OutcomeUnknown(
                f"Lavas {action} failed after dispatch", status=error.status
            ) from None

    def _check_job_env(self, spec: JobSpecWire, allocation_script: str) -> None:
        """Never let the Lavas API key reach a job (env or script text)."""
        name = self.settings.api_key_env
        key = os.environ.get(name, "")
        execution: dict[str, Any] = dict(spec["execution"])
        environments = [
            dict((execution.get("container") or {}).get("env") or {}),
            dict(execution.get("env") or {}),
            *(dict(unit.get("env") or {}) for unit in execution["units"]),
        ]
        for environment in environments:
            if name in environment or (key and key in environment.values()):
                raise MolqError(
                    "INVALID_INPUT",
                    "Job environment must not carry the Lavas API key",
                    variable=name,
                )
        if key and key in allocation_script:
            raise MolqError(
                "INVALID_INPUT", "Job script must not carry the Lavas API key"
            )

    def _check_image(self, reference: str, tag: str, source: str) -> dict[str, Any]:
        """Right before create: the tag must still name the pinned digest.

        Always for a tag from Harbor or ``built_images``; for an
        ``image_tags`` override only with ``harbor_check``. A ``built_images``
        tag in a private project (Harbor answers 401/403) cannot be read: the
        check then relies on the build receipt, which must still record this
        image and tag. Returns the evidence kept in the submission record.
        """
        evidence: dict[str, Any] = {"reference": reference, "tag": tag}
        evidence["source"] = source
        if source == "image_tags" and not self.settings.harbor_check:
            return {**evidence, "check": "none (image_tags override)"}
        try:
            actual = self.harbor.digest(self.harbor.canonical(tag))
        except HTTPFailure as error:
            if source != "built_images" or error.status not in (401, 403):
                raise unavailable(
                    "Harbor tag check failed", tag=tag, detail=detail(error)
                ) from None
            return {**evidence, "check": self._receipt_check(reference, tag)}
        except Refused as error:
            raise unsupported(f"Cannot check image tag: {error}") from None
        except (NotSent, Uncertain, HTTPFailure) as error:
            raise unavailable(
                "Harbor tag check failed", tag=tag, detail=detail(error)
            ) from None
        expected = reference.rsplit("@", 1)[1]
        if actual != expected:
            raise MolqError(
                "SUBMISSION_REJECTED",
                "Registry tag no longer resolves to the pinned digest",
                tag=tag,
                actual=actual,
                expected=expected,
            )
        return {**evidence, "check": "Harbor tag resolves to the pinned digest"}

    def _receipt_check(self, reference: str, tag: str) -> str:
        """The build receipt of a private image still records it, or refuse."""
        entry = self._built(reference) or {}
        receipt = staging.read_json(str(entry.get("receipt") or ""))
        canonical = self.harbor.canonical(reference)
        if (
            not receipt
            or receipt.get("image") != canonical.pinned(str(canonical.digest))
            or receipt.get("target") != tag
            or receipt.get("state") != "SUCCEEDED"
        ):
            raise MolqError(
                "SUBMISSION_REJECTED",
                "Private image: Harbor cannot be read and the build receipt does "
                "not confirm this digest and tag",
                image=reference,
                tag=tag,
                receipt=entry.get("receipt"),
            )
        return (
            "Harbor read denied (private project); relies on build receipt "
            f"{entry['receipt']} (build {receipt.get('id')}, "
            f"{receipt.get('digest_source')})"
        )

    def submit(
        self,
        spec: JobSpecWire,
        directory: str,
        allocation_script: str,
        request_key: str | None,
    ) -> JobWire:
        template, sandbox, source = self._bodies(spec, directory, request_key)
        _, run_id = self._location(directory)
        self._check_job_env(spec, allocation_script)
        for mount in (spec["execution"].get("container") or {}).get("mounts") or []:
            if not os.path.exists(mount["source"]):
                raise MolqError(
                    "INVALID_INPUT",
                    "Mount source does not exist",
                    source=mount["source"],
                )
        image = spec["execution"]["container"]["image"]
        evidence = self._check_image(image, template["Spec"]["Image"], source)
        actual = self.sandboxes.owner()
        if actual != self.settings.owner:
            raise MolqError(
                "PERMISSION_DENIED",
                "The Lavas API key does not belong to the configured owner",
                owner=self.settings.owner,
                actual=actual,
            )
        # Results come back into the host run directory: refuse a job whose
        # directory this process cannot create.
        try:
            os.makedirs(directory, exist_ok=True)
        except OSError as error:
            raise unsupported(
                f"Cannot create the run directory {directory}: {error}"
            ) from error
        staging.write_submission(
            directory, dict(spec), allocation_script, image=evidence
        )
        ledger = self.settings.cpu_budget
        if ledger:
            budget.acquire(ledger, template["Spec"]["Resources"]["Cpu"], run_id)
        try:
            self._mutate("CreateSandboxTemplate", template, "SUBMISSION_REJECTED")
        except MolqError as error:
            if ledger and error.kind != "OUTCOME_UNKNOWN":
                budget.release(ledger, run_id, "template creation not applied")
            raise
        try:
            result = self._mutate("CreateAgentSandbox", sandbox, "SUBMISSION_REJECTED")
        except MolqError as error:
            if error.kind != "OUTCOME_UNKNOWN":
                self._drop_template(run_id)
                if ledger:
                    budget.release(ledger, run_id, "sandbox creation not applied")
            raise
        if not isinstance(result, dict) or not result.get("Id"):
            raise OutcomeUnknown("Lavas CreateAgentSandbox returned no sandbox ID")
        if ledger:
            budget.bind(ledger, run_id, str(result["Id"]))
        return self.sandboxes.job(result, directory, None)

    def _drop_template(self, run_id: str) -> None:
        try:
            self.http.post(wire.delete_template(wire.template_name(run_id)))
        except TRANSIENT:
            pass

    def cancel(self, job: JobWire) -> dict[str, str]:
        """Delete every sandbox of the run and verify it (willmat cleanup)."""
        item = self.sandboxes.get(job["native_id"])
        match = _RUN_DIR.match(job.get("workdir") or "")
        if item is None and match:
            found = self.sandboxes.recorded(job["native_id"], match.group(1))
            item = found[0] if found else None
        if item is None:
            if job["state"] in _TERMINAL:
                return {"outcome": "already_terminal"}
            raise MolqError(
                "CANCEL_REJECTED",
                "Lavas does not list this sandbox",
                native_id=job["native_id"],
            )
        run_id = self.sandboxes.run_id(item)
        if run_id is None:
            raise MolqError(
                "CANCEL_REJECTED",
                "Sandbox is not a molq run",
                native_id=job["native_id"],
            )
        directory = job.get("workdir")
        if directory and self._location(directory)[1] != run_id:
            directory = None
        try:
            with self.sandboxes.lock(run_id, wait=self.settings.timeout_seconds):
                receipt = staging.read_receipt(directory) if directory else None
                if receipt and receipt.get("cleanup_verified"):
                    return {"outcome": "already_terminal"}
                actual = self.sandboxes.owner()
                if actual != self.settings.owner:
                    raise MolqError(
                        "PERMISSION_DENIED",
                        "Refusing to delete sandboxes of another Lavas account",
                        owner=self.settings.owner,
                        actual=actual,
                    )
                if receipt is None:
                    receipt = self.sandboxes.receipt(
                        item, "cancelled", None, "cancelled"
                    )
                if directory:
                    staging.write_receipt(directory, receipt)
                verified, info = self.sandboxes.cleanup(run_id)
                if directory:
                    staging.write_receipt(
                        directory, {**receipt, "cleanup_verified": verified}
                    )
        except Busy:
            raise unavailable(
                "Another call is finishing this run; retry the cancel"
            ) from None
        if not verified:
            raise OutcomeUnknown("Lavas sandbox cleanup is not verified", **info)
        self.sandboxes.release(run_id, "cancel confirmed sandbox cleanup")
        if receipt.get("state") != "cancelled":
            return {"outcome": "already_terminal"}
        return {"outcome": "accepted"}

    def connect(self, job: JobWire) -> ConnectionWire:
        """Agent sandboxes expose an HTTP runtime, not SSH: unsupported."""
        raise unsupported(
            "Lavas agent sandboxes have no SSH endpoint; molq-lavas does not "
            "provide connect"
        )

    # -- observation -----------------------------------------------------------

    def query_many(
        self, ids: list[str], project_root: str | None
    ) -> dict[str, JobWire]:
        jobs: dict[str, JobWire] = {}
        for sandbox_id in dict.fromkeys(ids):
            item = self.sandboxes.get(sandbox_id)
            if item is None:
                found = (
                    self.sandboxes.recorded(sandbox_id, project_root)
                    if project_root
                    else None
                )
                if found is not None:
                    jobs[sandbox_id] = self.sandboxes.observe(*found)
                continue
            run_id = self.sandboxes.run_id(item)
            directory = None
            if project_root and run_id:
                directory = project_root.rstrip("/") + "/.molq/jobs/" + run_id
                if self.settings.root_of(directory) is None:
                    directory = None
            if directory is None:
                # Without the run directory nothing can be staged out, so the
                # run is never finished here.
                jobs[sandbox_id] = self.sandboxes.job(item, None, None)
                continue
            jobs[sandbox_id] = self.sandboxes.observe(
                item, directory, cast(str, run_id)
            )
        return jobs

    def list_jobs(self, project_root: str | None) -> list[JobWire]:
        """Live sandboxes; of one project, those whose run directory it holds."""
        jobs = []
        for item in self.sandboxes.find(selector={wire.MANAGED_LABEL: "molq"}):
            if wire.state_of(item) in wire.GONE | {"FAILED"}:
                continue
            directory = None
            if project_root is not None:
                run_id = self.sandboxes.run_id(item)
                if run_id is None:
                    continue
                directory = f"{project_root}/.molq/jobs/{run_id}"
                if not os.path.isdir(directory):
                    continue
            jobs.append(self.sandboxes.job(item, directory, None))
        return jobs

    def recover_submission(
        self,
        directory: str,
        since: datetime,
        native_id: str | None,
        name: str | None,
        indices: list[int] | None,
        request_key: str | None,
    ) -> JobWire:
        _, run_id = self._location(directory)
        if native_id:
            found = self.sandboxes.get(native_id)
            if found is not None and self.sandboxes.run_id(found) == run_id:
                return self.sandboxes.job(found, directory, None)
            raise OutcomeUnknown(
                "Lavas sandbox evidence does not match", native_id=native_id
            )
        selector = wire.job_labels(run_id)
        if request_key:
            selector[wire.REQUEST_KEY_LABEL] = wire.label_value(request_key)
        matches = [
            item
            for item in self.sandboxes.find(selector=selector)
            if self.sandboxes.run_id(item) == run_id
        ]
        if len(matches) != 1:
            raise OutcomeUnknown(
                "Lavas submission evidence is absent or ambiguous", matches=len(matches)
            )
        return self.sandboxes.job(matches[0], directory, None)

    # -- diagnostics ------------------------------------------------------------------

    def check(self) -> dict[str, Any]:
        """Read-only key check: ``{"username", "valid"}`` only, never the key."""
        try:
            answer = self.http.verify_key()
        except MissingCredential as error:
            raise unavailable(
                "Lavas API key variable is not set", variable=str(error)
            ) from None
        except (NotSent, Uncertain) as error:
            raise unavailable("Lavas API unavailable", detail=str(error)) from None
        except HTTPFailure as error:
            raise unavailable("Lavas API error", status=error.status) from None
        return {
            "username": answer.get("username"),
            "valid": answer.get("valid") is True,
        }
